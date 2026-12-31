//! A single regular-file mutation does not need a writable namespace in memory.
//! Resolve an exact published path, stage its changed blocks, then revalidate
//! the head, incarnation and absence of an active checkout in the commit.
use super::*;
use mount_rs_core::storage::NodeMetadata;
use pages::PageIo;
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OverwriteResult {
    pub revision: Revision,
    /// File hydration and path-copy publication. Excludes the path walk,
    /// whose cost depends on path depth and directory index height.
    pub pages: PageIo,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompactFileResult {
    pub head: Head,
    pub revision: Revision,
    pub pages: PageIo,
    /// Resume from this file offset using this result's revision.
    pub next_offset: Option<u64>,
    pub bytes: u64,
    pub extents_before: usize,
    pub extents_after: usize,
}

struct FileEditBase {
    pin: Arc<Pin>,
    head: Head,
    revision: Revision,
}

/// One range update in an atomic published batch.
pub struct FileOverwrite<'a> {
    pub path: &'a str,
    pub offset: u64,
    pub bytes: &'a [u8],
}

fn require_revision(actual: u64, expected: Option<u64>) -> Result<()> {
    if expected.is_some_and(|id| id != actual) {
        return Err(FsError::new(ErrorCode::Eagain).with_message("branch revision changed"));
    }
    Ok(())
}

impl<B: BlockStore + Clone + 'static> Repository<B> {
    /// Overwrite bytes at an existing file, following filesystem symlinks.
    /// Extends with a hole beyond EOF and preserves unrelated bytes, links
    /// and metadata. Empty input checks the path without creating a revision.
    ///
    /// Requires an idle branch. Use an exact name#id and an expected revision
    /// for edits reviewed against a particular head. A race can return EAGAIN
    /// and leave staged blocks for collection. This method never silently
    /// retries an edit against different file contents.
    pub async fn overwrite(
        &self,
        target: &str,
        path: &str,
        offset: u64,
        bytes: &[u8],
        expected_revision: Option<u64>,
    ) -> Result<OverwriteResult> {
        self.overwrite_batch(
            target,
            &[FileOverwrite {
                path,
                offset,
                bytes,
            }],
            expected_revision,
        )
        .await
    }

    /// Apply updates in request order at one exact published head. An error
    /// leaves the published head unchanged, even when blocks were staged.
    pub async fn overwrite_batch(
        &self,
        target: &str,
        edits: &[FileOverwrite<'_>],
        expected_revision: Option<u64>,
    ) -> Result<OverwriteResult> {
        let base = self.prepare_file_edit(target, expected_revision).await?;
        let view = BranchView::new(self.clone(), base.revision.clone(), base.pin.clone());
        let mut nodes = BTreeMap::<u64, NodeMetadata>::new();
        let mut reads = 0;
        for edit in edits {
            let (node, pages) = view.editable_file(edit.path).await?;
            reads += pages.reads;
            if !edit.bytes.is_empty() {
                let node = nodes.entry(node.stats.ino).or_insert(node);
                mount_rs_chunked::overwrite_file(&self.blocks, node, edit.offset, edit.bytes)
                    .await
                    .map_err(|error| error.with_path(edit.path))?;
            }
        }
        self.publish_file_edits(base, nodes, reads, "overwrite")
            .await
    }

    /// Rewrite one bounded dense extent run on an idle branch. Preserves
    /// bytes, holes, hard links and file attributes. Compaction may change
    /// the layout fingerprint, so schedule it at a common branch base
    /// before creating new forks when possible.
    ///
    /// Call again with the returned offset and revision to continue the
    /// scan. A competing writer or head update invalidates the scan.
    pub async fn compact_file(
        &self,
        target: &str,
        path: &str,
        offset: u64,
        expected_revision: Option<u64>,
    ) -> Result<CompactFileResult> {
        let base = self.prepare_file_edit(target, expected_revision).await?;
        let mut head = base.head.clone();
        let view = BranchView::new(self.clone(), base.revision.clone(), base.pin.clone());
        let (mut node, read) = view.editable_file(path).await?;
        let compacted = mount_rs_chunked::compact_file_extents(&self.blocks, &mut node, offset)
            .await
            .map_err(|error| error.with_path(path))?;
        let mut nodes = BTreeMap::new();
        if compacted.extents_before != 0 {
            nodes.insert(node.stats.ino, node);
        }
        let result = self
            .publish_file_edits(base, nodes, read.reads, "compact file extents")
            .await?;
        head.revision = result.revision.id;
        Ok(CompactFileResult {
            head,
            revision: result.revision,
            pages: result.pages,
            next_offset: compacted.next_offset,
            bytes: compacted.bytes,
            extents_before: compacted.extents_before,
            extents_after: compacted.extents_after,
        })
    }

    async fn prepare_file_edit(
        &self,
        target: &str,
        expected_revision: Option<u64>,
    ) -> Result<FileEditBase> {
        let pin = self.pin(false)?;
        let selector = target.to_owned();
        let (head, revision) = self
            .db(move |db| {
                let tx = db.unchecked_transaction().map_err(backend_error)?;
                let row = branch(&tx, &selector)?;
                row.require_writable()?;
                require_revision(row.head.revision, expected_revision)?;
                let base = revision(&tx, row.head.revision)?;
                Ok((row.head, base))
            })
            .await?;
        self.blocks
            .verify_concurrent_backing(self.authority)
            .await?;
        Ok(FileEditBase {
            pin,
            head,
            revision,
        })
    }

    async fn publish_file_edits(
        &self,
        edit: FileEditBase,
        nodes: BTreeMap<u64, NodeMetadata>,
        reads: u64,
        message: &'static str,
    ) -> Result<OverwriteResult> {
        let FileEditBase {
            pin,
            head,
            revision: base,
        } = edit;
        if nodes.is_empty() {
            return Ok(OverwriteResult {
                revision: base,
                pages: PageIo {
                    reads,
                    ..PageIo::default()
                },
            });
        }
        self.blocks.flush().await?;
        let (result, _pin) = self
            .transaction(move |db| {
                let row = branch(db, &format!("{}#{}", head.name, head.id))?;
                row.require_writable()?;
                require_revision(row.head.revision, Some(base.id))?;
                let mut root = base.root.clone();
                let mut pages = PageIo {
                    reads,
                    ..PageIo::default()
                };
                for (ino, node) in nodes {
                    let (updated, work) = pages::replace_file(db, &root, ino, &node)?;
                    root = updated;
                    pages.reads += work.reads;
                    pages.inserted += work.inserted;
                    pages.reused += work.reused;
                    pages.bytes_inserted += work.bytes_inserted;
                    pages.changed_inodes += work.changed_inodes;
                }
                let revision = record(db, &root, &[base.id], message, None)?;
                // No inode allocation, so keep the branch's existing range.
                let changed = db
                    .execute(
                        "UPDATE heads SET revision=?1,owner=NULL,expires=0
                         WHERE id=?2 AND revision=?3 AND snapshot=0 AND journal IS NULL",
                        params![revision.id, head.id, base.id],
                    )
                    .map_err(backend_error)?;
                if changed != 1 {
                    return Err(FsError::new(ErrorCode::Eagain));
                }
                Ok((OverwriteResult { revision, pages }, pin))
            })
            .await?;
        Ok(result)
    }
}
