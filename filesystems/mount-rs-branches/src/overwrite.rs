//! A single regular-file mutation does not need a writable namespace in memory.
//! Resolve an exact published path, stage its changed blocks, then revalidate
//! the head, incarnation and absence of an active checkout in the commit.
use super::*;
use pages::PageIo;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OverwriteResult {
    pub revision: Revision,
    /// File hydration and path-copy publication. Excludes the path walk,
    /// whose cost depends on path depth and directory index height.
    pub pages: PageIo,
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
        let pin = self.pin(false)?;
        let selector = target.to_owned();
        let (head, base) = self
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
        let view = BranchView::new(self.clone(), base.clone(), pin.clone());
        let (mut node, read) = view.editable_file(path).await?;
        if bytes.is_empty() {
            return Ok(OverwriteResult {
                revision: base,
                pages: read,
            });
        }
        mount_rs_chunked::overwrite_file(&self.blocks, &mut node, offset, bytes)
            .await
            .map_err(|error| error.with_path(path))?;
        self.blocks.flush().await?;
        let (result, _pin) = self
            .transaction(move |db| {
                let row = branch(db, &format!("{}#{}", head.name, head.id))?;
                row.require_writable()?;
                require_revision(row.head.revision, Some(base.id))?;
                let (root, mut pages) = pages::replace_file(db, &base.root, node.stats.ino, &node)?;
                pages.reads += read.reads;
                let revision = record(db, &root, &[base.id], "overwrite", None)?;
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
