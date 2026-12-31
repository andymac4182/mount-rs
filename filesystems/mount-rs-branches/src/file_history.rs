//! Exact-path history and metadata-only restoration from published revisions.

use mount_rs_core::Stats;
use mount_rs_core::path::normalize_path_cow;
use mount_rs_core::storage::{DirectoryEntry, NodeData, NodeMetadata};

use super::*;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PathState {
    pub stats: Stats,
    /// Identity of the stored contents layout. Repacking extents can change
    /// this identity even when the bytes read by applications stay the same.
    pub layout_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PathRevisionDiff {
    pub path: String,
    pub base_revision: u64,
    pub head_revision: u64,
    pub before: Option<PathState>,
    pub after: Option<PathState>,
    pub changed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PathHistory {
    pub revision: Revision,
    pub before: Option<PathState>,
    pub after: Option<PathState>,
}

fn validate_path(path: &str) -> Result<()> {
    if !path.starts_with('/') || normalize_path_cow(path) != path || path.contains('\0') {
        return Err(
            FsError::new(ErrorCode::Einval).with_message("expected a canonical absolute path")
        );
    }
    Ok(())
}

fn state(db: &Connection, revision: &Revision, path: &str) -> Result<Option<PathState>> {
    pages::path_state(db, &revision.root, path)
        .map(|state| state.map(|(stats, layout_id)| PathState { stats, layout_id }))
}

impl<B: BlockStore + Clone + 'static> Repository<B> {
    /// Compare exact paths in two immutable revisions without reading file
    /// data or traversing unrelated entries. Symbolic links are entries.
    pub async fn diff_path(&self, base: &str, head: &str, path: &str) -> Result<PathRevisionDiff> {
        validate_path(path)?;
        let (base, head, path) = (base.to_owned(), head.to_owned(), path.to_owned());
        self.db(move |db| {
            let tx = db.unchecked_transaction().map_err(backend_error)?;
            let base = resolve(&tx, &base)?;
            let head = resolve(&tx, &head)?;
            let before = state(&tx, &base, &path)?;
            let after = if base.root == head.root {
                before.clone()
            } else {
                state(&tx, &head, &path)?
            };
            Ok(PathRevisionDiff {
                path,
                base_revision: base.id,
                head_revision: head.id,
                changed: before != after,
                before,
                after,
            })
        })
        .await
    }

    /// Follow first parents and report revisions that changed one exact path.
    /// The limit counts emitted changes, including creates and deletes.
    pub async fn history_path(
        &self,
        reference: &str,
        path: &str,
        limit: usize,
    ) -> Result<Vec<PathHistory>> {
        validate_path(path)?;
        let (reference, path) = (reference.to_owned(), path.to_owned());
        self.db(move |db| {
            let tx = db.unchecked_transaction().map_err(backend_error)?;
            let mut current = resolve(&tx, &reference)?;
            let mut after = state(&tx, &current, &path)?;
            let mut changes = Vec::new();
            while changes.len() < limit {
                let parent = current
                    .parents
                    .first()
                    .map(|&id| revision(&tx, id))
                    .transpose()?;
                let before = match &parent {
                    Some(parent) if parent.root == current.root => after.clone(),
                    Some(parent) => state(&tx, parent, &path)?,
                    None => None,
                };
                if before != after {
                    changes.push(PathHistory {
                        revision: current,
                        before: before.clone(),
                        after,
                    });
                }
                let Some(parent) = parent else { break };
                current = parent;
                after = before;
            }
            Ok(changes)
        })
        .await
    }

    /// Restore one regular file using existing immutable block references.
    /// For an existing path preserve its permissions and ownership. Recreate
    /// a deleted file under an existing directory. If the path was hardlinked,
    /// detach it so the restoration leaves the other names' bytes unchanged.
    pub async fn restore_path(
        &self,
        target: &str,
        source: &str,
        path: &str,
        expected_revision: Option<u64>,
    ) -> Result<Revision> {
        validate_path(path)?;
        if path == "/" {
            return Err(FsError::new(ErrorCode::Eisdir).with_path(path));
        }
        self.blocks
            .verify_concurrent_backing(self.authority)
            .await?;
        let (target, source, path) = (target.to_owned(), source.to_owned(), path.to_owned());
        self.transaction(move |db| {
            let row = branch(db, &target)?;
            row.require_writable()?;
            let base = revision(db, row.head.revision)?;
            if expected_revision.is_some_and(|id| id != base.id) {
                return Err(FsError::new(ErrorCode::Eagain).with_message("branch revision changed"));
            }
            let source = resolve(db, &source)?;
            if lineage(db, source.id)? != lineage(db, base.id)? {
                return Err(FsError::new(ErrorCode::Exdev)
                    .with_message("restore requires the same inode lineage"));
            }
            let historical = state(db, &source, &path)?
                .ok_or_else(|| FsError::new(ErrorCode::Enoent).with_path(&path))?;
            let (mut restored, _) = pages::file(db, &source.root, historical.stats.ino)
                .map_err(|error| error.with_path(&path))?;
            let current = state(db, &base, &path)?
                .map(|entry| pages::file(db, &base.root, entry.stats.ino))
                .transpose()
                .map_err(|error| error.with_path(&path))?
                .map(|(node, _)| node);
            let now = i64::try_from(now()?).map_err(backend_error)?;
            if let Some(current) = &current {
                preserve_file_attributes(&mut restored, current, now)?;
                if current.stats.size == restored.stats.size && current.data == restored.data {
                    return Ok(base);
                }
            }
            let root = match &current {
                Some(node) if node.stats.nlink == 1 => {
                    pages::replace_file(db, &base.root, node.stats.ino, &restored)?.0
                }
                _ => {
                    let (parent, name) = path.rsplit_once('/').expect("canonical absolute path");
                    let parent = state(db, &base, parent)?
                        .ok_or_else(|| FsError::new(ErrorCode::Enoent).with_path(&path))?;
                    if !parent.stats.is_directory() {
                        return Err(FsError::new(ErrorCode::Enotdir).with_path(&path));
                    }
                    let before = pages::load(db, &base.root)?;
                    let updated = install_file(
                        &before,
                        &row,
                        parent.stats.ino,
                        name,
                        current,
                        restored,
                        now,
                    )?;
                    pages::store(db, &updated, Some((&base.root, &before)))?
                }
            };
            let restored = record(db, &root, &[base.id], "restore-path", Some(source.id))?;
            advance(db, &row, restored.id)?;
            Ok(restored)
        })
        .await
    }
}

fn next_time(prior: i64, now: i64) -> Result<i64> {
    prior
        .checked_add(1)
        .map(|next| next.max(now))
        .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))
}

fn preserve_file_attributes(
    restored: &mut NodeMetadata,
    current: &NodeMetadata,
    now: i64,
) -> Result<()> {
    if let (NodeData::File(restored), NodeData::File(current)) = (&mut restored.data, &current.data)
    {
        restored.chunker = current.chunker.clone();
    }
    let (size, blocks) = (restored.stats.size, restored.stats.blocks);
    restored.stats = current.stats.clone();
    restored.stats.size = size;
    restored.stats.blocks = blocks;
    restored.stats.mtime_ms = next_time(current.stats.mtime_ms, now)?;
    restored.stats.ctime_ms = next_time(current.stats.ctime_ms, now)?;
    Ok(())
}

fn install_file(
    before: &Namespace,
    branch: &Branch,
    parent: u64,
    name: &str,
    current: Option<NodeMetadata>,
    mut restored: NodeMetadata,
    now: i64,
) -> Result<Namespace> {
    let mut namespace = before.clone();
    let inode = namespace.next_inode.max(branch.floor);
    if inode >= branch.ceiling {
        return Err(FsError::new(ErrorCode::Eoverflow).with_message("branch inode range exhausted"));
    }
    namespace.next_inode = inode + 1;
    restored.stats.ino = inode;
    restored.stats.nlink = 1;
    restored.stats.ctime_ms = now;
    restored.stats.birthtime_ms = now;
    let replaced_inode = if let Some(mut current) = current {
        current.stats.nlink -= 1;
        current.stats.ctime_ms = next_time(current.stats.ctime_ms, now)?;
        let old = current.stats.ino;
        namespace.nodes.insert(old, current);
        Some(old)
    } else {
        None
    };
    let parent = namespace
        .nodes
        .get_mut(&parent)
        .ok_or_else(|| FsError::new(ErrorCode::Estale))?;
    let NodeData::Directory { entries } = &mut parent.data else {
        return Err(FsError::new(ErrorCode::Enotdir));
    };
    if let Some(old) = replaced_inode {
        let entry = entries
            .iter_mut()
            .find(|entry| entry.name == name && entry.inode == old)
            .ok_or_else(|| FsError::new(ErrorCode::Estale))?;
        entry.inode = inode;
    } else {
        entries.push(DirectoryEntry {
            name: name.to_owned(),
            inode,
        });
    }
    parent.stats.mtime_ms = next_time(parent.stats.mtime_ms, now)?;
    parent.stats.ctime_ms = next_time(parent.stats.ctime_ms, now)?;
    namespace.nodes.insert(inode, restored);
    Ok(namespace)
}
