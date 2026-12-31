//! Immutable, content-addressed namespace pages for the branch repository.
//!
//! A revision points to a single header. The inode index uses six bits of
//! inode number per level. Each inode stores attributes separately from its
//! ordered directory entries or file extents, both in persistent B+ trees.
//! Changing a byte range copies metadata on paths to affected leaves only.
//! Pages contain block *references*, never the file bytes.
//!
//! The repository owns the transaction. Keep the base revision pinned while
//! reading and use one write transaction for new pages and head publication.
//! Uncommitted or superseded pages are harmless until the next sweep.

mod index;
mod names;
mod sequence;

#[cfg(test)]
mod tests;

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};

use mount_rs_core::node_map::NodeMap;
use mount_rs_core::storage::records::{InodeKind, InodeRecord, VolumeRecord};
use mount_rs_core::storage::{
    BlockExtent, BlockId, DirectoryEntry, FileLayout, Namespace, NodeData, NodeMetadata,
    validate_node_kind,
};
use mount_rs_core::{ErrorCode, FsError, Result, Stats, backend_error};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use sequence::Link;

/// Hex SHA-256 of the versioned page encoding. Scoped to the repository DB.
pub type PageId = String;

/// Work performed by one operation. Counts metadata, never payload traffic.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PageIo {
    pub reads: u64,
    pub inserted: u64,
    pub reused: u64,
    pub bytes_inserted: u64,
    pub changed_inodes: u64,
}

#[derive(Serialize, Deserialize)]
struct Root {
    volume: VolumeRecord,
    level: u32,
    index: PageId,
    files: u64,
    blocks: u128,
}

pub(super) struct FileMerge {
    target: Root,
    next_inode: u64,
    replacements: Vec<FileReplacement>,
}

struct FileReplacement {
    inode: u64,
    page: PageId,
    old_blocks: u64,
    new_blocks: u64,
}

#[derive(Clone, Serialize, Deserialize)]
struct Inode {
    record: InodeRecord,
    contents: Option<Link>,
    names: Option<PageId>,
}

fn regular(inode: Option<Inode>) -> Result<Inode> {
    let inode = inode.ok_or_else(|| FsError::new(ErrorCode::Enoent))?;
    match inode.record.kind {
        InodeKind::File { .. } => Ok(inode),
        InodeKind::Directory => Err(FsError::new(ErrorCode::Eisdir)),
        _ => Err(FsError::new(ErrorCode::Einval)),
    }
}

#[derive(Serialize, Deserialize)]
enum Page {
    Root(Root),
    Index(BTreeMap<u8, PageId>),
    Inode(Inode),
    Branch(Vec<Link>),
    Names(BTreeMap<String, u64>),
    Entries(Vec<DirectoryEntry>),
    Extents(Vec<BlockExtent>),
}

fn corrupt() -> FsError {
    backend_error("invalid branch metadata page")
}

/// Change the domain on incompatible codec changes. The digest includes the
/// enum tag, so identical bytes in different kinds cannot be interchanged.
fn digest(bytes: &[u8]) -> PageId {
    let mut hash = Sha256::new();
    hash.update(b"mount-rs/branch-page/v1\0");
    hash.update(bytes);
    format!("{:x}", hash.finalize())
}

struct Pages<'db> {
    db: &'db Connection,
    io: Cell<PageIo>,
}

impl<'db> Pages<'db> {
    fn new(db: &'db Connection) -> Self {
        Self {
            db,
            io: Cell::default(),
        }
    }

    fn put(&self, page: Page) -> Result<PageId> {
        let bytes = serde_json::to_vec(&page).map_err(backend_error)?;
        let id = digest(&bytes);
        let inserted = self
            .db
            .prepare_cached(
                "INSERT INTO branch_pages (id, data) VALUES (?1, ?2) ON CONFLICT(id) DO NOTHING",
            )
            .map_err(backend_error)?
            .execute(params![&id, &bytes])
            .map_err(backend_error)?;
        let mut io = self.io.get();
        if inserted == 0 {
            // Never let a corrupt existing row satisfy a new publication.
            let same: bool = self
                .db
                .prepare_cached("SELECT data = ?2 FROM branch_pages WHERE id = ?1")
                .map_err(backend_error)?
                .query_row(params![&id, &bytes], |r| r.get(0))
                .map_err(backend_error)?;
            if !same {
                return Err(corrupt());
            }
            io.reused += 1;
            io.reads += 1;
        } else {
            io.inserted += 1;
            io.bytes_inserted += bytes.len() as u64;
        }
        self.io.set(io);
        Ok(id)
    }

    fn read(&self, id: &str) -> Result<Page> {
        let bytes: Vec<u8> = self
            .db
            .prepare_cached("SELECT data FROM branch_pages WHERE id = ?1")
            .map_err(backend_error)?
            .query_row([id], |r| r.get(0))
            .map_err(backend_error)?;
        if digest(&bytes) != id {
            return Err(corrupt());
        }
        let mut io = self.io.get();
        io.reads += 1;
        self.io.set(io);
        serde_json::from_slice(&bytes).map_err(backend_error)
    }

    fn root(&self, id: &str) -> Result<Root> {
        match self.read(id)? {
            Page::Root(root) if root.level <= index::MAX_LEVEL => Ok(root),
            _ => Err(corrupt()),
        }
    }

    fn inode(&self, id: &str, number: u64) -> Result<Inode> {
        let Page::Inode(node) = self.read(id)? else {
            return Err(corrupt());
        };
        let stats = &node.record.stats;
        if stats.ino != number {
            return Err(corrupt());
        }
        // Even a lazy read must reject incompatible links instead of
        // silently treating a malformed file layout as a hole or short EOF.
        let valid = match &node.record.kind {
            InodeKind::File { .. } => {
                stats.is_file()
                    && node.names.is_none()
                    && node.contents.as_ref().is_none_or(|link| {
                        link.bytes
                            .as_ref()
                            .is_some_and(|range| !range.is_empty() && range.end <= stats.size)
                    })
            }
            InodeKind::Directory => {
                stats.is_directory()
                    && node
                        .contents
                        .as_ref()
                        .is_none_or(|link| link.bytes.is_none())
                    && node.names.is_some()
                        == node
                            .contents
                            .as_ref()
                            .is_some_and(|link| link.count > sequence::WIDTH as u64)
            }
            InodeKind::Symlink { .. } | InodeKind::Special => {
                node.contents.is_none() && node.names.is_none()
            }
        };
        if !valid {
            return Err(corrupt());
        }
        Ok(node)
    }

    fn materialize(&self, inode: Inode) -> Result<NodeMetadata> {
        let Inode {
            record, contents, ..
        } = inode;
        let data = match record.kind {
            InodeKind::File { chunker } => NodeData::File(FileLayout {
                chunker,
                extents: self.file_range(contents, 0..record.stats.size)?,
            }),
            InodeKind::Directory => NodeData::Directory {
                entries: self.entries(contents, 0..u64::MAX)?,
            },
            InodeKind::Symlink { target } if contents.is_none() => NodeData::Symlink { target },
            InodeKind::Special if contents.is_none() => NodeData::Special,
            _ => return Err(corrupt()),
        };
        let node = NodeMetadata {
            stats: record.stats,
            data,
        };
        validate_node_kind(&node)?;
        Ok(node)
    }
}

/// Create the immutable-page store. Revision references belong to the caller.
pub fn init(db: &Connection) -> Result<()> {
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS branch_pages (
            id TEXT PRIMARY KEY NOT NULL,
            data BLOB NOT NULL
        ) WITHOUT ROWID;",
    )
    .map_err(backend_error)
}

/// Persist a namespace. When supplied, `base` must pair the authoritative
/// previous page ID with the namespace read from that very revision. A clone
/// sharing the old NodeMap gives an incremental publication. Pass `None` for
/// imports, untrusted inputs or when no matching previous namespace is held.
pub fn store(
    db: &Connection,
    namespace: &Namespace,
    base: Option<(&str, &Namespace)>,
) -> Result<PageId> {
    store_measured(db, namespace, base).map(|(id, _)| id)
}

/// Same transaction and base contract as [`store`], including page counters.
pub fn store_measured(
    db: &Connection,
    namespace: &Namespace,
    base: Option<(&str, &Namespace)>,
) -> Result<(PageId, PageIo)> {
    let pages = Pages::new(db);
    let root = pages.update_index(namespace, base)?;
    let id = pages.put(Page::Root(root))?;
    Ok((id, pages.io.get()))
}

/// Materialize a snapshot for consumers requiring the legacy Namespace API.
/// Use [`stat`], [`directory`] and [`range`] for demand-driven reads.
pub fn load(db: &Connection, root: &str) -> Result<Namespace> {
    let pages = Pages::new(db);
    let Root {
        volume,
        level,
        index,
        files,
        blocks,
    } = pages.root(root)?;
    let mut nodes = NodeMap::new();
    pages.hydrate(&index, level, 0, &mut nodes)?;
    if nodes.len() as u64 != files
        || nodes
            .values()
            .map(|node| u128::from(node.stats.blocks))
            .sum::<u128>()
            != blocks
    {
        return Err(corrupt());
    }
    let namespace = with_nodes(volume, nodes);
    namespace.validate()?;
    Ok(namespace)
}

fn with_nodes(volume: VolumeRecord, nodes: NodeMap) -> Namespace {
    Namespace {
        format_version: volume.format_version,
        root: volume.root,
        next_inode: volume.next_inode,
        default_uid: volume.default_uid,
        default_gid: volume.default_gid,
        umask: volume.umask,
        default_chunker: volume.default_chunker,
        nodes,
    }
}

/// Materialize a neighboring revision by copying only changed inode paths.
/// The caller must pair the exact base ID and its unmodified snapshot, just
/// as for [`store`]. Identical subtrees retain their in-memory identity.
pub fn load_relative(
    db: &Connection,
    root: &str,
    base: &str,
    namespace: &Namespace,
) -> Result<Namespace> {
    Pages::new(db).relative(root, base, namespace)
}

/// Return precisely the inserted, changed or removed inode numbers in order.
/// Identical content-addressed subtrees are skipped without hydration.
pub fn changed_inodes(db: &Connection, before: &str, after: &str) -> Result<Vec<u64>> {
    Pages::new(db).changed(before, after)
}

pub(super) fn disjoint_file_edits(
    db: &Connection,
    base: &str,
    target: &str,
    source: &str,
) -> Result<bool> {
    Pages::new(db).disjoint_file_edits(base, target, source)
}

pub(super) fn plan_file_merge(
    db: &Connection,
    base: &str,
    target: &str,
    source: &str,
) -> Result<Option<FileMerge>> {
    Pages::new(db).plan_file_merge(base, target, source)
}

pub(super) fn apply_file_merge(
    db: &Connection,
    merge: FileMerge,
    floor: u64,
    ceiling: u64,
) -> Result<PageId> {
    Pages::new(db).apply_file_merge(merge, floor, ceiling)
}

/// Return the inode from which path traversal should begin.
pub fn root_inode(db: &Connection, root: &str) -> Result<u64> {
    Ok(Pages::new(db).root(root)?.volume.root)
}

/// Read an exact path's metadata and contents identity without fetching the
/// extent tree or following links. The identity describes the stored layout.
pub(crate) fn path_state(
    db: &Connection,
    root: &str,
    path: &str,
) -> Result<Option<(Stats, PageId)>> {
    let pages = Pages::new(db);
    let root = pages.root(root)?;
    let mut node = pages
        .walk(&root, root.volume.root, |_, _| {})?
        .ok_or_else(corrupt)?;
    for name in path.split('/').filter(|name| !name.is_empty()) {
        if !matches!(node.record.kind, InodeKind::Directory) {
            return Ok(None);
        }
        let next = pages.child_entry(&node, name)?;
        let Some(inode) = next else { return Ok(None) };
        node = pages.walk(&root, inode, |_, _| {})?.ok_or_else(corrupt)?;
    }
    let content_id = match &node.record.kind {
        InodeKind::Symlink { target } => digest(target.as_bytes()),
        _ => node.contents.map_or_else(String::new, |link| link.id),
    };
    Ok(Some((node.record.stats, content_id)))
}

/// Inode count and total allocated blocks, accounting for hard links once.
pub fn totals(db: &Connection, root: &str) -> Result<(u64, u64)> {
    let root = Pages::new(db).root(root)?;
    Ok((
        root.files,
        root.blocks
            .try_into()
            .map_err(|_| FsError::new(ErrorCode::Eoverflow))?,
    ))
}

/// Look up a single name without loading the directory's ordered listing.
pub fn child(db: &Connection, root: &str, parent: u64, name: &str) -> Result<Option<u64>> {
    let pages = Pages::new(db);
    let dir = pages.dir(root, parent)?;
    pages.child_entry(&dir, name)
}

impl Pages<'_> {
    fn child_entry(&self, dir: &Inode, name: &str) -> Result<Option<u64>> {
        if let Some(names) = &dir.names {
            return self.find_name(names.clone(), name);
        }
        // Small directories fit in a single leaf and need no secondary index.
        Ok(self
            .entries(dir.contents.clone(), 0..u64::MAX)?
            .into_iter()
            .find(|e| e.name == name)
            .map(|e| e.inode))
    }
}

/// Fetch one complete inode without materializing the other inodes.
pub fn lookup(db: &Connection, root: &str, inode: u64) -> Result<Option<NodeMetadata>> {
    let pages = Pages::new(db);
    pages
        .find(root, inode)?
        .map(|record| pages.materialize(record))
        .transpose()
}

/// Hydrate one regular file, including its extents. No directory pages,
/// sibling inodes or payload blocks are fetched. The result may be edited
/// and passed to [`replace_file`] against the same pinned root.
pub fn file(db: &Connection, root: &str, ino: u64) -> Result<(NodeMetadata, PageIo)> {
    let pages = Pages::new(db);
    let node = pages.materialize(regular(pages.find(root, ino)?)?)?;
    Ok((node, pages.io.get()))
}

/// Replace one regular file's contents in an immutable snapshot. Identity,
/// permissions, links, persisted chunker and other structural attributes must
/// remain unchanged. A no-op returns the existing root.
///
/// The caller must flush referenced payload blocks first, then publish this
/// result in the same transaction that checks the expected branch head.
/// This primitive changes no revision records or branch heads itself.
pub fn replace_file(
    db: &Connection,
    root: &str,
    ino: u64,
    node: &NodeMetadata,
) -> Result<(PageId, PageIo)> {
    let pages = Pages::new(db);
    let next = pages.replace_file(root, ino, node)?;
    Ok((next, pages.io.get()))
}

/// Fetch attributes without loading any directory or extent pages.
pub fn stat(db: &Connection, root: &str, inode: u64) -> Result<Option<Stats>> {
    Ok(Pages::new(db)
        .find(root, inode)?
        .map(|value| value.record.stats))
}

/// Read at most `limit` directory entries in their original insertion order.
pub fn directory(
    db: &Connection,
    root: &str,
    inode: u64,
    start: u64,
    limit: usize,
) -> Result<Vec<DirectoryEntry>> {
    let pages = Pages::new(db);
    let node = pages.dir(root, inode)?;
    pages.entries(node.contents, start..start.saturating_add(limit as u64))
}

/// Check a listing limit from the inode before materializing any entries.
pub fn directory_entries(
    db: &Connection,
    root: &str,
    inode: u64,
    limit: usize,
) -> Result<Vec<DirectoryEntry>> {
    let pages = Pages::new(db);
    let dir = pages.dir(root, inode)?;
    if dir
        .contents
        .as_ref()
        .is_some_and(|list| list.count > limit as u64)
    {
        return Err(FsError::new(ErrorCode::Eoverflow));
    }
    pages.entries(dir.contents, 0..u64::MAX)
}

/// Return the extents intersecting a byte interval, clipped to the interval.
/// File offsets are absolute. Gaps (including a fully sparse file) are holes.
pub fn range(
    db: &Connection,
    root: &str,
    inode: u64,
    offset: u64,
    length: u64,
) -> Result<Vec<BlockExtent>> {
    range_measured(db, root, inode, offset, length).map(|(extents, _)| extents)
}

/// Same as [`range`] with the number of metadata pages visited.
pub fn range_measured(
    db: &Connection,
    root: &str,
    inode: u64,
    offset: u64,
    length: u64,
) -> Result<(Vec<BlockExtent>, PageIo)> {
    let pages = Pages::new(db);
    let node = regular(pages.find(root, inode)?)?;
    let end = offset.saturating_add(length).min(node.record.stats.size);
    Ok((
        pages.file_range(node.contents, offset..end)?,
        pages.io.get(),
    ))
}

#[derive(Default)]
struct Live {
    pages: BTreeSet<PageId>,
    blocks: BTreeSet<BlockId>,
}

fn mark(db: &Connection, roots: &[PageId], collect_blocks: bool) -> Result<Live> {
    let pages = Pages::new(db);
    let mut live = Live::default();
    let mut stack = Vec::new();
    for id in roots {
        if live.pages.insert(id.clone()) {
            stack.push(pages.root(id)?.index);
        }
    }
    while let Some(id) = stack.pop() {
        if !live.pages.insert(id.clone()) {
            continue;
        }
        match pages.read(&id)? {
            Page::Root(_) => return Err(corrupt()),
            Page::Index(children) => stack.extend(children.into_values()),
            Page::Inode(node) => {
                stack.extend(node.contents.map(|link| link.id));
                stack.extend(node.names);
            }
            Page::Branch(children) => stack.extend(children.into_iter().map(|link| link.id)),
            Page::Extents(extents) if collect_blocks => {
                live.blocks
                    .extend(extents.into_iter().map(|extent| extent.block));
            }
            Page::Extents(_) | Page::Entries(_) | Page::Names(_) => {}
        }
    }
    Ok(live)
}

/// Collect payload IDs retained by heads, ancestors, snapshots and pins.
/// The caller supplies all retained roots, including any active read leases.
pub fn live_blocks(db: &Connection, roots: &[PageId]) -> Result<BTreeSet<BlockId>> {
    Ok(mark(db, roots, true)?.blocks)
}

/// Drop only unreachable metadata pages. Use a single write transaction to
/// enumerate retained roots, mark the whole shared DAG and perform the sweep.
/// A missing or corrupt live page aborts before any deletion.
pub fn sweep(db: &Connection, roots: &[PageId]) -> Result<usize> {
    collect(db, roots, false).map(|(removed, _)| removed)
}

/// Mark both metadata and payloads during one traversal of the retained DAG.
/// The caller must continue excluding new writers until payload GC finishes.
pub fn sweep_with_blocks(db: &Connection, roots: &[PageId]) -> Result<(usize, BTreeSet<BlockId>)> {
    collect(db, roots, true)
}

fn collect(
    db: &Connection,
    roots: &[PageId],
    collect_blocks: bool,
) -> Result<(usize, BTreeSet<BlockId>)> {
    if db.is_autocommit() {
        return Err(FsError::new(ErrorCode::Einval).with_message("page sweep needs a transaction"));
    }
    let live = mark(db, roots, collect_blocks)?;
    let mut query = db
        .prepare("SELECT id FROM branch_pages")
        .map_err(backend_error)?;
    let rows = query
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(backend_error)?;
    let mut dead = Vec::new();
    for row in rows {
        let id = row.map_err(backend_error)?;
        if !live.pages.contains(&id) {
            dead.push(id);
        }
    }
    let mut delete = db
        .prepare("DELETE FROM branch_pages WHERE id = ?1")
        .map_err(backend_error)?;
    let mut removed = 0;
    for id in dead {
        removed += delete.execute([id]).map_err(backend_error)?;
    }
    Ok((removed, live.blocks))
}
