//! Immutable, demand-paged access to a retained branch revision.
//!
//! Path lookup only needs inode headers and directory entries. File reads
//! fetch the intersecting extent pages and let the block provider batch I/O.
//! Every open handle owns a pin independent of the lifetime of its mount.

use std::sync::Arc;

use async_trait::async_trait;
use mount_rs_chunked::read_extents_into;
use mount_rs_core::drain_gate::DrainGate;
use mount_rs_core::driver::{
    DirectoryPage, FileHandle, FileReadSnapshot, FsDriver, GuardedDirectoryEntry, GuardedRead,
    GuardedReadResult, PathGuard, PathIdentity,
};
use mount_rs_core::path::normalize_path;
use mount_rs_core::storage::{BlockExtent, BlockStore, NodeData, NodeMetadata};
use mount_rs_core::turn_cell::TurnCell;
use mount_rs_core::turn_gate::TurnLock;
use mount_rs_core::types::{Capabilities, DirEntry, MkdirOptions, Stats, StatsFs};
use mount_rs_core::{ErrorCode, FsError, OpenFlags, Result};
use rusqlite::Connection;

use super::{Pin, Repository, Revision, pages};

/// A read-only view of one exact revision, unaffected by later head changes.
/// Clones and file handles share the retention pin. Closing the last handle
/// releases its pin even if the closed descriptor remains in a handle table.
#[derive(Clone)]
pub struct BranchView<B: BlockStore + Clone + 'static> {
    repo: Repository<B>,
    revision: Arc<Revision>,
    pin: Arc<Pin>,
}

impl<B: BlockStore + Clone + 'static> BranchView<B> {
    pub(crate) fn new(repo: Repository<B>, revision: Revision, pin: Arc<Pin>) -> Self {
        Self {
            repo,
            revision: Arc::new(revision),
            pin,
        }
    }

    pub fn revision(&self) -> &Revision {
        &self.revision
    }

    /// Resolve one bounded file interval from this pinned revision. Returned
    /// extents are clipped to the requested range and EOF. Holes have no
    /// extent. Keep the view alive until a trusted consumer finishes using
    /// the layout. The caller must authorize paths before delegating access
    /// to the bytes, including any targets reached through symlink parents.
    pub async fn file_read_extents(
        &self,
        path: &str,
        offset: u64,
        length: u64,
    ) -> Result<(u64, Vec<BlockExtent>)> {
        const MAX_LENGTH: u64 = 8 * 1024 * 1024;
        if !(1..=MAX_LENGTH).contains(&length) || offset.checked_add(length).is_none() {
            return Err(error(ErrorCode::Einval, "file read extents", path));
        }
        let path = normalize_path(path);
        self.query(move |reader| {
            let (stats, _) = reader.resolve(&path, false, "file read extents")?;
            if !stats.is_file() {
                let code = if stats.is_directory() {
                    ErrorCode::Eisdir
                } else {
                    ErrorCode::Einval
                };
                return Err(error(code, "file read extents", &path));
            }
            let count = length.min(stats.size.saturating_sub(offset));
            if count == 0 {
                return Ok((0, Vec::new()));
            }
            let extents = pages::range(reader.db, reader.root, stats.ino, offset, count)?;
            Ok((count, extents))
        })
        .await
    }

    /// Resolve a regular file and materialize its full layout for a trusted
    /// consumer such as an explicit prefetch operation. Keep a clone of this
    /// view alive while using its blocks. The returned metadata alone does
    /// not pin a revision. Ordinary reads only load the requested extent pages.
    pub async fn file_node(&self, path: &str) -> Result<Arc<NodeMetadata>> {
        self.editable_file(path)
            .await
            .map(|(node, _)| Arc::new(node))
    }

    pub(super) async fn editable_file(&self, path: &str) -> Result<(NodeMetadata, pages::PageIo)> {
        let path = normalize_path(path);
        self.query(move |reader| {
            let (stats, _) = reader.resolve(&path, true, "file node")?;
            if stats.is_directory() {
                return Err(error(ErrorCode::Eisdir, "file node", &path));
            }
            if !stats.is_file() {
                return Err(error(ErrorCode::Einval, "file node", &path));
            }
            pages::file(reader.db, reader.root, stats.ino)
        })
        .await
    }

    async fn query<T: Send + 'static>(
        &self,
        operation: impl FnOnce(Reader<'_>) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let revision = self.revision.clone();
        // The database worker can outlive a cancelled async caller.
        let pin = self.pin.clone();
        self.repo
            .db(move |db| {
                let _pin = pin;
                operation(Reader {
                    db,
                    root: &revision.root,
                })
            })
            .await
    }

    async fn attributes(&self, path: &str, follow: bool, syscall: &'static str) -> Result<Stats> {
        let path = normalize_path(path);
        self.query(move |reader| {
            reader
                .resolve(&path, follow, syscall)
                .map(|(stats, _)| stats)
        })
        .await
    }

    async fn read_at(
        &self,
        path: &str,
        stats: &Stats,
        start: u64,
        buffer: &mut [u8],
    ) -> Result<usize> {
        let count = buffer
            .len()
            .min(usize::try_from(stats.size.saturating_sub(start)).unwrap_or(usize::MAX));
        if count == 0 {
            return Ok(0);
        }
        let inode = stats.ino;
        let extents = self
            .query(move |reader| pages::range(reader.db, reader.root, inode, start, count as u64))
            .await?;
        read_extents_into(
            &self.repo.blocks,
            &extents,
            stats.size,
            start,
            &mut buffer[..count],
            path,
            "read",
        )
        .await?;
        Ok(count)
    }

    async fn list(
        &self,
        path: &str,
        max_entries: usize,
        page: Option<DirectoryPage<'_>>,
    ) -> Result<(Vec<DirEntry>, bool)> {
        let path = normalize_path(path);
        if max_entries == 0 {
            return Err(error(ErrorCode::Einval, "scandir", &path));
        }
        let filter = page.map(|p| {
            (
                p.after.map(str::to_owned),
                p.exclude_prefix.map(str::to_owned),
                p.limit,
            )
        });
        self.query(move |reader| {
            let (stats, _) = reader.resolve(&path, true, "scandir")?;
            // Check the full-directory limit before selecting names. Only
            // selected names require fetching their children's inode pages.
            let all = pages::directory_entries(reader.db, reader.root, stats.ino, max_entries)
                .map_err(|err| err.with_syscall("scandir").with_path(&path))?;
            let (selected, more) = if let Some((after, exclude, limit)) = filter {
                DirectoryPage {
                    after: after.as_deref(),
                    exclude_prefix: exclude.as_deref(),
                    limit,
                }
                .select(all, |entry| &entry.name)
            } else {
                (all, false)
            };
            let entries = selected
                .into_iter()
                .map(|entry| {
                    Ok(DirEntry {
                        name: entry.name,
                        parent_path: path.clone(),
                        file_type: reader.stats(entry.inode)?.file_type(),
                    })
                })
                .collect::<Result<_>>()?;
            Ok((entries, more))
        })
        .await
    }

    fn handle(&self, path: String, stats: Stats) -> Arc<ViewHandle<B>> {
        Arc::new(ViewHandle {
            in_flight: DrainGate::new(),
            view: TurnCell::new(Some(Arc::new(self.clone()))),
            cursor: TurnLock::new(0),
            stats,
            path,
        })
    }
}

fn error(code: ErrorCode, syscall: &str, path: &str) -> FsError {
    FsError::new(code).with_syscall(syscall).with_path(path)
}

fn readonly(syscall: &str, path: &str) -> FsError {
    error(ErrorCode::Erofs, syscall, path)
}

struct Reader<'db> {
    db: &'db Connection,
    root: &'db str,
}

impl Reader<'_> {
    fn stats(&self, inode: u64) -> Result<Stats> {
        pages::stat(self.db, self.root, inode)?.ok_or_else(|| FsError::new(ErrorCode::Estale))
    }

    fn symlink(&self, stats: &Stats, path: &str) -> Result<String> {
        if !stats.is_symbolic_link() {
            return Err(error(ErrorCode::Einval, "readlink", path));
        }
        match pages::lookup(self.db, self.root, stats.ino)?.map(|node| node.data) {
            Some(NodeData::Symlink { target }) => Ok(target),
            _ => Err(error(ErrorCode::Eio, "readlink", path)),
        }
    }

    /// Return the actual parent inode alongside final attributes. In a
    /// guarded lookup of "..", a symlink in the parent path can make the
    /// lexical parent different from the resolved one.
    fn resolve(&self, path: &str, follow: bool, syscall: &str) -> Result<(Stats, u64)> {
        let root = pages::root_inode(self.db, self.root)?;
        let mut current = path.to_owned();
        'restart: for _ in 0..=40 {
            let mut parent = root;
            let mut stats = self.stats(root)?;
            let mut segments = current.split('/').filter(|s| !s.is_empty()).peekable();
            let mut prefix = String::new();
            while let Some(name) = segments.next() {
                if !stats.is_directory() {
                    return Err(error(ErrorCode::Enotdir, syscall, path));
                }
                parent = stats.ino;
                let inode = pages::child(self.db, self.root, parent, name)?
                    .ok_or_else(|| error(ErrorCode::Enoent, syscall, path))?;
                stats = self.stats(inode)?;
                if stats.is_symbolic_link() && (follow || segments.peek().is_some()) {
                    let target = self.symlink(&stats, path)?;
                    if target.is_empty() {
                        return Err(error(ErrorCode::Enoent, syscall, path));
                    }
                    if target.starts_with('/') {
                        prefix.clear();
                    } else {
                        prefix.push('/');
                    }
                    prefix.push_str(&target);
                    for rest in segments {
                        prefix.push('/');
                        prefix.push_str(rest);
                    }
                    current = normalize_path(&prefix);
                    continue 'restart;
                }
                prefix.push('/');
                prefix.push_str(name);
            }
            return Ok((stats, parent));
        }
        Err(error(ErrorCode::Eloop, syscall, path))
    }

    fn checked(&self, guard: &PathGuard, syscall: &str) -> Result<(Stats, u64)> {
        let path = normalize_path(&guard.path);
        let (stats, parent) = self.resolve(&path, false, syscall).map_err(|err| {
            if matches!(
                err.code,
                ErrorCode::Enoent | ErrorCode::Enotdir | ErrorCode::Eloop
            ) {
                error(ErrorCode::Estale, syscall, &path)
            } else {
                err
            }
        })?;
        if PathIdentity::from_stats(&stats) != Some(guard.identity) {
            return Err(error(ErrorCode::Estale, syscall, &path));
        }
        Ok((stats, parent))
    }

    fn guarded(&self, request: GuardedRead) -> Result<GuardedReadResult> {
        match request {
            GuardedRead::Stat { target } => {
                let (stats, _) = self.checked(&target, "guarded stat")?;
                Ok(GuardedReadResult::Stat(stats))
            }
            GuardedRead::Lookup { parent, name } => {
                let (stats, above) = self.checked(&parent, "guarded lookup")?;
                if !stats.is_directory() {
                    return Err(error(ErrorCode::Enotdir, "guarded lookup", &parent.path));
                }
                let child = match name.as_str() {
                    "." => stats.clone(),
                    ".." => self.stats(above)?,
                    "" => return Err(error(ErrorCode::Einval, "guarded lookup", &name)),
                    _ if name.contains(['/', '\0']) => {
                        return Err(error(ErrorCode::Einval, "guarded lookup", &name));
                    }
                    _ => {
                        let inode = pages::child(self.db, self.root, stats.ino, &name)?
                            .ok_or_else(|| error(ErrorCode::Enoent, "guarded lookup", &name))?;
                        self.stats(inode)?
                    }
                };
                Ok(GuardedReadResult::Lookup {
                    parent: stats,
                    child,
                })
            }
            GuardedRead::Readdir {
                directory,
                max_entries,
            } => {
                let (stats, _) = self.checked(&directory, "guarded readdir")?;
                let entries = pages::directory_entries(self.db, self.root, stats.ino, max_entries)?
                    .into_iter()
                    .map(|entry| {
                        Ok(GuardedDirectoryEntry {
                            name: entry.name,
                            stats: self.stats(entry.inode)?,
                        })
                    })
                    .collect::<Result<_>>()?;
                Ok(GuardedReadResult::Directory { stats, entries })
            }
            GuardedRead::Readlink { target } => {
                let (stats, _) = self.checked(&target, "guarded readlink")?;
                let target = self.symlink(&stats, &target.path)?;
                Ok(GuardedReadResult::Readlink { stats, target })
            }
        }
    }
}

#[async_trait]
impl<B: BlockStore + Clone + 'static> FsDriver for BranchView<B> {
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            handles: true,
            hardlinks: true,
            symlinks: true,
            permissions: true,
            times: true,
            statfs: true,
            read_only: true,
            case_sensitive: true,
            ..Capabilities::default()
        }
    }

    fn supports_detached_handle_attributes(&self) -> bool {
        true
    }
    fn stable_inode_ids(&self) -> bool {
        true
    }
    fn supports_guarded_reads(&self) -> bool {
        true
    }

    async fn guarded_read(&self, request: GuardedRead) -> Result<GuardedReadResult> {
        self.query(move |reader| reader.guarded(request)).await
    }

    async fn stat(&self, path: &str) -> Result<Stats> {
        self.attributes(path, true, "stat").await
    }

    async fn lstat(&self, path: &str) -> Result<Stats> {
        self.attributes(path, false, "lstat").await
    }

    async fn statfs(&self, path: &str) -> Result<StatsFs> {
        let path = normalize_path(path);
        self.query(move |reader| {
            reader.resolve(&path, true, "statfs")?;
            let (files, blocks) = pages::totals(reader.db, reader.root)?;
            Ok(StatsFs {
                filesystem_type: 0x0102_1994,
                // The persisted aggregate uses POSIX stat.blocks units.
                block_size: 512,
                blocks,
                blocks_free: 0,
                blocks_available: 0,
                files,
                files_free: 0,
            })
        })
        .await
    }

    async fn readdir(&self, path: &str) -> Result<Vec<DirEntry>> {
        self.readdir_bounded(path, usize::MAX).await
    }

    async fn readdir_bounded(&self, path: &str, max_entries: usize) -> Result<Vec<DirEntry>> {
        self.list(path, max_entries, None)
            .await
            .map(|(entries, _)| entries)
    }

    async fn readdir_page_bounded(
        &self,
        path: &str,
        max_entries: usize,
        page: DirectoryPage<'_>,
    ) -> Result<(Vec<DirEntry>, bool)> {
        self.list(path, max_entries, Some(page)).await
    }

    async fn open(&self, path: &str, flags: &str, mode: u32) -> Result<Arc<dyn FileHandle>> {
        self.open_flags(path, OpenFlags::parse(flags, path)?, mode)
            .await
    }

    async fn open_flags(
        &self,
        path: &str,
        flags: OpenFlags,
        _mode: u32,
    ) -> Result<Arc<dyn FileHandle>> {
        let path = normalize_path(path);
        if flags != OpenFlags::READ_ONLY {
            return Err(readonly("open", &path));
        }
        let stats = self.attributes(&path, true, "open").await?;
        if stats.is_directory() {
            return Err(error(ErrorCode::Eisdir, "open", &path));
        }
        if !stats.is_file() {
            return Err(error(ErrorCode::Enxio, "open", &path));
        }
        Ok(self.handle(path, stats))
    }

    async fn open_lookup_read(
        &self,
        path: &str,
        expected: PathIdentity,
    ) -> Result<Option<Arc<dyn FileHandle>>> {
        let stats = self.lstat(path).await?;
        Ok(
            (stats.is_file() && PathIdentity::from_stats(&stats) == Some(expected))
                .then(|| self.handle(normalize_path(path), stats) as Arc<dyn FileHandle>),
        )
    }

    async fn read_file_snapshot(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> Result<Option<FileReadSnapshot>> {
        let stats = self.stat(path).await?;
        if !stats.is_file() || stats.size > max_bytes as u64 {
            return Ok(None);
        }
        let size = stats.size as usize;
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(size)
            .map_err(|_| error(ErrorCode::Enomem, "read", path))?;
        bytes.resize(size, 0);
        self.read_at(path, &stats, 0, &mut bytes).await?;
        Ok(Some(FileReadSnapshot {
            stats,
            bytes,
            content_tag: None,
        }))
    }

    async fn readlink(&self, path: &str) -> Result<String> {
        let path = normalize_path(path);
        self.query(move |reader| {
            let (stats, _) = reader.resolve(&path, false, "readlink")?;
            reader.symlink(&stats, &path)
        })
        .await
    }

    async fn mkdir(&self, path: &str, _options: MkdirOptions) -> Result<Option<String>> {
        Err(readonly("mkdir", path))
    }
    async fn rmdir(&self, path: &str) -> Result<()> {
        Err(readonly("rmdir", path))
    }
    async fn unlink(&self, path: &str) -> Result<()> {
        Err(readonly("unlink", path))
    }
    async fn rename(&self, old: &str, new: &str) -> Result<()> {
        Err(readonly("rename", old).with_dest(new))
    }
    async fn link(&self, old: &str, new: &str) -> Result<()> {
        Err(readonly("link", old).with_dest(new))
    }
    async fn symlink(&self, target: &str, path: &str) -> Result<()> {
        Err(readonly("symlink", target).with_dest(path))
    }
    async fn chmod(&self, path: &str, _mode: u32) -> Result<()> {
        Err(readonly("chmod", path))
    }
    async fn chown(&self, path: &str, _uid: u32, _gid: u32) -> Result<()> {
        Err(readonly("chown", path))
    }
    async fn lchown(&self, path: &str, _uid: u32, _gid: u32) -> Result<()> {
        Err(readonly("lchown", path))
    }
    async fn truncate(&self, path: &str, _length: u64) -> Result<()> {
        Err(readonly("truncate", path))
    }
    fn has_utimens(&self) -> bool {
        true
    }
    async fn utimens(
        &self,
        path: &str,
        _atime_ns: i128,
        _mtime_ns: i128,
        _follow_symlinks: bool,
    ) -> Result<()> {
        Err(readonly("utimens", path))
    }
    async fn utimes(&self, path: &str, _atime_ms: i64, _mtime_ms: i64) -> Result<()> {
        Err(readonly("utimes", path))
    }
    async fn lutimes(&self, path: &str, _atime_ms: i64, _mtime_ms: i64) -> Result<()> {
        Err(readonly("lutimes", path))
    }
    async fn mknod(&self, path: &str, _mode: u32, _dev: u64) -> Result<()> {
        Err(readonly("mknod", path))
    }
}

struct ViewHandle<B: BlockStore + Clone + 'static> {
    // A queued close waits for outstanding reads, preventing reclamation
    // halfway through a payload fetch. Positional reads can overlap.
    in_flight: DrainGate,
    view: TurnCell<Option<Arc<BranchView<B>>>>,
    cursor: TurnLock<u64>,
    stats: Stats,
    path: String,
}

#[async_trait]
impl<B: BlockStore + Clone + 'static> FileHandle for ViewHandle<B> {
    async fn read(&self, buffer: &mut [u8], position: Option<u64>) -> Result<usize> {
        let _read = self.in_flight.read().await;
        let view = self
            .view
            .lock_recovered()
            .clone()
            .ok_or_else(|| error(ErrorCode::Ebadf, "read", &self.path))?;
        if let Some(start) = position {
            return view.read_at(&self.path, &self.stats, start, buffer).await;
        }
        let mut cursor = self.cursor.lock().await;
        let count = view
            .read_at(&self.path, &self.stats, *cursor, buffer)
            .await?;
        *cursor += count as u64; // read_at clips to the immutable EOF.
        Ok(count)
    }

    async fn write(&self, _buffer: &[u8], _position: Option<u64>) -> Result<usize> {
        Err(readonly("write", &self.path))
    }

    async fn stat(&self) -> Result<Stats> {
        let _read = self.in_flight.read().await;
        if self.view.lock_recovered().is_none() {
            return Err(error(ErrorCode::Ebadf, "fstat", &self.path));
        }
        Ok(self.stats.clone())
    }

    async fn pin_read_version(&self) -> Result<Option<Stats>> {
        self.stat().await.map(Some)
    }
    async fn truncate(&self, _length: u64) -> Result<()> {
        Err(readonly("ftruncate", &self.path))
    }

    async fn close(&self) -> Result<()> {
        let _close = self.in_flight.write().await;
        // Dropping the final pin can touch the catalog, outside the short cell.
        let old = self.view.lock_recovered().take();
        drop(old);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mount_rs_chunked::ChunkedOptions;
    use mount_rs_packed_blocks::{PackOptions, PackedBlockStore};
    use object_store::memory::InMemory;

    fn backing() -> PackedBlockStore {
        PackedBlockStore::new(
            Arc::new(InMemory::new()),
            "views",
            true,
            PackOptions::default(),
        )
        .unwrap()
    }

    fn options(owner: &str) -> ChunkedOptions {
        ChunkedOptions::fixed(owner, 4).unwrap()
    }

    #[tokio::test]
    async fn close_drains_admitted_reads_and_cancelled_close_reopens_admission() {
        use std::task::{Context, Waker};
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let repo = Repository::init_with(dir.path().join("repo"), backing(), options("init"))
            .await
            .unwrap();
        let writer = repo.checkout("main", options("writer")).await.unwrap();
        writer.write_file("/data", b"abcdef").await.unwrap();
        writer.shutdown().await.unwrap();
        let view = repo.view("main").await.unwrap();
        let retained = Arc::downgrade(&view.pin);
        let handle = view.handle("/data".into(), view.stat("/data").await.unwrap());
        drop(view);

        // Park a cursor read after admission. A positional read must still
        // complete, even when the cursor cannot advance.
        let cursor = handle.cursor.lock().await;
        let mut prefix = [0; 2];
        let mut pending = handle.read(&mut prefix, None);
        let poll = || Context::from_waker(Waker::noop());
        assert!(pending.as_mut().poll(&mut poll()).is_pending());
        let mut tail = [0; 2];
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(10), handle.read(&mut tail, Some(4)))
                .await
                .unwrap()
                .unwrap(),
            2
        );
        assert_eq!(&tail, b"ef");

        // A queued close stops new reads. Cancelling it releases waiters
        // without dropping the revision or completing the pending read.
        let mut closing = handle.close();
        assert!(closing.as_mut().poll(&mut poll()).is_pending());
        let mut stat = handle.stat();
        assert!(stat.as_mut().poll(&mut poll()).is_pending());
        drop(closing);
        assert_eq!(stat.await.unwrap().size, 6);
        let mut closing = handle.close();
        assert!(closing.as_mut().poll(&mut poll()).is_pending());
        assert!(retained.upgrade().is_some());
        drop(cursor);
        let (read, close) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(pending, closing)
        })
        .await
        .unwrap();
        assert_eq!(read.unwrap(), 2);
        assert_eq!(&prefix, b"ab");
        close.unwrap();
        assert!(retained.upgrade().is_none());
        assert_eq!(handle.stat().await.unwrap_err().code, ErrorCode::Ebadf);
    }

    #[tokio::test]
    async fn detached_handle_retains_revision_and_reads_unaligned_sparse_ranges() {
        let dir = tempfile::tempdir().unwrap();
        let repo = Repository::init_with(dir.path().join("repo"), backing(), options("init"))
            .await
            .unwrap();
        let fs = repo.checkout("main", options("writer")).await.unwrap();
        let out = fs.open("/data", "w", 0o644).await.unwrap();
        out.write(b"abcdefgh", Some(0)).await.unwrap();
        out.write(b"xyz", Some(16)).await.unwrap();
        out.close().await.unwrap();
        fs.shutdown().await.unwrap();

        let view = repo.view("main").await.unwrap();
        let retained = Arc::downgrade(&view.pin);
        assert_eq!(view.revision().id, repo.head("main").await.unwrap().id);
        let handle = view.open("/data", "r", 0).await.unwrap();
        assert_eq!(handle.pin_read_version().await.unwrap().unwrap().size, 19);
        assert!(
            view.read_file_snapshot("/data", 18)
                .await
                .unwrap()
                .is_none()
        );
        let snapshot = view.read_file_snapshot("/data", 19).await.unwrap().unwrap();
        assert_eq!(&snapshot.bytes, b"abcdefgh\0\0\0\0\0\0\0\0xyz");
        drop(view);
        assert!(retained.upgrade().is_some());

        let writer = repo.checkout("main", options("new-writer")).await.unwrap();
        writer.write_file("/data", b"replacement").await.unwrap();
        writer.shutdown().await.unwrap();

        let mut buffer = [0xff; 16];
        assert_eq!(handle.read(&mut buffer[..2], None).await.unwrap(), 2);
        assert_eq!(&buffer[..2], b"ab");
        assert_eq!(handle.read(&mut buffer, Some(5)).await.unwrap(), 14);
        assert_eq!(&buffer, b"fgh\0\0\0\0\0\0\0\0xyz\xff\xff");
        assert_eq!(handle.read(&mut buffer[..4], None).await.unwrap(), 4);
        assert_eq!(&buffer[..4], b"cdef");
        assert_eq!(handle.read(&mut buffer, Some(u64::MAX)).await.unwrap(), 0);
        assert_eq!(
            handle.write(b"no", None).await.unwrap_err().code,
            ErrorCode::Erofs
        );
        handle.close().await.unwrap();
        handle.close().await.unwrap();
        assert!(retained.upgrade().is_none());
        assert_eq!(handle.stat().await.unwrap_err().code, ErrorCode::Ebadf);
        assert_eq!(
            handle.read(&mut buffer, None).await.unwrap_err().code,
            ErrorCode::Ebadf
        );
        let current = repo.view("main").await.unwrap();
        assert_eq!(current.read_file("/data").await.unwrap(), b"replacement");
    }

    #[tokio::test]
    async fn paged_paths_support_guards_bounded_directories_and_read_only_links() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("repo");
        let blocks = backing();
        let repo = Repository::init_with(&path, blocks.clone(), options("init"))
            .await
            .unwrap();
        let fs = repo.checkout("main", options("writer")).await.unwrap();
        fs.mkdir("/d", MkdirOptions::default()).await.unwrap();
        fs.mkdir("/d/sub", MkdirOptions::default()).await.unwrap();
        fs.write_file("/d/file", b"value").await.unwrap();
        fs.link("/d/file", "/d/other").await.unwrap();
        fs.symlink("../file", "/d/sub/relative").await.unwrap();
        fs.symlink("/d", "/alias").await.unwrap();
        fs.symlink("/loop", "/loop").await.unwrap();
        fs.shutdown().await.unwrap();
        repo.snapshot("main", "baseline").await.unwrap();
        drop(fs);
        drop(repo);

        let repo = Repository::open_with(path, blocks).await.unwrap();
        let view = repo.view("baseline").await.unwrap();
        assert!(view.capabilities().read_only);
        assert!(view.lstat("/alias").await.unwrap().is_symbolic_link());
        assert!(view.stat("/alias").await.unwrap().is_directory());
        assert_eq!(
            view.readlink("/alias/sub/relative").await.unwrap(),
            "../file"
        );
        assert_eq!(
            view.read_file("/alias/sub/relative").await.unwrap(),
            b"value"
        );
        assert_eq!(view.stat("/loop").await.unwrap_err().code, ErrorCode::Eloop);
        assert_eq!(
            view.lstat("/d/file/nonexistent").await.unwrap_err().code,
            ErrorCode::Enotdir
        );
        assert_eq!(
            view.readlink("/d/file").await.unwrap_err().code,
            ErrorCode::Einval
        );
        assert_eq!(
            view.stat("/d/file").await.unwrap().ino,
            view.stat("/d/other").await.unwrap().ino
        );
        assert_eq!(view.statfs("/").await.unwrap().files, 7);
        assert_eq!(
            view.readdir_bounded("/d", 0).await.unwrap_err().code,
            ErrorCode::Einval
        );
        assert_eq!(
            view.readdir_bounded("/alias", 2).await.unwrap_err().code,
            ErrorCode::Eoverflow
        );
        let entries = view.readdir_bounded("/alias", 3).await.unwrap();
        assert_eq!(entries.len(), 3);
        assert!(entries.iter().all(|entry| entry.parent_path == "/alias"));

        let page = DirectoryPage {
            after: Some("file"),
            exclude_prefix: None,
            limit: 1,
        };
        let (entries, more) = view.readdir_page_bounded("/alias", 3, page).await.unwrap();
        assert!(more);
        assert_eq!(entries[0].name, "other");
        assert_eq!(
            view.readdir_page_bounded("/alias", 2, page)
                .await
                .unwrap_err()
                .code,
            ErrorCode::Eoverflow
        );

        let subdir = view.stat("/alias/sub").await.unwrap();
        let mut guard = PathGuard {
            path: "/alias/sub".to_owned(),
            identity: PathIdentity::from_stats(&subdir).unwrap(),
        };
        let lookup = view
            .guarded_read(GuardedRead::Lookup {
                parent: guard.clone(),
                name: "..".to_owned(),
            })
            .await
            .unwrap();
        let GuardedReadResult::Lookup { parent, child } = lookup else {
            panic!("expected lookup")
        };
        assert_eq!(parent, subdir);
        assert_eq!(child, view.stat("/d").await.unwrap());
        guard.identity.ino = 0;
        assert_eq!(
            view.guarded_read(GuardedRead::Stat { target: guard })
                .await
                .unwrap_err()
                .code,
            ErrorCode::Estale
        );
        assert!(
            matches!(view.open("/d/file", "r+", 0).await, Err(err) if err.code == ErrorCode::Erofs)
        );
        assert_eq!(
            view.unlink("/d/file").await.unwrap_err().code,
            ErrorCode::Erofs
        );
        assert_eq!(
            view.rename("/d", "/e").await.unwrap_err().code,
            ErrorCode::Erofs
        );
    }
}
