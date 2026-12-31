//! Driver-backed requests for modern FUSE (7.9+). Negotiation and mount
//! lifecycle are separate and remain under implementation.
#[cfg(target_os = "linux")]
use crate::constants::FUSE_READ;
use crate::{
    Request,
    constants::{
        FOPEN_DIRECT_IO, FOPEN_KEEP_CACHE, FOPEN_NOFLUSH, FUSE_BATCH_FORGET, FUSE_BMAP,
        FUSE_COPY_FILE_RANGE, FUSE_FALLOCATE, FUSE_FORGET, FUSE_GETLK, FUSE_GETXATTR,
        FUSE_INTERRUPT, FUSE_IOCTL, FUSE_KERNEL_MINOR_VERSION, FUSE_LISTXATTR, FUSE_LK_FLOCK,
        FUSE_LSEEK, FUSE_NOTIFY_REPLY, FUSE_POLL, FUSE_READLINK, FUSE_REMOVEXATTR, FUSE_RENAME2,
        FUSE_SETLK, FUSE_SETLKW, FUSE_SETXATTR, FUSE_SETXATTR_EXT, FUSE_STATFS, FUSE_SYNCFS,
    },
    error_reply,
    inodes::InodeTable,
    open_flags,
    protocol::{
        FuseFileLock, FuseKstatfs, FuseLkIn, FuseLkOut, FuseReadlinkOut, FuseReplyBody,
        FuseRequestBody, ProtocolContext, decode_request_body,
    },
};
#[cfg(target_os = "linux")]
use mount_rs_core::driver::{CreateEntryRequest, CreatedEntries};
use mount_rs_core::{
    ErrorCode, FileHandle, FsDriver, FsError, GuardedRead, GuardedReadResult, MkdirOptions,
    OpenFlags, PathGuard, PathIdentity, Result, Stats,
};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
    time::{Duration, Instant},
};

struct DirectoryEntry {
    name: String,
    kind: u32,
    stats: Option<Stats>,
}

type DirectorySnapshot = Option<Vec<DirectoryEntry>>;
const WORKSPACE_CACHE_ENTRIES: usize = 32_768;
const WORKSPACE_DIRECTORY_LIMIT: usize = 256;
const WORKSPACE_NAMES_LIMIT: usize = 512;
// Avoid filling the attribute cache for a large directory when the caller
// may only consume its first page.
const WORKSPACE_EAGER_LISTING_LIMIT: usize = 128;
const WORKSPACE_CACHE_TTL: Duration = Duration::from_secs(10);

#[derive(Default)]
struct WorkspaceMetadata {
    attrs: BTreeMap<String, (Stats, Instant)>,
    directories: BTreeMap<String, (HashSet<String>, Instant)>,
}

impl WorkspaceMetadata {
    fn get(&self, path: &str) -> Option<(Stats, Duration)> {
        let (stats, expires) = self.attrs.get(path)?;
        let ttl = expires.checked_duration_since(Instant::now())?;
        Some((stats.clone(), ttl))
    }

    fn insert(&mut self, path: &str, stats: &Stats) {
        // A linked inode can also change through names the session has never
        // seen. LINK invalidates the old entry before creating the alias.
        if path.len() > 4096 || (!stats.is_directory() && stats.nlink != 1) {
            self.attrs.remove(path);
            return;
        }
        if self.attrs.len() >= WORKSPACE_CACHE_ENTRIES && !self.attrs.contains_key(path) {
            self.attrs
                .retain(|_, (_, expires)| *expires > Instant::now());
            if self.attrs.len() >= WORKSPACE_CACHE_ENTRIES {
                self.attrs.clear();
            }
        }
        self.attrs.insert(
            path.to_owned(),
            (stats.clone(), Instant::now() + WORKSPACE_CACHE_TTL),
        );
    }

    fn remember_directory<'a>(&mut self, path: &str, names: impl Iterator<Item = &'a str>) {
        if path.len() > 4096 {
            return;
        }
        let mut complete = HashSet::new();
        for (index, name) in names.enumerate() {
            if index == WORKSPACE_NAMES_LIMIT {
                self.directories.remove(path);
                return;
            }
            complete.insert(name.to_owned());
        }
        let now = Instant::now();
        if self.directories.len() >= WORKSPACE_DIRECTORY_LIMIT {
            self.directories.retain(|_, (_, expires)| *expires > now);
            if self.directories.len() >= WORKSPACE_DIRECTORY_LIMIT {
                self.directories.clear();
            }
        }
        self.directories
            .insert(path.to_owned(), (complete, now + WORKSPACE_CACHE_TTL));
    }

    fn remember_listing(&mut self, directory: &str, entries: &[DirectoryEntry]) {
        let children = entries.iter().skip(2);
        self.remember_directory(directory, children.clone().map(|entry| entry.name.as_str()));
        if children.len() <= WORKSPACE_EAGER_LISTING_LIMIT {
            let prefix = directory.trim_end_matches('/');
            for entry in children {
                if let Some(stats) = &entry.stats {
                    self.insert(&format!("{prefix}/{}", entry.name), stats);
                }
            }
        }
    }

    fn knows_missing(&self, path: &str) -> bool {
        let Some((parent, name)) = split_workspace_name(path) else {
            return false;
        };
        self.directories
            .get(parent)
            .is_some_and(|(names, expires)| *expires > Instant::now() && !names.contains(name))
    }

    fn invalidate_name(&mut self, path: &str, tree: bool) {
        self.attrs.remove(path);
        self.directories.remove(path);
        if let Some((parent, name)) = split_workspace_name(path) {
            self.attrs.remove(parent);
            // Record a possible addition before issuing the RPC. Even if the
            // server applied it and the reply was lost, absence is never
            // inferred for that name. Removals can leave false positives.
            if let Some((names, _)) = self.directories.get_mut(parent)
                && names.insert(name.to_owned())
                && names.len() > WORKSPACE_NAMES_LIMIT
            {
                self.directories.remove(parent);
            }
        }
        if tree {
            invalidate_workspace_tree(&mut self.attrs, path);
            invalidate_workspace_tree(&mut self.directories, path);
        }
    }
}

fn split_workspace_name(path: &str) -> Option<(&str, &str)> {
    let (parent, name) = path.rsplit_once('/')?;
    Some((if parent.is_empty() { "/" } else { parent }, name))
}

fn invalidate_workspace_tree<T>(entries: &mut BTreeMap<String, T>, path: &str) {
    let prefix = format!("{path}/");
    while let Some((child, _)) = entries.range(prefix.clone()..).next() {
        if !child.starts_with(&prefix) {
            break;
        }
        let child = child.clone();
        entries.remove(&child);
    }
}
const FUSE_IOCTL_IN_SIZE: usize = 32;
// Keep path-component validation aligned with the `namelen` in STATFS.
const NAME_MAX: usize = 255;
const F_RDLCK: u32 = 0;
const F_WRLCK: u32 = 1;
const F_UNLCK: u32 = 2;
// The driver contract currently supports plain rename only.  Match the
// pinned mountx session: unsupported RENAME2 flag bits get ENOSYS so the
// kernel can fall back to a plain rename where appropriate.
const RENAME2_UNSUPPORTED_FLAGS: u32 = 0b111;

/// The serial dispatcher no longer borrows the request when it returns.
/// Keep the header on the stack until the frame can reuse that storage.
pub(crate) struct SessionReply {
    header: [u8; crate::OUT_HEADER_SIZE],
    body: Vec<u8>,
}

impl SessionReply {
    fn success(unique: u64, body: Vec<u8>) -> std::result::Result<Self, crate::ProtocolError> {
        let len = body
            .len()
            .checked_add(crate::OUT_HEADER_SIZE)
            .and_then(|n| u32::try_from(n).ok())
            .ok_or_else(|| crate::ProtocolError::new("reply length exceeds u32"))?;
        let header = crate::protocol::encode_out_header(crate::protocol::FuseOutHeader {
            len,
            error: 0,
            unique,
        });
        Ok(Self { header, body })
    }

    fn error(unique: u64, code: ErrorCode) -> Self {
        Self {
            header: error_reply(unique, code),
            body: Vec::new(),
        }
    }

    /// Leave the receive buffer at its full size, including the sentinel.
    /// A reply larger than the buffer still goes out as one whole message.
    pub(crate) fn encode(self, buffer: &mut [u8]) -> std::borrow::Cow<'_, [u8]> {
        use std::borrow::Cow;
        let len = self.header.len() + self.body.len();
        if let Some(frame) = buffer.get_mut(..len) {
            let (header, body) = frame.split_at_mut(self.header.len());
            header.copy_from_slice(&self.header);
            body.copy_from_slice(&self.body);
            Cow::Borrowed(frame)
        } else {
            let mut frame = Vec::with_capacity(len);
            frame.extend(self.header);
            frame.extend(self.body);
            Cow::Owned(frame)
        }
    }
}

/// A validated read that can run without holding the mutable session state.
/// Stateful requests continue through [`FuseSession::handle`] in order.
#[cfg(target_os = "linux")]
pub(crate) struct PreparedRead {
    unique: u64,
    handle: Arc<dyn FileHandle>,
    offset: u64,
    size: usize,
}

#[cfg(target_os = "linux")]
impl PreparedRead {
    pub(crate) const fn unique(&self) -> u64 {
        self.unique
    }

    pub(crate) async fn reply(self) -> Vec<u8> {
        let Ok(mut buffer) = crate::protocol::alloc_reply(self.size) else {
            return error_reply(self.unique, ErrorCode::Einval).to_vec();
        };
        match self.handle.read(buffer.body_mut(), Some(self.offset)).await {
            Ok(count) => buffer
                .into_reply(self.unique, Some(count))
                .unwrap_or_else(|_| error_reply(self.unique, ErrorCode::Eio).to_vec()),
            Err(error) => error_reply(self.unique, error.code).to_vec(),
        }
    }
}

/// Both dispatch paths validate the size field before borrowing the payload.
async fn write_body(
    handle: &dyn FileHandle,
    data: &[u8],
    offset: u64,
    cache_stat: bool,
) -> Result<([u8; 8], Option<Stats>)> {
    let (count, stat) = if cache_stat {
        handle.write_with_stat(data, offset).await?
    } else {
        (handle.write(data, Some(offset)).await?, None)
    };
    if count > data.len() {
        return Err(FsError::new(ErrorCode::Eio));
    }
    let mut body = [0; 8];
    body[..4].copy_from_slice(&(count as u32).to_le_bytes());
    Ok((body, stat))
}

/// Only the native pump runs independent writes concurrently. It holds
/// the session stable until every write in the group has finished.
#[cfg(target_os = "linux")]
pub(crate) struct PreparedWrite {
    pub(crate) identity: (u64, u64),
    pub(crate) node: u64,
    cache_stat: bool,
    unique: u64,
    handle: Arc<dyn FileHandle>,
    offset: u64,
}

#[cfg(target_os = "linux")]
impl PreparedWrite {
    pub(crate) fn requires_completion(&self) -> bool {
        self.handle.write_requires_completion()
    }

    pub(crate) async fn reply<'a>(
        &self,
        data: &[u8],
        buf: &'a mut [u8; crate::OUT_HEADER_SIZE + 8],
    ) -> (&'a [u8], Option<Stats>) {
        let (header, body) = buf.split_at_mut(crate::OUT_HEADER_SIZE);
        let (len, stat) =
            match write_body(self.handle.as_ref(), data, self.offset, self.cache_stat).await {
                Ok((bytes, stat)) => {
                    header.copy_from_slice(&crate::protocol::encode_out_header(
                        crate::protocol::FuseOutHeader {
                            len: (crate::OUT_HEADER_SIZE + 8) as u32,
                            error: 0,
                            unique: self.unique,
                        },
                    ));
                    body.copy_from_slice(&bytes);
                    (crate::OUT_HEADER_SIZE + 8, stat)
                }
                Err(error) => {
                    header.copy_from_slice(&error_reply(self.unique, error.code));
                    (crate::OUT_HEADER_SIZE, None)
                }
            };
        (&buf[..len], stat)
    }
}

#[derive(Debug, Clone, Copy)]
struct HeldLock {
    start: u128,
    end: u128,
    owner: u64,
    pid: u32,
    type_: u32,
}

fn lock_range(lock: FuseFileLock) -> Result<(u128, u128)> {
    if !matches!(lock.type_, F_RDLCK | F_WRLCK | F_UNLCK) || lock.start > lock.end {
        return Err(FsError::new(ErrorCode::Einval).with_message("invalid FUSE lock range"));
    }
    Ok((u128::from(lock.start), u128::from(lock.end) + 1))
}

fn ranges_overlap(left_start: u128, left_end: u128, right_start: u128, right_end: u128) -> bool {
    left_start < right_end && right_start < left_end
}

fn lock_conflicts(held: HeldLock, request: FuseLkIn, start: u128, end: u128) -> bool {
    held.owner != request.owner
        && ranges_overlap(held.start, held.end, start, end)
        && (held.type_ == F_WRLCK || request.lk.type_ == F_WRLCK)
}

fn wire_lock(lock: HeldLock) -> FuseFileLock {
    FuseFileLock {
        start: lock.start as u64,
        end: (lock.end - 1) as u64,
        type_: lock.type_,
        pid: lock.pid,
    }
}

async fn stat_of(driver: &dyn FsDriver, path: &str) -> Result<Stats> {
    match driver.lstat(path).await {
        Err(error) if error.code == ErrorCode::Enosys => driver.stat(path).await,
        result => result,
    }
}

async fn directory_entries(
    driver: &dyn FsDriver,
    path: &str,
    guarded: bool,
    key: Option<(u64, u64)>,
) -> Result<Vec<DirectoryEntry>> {
    let mut result = [".", ".."]
        .into_iter()
        .map(|name| DirectoryEntry {
            name: name.into(),
            kind: 4,
            stats: None,
        })
        .collect::<Vec<_>>();
    if guarded && driver.supports_guarded_reads() {
        let identity = match key {
            Some((dev, ino)) => Some(PathIdentity { dev, ino }),
            None => PathIdentity::from_stats(&stat_of(driver, path).await?),
        };
        if let Some(identity) = identity {
            let read = driver
                .guarded_read(GuardedRead::Readdir {
                    directory: PathGuard {
                        path: path.into(),
                        identity,
                    },
                    max_entries: 4096,
                })
                .await;
            match read {
                Ok(GuardedReadResult::Directory { stats, entries })
                    if PathIdentity::from_stats(&stats) == Some(identity) =>
                {
                    for entry in entries {
                        if entry.name.is_empty()
                            || entry.name.len() > NAME_MAX
                            || entry.name.contains(['/', '\0'])
                            || matches!(entry.name.as_str(), "." | "..")
                        {
                            return Err(FsError::new(ErrorCode::Eproto));
                        }
                        result.push(DirectoryEntry {
                            name: entry.name,
                            kind: (entry.stats.mode & 0o170000) >> 12,
                            stats: Some(entry.stats),
                        });
                    }
                    return Ok(result);
                }
                Err(error)
                    if matches!(
                        error.code,
                        ErrorCode::Enotsup | ErrorCode::Enosys | ErrorCode::Eoverflow
                    ) => {}
                Err(error) => return Err(error),
                Ok(_) => return Err(FsError::new(ErrorCode::Eproto)),
            }
        }
    }
    result.extend(
        driver
            .readdir(path)
            .await?
            .into_iter()
            .filter(|entry| !matches!(entry.name.as_str(), "." | ".."))
            .map(|entry| DirectoryEntry {
                name: entry.name,
                kind: entry.file_type.mode_bits() >> 12,
                stats: None,
            }),
    );
    Ok(result)
}

#[cfg(test)]
mod directory_tests {
    use super::*;
    use mount_rs_memfs::MemoryFs;

    #[test]
    fn workspace_absence_requires_a_complete_live_directory() {
        let mut cache = WorkspaceMetadata::default();
        assert!(!cache.knows_missing("/dir/new"));
        cache.remember_directory("/dir", ["existing"].into_iter());
        assert!(cache.knows_missing("/dir/new"));
        assert!(!cache.knows_missing("/dir/existing"));
        cache.invalidate_name("/dir/new", false);
        assert!(!cache.knows_missing("/dir/new"));
        assert!(cache.knows_missing("/dir/other"));
        cache.remember_directory("/dir/sub", std::iter::empty());
        assert!(cache.knows_missing("/dir/sub/new"));
        cache.invalidate_name("/dir", true);
        assert!(!cache.knows_missing("/dir/sub/new"));
        cache.remember_directory("/dir", std::iter::empty());
        cache.directories.get_mut("/dir").unwrap().1 = Instant::now();
        assert!(!cache.knows_missing("/dir/new"));
    }

    #[tokio::test]
    async fn workspace_cache_expires_attributes_and_invalidates_renamed_subtrees() {
        let fs = MemoryFs::empty();
        fs.write_file("/file", b"data").await.unwrap();
        let stats = fs.lstat("/file").await.unwrap();
        let mut cache = WorkspaceMetadata::default();
        for name in ["/dir", "/dir/file", "/dir-other/file", "/"] {
            cache.insert(name, &stats);
        }
        cache.invalidate_name("/dir", true);
        assert!(cache.get("/dir").is_none());
        assert!(cache.get("/dir/file").is_none());
        assert!(cache.get("/").is_none());
        assert_eq!(cache.get("/dir-other/file").unwrap().0, stats);
        cache.attrs.get_mut("/dir-other/file").unwrap().1 = Instant::now();
        assert!(cache.get("/dir-other/file").is_none());

        let mut linked = stats.clone();
        linked.nlink = 2;
        cache.insert("/alias", &linked);
        assert!(cache.get("/alias").is_none());
    }

    #[tokio::test]
    async fn workspace_write_attributes_require_the_current_inode_identity() {
        let fs = Arc::new(MemoryFs::empty());
        fs.write_file("/file", b"data").await.unwrap();
        let stats = fs.lstat("/file").await.unwrap();
        let mut session = FuseSession::with_options(
            fs,
            FuseSessionOptions {
                workspace_cache: true,
                ..FuseSessionOptions::default()
            },
        );
        let node = session.inodes.bind("/file", &stats);
        let mut foreign = stats.clone();
        foreign.ino += 1;
        session.remember_write_stat(node, &foreign);
        assert!(
            session
                .workspace_metadata
                .as_ref()
                .unwrap()
                .get("/file")
                .is_none()
        );
        session.remember_write_stat(node, &stats);
        assert_eq!(
            session
                .workspace_metadata
                .as_ref()
                .unwrap()
                .get("/file")
                .unwrap()
                .0
                .size,
            4
        );
        session.invalidate_attrs(node);
        assert!(
            session
                .workspace_metadata
                .as_ref()
                .unwrap()
                .get("/file")
                .is_none()
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn workspace_create_caches_only_attributes_for_the_bound_parent() {
        let fs = Arc::new(MemoryFs::empty());
        fs.mkdir("/dir", MkdirOptions::default()).await.unwrap();
        let stats = fs.lstat("/dir").await.unwrap();
        let mut session = FuseSession::with_options(
            fs,
            FuseSessionOptions {
                workspace_cache: true,
                ..FuseSessionOptions::default()
            },
        );
        session.inodes.bind("/dir", &stats);
        let mut wrong_parent = stats.clone();
        wrong_parent.ino += 1;
        session.remember_create_parents(BTreeMap::from([("/dir".into(), wrong_parent)]));
        assert!(
            session
                .workspace_metadata
                .as_ref()
                .unwrap()
                .get("/dir")
                .is_none()
        );
        session.remember_create_parents(BTreeMap::from([("/dir".into(), stats.clone())]));
        assert_eq!(
            session
                .workspace_metadata
                .as_ref()
                .unwrap()
                .get("/dir")
                .unwrap()
                .0,
            stats
        );
        session.invalidate_name("/dir/child", false);
        assert!(
            session
                .workspace_metadata
                .as_ref()
                .unwrap()
                .get("/dir")
                .is_none()
        );
    }

    #[tokio::test]
    async fn workspace_listing_caches_attributes_from_later_pages_until_mutated() {
        let fs = MemoryFs::empty();
        fs.mkdir("/tree", MkdirOptions::default()).await.unwrap();
        fs.write_file("/tree/first", b"one").await.unwrap();
        fs.write_file("/tree/later", b"later").await.unwrap();
        let parent = fs.lstat("/tree").await.unwrap();
        let entries = directory_entries(&fs, "/tree", true, Some((parent.dev, parent.ino)))
            .await
            .unwrap();
        let mut cache = WorkspaceMetadata::default();
        cache.remember_listing("/tree", &entries);
        assert_eq!(cache.get("/tree/later").unwrap().0.size, 5);
        cache.invalidate_name("/tree/later", false);
        assert!(cache.get("/tree/later").is_none());
        assert_eq!(cache.get("/tree/first").unwrap().0.size, 3);
    }

    #[tokio::test]
    async fn workspace_listing_reads_attributes_from_the_guarded_directory() {
        let fs = MemoryFs::empty();
        fs.write_file("/file", b"data").await.unwrap();
        let root = fs.lstat("/").await.unwrap();
        let entries = directory_entries(&fs, "/", true, Some((root.dev, root.ino)))
            .await
            .unwrap();
        let file = entries.iter().find(|entry| entry.name == "file").unwrap();
        assert_eq!(file.stats.as_ref().unwrap().size, 4);
        assert!(
            directory_entries(&fs, "/", false, None)
                .await
                .unwrap()
                .iter()
                .all(|entry| entry.stats.is_none())
        );
        assert_eq!(
            directory_entries(&fs, "/", true, Some((root.dev, root.ino + 1)))
                .await
                .err()
                .unwrap()
                .code,
            ErrorCode::Estale
        );
    }
}

pub(crate) struct PreparedCreate {
    header: crate::RequestHeader,
    flags: OpenFlags,
    mode: u32,
    pub(crate) path: String,
}

struct OpenFile {
    node: u64,
    // Late readers of the same replaced inode share its positional read
    // handle. Only the session closes that handle, after FORGET and RELEASE.
    owned: Option<Arc<dyn FileHandle>>,
}

pub struct FuseSession {
    pub inodes: InodeTable,
    driver: Arc<dyn FsDriver>,
    handles: HashMap<u64, OpenFile>,
    replaced: HashMap<u64, Arc<dyn FileHandle>>,
    inode_handles: HashMap<u64, Vec<u64>>,
    locks: HashMap<u64, Vec<HeldLock>>,
    directories: HashMap<u64, (u64, DirectorySnapshot)>,
    workspace_metadata: Option<WorkspaceMetadata>,
    next_handle: u64,
    pub max_request: usize,
    pub negotiated: Option<crate::init::InitReply>,
    session_options: FuseSessionOptions,
    destroyed: bool,
    last_error: Option<FsError>,
}

/// Construction-time controls for the mount-free FUSE dispatcher.
///
/// The options are owned by the Rust session so callers can qualify the
/// protocol boundary without opening a native device. Native mount adapters
/// may choose a subset of these values, while embedding facades can expose
/// the complete structured policy.
#[derive(Debug, Clone)]
pub struct FuseSessionOptions {
    pub max_request: usize,
    pub use_driver_ino: bool,
    pub init: crate::init::Preferences,
    pub attr_timeout: std::time::Duration,
    pub entry_timeout: std::time::Duration,
    pub negative_timeout: std::time::Duration,
    pub keep_cache: bool,
    /// Bypass the kernel file page cache on OPEN and CREATE.
    pub direct_io: bool,
    pub flush_mechanism: FuseFlushMechanism,
    /// Cache nofollow attributes in an exclusively owned, no-atime workspace.
    pub workspace_cache: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FuseFlushMechanism {
    /// Synchronize durable handles, preserving the established dispatcher
    /// contract.
    Sync,
    /// Return `ENOSYS` for durable-handle `FLUSH`.
    Enosys,
    /// Skip close-time barriers for durable drivers while preserving explicit sync.
    Noflush,
}

impl Default for FuseSessionOptions {
    fn default() -> Self {
        // Keep the default advertisement aligned with the dispatcher. In
        // particular, do not claim POSIX locks, xattrs, or other operations
        // that still have an explicit ENOSYS session boundary.
        let init = crate::init::Preferences {
            flags: (1 << 0) | (1 << 3) | (1 << 5) | (1 << 12) | (1 << 13) | (1 << 14) | (1 << 22),
            ..crate::init::Preferences::default()
        };
        Self {
            max_request: 1024 * 1024,
            use_driver_ino: true,
            init,
            attr_timeout: std::time::Duration::from_secs(10),
            entry_timeout: std::time::Duration::from_secs(10),
            negative_timeout: std::time::Duration::ZERO,
            keep_cache: true,
            direct_io: false,
            flush_mechanism: FuseFlushMechanism::Sync,
            workspace_cache: false,
        }
    }
}
impl FuseSessionOptions {
    /// Request uncached metadata and file I/O for externally mutable volumes.
    /// This does not supply remote sessions, invalidation, or distributed locks.
    pub fn without_kernel_cache(mut self) -> Self {
        self.attr_timeout = std::time::Duration::ZERO;
        self.entry_timeout = std::time::Duration::ZERO;
        self.negative_timeout = std::time::Duration::ZERO;
        self.keep_cache = false;
        self.direct_io = true;
        self.workspace_cache = false;
        self.init.flags &=
            !(crate::constants::FUSE_WRITEBACK_CACHE | crate::constants::FUSE_DIRECT_IO_ALLOW_MMAP);
        self
    }
}

fn u32_at(b: &[u8], offset: usize) -> Result<u32> {
    b.get(offset..offset + 4)
        .map(|v| u32::from_le_bytes(v.try_into().unwrap()))
        .ok_or_else(|| FsError::new(ErrorCode::Einval))
}
fn string(bytes: &[u8]) -> Result<(&str, &[u8])> {
    let end = bytes
        .iter()
        .position(|b| *b == 0)
        .ok_or_else(|| FsError::new(ErrorCode::Einval))?;
    let value = std::str::from_utf8(&bytes[..end]).map_err(|_| FsError::new(ErrorCode::Einval))?;
    Ok((value, &bytes[end + 1..]))
}
fn u64_at(b: &[u8], offset: usize) -> Result<u64> {
    b.get(offset..offset + 8)
        .map(|v| u64::from_le_bytes(v.try_into().unwrap()))
        .ok_or_else(|| FsError::new(ErrorCode::Einval))
}
fn validate_body(opcode: u32, body: &[u8], context: Option<ProtocolContext>) -> Result<()> {
    let exact = match opcode {
        2 => Some(8),
        3 => Some(16),
        4 => Some(88),
        5 | 17 | 38 => Some(0),
        14 | 27 | 34 => Some(8),
        15 | 28 | 44 => Some(40),
        18 | 25 | 29 => Some(24),
        20 | 30 => Some(16),
        FUSE_GETLK | FUSE_SETLK | FUSE_SETLKW => Some(48),
        FUSE_INTERRUPT => Some(8),
        FUSE_POLL => Some(24),
        FUSE_FALLOCATE => Some(32),
        FUSE_LSEEK => Some(24),
        FUSE_COPY_FILE_RANGE => Some(56),
        FUSE_SYNCFS => Some(8),
        _ => None,
    };
    if exact.is_some_and(|size| body.len() != size) {
        return Err(FsError::new(ErrorCode::Einval));
    }
    if opcode == FUSE_IOCTL {
        let input_size =
            usize::try_from(u32_at(body, 24)?).map_err(|_| FsError::new(ErrorCode::Eoverflow))?;
        let expected = FUSE_IOCTL_IN_SIZE
            .checked_add(input_size)
            .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
        if body.len() != expected {
            return Err(FsError::new(ErrorCode::Einval));
        }
    }
    if matches!(
        opcode,
        FUSE_BMAP | FUSE_GETXATTR | FUSE_LISTXATTR | FUSE_SETXATTR
    ) {
        decode_request_body(opcode, body, context)
            .map(|_| ())
            .map_err(|_| FsError::new(ErrorCode::Einval))?;
    }
    if opcode == FUSE_BATCH_FORGET {
        if body.len() < 8 {
            return Err(FsError::new(ErrorCode::Einval));
        }
        let count =
            usize::try_from(u32_at(body, 0)?).map_err(|_| FsError::new(ErrorCode::Eoverflow))?;
        let entries = count
            .checked_mul(16)
            .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
        let expected = 8usize
            .checked_add(entries)
            .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
        if body.len() != expected {
            return Err(FsError::new(ErrorCode::Einval));
        }
    }
    if opcode == 16 && (body.len() < 40 || body.len() - 40 != u32_at(body, 16)? as usize) {
        return Err(FsError::new(ErrorCode::Einval));
    }
    let names = match opcode {
        1 | 10 | 11 | FUSE_REMOVEXATTR => Some((0, 1)),
        6 => Some((0, 2)),
        9 | 13 => Some((8, 1)),
        12 => Some((8, 2)),
        8 | 35 => Some((16, 1)),
        FUSE_RENAME2 => Some((16, 2)),
        _ => None,
    };
    if let Some((offset, count)) = names {
        let mut rest = body
            .get(offset..)
            .ok_or_else(|| FsError::new(ErrorCode::Einval))?;
        for _ in 0..count {
            rest = string(rest)?.1;
        }
        if !rest.is_empty() {
            return Err(FsError::new(ErrorCode::Einval));
        }
    }
    Ok(())
}

fn encode_wire_reply(
    opcode: u32,
    body: &FuseReplyBody,
    context: ProtocolContext,
) -> Result<Vec<u8>> {
    crate::protocol::encode_reply_body(opcode, body, Some(context))
        .map_err(|error| FsError::backend(format!("FUSE reply encoding failed: {error}")))
}

/// Apply the Linux `access(2)` permission check to driver metadata. FUSE
/// supplies the calling uid/gid in the request header, while the driver
/// supplies the file owner, group, and mode. Supplementary groups are not
/// guessed because this session does not negotiate or receive them.
fn setattr_times(valid: u32, body: &[u8]) -> Result<(Option<i128>, Option<i128>)> {
    use crate::constants::{FATTR_ATIME, FATTR_ATIME_NOW, FATTR_MTIME, FATTR_MTIME_NOW};
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| FsError::new(ErrorCode::Eoverflow))?
        .as_millis() as i128
        * 1_000_000;
    let time = |bit, now_bit, seconds_at, nanos_at| {
        if valid & now_bit != 0 {
            return Ok(Some(now));
        }
        if valid & bit == 0 {
            return Ok(None);
        }
        let seconds = u64_at(body, seconds_at)? as i64;
        let nanos = u32_at(body, nanos_at)?;
        if nanos >= 1_000_000_000 {
            return Err(FsError::new(ErrorCode::Einval));
        }
        Ok(Some(
            i128::from(seconds) * 1_000_000_000 + i128::from(nanos),
        ))
    };
    Ok((
        time(FATTR_ATIME, FATTR_ATIME_NOW, 32, 56)?,
        time(FATTR_MTIME, FATTR_MTIME_NOW, 40, 60)?,
    ))
}

fn time_millis(nanos: i128) -> Result<i64> {
    i64::try_from(nanos.div_euclid(1_000_000)).map_err(|_| FsError::new(ErrorCode::Eoverflow))
}

fn check_access(stats: &Stats, uid: u32, gid: u32, mask: u32) -> Result<()> {
    const R_OK: u32 = 4;
    const W_OK: u32 = 2;
    const X_OK: u32 = 1;
    const ALLOWED: u32 = R_OK | W_OK | X_OK;

    if mask & !ALLOWED != 0 {
        return Err(FsError::new(ErrorCode::Einval));
    }
    if mask == 0 {
        return Ok(());
    }

    // POSIX root bypasses read/write permission bits. Execute still needs at
    // least one execute bit, matching access(2)'s root rule.
    if uid == 0 {
        if mask & X_OK != 0 && stats.mode & 0o111 == 0 {
            return Err(FsError::new(ErrorCode::Eacces));
        }
        return Ok(());
    }

    let permissions = if uid == stats.uid {
        (stats.mode >> 6) & 0o7
    } else if gid == stats.gid {
        (stats.mode >> 3) & 0o7
    } else {
        stats.mode & 0o7
    };
    if permissions & mask == mask {
        Ok(())
    } else {
        Err(FsError::new(ErrorCode::Eacces))
    }
}
fn append_attr(b: &mut Vec<u8>, id: u64, s: &Stats) {
    for v in [
        if s.ino > 0 { s.ino } else { id },
        s.size,
        s.blocks,
        s.atime_ms.div_euclid(1000) as u64,
        s.mtime_ms.div_euclid(1000) as u64,
        s.ctime_ms.div_euclid(1000) as u64,
    ] {
        b.extend(v.to_le_bytes());
    }
    for v in [
        (s.atime_ms.rem_euclid(1000) * 1_000_000) as u32,
        (s.mtime_ms.rem_euclid(1000) * 1_000_000) as u32,
        (s.ctime_ms.rem_euclid(1000) * 1_000_000) as u32,
        s.mode,
        s.nlink as u32,
        s.uid,
        s.gid,
        s.rdev as u32,
        s.blksize as u32,
        0,
    ] {
        b.extend(v.to_le_bytes());
    }
}
impl FuseSession {
    fn protocol_context(&self) -> ProtocolContext {
        let negotiated = self.negotiated.as_ref();
        ProtocolContext {
            minor: negotiated
                .map(|reply| reply.minor)
                .unwrap_or(FUSE_KERNEL_MINOR_VERSION),
            setxattr_ext: negotiated.is_some_and(|reply| reply.flags & FUSE_SETXATTR_EXT != 0),
        }
    }

    fn attr_reply(&self, id: u64, stats: &Stats, ttl: Duration) -> Vec<u8> {
        let timeout = self.session_options.attr_timeout.min(ttl);
        let mut body = Vec::with_capacity(104);
        body.extend(timeout.as_secs().to_le_bytes());
        body.extend(timeout.subsec_nanos().to_le_bytes());
        body.extend([0; 4]);
        append_attr(&mut body, id, stats);
        body
    }

    fn append_entry(
        body: &mut Vec<u8>,
        id: u64,
        stats: &Stats,
        entry_timeout: std::time::Duration,
        attr_timeout: std::time::Duration,
    ) {
        body.extend(id.to_le_bytes());
        body.extend([0; 8]); // generation
        body.extend(entry_timeout.as_secs().to_le_bytes());
        body.extend(attr_timeout.as_secs().to_le_bytes());
        body.extend(entry_timeout.subsec_nanos().to_le_bytes());
        body.extend(attr_timeout.subsec_nanos().to_le_bytes());
        append_attr(body, id, stats);
    }

    fn write_negative_timeout(body: &mut [u8], timeout: std::time::Duration) {
        body[16..24].copy_from_slice(&timeout.as_secs().to_le_bytes());
        body[32..36].copy_from_slice(&timeout.subsec_nanos().to_le_bytes());
    }

    fn open_flags(&self, plain_read: bool) -> u32 {
        let mut flags = if self.session_options.direct_io {
            FOPEN_DIRECT_IO
        } else if self.session_options.keep_cache {
            FOPEN_KEEP_CACHE
        } else {
            0
        };
        // The kernel may skip the close-time FLUSH. File and filesystem syncs
        // keep their barriers in every mode.
        let no_flush = match self.session_options.flush_mechanism {
            FuseFlushMechanism::Noflush => true,
            FuseFlushMechanism::Sync => {
                use crate::constants::{FUSE_FLOCK_LOCKS, FUSE_POSIX_LOCKS, FUSE_WRITEBACK_CACHE};
                plain_read
                    && self.driver.supports_clean_read_close()
                    && self.negotiated.as_ref().is_some_and(|reply| {
                        reply.flags & (FUSE_FLOCK_LOCKS | FUSE_POSIX_LOCKS | FUSE_WRITEBACK_CACHE)
                            == 0
                    })
            }
            FuseFlushMechanism::Enosys => false,
        };
        if no_flush
            && self.driver.capabilities().durable_writes
            && self.negotiated.as_ref().is_some_and(|reply| {
                reply.minor >= 35 && reply.flags & crate::constants::FUSE_WRITEBACK_CACHE == 0
            })
        {
            flags |= FOPEN_NOFLUSH;
        }
        flags
    }

    fn backend_open_flags(&self, wire: u32) -> OpenFlags {
        let mut flags = open_flags(wire);
        if flags.write && self.kernel_writeback() {
            // The kernel supplies final append offsets and may read an
            // uncached partial page even for an application O_WRONLY fd.
            flags.append = false;
            flags.read = true;
        }
        flags
    }

    fn kernel_writeback(&self) -> bool {
        self.negotiated
            .as_ref()
            .is_some_and(|reply| reply.flags & crate::constants::FUSE_WRITEBACK_CACHE != 0)
    }

    fn invalidate_name(&mut self, path: &str, tree: bool) {
        if let Some(cache) = &mut self.workspace_metadata {
            cache.invalidate_name(path, tree);
        }
    }

    fn invalidate_attrs(&mut self, inode: u64) {
        if let Some(cache) = &mut self.workspace_metadata
            && let Some(node) = self.inodes.get(inode)
        {
            for path in &node.paths {
                cache.attrs.remove(path);
            }
        }
    }

    pub(crate) fn remember_write_stat(&mut self, node: u64, stats: &Stats) {
        if let Some(cache) = &mut self.workspace_metadata
            && let Some(inode) = self.inodes.get(node)
            && inode.key == Some((stats.dev, stats.ino))
            && stats.ino != 0
            && stats.is_file()
        {
            for path in &inode.paths {
                cache.insert(path, stats);
            }
        }
    }

    async fn workspace_stat(&mut self, path: &str) -> Result<(Stats, Duration)> {
        if let Some(hit) = self
            .workspace_metadata
            .as_ref()
            .and_then(|cache| cache.get(path))
        {
            return Ok(hit);
        }
        let stats = stat_of(self.driver.as_ref(), path).await?;
        if let Some(cache) = &mut self.workspace_metadata {
            cache.insert(path, &stats);
            return Ok((stats, WORKSPACE_CACHE_TTL));
        }
        Ok((stats, Duration::MAX))
    }

    fn parse_create(&self, request: &Request<'_>) -> Result<PreparedCreate> {
        let flags = self.backend_open_flags(u32_at(request.body, 0)?);
        let mode = u32_at(request.body, 4)? & 0o7777;
        let (name, _) = string(
            request
                .body
                .get(16..)
                .ok_or_else(|| FsError::new(ErrorCode::Einval))?,
        )?;
        Ok(PreparedCreate {
            header: request.header.clone(),
            flags,
            mode,
            path: self.child(request.header.nodeid, name)?,
        })
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn prepare_create(&self, request: &Request<'_>) -> Option<PreparedCreate> {
        if request.header.opcode != crate::FUSE_CREATE
            || request.header.unique == 0
            || self.negotiated.is_none()
            || self.destroyed
            || !self.driver.supports_parallel_create_entries()
            || validate_body(
                crate::FUSE_CREATE,
                request.body,
                Some(self.protocol_context()),
            )
            .is_err()
        {
            return None;
        }
        let create = self.parse_create(request).ok()?;
        (create.flags.create && create.flags.exclusive).then_some(create)
    }

    async fn open_create(
        &self,
        create: &PreparedCreate,
    ) -> Result<Option<(Arc<dyn FileHandle>, Stats)>> {
        if create.flags.create && create.flags.exclusive {
            self.driver
                .try_create_entry(
                    &create.path,
                    create.flags,
                    create.mode,
                    create.header.uid,
                    create.header.gid,
                )
                .await
        } else {
            Ok(None)
        }
    }

    #[cfg(target_os = "linux")]
    pub(crate) async fn create_group(
        &mut self,
        creates: Vec<PreparedCreate>,
    ) -> std::result::Result<Vec<SessionReply>, crate::ProtocolError> {
        for create in &creates {
            self.invalidate_name(&create.path, false);
        }
        let batched = if self.workspace_metadata.is_some() {
            let requests = creates
                .iter()
                .map(|create| CreateEntryRequest {
                    path: create.path.clone(),
                    flags: create.flags,
                    mode: create.mode,
                    uid: create.header.uid,
                    gid: create.header.gid,
                })
                .collect::<Vec<_>>();
            self.driver.try_create_entries(&requests).await
        } else {
            Ok(None)
        };
        let opened = match batched {
            Ok(Some(CreatedEntries { entries, parents })) if entries.len() == creates.len() => {
                self.remember_create_parents(parents);
                entries
            }
            Ok(Some(_)) => vec![Err(FsError::new(ErrorCode::Eproto)); creates.len()],
            Err(error) => vec![Err(error); creates.len()],
            Ok(None) => {
                // Exclusive creates on distinct paths have no dependencies.
                futures_util::future::join_all(
                    creates.iter().map(|create| self.open_create(create)),
                )
                .await
            }
        };
        let mut replies = Vec::with_capacity(creates.len());
        for (create, opened) in creates.into_iter().zip(opened) {
            let unique = create.header.unique;
            let result = match opened {
                Ok(opened) => {
                    if opened.is_none() {
                        // The fallback can change the parent after the batch
                        // sampled it, even when the open's reply is lost.
                        self.invalidate_name(&create.path, false);
                    }
                    self.finish_create(create, opened).await
                }
                Err(error) => Err(error),
            };
            replies.push(match result {
                Ok(body) => SessionReply::success(unique, body)?,
                Err(error) => SessionReply::error(unique, error.code),
            });
        }
        Ok(replies)
    }

    #[cfg(target_os = "linux")]
    fn remember_create_parents(&mut self, parents: BTreeMap<String, Stats>) {
        if let Some(cache) = &mut self.workspace_metadata {
            for (path, stats) in parents {
                if stats.is_directory()
                    && stats.ino != 0
                    && self
                        .inodes
                        .at(&path)
                        .is_some_and(|inode| inode.key == Some((stats.dev, stats.ino)))
                {
                    cache.insert(&path, &stats);
                }
            }
        }
    }

    async fn finish_create(
        &mut self,
        create: PreparedCreate,
        combined: Option<(Arc<dyn FileHandle>, Stats)>,
    ) -> Result<Vec<u8>> {
        let PreparedCreate {
            header,
            flags,
            mode,
            path,
        } = create;
        let (handle, entry) = if let Some((handle, stats)) = combined {
            if let Some(cache) = &mut self.workspace_metadata {
                cache.insert(&path, &stats);
            }
            (
                handle,
                self.entry_from_stats(&path, &stats, WORKSPACE_CACHE_TTL),
            )
        } else {
            let created = if flags.create {
                self.driver
                    .try_open_with_create_owner(&path, flags, mode, header.uid, header.gid)
                    .await?
            } else {
                None
            };
            let (handle, needs_owner) = match created {
                Some(handle) => (handle, false),
                None => (
                    self.driver.open_flags(&path, flags, mode).await?,
                    flags.create,
                ),
            };
            let entry = if needs_owner {
                self.created_entry(&path, &header).await
            } else {
                self.entry(&path).await
            };
            (handle, entry)
        };
        let mut body = match entry {
            Ok(body) => body,
            Err(error) => {
                let _ = handle.close().await;
                return Err(error);
            }
        };
        let id = self.next_handle;
        self.next_handle += 1;
        self.register_handle(id, u64_at(&body, 0)?, Some(handle));
        body.extend(id.to_le_bytes());
        body.extend(self.open_flags(false).to_le_bytes());
        body.extend([0; 4]);
        Ok(body)
    }

    async fn created_entry(
        &mut self,
        path: &str,
        header: &crate::RequestHeader,
    ) -> Result<Vec<u8>> {
        match self.driver.lchown(path, header.uid, header.gid).await {
            Err(error)
                if matches!(
                    error.code,
                    ErrorCode::Enosys | ErrorCode::Eperm | ErrorCode::Enotsup
                ) => {}
            result => result?,
        }
        self.entry(path).await
    }
    fn register_handle(&mut self, id: u64, inode: u64, owned: Option<Arc<dyn FileHandle>>) {
        self.handles.insert(id, OpenFile { node: inode, owned });
        self.inode_handles.entry(inode).or_default().push(id);
    }

    fn file_handle(&self, fh: u64, inode: u64) -> Result<&Arc<dyn FileHandle>> {
        self.handles
            .get(&fh)
            .filter(|file| file.node == inode)
            .and_then(|file| file.owned.as_ref().or_else(|| self.replaced.get(&inode)))
            .ok_or_else(|| FsError::new(ErrorCode::Ebadf))
    }

    // LOOKUP and OPEN are separate FUSE requests. If RENAME replaces the
    // last known name between them, the old node still names the original
    // file. Never reopen the replacement on behalf of that node. Only pin
    // regular files with a live lookup and a guardable backend identity.
    async fn pin_destination(&self, to: &str) -> Option<(u64, Arc<dyn FileHandle>)> {
        let node = self.inodes.at(to)?;
        if node.nlookup == 0 || node.paths.len() != 1 {
            return None;
        }
        let (dev, ino) = node.key?;
        // Rename may be permitted even when reading the destination isn't.
        // Failure to obtain a pin must not change rename's result.
        let handle = self
            .driver
            .open_lookup_read(to, PathIdentity { dev, ino })
            .await
            .ok()??;
        Some((node.nodeid, handle))
    }

    async fn release_pin(&mut self, node: u64) {
        if !self.replaced.is_empty()
            && !self.inode_handles.contains_key(&node)
            && self.inodes.get(node).is_none()
            && let Some(handle) = self.replaced.remove(&node)
        {
            let _ = handle.close().await;
        }
    }

    async fn forget(&mut self, node: u64, nlookup: u64) {
        if self.inodes.forget(node, nlookup) {
            self.release_pin(node).await;
        }
    }

    fn require_directory_handle(&self, fh: u64, inode: u64) -> Result<()> {
        if self.directories.get(&fh).map(|(node, _)| *node) != Some(inode) {
            return Err(FsError::new(ErrorCode::Ebadf));
        }
        Ok(())
    }

    fn lock_request(body: &[u8]) -> Result<FuseLkIn> {
        Ok(FuseLkIn {
            fh: u64_at(body, 0)?,
            owner: u64_at(body, 8)?,
            lk: FuseFileLock {
                start: u64_at(body, 16)?,
                end: u64_at(body, 24)?,
                type_: u32_at(body, 32)?,
                pid: u32_at(body, 36)?,
            },
            lk_flags: u32_at(body, 40)?,
        })
    }

    fn lock_node(&self, fh: u64) -> Result<u64> {
        self.handles
            .get(&fh)
            .map(|file| file.node)
            .ok_or_else(|| FsError::new(ErrorCode::Ebadf))
    }

    fn validate_lock_request(request: FuseLkIn) -> Result<(u128, u128)> {
        if request.lk_flags & !FUSE_LK_FLOCK != 0 {
            return Err(FsError::new(ErrorCode::Einval).with_message("unsupported FUSE lock flags"));
        }
        lock_range(request.lk)
    }

    fn get_lock(&self, request: FuseLkIn) -> Result<FuseFileLock> {
        let (start, end) = Self::validate_lock_request(request)?;
        let node = self.lock_node(request.fh)?;
        let conflict = self
            .locks
            .get(&node)
            .into_iter()
            .flatten()
            .copied()
            .find(|held| lock_conflicts(*held, request, start, end));
        Ok(conflict.map_or(
            FuseFileLock {
                start: request.lk.start,
                end: request.lk.end,
                type_: F_UNLCK,
                pid: 0,
            },
            wire_lock,
        ))
    }

    fn set_lock(&mut self, request: FuseLkIn, blocking: bool) -> Result<()> {
        let (start, end) = Self::validate_lock_request(request)?;
        let node = self.lock_node(request.fh)?;
        let existing = self.locks.get(&node).cloned().unwrap_or_default();
        if request.lk.type_ != F_UNLCK
            && existing
                .iter()
                .copied()
                .any(|held| lock_conflicts(held, request, start, end))
        {
            return Err(FsError::new(ErrorCode::Eagain).with_message(if blocking {
                "blocking FUSE lock cannot wait on a serialized session"
            } else {
                "FUSE lock conflicts with another owner"
            }));
        }

        let mut updated = Vec::with_capacity(existing.len() + 1);
        for held in existing {
            if held.owner != request.owner || !ranges_overlap(held.start, held.end, start, end) {
                updated.push(held);
                continue;
            }
            if held.start < start {
                updated.push(HeldLock { end: start, ..held });
            }
            if held.end > end {
                updated.push(HeldLock { start: end, ..held });
            }
        }
        if request.lk.type_ != F_UNLCK {
            updated.push(HeldLock {
                start,
                end,
                owner: request.owner,
                pid: request.lk.pid,
                type_: request.lk.type_,
            });
        }

        updated.sort_by_key(|held| (held.start, held.end, held.owner, held.type_));
        let mut coalesced: Vec<HeldLock> = Vec::with_capacity(updated.len());
        for held in updated {
            if let Some(previous) = coalesced.last_mut()
                && previous.end >= held.start
                && previous.owner == held.owner
                && previous.pid == held.pid
                && previous.type_ == held.type_
            {
                previous.end = previous.end.max(held.end);
            } else {
                coalesced.push(held);
            }
        }
        if coalesced.is_empty() {
            self.locks.remove(&node);
        } else {
            self.locks.insert(node, coalesced);
        }
        Ok(())
    }

    fn release_locks_for_node(&mut self, node: u64, owner: u64) {
        let empty = if let Some(locks) = self.locks.get_mut(&node) {
            locks.retain(|held| held.owner != owner);
            locks.is_empty()
        } else {
            false
        };
        if empty {
            self.locks.remove(&node);
        }
    }

    fn metadata_handle(
        &self,
        inode: u64,
        explicit: Option<u64>,
    ) -> Result<Option<Arc<dyn FileHandle>>> {
        let node = self
            .inodes
            .get(inode)
            .ok_or_else(|| FsError::new(ErrorCode::Estale))?;
        if let Some(fh) = explicit {
            return Ok(Some(self.file_handle(fh, inode)?.clone()));
        }
        if !node.paths.is_empty() {
            return Ok(None);
        }
        Ok(self
            .inode_handles
            .get(&inode)
            .and_then(|ids| {
                ids.iter()
                    .find_map(|id| self.handles.get(id)?.owned.as_ref())
            })
            .or_else(|| self.replaced.get(&inode))
            .cloned())
    }
    // If a driver cannot pin the old file, it is the lookup that is
    // stale. Linux can then revalidate the name instead of reporting a
    // missing file. Never resolve it to the new file under the old node ID.
    fn read_path(&self, inode: u64) -> Result<&str> {
        self.inodes
            .get(inode)
            .and_then(|node| node.paths.first())
            .map(String::as_str)
            .ok_or_else(|| FsError::new(ErrorCode::Estale))
    }

    fn child(&self, parent: u64, name: &str) -> Result<String> {
        if name.is_empty() || name.contains('/') || name == "." || name == ".." {
            return Err(FsError::new(ErrorCode::Einval));
        }
        // `str::len()` counts UTF-8 bytes, which is the POSIX limit here.
        if name.len() > NAME_MAX {
            return Err(FsError::new(ErrorCode::Enametoolong));
        }
        Ok(format!(
            "{}/{name}",
            self.inodes.require_path(parent)?.trim_end_matches('/')
        ))
    }
    async fn entry(&mut self, path: &str) -> Result<Vec<u8>> {
        let (stats, ttl) = self.workspace_stat(path).await?;
        self.entry_from_stats(path, &stats, ttl)
    }

    fn entry_from_stats(&mut self, path: &str, stats: &Stats, ttl: Duration) -> Result<Vec<u8>> {
        let id = self.inodes.bind(path, stats);
        self.inodes.acquire(id)?;
        let mut body = Vec::with_capacity(128);
        Self::append_entry(
            &mut body,
            id,
            stats,
            self.session_options.entry_timeout.min(ttl),
            self.session_options.attr_timeout.min(ttl),
        );
        Ok(body)
    }
    pub fn new(driver: Arc<dyn FsDriver>) -> Self {
        Self::with_options(driver, FuseSessionOptions::default())
    }

    pub fn with_options(driver: Arc<dyn FsDriver>, options: FuseSessionOptions) -> Self {
        Self {
            driver,
            inodes: InodeTable::new(options.use_driver_ino),
            handles: HashMap::new(),
            replaced: HashMap::new(),
            inode_handles: HashMap::new(),
            locks: HashMap::new(),
            directories: HashMap::new(),
            workspace_metadata: options.workspace_cache.then(WorkspaceMetadata::default),
            next_handle: 1,
            max_request: options.max_request,
            negotiated: None,
            session_options: options,
            destroyed: false,
            last_error: None,
        }
    }

    /// Return the immutable policy used by this session.
    pub fn options(&self) -> &FuseSessionOptions {
        &self.session_options
    }

    /// Take the structured error that produced the most recent negative
    /// reply, if any. The wire reply only carries a POSIX errno; this view
    /// preserves the driver-owned path/syscall context for embeddings.
    pub fn take_last_error(&mut self) -> Option<FsError> {
        self.last_error.take()
    }

    /// Whether the session has been torn down by `DESTROY` or its owner.
    pub fn is_destroyed(&self) -> bool {
        self.destroyed
    }

    /// Number of live file and directory handles owned by this session.
    pub fn open_handles(&self) -> usize {
        self.handles.len() + self.directories.len()
    }

    /// Prepare a positional READ without retaining mutable session state over
    /// the backend future. Invalid or not-yet-ready reads return `None` so the
    /// normal serialized dispatcher can produce the canonical error reply.
    #[cfg(target_os = "linux")]
    pub(crate) fn prepare_read(&self, request: &Request<'_>) -> Option<PreparedRead> {
        if request.header.opcode != FUSE_READ
            || request.header.unique == 0
            || self.negotiated.is_none()
            || self.destroyed
            || validate_body(FUSE_READ, request.body, None).is_err()
        {
            return None;
        }
        let handle_id = u64_at(request.body, 0).ok()?;
        let offset = u64_at(request.body, 8).ok()?;
        let size = usize::try_from(u32_at(request.body, 16).ok()?).ok()?;
        if size > self.max_request {
            return None;
        }
        let handle = self.file_handle(handle_id, request.header.nodeid).ok()?;
        Some(PreparedRead {
            unique: request.header.unique,
            handle: handle.clone(),
            offset,
            size,
        })
    }

    /// Return only writes for which we can prove the destination identity.
    /// Fall back to ordinary dispatch on any validation error, unknown
    /// identity, or a driver that can recycle inode numbers.
    #[cfg(target_os = "linux")]
    pub(crate) fn prepare_write<'a>(
        &mut self,
        request: &Request<'a>,
    ) -> Option<(PreparedWrite, &'a [u8])> {
        if request.header.opcode != crate::FUSE_WRITE
            || request.header.unique == 0
            || self.negotiated.is_none()
            || self.destroyed
            || !self.driver.stable_inode_ids()
            || validate_body(
                crate::FUSE_WRITE,
                request.body,
                Some(self.protocol_context()),
            )
            .is_err()
        {
            return None;
        }
        let data = request.body.get(40..)?;
        if data.len() > self.max_request {
            return None;
        }
        let node = request.header.nodeid;
        let identity = self.inodes.get(node)?.key?;
        let handle = self
            .file_handle(u64_at(request.body, 0).ok()?, node)
            .ok()?
            .clone();
        self.invalidate_attrs(node);
        Some((
            PreparedWrite {
                identity,
                node,
                cache_stat: self.workspace_metadata.is_some() && !self.kernel_writeback(),
                unique: request.header.unique,
                handle,
                offset: u64_at(request.body, 8).ok()?,
            },
            data,
        ))
    }

    /// Leave malformed interrupts to the regular body validator. The
    /// native pump owns cancellation of active and queued reads.
    #[cfg(target_os = "linux")]
    pub(crate) fn interrupt_target(request: &Request<'_>) -> Option<u64> {
        if request.header.opcode != FUSE_INTERRUPT {
            return None;
        }
        validate_body(FUSE_INTERRUPT, request.body, None).ok()?;
        u64_at(request.body, 0).ok()
    }

    pub(crate) fn decode<'a>(
        &mut self,
        bytes: &'a [u8],
    ) -> std::result::Result<Request<'a>, crate::ProtocolError> {
        self.last_error = None;
        Request::decode(bytes, self.max_request)
    }

    /// Returns no frame for FORGET and BATCH_FORGET. Malformed FORGET bodies
    /// are ignored to match the pinned no-reply oracle; malformed
    /// BATCH_FORGET bodies remain rejected before changing inode state.
    pub async fn handle(
        &mut self,
        bytes: &[u8],
    ) -> std::result::Result<Option<Vec<u8>>, crate::ProtocolError> {
        let request = self.decode(bytes)?;
        Ok(self
            .handle_request(request)
            .await?
            .map(|reply| reply.encode(&mut []).into_owned()))
    }

    pub(crate) async fn handle_request(
        &mut self,
        request: Request<'_>,
    ) -> std::result::Result<Option<SessionReply>, crate::ProtocolError> {
        if request.header.opcode == FUSE_FORGET {
            // FORGET has no reply, and the pinned mountx session ignores a
            // malformed body rather than surfacing an unanswerable error.
            if let Ok(FuseRequestBody::Forget(value)) =
                decode_request_body(FUSE_FORGET, request.body, None)
            {
                self.forget(request.header.nodeid, value.nlookup).await;
            }
            return Ok(None);
        }
        if request.header.opcode == FUSE_BATCH_FORGET {
            // BATCH_FORGET is also no-reply, but its count and fixed-width
            // records must be validated before applying any inode changes.
            validate_body(
                FUSE_BATCH_FORGET,
                request.body,
                Some(self.protocol_context()),
            )
            .map_err(|error| {
                crate::ProtocolError::new(format!(
                    "BATCH_FORGET body validation failed: {}",
                    error.code.as_str()
                ))
            })?;
            let decoded = decode_request_body(FUSE_BATCH_FORGET, request.body, None)?;
            if let FuseRequestBody::BatchForget(value) = decoded {
                for forget in value.forgets {
                    self.forget(forget.nodeid, forget.nlookup).await;
                }
            } else {
                unreachable!("batch-forget opcode decoded to another body");
            }
            return Ok(None);
        }
        if request.header.unique == 0 || request.header.opcode == FUSE_NOTIFY_REPLY {
            return Ok(None);
        }
        if let Err(error) = validate_body(
            request.header.opcode,
            request.body,
            Some(self.protocol_context()),
        ) {
            let code = error.code;
            self.last_error = Some(error);
            return Ok(Some(SessionReply::error(request.header.unique, code)));
        }
        let unique = request.header.unique;
        match self.dispatch(request).await {
            Ok(body) => SessionReply::success(unique, body).map(Some),
            Err(error) => {
                let code = error.code;
                self.last_error = Some(error);
                Ok(Some(SessionReply::error(unique, code)))
            }
        }
    }

    async fn dispatch(&mut self, r: Request<'_>) -> Result<Vec<u8>> {
        if r.header.opcode == 26 {
            if self.negotiated.is_some() {
                return Err(FsError::new(ErrorCode::Eio));
            }
            let kernel = crate::init::KernelInit {
                major: u32_at(r.body, 0)?,
                minor: u32_at(r.body, 4)?,
                max_readahead: u32_at(r.body, 8)?,
                flags: u32_at(r.body, 12)?,
                flags2: if r.body.len() >= 20 {
                    u32_at(r.body, 16)?
                } else {
                    0
                },
            };
            // Older layouts are still being ported. Never silently parse them
            // with the modern request offsets used by this dispatcher.
            if kernel.major == 7 && kernel.minor < 12 {
                return Err(FsError::new(ErrorCode::Eproto));
            }
            let mut preferences = self.session_options.init.clone();
            let write_capacity = self
                .max_request
                .saturating_sub(crate::constants::FUSE_IN_HEADER_SIZE + 40)
                .min(u32::MAX as usize) as u32;
            preferences.max_write = preferences.max_write.min(write_capacity);
            return match crate::init::negotiate(kernel, &preferences) {
                crate::init::Negotiation::UnsupportedMajor => Err(FsError::new(ErrorCode::Eproto)),
                crate::init::Negotiation::Retry(reply) => Ok(reply.encode()),
                crate::init::Negotiation::Ready(reply) if reply.max_write > write_capacity => {
                    Err(FsError::new(ErrorCode::Einval))
                }
                crate::init::Negotiation::Ready(reply)
                    if preferences.flags & crate::constants::FUSE_WRITEBACK_CACHE != 0
                        && (reply.minor < 23
                            || reply.flags & crate::constants::FUSE_WRITEBACK_CACHE == 0) =>
                {
                    Err(FsError::enotsup("workspace requires FUSE writeback"))
                }
                crate::init::Negotiation::Ready(reply) => {
                    let bytes = reply.encode();
                    self.negotiated = Some(reply);
                    Ok(bytes)
                }
            };
        }
        if self.negotiated.is_none() {
            return Err(FsError::new(ErrorCode::Eio));
        }
        if self.destroyed {
            return Err(FsError::new(ErrorCode::Enodev));
        }
        match r.header.opcode {
            8 => {
                let mode = u32_at(r.body, 0)?;
                let dev = u64::from(u32_at(r.body, 4)?);
                let (name, _) = string(&r.body[16..])?;
                let path = self.child(r.header.nodeid, name)?;
                self.invalidate_name(&path, false);
                match self.driver.mknod(&path, mode, dev).await {
                    Err(error)
                        if error.code == ErrorCode::Enosys
                            && (mode & 0o170000 == 0 || mode & 0o170000 == 0o100000) =>
                    {
                        self.driver
                            .open(&path, "wx", mode & 0o7777)
                            .await?
                            .close()
                            .await?;
                    }
                    result => result?,
                }
                self.created_entry(&path, &r.header).await
            }
            25 => {
                let handle = self.file_handle(u64_at(r.body, 0)?, r.header.nodeid)?;
                if self.driver.capabilities().durable_writes {
                    match self.session_options.flush_mechanism {
                        FuseFlushMechanism::Sync => handle.sync().await?,
                        FuseFlushMechanism::Enosys => return Err(FsError::enosys("flush")),
                        FuseFlushMechanism::Noflush if self.kernel_writeback() => {
                            // Linux drains and checks dirty pages before sending FLUSH.
                            // ENOSYS lets it skip later no-op requests on this connection.
                            return Err(FsError::enosys("flush"));
                        }
                        FuseFlushMechanism::Noflush => {}
                    }
                }
                Ok(vec![])
            }
            30 => {
                self.require_directory_handle(u64_at(r.body, 0)?, r.header.nodeid)?;
                self.driver.syncfs().await?;
                Ok(vec![])
            }
            FUSE_SYNCFS => {
                let _padding = u64_at(r.body, 0)?;
                self.driver.syncfs().await?;
                Ok(vec![])
            }
            4 => {
                if r.body.len() != 88 {
                    return Err(FsError::new(ErrorCode::Einval));
                }
                let valid = u32_at(r.body, 0)?;
                self.invalidate_attrs(r.header.nodeid);
                let handle = self.metadata_handle(
                    r.header.nodeid,
                    if valid & 64 != 0 {
                        Some(u64_at(r.body, 8)?)
                    } else {
                        None
                    },
                )?;
                use crate::constants::{
                    FATTR_ATIME, FATTR_ATIME_NOW, FATTR_CTIME, FATTR_FH, FATTR_MTIME,
                    FATTR_MTIME_NOW,
                };
                let times = FATTR_ATIME | FATTR_ATIME_NOW | FATTR_MTIME | FATTR_MTIME_NOW;
                // Linux flushes mtime/ctime after dirty pages, including on
                // names already removed or replaced. Never apply that update
                // to a replacement at the same path. A file with a live
                // handle already has its data-write timestamps on the server.
                if self.kernel_writeback()
                    && valid & !FATTR_FH == (FATTR_MTIME | FATTR_CTIME)
                    && self
                        .inodes
                        .get(r.header.nodeid)
                        .is_some_and(|inode| inode.paths.is_empty())
                {
                    return match handle {
                        Some(handle) => Ok(self.attr_reply(
                            r.header.nodeid,
                            &handle.stat().await?,
                            Duration::ZERO,
                        )),
                        // fuse_flush_times ignores the attribute body.
                        None => Ok(vec![0; 104]),
                    };
                }
                if valid & times != 0
                    && valid & !(times | FATTR_FH | FATTR_CTIME) == 0
                    && self.workspace_metadata.is_some()
                    && !self.driver.has_utimens()
                    && self.driver.supports_set_times_with_stat()
                    && let Some((dev, ino)) =
                        self.inodes.get(r.header.nodeid).and_then(|node| node.key)
                    && let Ok(path) = self.read_path(r.header.nodeid)
                {
                    let (atime, mtime) = setattr_times(valid, r.body)?;
                    let target = PathGuard {
                        path: path.to_owned(),
                        identity: PathIdentity { dev, ino },
                    };
                    if let Some(stats) = self
                        .driver
                        .try_set_times_with_stat(
                            &target,
                            atime.map(time_millis).transpose()?,
                            mtime.map(time_millis).transpose()?,
                        )
                        .await?
                    {
                        if PathIdentity::from_stats(&stats) != Some(target.identity) {
                            return Err(FsError::new(ErrorCode::Eio));
                        }
                        self.remember_write_stat(r.header.nodeid, &stats);
                        return Ok(self.attr_reply(r.header.nodeid, &stats, WORKSPACE_CACHE_TTL));
                    }
                }
                if valid & 1 != 0 {
                    self.driver
                        .chmod(
                            self.inodes.require_path(r.header.nodeid)?,
                            u32_at(r.body, 68)? & 0o7777,
                        )
                        .await?;
                }
                if valid & 6 != 0 {
                    let path = self.inodes.require_path(r.header.nodeid)?;
                    let uid = if valid & 2 != 0 {
                        u32_at(r.body, 76)?
                    } else {
                        u32::MAX
                    };
                    let gid = if valid & 4 != 0 {
                        u32_at(r.body, 80)?
                    } else {
                        u32::MAX
                    };
                    match self.driver.lchown(path, uid, gid).await {
                        Err(error) if error.code == ErrorCode::Enosys => {
                            self.driver.chown(path, uid, gid).await?
                        }
                        result => result?,
                    }
                }
                if valid & 8 != 0 {
                    let size = u64_at(r.body, 16)?;
                    if let Some(handle) = &handle {
                        handle.truncate(size).await?;
                    } else {
                        self.driver
                            .truncate(self.inodes.require_path(r.header.nodeid)?, size)
                            .await?;
                    }
                }
                if valid & times != 0 {
                    let path = self.inodes.require_path(r.header.nodeid)?;
                    let (atime, mtime) = setattr_times(valid, r.body)?;
                    let current = if atime.is_none() || mtime.is_none() {
                        Some(stat_of(self.driver.as_ref(), path).await?)
                    } else {
                        None
                    };
                    let atime_ns = atime.unwrap_or_else(|| {
                        current
                            .as_ref()
                            .map_or(0, |s| i128::from(s.atime_ms) * 1_000_000)
                    });
                    let mtime_ns = mtime.unwrap_or_else(|| {
                        current
                            .as_ref()
                            .map_or(0, |s| i128::from(s.mtime_ms) * 1_000_000)
                    });
                    if self.driver.has_utimens() {
                        self.driver.utimens(path, atime_ns, mtime_ns, true).await?;
                    } else {
                        let atime = time_millis(atime_ns)?;
                        let mtime = time_millis(mtime_ns)?;
                        match self.driver.lutimes(path, atime, mtime).await {
                            Err(error) if error.code == ErrorCode::Enosys => {
                                self.driver.utimes(path, atime, mtime).await?
                            }
                            result => result?,
                        }
                    }
                }
                let stats = if let Some(handle) = handle {
                    handle.stat().await?
                } else {
                    stat_of(
                        self.driver.as_ref(),
                        self.inodes.require_path(r.header.nodeid)?,
                    )
                    .await?
                };
                Ok(self.attr_reply(r.header.nodeid, &stats, Duration::MAX))
            }
            38 => {
                self.destroy().await;
                Ok(vec![])
            }
            27 => {
                u32_at(r.body, 0)?;
                self.inodes.require_path(r.header.nodeid)?;
                let id = self.next_handle;
                self.next_handle += 1;
                self.directories.insert(id, (r.header.nodeid, None));
                let mut body = id.to_le_bytes().to_vec();
                body.extend([0; 8]);
                Ok(body)
            }
            29 => {
                self.require_directory_handle(u64_at(r.body, 0)?, r.header.nodeid)?;
                self.directories
                    .remove(&u64_at(r.body, 0)?)
                    .ok_or_else(|| FsError::new(ErrorCode::Ebadf))?;
                Ok(vec![])
            }
            28 | 44 => {
                let plus = r.header.opcode == 44;
                let fh = u64_at(r.body, 0)?;
                let start = usize::try_from(u64_at(r.body, 8)?)
                    .map_err(|_| FsError::new(ErrorCode::Einval))?;
                let budget = (u32_at(r.body, 16)? as usize).min(self.max_request);
                let entry_timeout = self.session_options.entry_timeout;
                let attr_timeout = self.session_options.attr_timeout;
                self.require_directory_handle(fh, r.header.nodeid)?;
                let (inode, snapshot) = self
                    .directories
                    .get_mut(&fh)
                    .ok_or_else(|| FsError::new(ErrorCode::Ebadf))?;
                let path = self.inodes.require_path(*inode)?;
                let fresh = start == 0 || snapshot.is_none();
                if fresh {
                    let key = self.inodes.get(*inode).and_then(|node| node.key);
                    let entries = directory_entries(
                        self.driver.as_ref(),
                        path,
                        self.session_options.flush_mechanism == FuseFlushMechanism::Noflush,
                        key,
                    )
                    .await?;
                    if let Some(cache) = &mut self.workspace_metadata {
                        cache.remember_listing(path, &entries);
                    }
                    *snapshot = Some(entries);
                }
                // Measure just the page that fits. A small directory can
                // receive a large budget, and the final page is often empty.
                let entries = snapshot.as_deref().unwrap();
                let pending = entries.get(start..).unwrap_or_default();
                let prefix = if plus { 128 } else { 0 };
                let mut bytes = 0;
                let mut longest = 0;
                let mut count = 0;
                for DirectoryEntry { name, .. } in pending {
                    let size = prefix + crate::protocol::dirent_size(name.len());
                    if size > budget - bytes {
                        break;
                    }
                    longest = longest.max(name.len());
                    bytes += size;
                    count += 1;
                }
                if count == 0 {
                    return Ok(Vec::new());
                }
                let parent = path.trim_end_matches('/');
                let mut child = String::with_capacity(parent.len() + 1 + longest);
                child.push_str(parent);
                child.push('/');
                let base = child.len();
                let mut body = Vec::with_capacity(bytes);
                for (index, DirectoryEntry { name, kind, stats }) in
                    pending[..count].iter().enumerate()
                {
                    let begin = body.len();
                    let (ino, kind) = if name == "." || name == ".." {
                        (*inode, *kind)
                    } else {
                        child.truncate(base);
                        child.push_str(name);
                        let attributes = match stats {
                            Some(stats) if fresh => {
                                if let Some(cache) = &mut self.workspace_metadata
                                    && entries.len().saturating_sub(2)
                                        > WORKSPACE_EAGER_LISTING_LIMIT
                                {
                                    cache.insert(&child, stats);
                                }
                                Ok((stats.clone(), Duration::MAX))
                            }
                            Some(stats) if !plus => Ok((stats.clone(), Duration::MAX)),
                            _ => match self
                                .workspace_metadata
                                .as_ref()
                                .and_then(|cache| cache.get(&child))
                            {
                                Some(hit) => Ok(hit),
                                None => stat_of(self.driver.as_ref(), &child)
                                    .await
                                    .map(|stats| (stats, Duration::MAX)),
                            },
                        };
                        match attributes {
                            Ok((stats, ttl)) => {
                                if plus {
                                    let id = self.inodes.bind(&child, &stats);
                                    self.inodes.acquire(id)?;
                                    Self::append_entry(
                                        &mut body,
                                        id,
                                        &stats,
                                        entry_timeout.min(ttl),
                                        attr_timeout.min(ttl),
                                    );
                                }
                                (
                                    if stats.ino > 0 {
                                        stats.ino
                                    } else {
                                        self.inodes.bind(&child, &stats)
                                    },
                                    (stats.mode & 0o170000) >> 12,
                                )
                            }
                            Err(_) => (0, *kind),
                        }
                    };
                    // Dot entries and names that vanished since the
                    // snapshot carry a zero entry_out and take no lookup.
                    body.resize(begin + prefix, 0);
                    body.extend(ino.to_le_bytes());
                    body.extend(((start + index + 1) as u64).to_le_bytes());
                    body.extend((name.len() as u32).to_le_bytes());
                    body.extend(kind.to_le_bytes());
                    body.extend(name.as_bytes());
                    body.resize(crate::protocol::dirent_align(body.len()), 0);
                }
                debug_assert_eq!(body.len(), bytes);
                Ok(body)
            }
            FUSE_STATFS => {
                let path = self
                    .inodes
                    .require_path(r.header.nodeid)
                    .unwrap_or("/")
                    .to_owned();
                let stats = self.driver.statfs(&path).await?;
                let block = if stats.block_size == 0 {
                    4096
                } else {
                    stats.block_size as u32
                };
                encode_wire_reply(
                    FUSE_STATFS,
                    &FuseReplyBody::Statfs(FuseKstatfs {
                        blocks: stats.blocks,
                        bfree: stats.blocks_free,
                        bavail: stats.blocks_available,
                        files: stats.files,
                        ffree: stats.files_free,
                        bsize: block,
                        namelen: NAME_MAX as u32,
                        frsize: block,
                    }),
                    self.protocol_context(),
                )
            }
            34 => {
                let stats = if let Some(handle) = self.metadata_handle(r.header.nodeid, None)? {
                    handle.stat().await?
                } else {
                    let path = self.read_path(r.header.nodeid)?;
                    // ACCESS follows symbolic links, falling back to lstat.
                    match self.driver.stat(path).await {
                        Err(error) if error.code == ErrorCode::Enosys => {
                            self.driver.lstat(path).await?
                        }
                        result => result?,
                    }
                };
                check_access(&stats, r.header.uid, r.header.gid, u32_at(r.body, 0)?)?;
                Ok(vec![])
            }
            FUSE_GETLK => {
                let request = Self::lock_request(r.body)?;
                self.file_handle(request.fh, r.header.nodeid)?;
                let lock = self.get_lock(request)?;
                encode_wire_reply(
                    FUSE_GETLK,
                    &FuseReplyBody::Lk(FuseLkOut { lk: lock }),
                    self.protocol_context(),
                )
            }
            FUSE_SETLK | FUSE_SETLKW => {
                let request = Self::lock_request(r.body)?;
                self.file_handle(request.fh, r.header.nodeid)?;
                self.set_lock(request, r.header.opcode == FUSE_SETLKW)?;
                Ok(vec![])
            }
            FUSE_INTERRUPT => {
                let target_unique = u64_at(r.body, 0)?;
                // The mount-free dispatcher deliberately has no in-flight
                // registry. The Linux pump handles valid interrupts
                // before dispatch and completes the original read.
                Err(FsError::new(ErrorCode::Eagain).with_message(format!(
                    "FUSE_INTERRUPT target {target_unique} is not safely cancellable"
                )))
            }
            FUSE_POLL => {
                // FsDriver has no readiness/poll capability yet. Keep this
                // operation explicitly unsupported after validating its
                // fixed wire body; libfuse treats ENOSYS as a successful
                // default poll result and will not keep sending POLL calls.
                Err(FsError::enosys("poll"))
            }
            FUSE_IOCTL => Err(FsError::enosys(crate::constants::opcode_name(FUSE_IOCTL))),
            FUSE_FALLOCATE | FUSE_LSEEK | FUSE_COPY_FILE_RANGE => {
                // These operations have no corresponding FsDriver capability
                // yet. Their wire bodies were validated before dispatch, so a
                // well-formed request receives an explicit unsupported result
                // without mutating handles, inodes, or backend contents.
                Err(FsError::enosys(crate::constants::opcode_name(
                    r.header.opcode,
                )))
            }
            20 => {
                let handle = self.file_handle(u64_at(r.body, 0)?, r.header.nodeid)?;
                if u32_at(r.body, 8)? & 1 != 0 {
                    handle.datasync().await?;
                } else {
                    handle.sync().await?;
                }
                Ok(vec![])
            }
            crate::FUSE_CREATE => {
                let create = self.parse_create(&r)?;
                self.invalidate_name(&create.path, false);
                let opened = self.open_create(&create).await?;
                self.finish_create(create, opened).await
            }
            FUSE_READLINK => {
                let path = self.inodes.require_path(r.header.nodeid)?.to_owned();
                let target = self.driver.readlink(&path).await?;
                encode_wire_reply(
                    FUSE_READLINK,
                    &FuseReplyBody::Readlink(FuseReadlinkOut { target }),
                    self.protocol_context(),
                )
            }
            6 => {
                let (name, rest) = string(r.body)?;
                let (target, _) = string(rest)?;
                let path = self.child(r.header.nodeid, name)?;
                self.invalidate_name(&path, false);
                self.driver.symlink(target, &path).await?;
                self.created_entry(&path, &r.header).await
            }
            9 => {
                let mode = u32_at(r.body, 0)? & 0o7777;
                let (name, _) = string(
                    r.body
                        .get(8..)
                        .ok_or_else(|| FsError::new(ErrorCode::Einval))?,
                )?;
                let path = self.child(r.header.nodeid, name)?;
                self.invalidate_name(&path, false);
                self.driver
                    .mkdir(
                        &path,
                        MkdirOptions {
                            recursive: false,
                            mode: Some(mode),
                        },
                    )
                    .await?;
                if let Some(cache) = &mut self.workspace_metadata {
                    cache.remember_directory(&path, std::iter::empty());
                }
                self.created_entry(&path, &r.header).await
            }
            10 | 11 => {
                let (name, _) = string(r.body)?;
                let path = self.child(r.header.nodeid, name)?;
                self.invalidate_name(&path, r.header.opcode == 11);
                if r.header.opcode == 10 {
                    self.driver.unlink(&path).await?;
                } else {
                    self.driver.rmdir(&path).await?;
                }
                self.inodes.unbind(&path);
                Ok(vec![])
            }
            12 | FUSE_RENAME2 => {
                if r.header.opcode == FUSE_RENAME2
                    && u32_at(r.body, 8)? & RENAME2_UNSUPPORTED_FLAGS != 0
                {
                    return Err(FsError::enosys("rename2"));
                }
                let parent = u64_at(r.body, 0)?;
                let names = if r.header.opcode == FUSE_RENAME2 {
                    &r.body[16..]
                } else {
                    &r.body[8..]
                };
                let (old, rest) = string(names)?;
                let (new, _) = string(rest)?;
                let from = self.child(r.header.nodeid, old)?;
                let to = self.child(parent, new)?;
                self.invalidate_name(&from, true);
                self.invalidate_name(&to, true);
                let pin = if from == to {
                    None
                } else {
                    self.pin_destination(&to).await
                };
                if let Err(error) = self.driver.rename(&from, &to).await {
                    if let Some((_, handle)) = pin {
                        let _ = handle.close().await;
                    }
                    return Err(error);
                }
                self.inodes.remap(&from, &to);
                if let Some((node, handle)) = pin {
                    self.replaced.insert(node, handle);
                }
                Ok(vec![])
            }
            13 => {
                let old = self.inodes.require_path(u64_at(r.body, 0)?)?.to_owned();
                let (name, _) = string(&r.body[8..])?;
                let path = self.child(r.header.nodeid, name)?;
                self.invalidate_name(&old, false);
                self.invalidate_name(&path, false);
                self.driver.link(&old, &path).await?;
                self.entry(&path).await
            }
            1 => {
                let (name, _) = string(r.body)?;
                let path = self.child(r.header.nodeid, name)?;
                let entry = if self
                    .workspace_metadata
                    .as_ref()
                    .is_some_and(|cache| cache.knows_missing(&path))
                {
                    Err(FsError::new(ErrorCode::Enoent))
                } else {
                    self.entry(&path).await
                };
                match entry {
                    Ok(body) => Ok(body),
                    Err(error)
                        if error.code == ErrorCode::Enoent
                            && !self.session_options.negative_timeout.is_zero() =>
                    {
                        let mut body = vec![0; 128];
                        Self::write_negative_timeout(
                            &mut body,
                            self.session_options.negative_timeout,
                        );
                        Ok(body)
                    }
                    Err(error) => Err(error),
                }
            }
            3 => {
                let handle = self.metadata_handle(
                    r.header.nodeid,
                    if u32_at(r.body, 0)? & 1 != 0 {
                        Some(u64_at(r.body, 8)?)
                    } else {
                        None
                    },
                )?;
                let (stats, ttl) = if let Some(handle) = handle {
                    (handle.stat().await?, Duration::MAX)
                } else {
                    let path = self.read_path(r.header.nodeid)?.to_owned();
                    self.workspace_stat(&path).await?
                };
                Ok(self.attr_reply(r.header.nodeid, &stats, ttl))
            }
            14 => {
                let flags = self.backend_open_flags(u32_at(r.body, 0)?);
                if flags.truncate {
                    self.invalidate_attrs(r.header.nodeid);
                }
                let handle = if flags == OpenFlags::READ_ONLY
                    && self.replaced.contains_key(&r.header.nodeid)
                    && self
                        .inodes
                        .get(r.header.nodeid)
                        .is_some_and(|node| node.paths.is_empty())
                {
                    None
                } else {
                    let path = if flags == OpenFlags::READ_ONLY {
                        self.read_path(r.header.nodeid)?
                    } else {
                        self.inodes.require_path(r.header.nodeid)?
                    };
                    Some(self.driver.open_flags(path, flags, 0o666).await?)
                };
                let id = self.next_handle;
                self.next_handle += 1;
                let plain_read = flags == OpenFlags::READ_ONLY && handle.is_some();
                self.register_handle(id, r.header.nodeid, handle);
                let mut body = vec![0; 16];
                body[..8].copy_from_slice(&id.to_le_bytes());
                body[8..12].copy_from_slice(&self.open_flags(plain_read).to_le_bytes());
                Ok(body)
            }
            15 | 16 => {
                if r.header.opcode == 16 {
                    self.invalidate_attrs(r.header.nodeid);
                }
                let handle = self.file_handle(u64_at(r.body, 0)?, r.header.nodeid)?;
                let offset = u64_at(r.body, 8)?;
                let size = u32_at(r.body, 16)? as usize;
                if size > self.max_request {
                    return Err(FsError::new(ErrorCode::Einval));
                }
                if r.header.opcode == 15 {
                    let mut body = vec![0; size];
                    let count = handle.read(&mut body, Some(offset)).await?;
                    if count > size {
                        return Err(FsError::new(ErrorCode::Eio));
                    }
                    body.truncate(count);
                    Ok(body)
                } else {
                    let data = r
                        .body
                        .get(40..40 + size)
                        .ok_or_else(|| FsError::new(ErrorCode::Einval))?;
                    let cache_stat = self.workspace_metadata.is_some() && !self.kernel_writeback();
                    let (body, stat) =
                        write_body(handle.as_ref(), data, offset, cache_stat).await?;
                    if let Some(stat) = stat {
                        self.remember_write_stat(r.header.nodeid, &stat);
                    }
                    Ok(Vec::from(body))
                }
            }
            18 => {
                let id = u64_at(r.body, 0)?;
                let lock_owner = u64_at(r.body, 16)?;
                self.file_handle(id, r.header.nodeid)?;
                let handle = self
                    .handles
                    .remove(&id)
                    .ok_or_else(|| FsError::new(ErrorCode::Ebadf))?;
                let node = handle.node;
                self.release_locks_for_node(node, lock_owner);
                if let Some(ids) = self.inode_handles.get_mut(&node) {
                    ids.retain(|entry| *entry != id);
                    if ids.is_empty() {
                        self.inode_handles.remove(&node);
                    }
                }
                self.release_pin(node).await;
                if let Some(owned) = handle.owned {
                    owned.release().await?;
                }
                Ok(vec![])
            }
            _ => Err(FsError::enosys("fuse")),
        }
    }

    pub async fn destroy(&mut self) {
        self.destroyed = true;
        self.locks.clear();
        self.directories.clear();
        self.inode_handles.clear();
        for handle in self
            .handles
            .drain()
            .filter_map(|(_, file)| file.owned)
            .chain(self.replaced.drain().map(|(_, handle)| handle))
        {
            let _ = handle.close().await;
        }
        self.inodes = InodeTable::new(self.session_options.use_driver_ino);
    }
}

#[cfg(test)]
mod handle_tests {
    use super::*;
    use mount_rs_memfs::MemoryFs;

    fn frame(opcode: u32, nodeid: u64, body: &[u8]) -> Vec<u8> {
        let mut bytes = crate::RequestHeader {
            len: (40 + body.len()) as u32,
            opcode,
            unique: 42,
            nodeid,
            uid: 0,
            gid: 0,
            pid: 0,
            total_extlen: 0,
        }
        .encode()
        .to_vec();
        bytes.extend_from_slice(body);
        bytes
    }

    #[tokio::test]
    async fn workspace_timestamp_writeback_does_not_touch_a_replacement() {
        use crate::constants::{FATTR_CTIME, FATTR_MTIME, FUSE_SETATTR};

        let fs = Arc::new(MemoryFs::empty());
        let mut options = FuseSessionOptions::default();
        options.init.flags |= crate::constants::FUSE_WRITEBACK_CACHE;
        let mut session = FuseSession::with_options(fs.clone(), options);
        let init: Vec<u8> = [7u32, 41, 65536, u32::MAX, u32::MAX]
            .into_iter()
            .flat_map(u32::to_le_bytes)
            .collect();
        session.handle(&frame(26, 0, &init)).await.unwrap().unwrap();
        fs.write_file("/file", b"old").await.unwrap();
        let node = session
            .inodes
            .bind("/file", &fs.lstat("/file").await.unwrap());
        session.inodes.unbind("/file");
        fs.unlink("/file").await.unwrap();
        fs.write_file("/file", b"replacement").await.unwrap();
        let replacement = fs.lstat("/file").await.unwrap();
        let mut body = [0u8; 88];
        body[..4].copy_from_slice(&(FATTR_MTIME | FATTR_CTIME).to_le_bytes());
        body[40..48].copy_from_slice(&123u64.to_le_bytes());
        let reply = session
            .handle(&frame(FUSE_SETATTR, node, &body))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reply.len(), 16 + 104);
        assert_eq!(&reply[4..8], &[0; 4]);
        assert_eq!(fs.lstat("/file").await.unwrap(), replacement);
    }

    #[test]
    fn reply_reuses_only_the_exact_prefix_or_owns_the_fallback() {
        use std::borrow::Cow;
        let body = b"short";
        let unique = u64::MAX - 1;
        let expected = crate::protocol::encode_reply(unique, body).unwrap();
        for capacity in [0, expected.len() - 1, expected.len(), expected.len() + 18] {
            let mut frame = vec![0xa5; capacity];
            let reply = SessionReply::success(unique, body.to_vec()).unwrap();
            let wire = reply.encode(&mut frame);
            assert_eq!(wire.as_ref(), expected);
            assert_eq!(matches!(wire, Cow::Borrowed(_)), capacity >= expected.len());
            let filled = if capacity >= expected.len() {
                expected.len()
            } else {
                0
            };
            assert!(frame[filled..].iter().all(|&b| b == 0xa5));
        }
    }

    #[tokio::test]
    async fn serial_replies_do_not_expose_previous_frames() {
        use std::borrow::Cow;
        let mut session = FuseSession::new(Arc::new(MemoryFs::empty()));
        let init: Vec<u8> = [7u32, 41, 65536, u32::MAX, u32::MAX]
            .into_iter()
            .flat_map(u32::to_le_bytes)
            .collect();
        let mut receive = [0xa5; 512];
        for (index, message) in [
            frame(26, 0, &init),
            frame(crate::FUSE_GETATTR, 1, &[]),
            frame(crate::FUSE_LOOKUP, 1, b"absent\0"),
            frame(FUSE_FORGET, 1, &[]),
        ]
        .into_iter()
        .enumerate()
        {
            receive[..message.len()].copy_from_slice(&message);
            let request = session.decode(&receive[..message.len()]).unwrap();
            let reply = session.handle_request(request).await.unwrap();
            if index == 3 {
                assert!(reply.is_none());
                assert!(session.take_last_error().is_none());
                continue;
            }
            let bytes = reply.unwrap().encode(&mut receive);
            assert!(matches!(bytes, Cow::Borrowed(_)));
            if index == 0 {
                let header = crate::protocol::decode_out_header(&bytes).unwrap();
                assert_eq!(header.len as usize, bytes.len());
                assert!(bytes.len() > crate::OUT_HEADER_SIZE);
                assert_eq!((header.unique, header.error), (42, 0));
            } else {
                let code = if index == 1 {
                    ErrorCode::Einval
                } else {
                    ErrorCode::Enoent
                };
                assert_eq!(bytes.as_ref(), error_reply(42, code));
                assert_eq!(session.take_last_error().unwrap().code, code);
            }
        }
    }

    #[tokio::test]
    async fn last_lookup_and_last_release_close_the_pinned_file_in_either_order() {
        for first in [
            FUSE_FORGET,
            crate::constants::FUSE_RELEASE,
            crate::constants::FUSE_DESTROY,
        ] {
            let fs = Arc::new(MemoryFs::empty());
            fs.open("/old", "w", 0o644)
                .await
                .unwrap()
                .close()
                .await
                .unwrap();
            let mut session = FuseSession::new(fs.clone());
            let init: Vec<u8> = [7u32, 41, 65536, u32::MAX, u32::MAX]
                .into_iter()
                .flat_map(u32::to_le_bytes)
                .collect();
            session.handle(&frame(26, 0, &init)).await.unwrap();
            let id = session
                .inodes
                .bind("/old", &fs.lstat("/old").await.unwrap());
            session.inodes.acquire(id).unwrap();
            let (_, handle) = session.pin_destination("/old").await.unwrap();
            session.inodes.unbind("/old");
            session.replaced.insert(id, handle.clone());
            session.register_handle(7, id, None);
            let mut body = [0; 24];
            body[..8].copy_from_slice(&7u64.to_le_bytes());
            let release = frame(crate::constants::FUSE_RELEASE, id, &body);
            if first == crate::constants::FUSE_DESTROY {
                session.destroy().await;
            } else if first == FUSE_FORGET {
                session.forget(id, 1).await;
                handle.stat().await.unwrap();
                session.handle(&release).await.unwrap();
            } else {
                session.handle(&release).await.unwrap();
                handle.stat().await.unwrap();
                session.forget(id, 1).await;
            }
            assert!(session.replaced.is_empty());
            assert_eq!(handle.stat().await.unwrap_err().code, ErrorCode::Ebadf);
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn prepared_read_sends_only_the_returned_prefix_or_errno() {
        let fs = MemoryFs::empty();
        let handle = fs.open("/data", "w+", 0o644).await.unwrap();
        handle.write(b"abcde", None).await.unwrap();
        let read = |offset, size| PreparedRead {
            unique: 1234,
            handle: handle.clone(),
            offset,
            size,
        };
        for (offset, size, data) in [
            (0, 5, b"abcde".as_slice()),
            (1, 3, b"bcd"),
            (3, 128 * 1024, b"de"),
            (5, 4096, b""),
            (0, 0, b""),
        ] {
            assert_eq!(
                read(offset, size).reply().await,
                crate::protocol::encode_reply(1234, data).unwrap()
            );
        }
        handle.close().await.unwrap();
        assert_eq!(
            read(0, 4096).reply().await,
            error_reply(1234, ErrorCode::Ebadf)
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn prepared_read_rejects_a_foreign_live_handle() {
        let fs = Arc::new(MemoryFs::empty());
        for path in ["/one", "/two"] {
            let handle = fs.open(path, "w", 0o644).await.unwrap();
            handle.close().await.unwrap();
        }
        let mut session = FuseSession::new(fs.clone());
        let init: Vec<u8> = [7u32, 41, 65536, u32::MAX, u32::MAX]
            .into_iter()
            .flat_map(u32::to_le_bytes)
            .collect();
        session.handle(&frame(26, 0, &init)).await.unwrap().unwrap();
        let one = session
            .inodes
            .bind("/one", &fs.lstat("/one").await.unwrap());
        let two = session
            .inodes
            .bind("/two", &fs.lstat("/two").await.unwrap());
        let two_handle = fs.open("/two", "r", 0).await.unwrap();
        session.register_handle(9, two, Some(two_handle));
        let mut read = [0; 40];
        read[..8].copy_from_slice(&9u64.to_le_bytes());
        read[16..20].copy_from_slice(&1u32.to_le_bytes());

        let foreign = frame(FUSE_READ, one, &read);
        let correct = frame(FUSE_READ, two, &read);
        let foreign = session.decode(&foreign).unwrap();
        let correct = session.decode(&correct).unwrap();
        assert!(session.prepare_read(&foreign).is_none());
        assert!(session.prepare_read(&correct).is_some());
    }
}
