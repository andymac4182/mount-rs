use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::error::{FsError, Result};
use crate::path::normalize_path;
use crate::types::{Capabilities, DirEntry, MkdirOptions, Stats, StatsFs};

/// Request for an exclusive create in a privately mounted workspace.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateEntryRequest {
    pub path: String,
    pub flags: crate::OpenFlags,
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
}

impl CreateEntryRequest {
    pub fn parent(&self) -> Option<&str> {
        let (parent, name) = self.path.rsplit_once('/')?;
        if name.is_empty() {
            return None;
        }
        Some(if parent.is_empty() { "/" } else { parent })
    }
}

pub type CreatedEntry = (Arc<dyn FileHandle>, Stats);

pub struct CreatedEntries {
    pub entries: Vec<Result<Option<CreatedEntry>>>,
    pub parents: BTreeMap<String, Stats>,
}

/// Stable backend identity captured when a transport first bound a handle.
/// An inode value of zero cannot guard an operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PathIdentity {
    pub dev: u64,
    pub ino: u64,
}

impl PathIdentity {
    pub fn from_stats(stats: &Stats) -> Option<Self> {
        (stats.ino != 0).then_some(Self {
            dev: stats.dev,
            ino: stats.ino,
        })
    }

    /// Parse the `dev:ino` key retained by an opaque file-handle table.
    pub fn parse_backend_key(key: &str) -> Option<Self> {
        let (dev, ino) = key.split_once(':')?;
        let identity = Self {
            dev: dev.parse().ok()?,
            ino: ino.parse().ok()?,
        };
        (identity.ino != 0).then_some(identity)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PathGuard {
    pub path: String,
    pub identity: PathIdentity,
}

/// What the caller observed at a name before starting a guarded operation.
/// `Any` is appropriate when the wire request names an entry without a prior
/// lookup. `Absent` and `Identity` prevent a later replacement from being
/// mistaken for the observed entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ObservedEntry {
    Any,
    Absent,
    Identity(PathIdentity),
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GuardedSetattr {
    pub mode: Option<u32>,
    pub uid: Option<u32>,
    pub gid: Option<u32>,
    pub size: Option<u64>,
    pub atime_ms: Option<i64>,
    pub mtime_ms: Option<i64>,
    /// Compare the exact backend change time within the mutation boundary.
    pub expected_ctime_ms: Option<i64>,
}

/// Handle-derived namespace operations. A driver with durable shared writers
/// must check every guard within the same backend commit as the mutation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum GuardedMutation {
    Setattr {
        target: PathGuard,
        change: GuardedSetattr,
    },
    Open {
        parent: PathGuard,
        name: String,
        observed: ObservedEntry,
        flags: crate::OpenFlags,
        mode: u32,
    },
    Mkdir {
        parent: PathGuard,
        name: String,
        mode: u32,
    },
    Symlink {
        parent: PathGuard,
        name: String,
        target: String,
    },
    Mknod {
        parent: PathGuard,
        name: String,
        mode: u32,
        dev: u64,
    },
    Unlink {
        parent: PathGuard,
        name: String,
        entry: ObservedEntry,
    },
    Rmdir {
        parent: PathGuard,
        name: String,
        entry: ObservedEntry,
    },
    Rename {
        from_parent: PathGuard,
        from_name: String,
        source: ObservedEntry,
        to_parent: PathGuard,
        to_name: String,
        destination: ObservedEntry,
    },
    Link {
        source: PathGuard,
        to_parent: PathGuard,
        to_name: String,
        destination: ObservedEntry,
    },
}

pub enum GuardedMutationResult {
    Applied,
    Created(PathIdentity),
    Opened {
        handle: Arc<dyn FileHandle>,
        identity: PathIdentity,
    },
}

/// Handle-derived reads. Each driver checks the original handle identity and
/// returns its answer from the same namespace snapshot. Names in `Lookup`
/// refer to children of the guarded directory, including `.` and `..`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum GuardedRead {
    Stat {
        target: PathGuard,
    },
    Lookup {
        parent: PathGuard,
        name: String,
    },
    Readdir {
        directory: PathGuard,
        max_entries: usize,
    },
    Readlink {
        target: PathGuard,
    },
}

/// A directory child and its nofollow attributes from one guarded snapshot.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GuardedDirectoryEntry {
    pub name: String,
    pub stats: Stats,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum GuardedReadResult {
    Stat(Stats),
    Lookup {
        parent: Stats,
        child: Stats,
    },
    Directory {
        stats: Stats,
        entries: Vec<GuardedDirectoryEntry>,
    },
    Readlink {
        stats: Stats,
        target: String,
    },
}

/// An immutable portion of an owned allocation. Cloning the range shares
/// the bytes, including across a queued write or a later file replacement.
#[derive(Clone)]
pub struct ReadRange {
    owner: Arc<dyn AsRef<[u8]> + Send + Sync>,
    range: std::ops::Range<usize>,
    retained: usize,
}

impl ReadRange {
    /// Keep `len` bytes starting at `offset`. Account for spare capacity,
    /// including space left by a truncate.
    pub fn new(owner: Arc<Vec<u8>>, offset: usize, len: usize) -> Option<Self> {
        let retained = owner.capacity();
        Self::from_shared(owner, offset, len, retained)
    }

    /// Share a custom owner without copying or allocating a wrapper.
    /// Its slice must remain immutable and stable for the entire lifetime
    /// of this range. Supply the full backing buffer capacity, which may
    /// exceed the number of initialized bytes.
    pub fn from_shared(
        owner: Arc<dyn AsRef<[u8]> + Send + Sync>,
        offset: usize,
        len: usize,
        retained: usize,
    ) -> Option<Self> {
        let end = offset.checked_add(len)?;
        let available = owner.as_ref().as_ref().len();
        if end > available || retained < available {
            return None;
        }
        Some(Self {
            owner,
            range: offset..end,
            retained,
        })
    }

    /// Number of bytes available in this range.
    #[inline]
    pub fn len(&self) -> usize {
        self.range.len()
    }

    /// Whether this range contains no data.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.range.is_empty()
    }

    /// Bytes in the entire backing buffer kept alive by this range.
    pub fn retained_bytes(&self) -> usize {
        self.retained
    }
}

impl AsRef<[u8]> for ReadRange {
    fn as_ref(&self) -> &[u8] {
        &self.owner.as_ref().as_ref()[self.range.clone()]
    }
}

impl std::ops::Deref for ReadRange {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        self.as_ref()
    }
}

impl std::fmt::Debug for ReadRange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadRange")
            .field("len", &self.range.len())
            .field("retained", &self.retained)
            .finish()
    }
}

/// An open file handle. The buffer passed to `read` is owned by the caller;
/// `position == None` uses and advances the handle cursor, while `Some` is an
/// explicit positional operation.
#[async_trait]
pub trait FileHandle: Send + Sync {
    fn fd(&self) -> Option<u64> {
        None
    }
    /// Try a positional read and fresh nofollow attributes from the same
    /// open regular file. Only use when the driver opts in via
    /// [`FsDriver::supports_live_handle_attributes`].
    ///
    /// On a hit call `receive` once with at most `limit` bytes and the
    /// post-read attributes, even on an empty read. Do not advance the
    /// cursor. Do not wait for I/O or hold an exclusive guard across
    /// the callback. On a miss do nothing so the caller can use the async
    /// path. Decline closed handles, pinned versions and final symlinks.
    fn try_visit_read_at(
        &self,
        _path: &str,
        _position: u64,
        _limit: usize,
        _receive: &mut dyn FnMut(&[u8], &Stats),
    ) {
    }

    /// Try one live positional read into storage owned by the caller.
    /// The same nofollow and driver opt-in rules as
    /// [`Self::try_visit_read_at`] apply. Return the number of bytes
    /// initialized at the start of `output`, at most its length, and the
    /// corresponding post-read attributes. Do not wait, move the cursor
    /// or change the output or the file on a miss.
    fn try_read_into_at_with_stat(
        &self,
        _path: &str,
        _position: u64,
        _output: &mut [u8],
    ) -> Option<(usize, Stats)> {
        None
    }

    /// Try a positional read backed by an immutable, independently owned
    /// range. Report the actual backing capacity, limit bytes returned to
    /// `limit` and leave the cursor untouched. The nofollow path, returned
    /// bytes and post-read attributes must describe the same open live file.
    /// Do not wait for I/O or change state on a miss. Callers must check
    /// [`FsDriver::supports_live_handle_attributes`] first.
    fn try_read_range_at_with_stat(
        &self,
        _path: &str,
        _position: u64,
        _limit: usize,
    ) -> Option<(ReadRange, Stats)> {
        None
    }

    /// Try a fresh nofollow metadata observation of `path` when it still
    /// names this open regular file. Same restrictions as
    /// [`Self::try_visit_read_at`], without reading or updating atime.
    fn try_live_stat(&self, _path: &str) -> Option<Stats> {
        None
    }

    async fn read(&self, buffer: &mut [u8], position: Option<u64>) -> Result<usize>;
    async fn write(&self, buffer: &[u8], position: Option<u64>) -> Result<usize>;
    /// Write and optionally return attributes of the same open inode after
    /// the write. The default performs only the write.
    async fn write_with_stat(
        &self,
        buffer: &[u8],
        position: u64,
    ) -> Result<(usize, Option<Stats>)> {
        self.write(buffer, Some(position))
            .await
            .map(|count| (count, None))
    }
    /// Should a transport keep polling an in-flight [write](Self::write)
    /// after losing a client, within the original request deadline?
    /// Opt in when a write can publish metadata and cancellation would
    /// leave its outcome unknown. Other handles can be closed promptly
    /// even if a staging write is blocked. Wrappers must forward this.
    fn write_requires_completion(&self) -> bool {
        false
    }
    async fn stat(&self) -> Result<Stats>;
    /// Start a download on a private read-only handle. A driver returning
    /// `Some` binds the returned metadata, content tag and subsequent reads
    /// to the same file version until close. Repeated calls keep that version.
    /// Ordinary handles stay live unless the caller requests this explicitly.
    /// This does not extend a lease or override fencing. Drivers without
    /// versioned reads return `None` and retain their usual handle semantics.
    /// Wrappers must forward this to the handle they wrap.
    async fn pin_read_version(&self) -> Result<Option<Stats>> {
        Ok(None)
    }
    /// An opaque tag for the bytes this handle would read now: two tags
    /// for the same file are equal only if the bytes are. `None` when the
    /// driver keeps nothing that identifies content, and callers fall back
    /// to metadata. Wrappers must forward this to the handle they wrap.
    async fn content_tag(&self) -> Result<Option<String>> {
        Ok(None)
    }
    async fn truncate(&self, length: u64) -> Result<()>;
    async fn sync(&self) -> Result<()> {
        Ok(())
    }
    async fn datasync(&self) -> Result<()> {
        Ok(())
    }
    async fn close(&self) -> Result<()>;

    /// Release a transport-owned handle whose close result has no caller.
    /// A workspace may queue this release and drain it before handoff.
    async fn release(&self) -> Result<()> {
        self.close().await
    }
}

/// A whole-file replacement whose bytes are supplied as they arrive, begun
/// with [`FsDriver::begin_file_write`].
///
/// Nothing is visible at the target until [`StreamedFileWrite::commit`]
/// returns: readers, other writers and a restart see the previous content
/// until then and the complete new content after, never a prefix. Dropping
/// the write without committing it abandons it and leaves the target as it
/// was. Space the driver used for an abandoned write is reclaimed as it
/// reclaims any other unreferenced data.
#[async_trait]
pub trait StreamedFileWrite: Send {
    /// Append the next bytes of the new content.
    async fn write(&mut self, data: &[u8]) -> Result<()>;

    /// Append a logical zero range without writing its bytes.
    async fn write_hole(&mut self, _length: u64) -> Result<()> {
        Err(FsError::enotsup("sparse streamed write"))
    }

    /// Replace the target with everything written, in one step, and return
    /// its length. Returns only once the new content is as durable as the
    /// driver makes anything. A commit that is dropped part-way has
    /// published or not, as the driver got to it.
    async fn commit(self: Box<Self>) -> Result<u64>;
}

/// A complete regular file from one committed version, ready to return
/// without a live handle. The content tag has the same meaning as
/// [`FileHandle::content_tag`].
#[derive(Debug)]
pub struct FileReadSnapshot {
    pub stats: Stats,
    pub content_tag: Option<String>,
    pub bytes: Vec<u8>,
}

/// A snapshot whose bytes are held by their immutable cache entries.
/// The blocks, in order, cover the file exactly.
#[derive(Debug)]
pub struct CachedFileSnapshot {
    pub stats: Stats,
    pub content_tag: Option<String>,
    pub bytes: Vec<crate::storage::SharedBlock>,
}

/// Atomic whole-file replacements with a version-specific receipt.
/// A successful call returns the opaque, unquoted content tag for
/// exactly the bytes this call committed, even if a later replacement
/// is visible by the time the caller receives the reply.
#[async_trait]
pub trait TaggedFileWriter: Send + Sync {
    /// Whether a caller may overlap unconditional replacements of
    /// one path. Keep them serialized by default, for example if
    /// the drive may have space for only one replacement at a time.
    fn overlap_replacements(&self) -> bool {
        false
    }

    /// Follow the same rules as [`FsDriver::write_file_owned`]. The
    /// returned tag must agree with [`FsDriver::content_tag`] for
    /// this version. A lookup after publication is insufficient.
    async fn write_file_tagged(&self, path: &str, data: Vec<u8>) -> Result<String>;
}

/// The async filesystem driver contract shared by every backend.
#[async_trait]
pub trait FsDriver: Send + Sync {
    fn capabilities(&self) -> Capabilities;

    /// Can a kernel skip its implicit close-time flush for a plain
    /// read-only open? Reads must leave no pending data, attributes or lock
    /// work that needs a flush. The transport still retires every handle
    /// and must honor explicit sync requests, even on read-only handles.
    /// Wrappers with their own close-time work must leave this disabled.
    fn supports_clean_read_close(&self) -> bool {
        false
    }

    /// Can this driver's handles attest a live path and return exactly the
    /// metadata that [`Self::lstat`] would report? Wrappers which expose
    /// another driver's handles must leave this off unless they preserve
    /// the same namespace, checks and attributes on both operations.
    fn supports_live_handle_attributes(&self) -> bool {
        false
    }

    /// May a transport use [`FileHandle::stat`] for a file after its
    /// name is gone? The descriptor must preserve the driver's view of
    /// the file, including inode identity and mapped attributes. Wrappers
    /// that translate path metadata but return raw handles must decline.
    /// This does not enable synchronous reads or require an inode index.
    fn supports_detached_handle_attributes(&self) -> bool {
        false
    }

    /// Whether this driver can commit handle identity checks atomically with
    /// the corresponding namespace mutation.
    fn supports_guarded_mutations(&self) -> bool {
        false
    }

    /// Whether this driver can check handle identity and produce an entire
    /// handle-derived read response from one namespace snapshot.
    fn supports_guarded_reads(&self) -> bool {
        false
    }

    /// Whether this driver's inode numbers remain unique for its lifetime.
    /// Transports may retain a temporarily nameless handle's identity only
    /// when a later object cannot reuse that inode number.
    fn stable_inode_ids(&self) -> bool {
        false
    }

    /// Whether this filesystem can still serve requests, answered from
    /// state already in memory: no I/O and no waiting. A driver that fails
    /// closed (for example after losing its writer lease) returns the error
    /// its operations now return, so a readiness probe can take the process
    /// out of rotation. Wrappers must forward this to the driver they wrap.
    fn health(&self) -> Result<()> {
        Ok(())
    }

    /// Whether [`FsDriver::write_file`] replaces the file in one step, so
    /// that readers, concurrent writers and a crash see either the previous
    /// content or the new content and never a mixture or a prefix, and
    /// returns only once the new content is as durable as this driver makes
    /// anything. The default open/write/close implementation is not: callers
    /// that need an atomic replace must write a sibling and rename it.
    /// Wrappers must forward this to the driver they wrap.
    fn write_file_is_atomic(&self) -> bool {
        false
    }

    /// Optional support for returning the committed content tag.
    /// Wrappers that change permissions, limits or tags must enforce
    /// those same rules here or leave this disabled.
    fn tagged_file_writer(&self) -> Option<&dyn TaggedFileWriter> {
        None
    }

    /// Begin replacing the regular file at `path` (created if absent) with
    /// content supplied as it arrives, with the guarantees of
    /// [`StreamedFileWrite`]. `None` means this driver has no such path; the
    /// caller writes a sibling and renames it instead. The target is checked
    /// again when the write commits. Follow a final symlink like
    /// `write_file`, preserving the link. A driver that cannot do this
    /// can return `None` for that path. Wrappers must forward this to the
    /// driver they wrap.
    async fn begin_file_write(&self, _path: &str) -> Result<Option<Box<dyn StreamedFileWrite>>> {
        Ok(None)
    }

    async fn guarded_mutation(&self, _request: GuardedMutation) -> Result<GuardedMutationResult> {
        Err(crate::error::FsError::enotsup("guarded mutation"))
    }

    async fn guarded_read(&self, _request: GuardedRead) -> Result<GuardedReadResult> {
        Err(crate::error::FsError::enotsup("guarded read"))
    }

    /// Establish a filesystem-wide persistence barrier.
    ///
    /// Volatile drivers have nothing to flush and therefore succeed by
    /// default. A driver that advertises durable writes must override this
    /// method with its backend-specific durability operation; otherwise the
    /// caller receives the same explicit unsupported result used by the
    /// transport contract instead of a false durability acknowledgement.
    async fn syncfs(&self) -> Result<()> {
        if self.capabilities().durable_writes {
            Err(crate::error::FsError::enosys("syncfs"))
        } else {
            Ok(())
        }
    }

    async fn stat(&self, path: &str) -> Result<Stats>;
    /// Metadata and content tag for one file representation, following
    /// symbolic links. Drivers with content tags should resolve both in
    /// one snapshot. The default combines the existing calls and cannot
    /// guarantee that for a concurrent rewrite. Wrappers should forward it.
    async fn stat_with_content_tag(&self, path: &str) -> Result<(Stats, Option<String>)> {
        let stats = self.stat(path).await?;
        let tag = if stats.is_file() {
            self.content_tag(path).await?
        } else {
            None
        };
        Ok((stats, tag))
    }
    /// [`FileHandle::content_tag`] for the file `path` names, following
    /// symbolic links. Wrappers must forward this to the driver they wrap.
    async fn content_tag(&self, _path: &str) -> Result<Option<String>> {
        Ok(None)
    }
    async fn lstat(&self, _path: &str) -> Result<Stats> {
        Err(crate::error::FsError::enosys("lstat"))
    }
    async fn statfs(&self, _path: &str) -> Result<StatsFs> {
        Err(crate::error::FsError::enosys("statfs"))
    }
    async fn readdir(&self, path: &str) -> Result<Vec<DirEntry>>;
    /// Enumerate at most `max_entries` directory entries.
    ///
    /// HTTP and other remotely reachable adapters must use this method or
    /// [`FsDriver::readdir_page_bounded`] before serializing a directory
    /// response. Drivers that cannot enforce the
    /// bound at their enumeration boundary fail closed instead of falling back
    /// to [`FsDriver::readdir`], which may materialize an unbounded listing.
    async fn readdir_bounded(&self, _path: &str, _max_entries: usize) -> Result<Vec<DirEntry>> {
        Err(crate::error::FsError::enotsup("scandir"))
    }
    /// Return a page in byte order and whether more matching names follow.
    /// Enforce the whole directory bound before any filtering, even if a
    /// cursor would skip all entries. The default preserves the driver's
    /// bounded enumeration. Drivers with resident names can instead select
    /// references first and construct metadata only for this page.
    async fn readdir_page_bounded(
        &self,
        path: &str,
        max_entries: usize,
        page: DirectoryPage<'_>,
    ) -> Result<(Vec<DirEntry>, bool)> {
        let entries = self.readdir_bounded(path, max_entries).await?;
        Ok(page.select(entries, |entry| &entry.name))
    }
    /// Retain a regular file for a read-only OPEN arriving after a namespace
    /// replacement. Only return a handle to the observed object, independent
    /// of future path resolution. Never follow a final symlink. Return None
    /// when this driver cannot pin the lookup. A pin does not freeze the
    /// contents of the file against writes through other open handles.
    async fn open_lookup_read(
        &self,
        path: &str,
        expected: PathIdentity,
    ) -> Result<Option<Arc<dyn FileHandle>>> {
        if expected.ino == 0 || !self.stable_inode_ids() || !self.supports_guarded_mutations() {
            return Ok(None);
        }
        let Some((parent, name)) = path.rsplit_once('/') else {
            return Ok(None);
        };
        let target = self.lstat(path).await?;
        if !target.is_file() || PathIdentity::from_stats(&target) != Some(expected) {
            return Ok(None);
        }
        let parent = if parent.is_empty() { "/" } else { parent };
        let Some(identity) = PathIdentity::from_stats(&self.lstat(parent).await?) else {
            return Ok(None);
        };
        let request = GuardedMutation::Open {
            parent: PathGuard {
                path: parent.to_owned(),
                identity,
            },
            name: name.to_owned(),
            observed: ObservedEntry::Identity(expected),
            flags: crate::OpenFlags::READ_ONLY,
            mode: 0,
        };
        let GuardedMutationResult::Opened { handle, identity } =
            self.guarded_mutation(request).await?
        else {
            return Ok(None);
        };
        if identity != expected {
            handle.close().await?;
            return Ok(None);
        }
        Ok(Some(handle))
    }

    async fn open(&self, path: &str, flags: &str, mode: u32) -> Result<Arc<dyn FileHandle>>;

    /// Optionally open a file and assign ownership as part of its creation.
    /// The caller must supply trusted IDs. A component of `u32::MAX` keeps
    /// the default. Apply the IDs only to a newly created inode. An existing
    /// file retains its owner, even on truncate. All other open semantics
    /// match [`Self::open_flags`]. Return `None` without side effects if
    /// unsupported. Errors are final and must not trigger a second open.
    async fn try_open_with_create_owner(
        &self,
        _path: &str,
        _flags: crate::OpenFlags,
        _mode: u32,
        _uid: u32,
        _gid: u32,
    ) -> Result<Option<Arc<dyn FileHandle>>> {
        Ok(None)
    }

    /// Distinct exclusive creates can be submitted concurrently, with each
    /// creation and its returned attributes bound atomically to one handle.
    fn supports_parallel_create_entries(&self) -> bool {
        false
    }

    /// Create an exclusive entry and return attributes from its opened handle.
    /// A driver that cannot combine the operations returns None without opening.
    async fn try_create_entry(
        &self,
        _path: &str,
        _flags: crate::OpenFlags,
        _mode: u32,
        _uid: u32,
        _gid: u32,
    ) -> Result<Option<(Arc<dyn FileHandle>, Stats)>> {
        Ok(None)
    }

    /// Create independent exclusive entries and observe parent attributes only
    /// after all creates have finished. A missing result for an entry requests
    /// ordinary open fallback. An unsupported batch returns None before any
    /// mutation. Errors may have side effects and must never be replayed.
    async fn try_create_entries(
        &self,
        _requests: &[CreateEntryRequest],
    ) -> Result<Option<CreatedEntries>> {
        Ok(None)
    }

    /// Atomically update selected timestamps and return the new attributes of
    /// the guarded inode. An omitted time is preserved. Drivers return None
    /// without mutation when unsupported. Errors must never trigger a retry
    /// through an unguarded operation.
    fn supports_set_times_with_stat(&self) -> bool {
        false
    }

    async fn try_set_times_with_stat(
        &self,
        _target: &PathGuard,
        _atime_ms: Option<i64>,
        _mtime_ms: Option<i64>,
    ) -> Result<Option<Stats>> {
        Ok(None)
    }

    /// Open using decoded flags. Transports decode their own flag namespace.
    async fn open_flags(
        &self,
        path: &str,
        flags: crate::OpenFlags,
        mode: u32,
    ) -> Result<Arc<dyn FileHandle>> {
        for name in ["r", "r+", "w", "wx", "w+", "wx+", "a", "ax", "a+", "ax+"] {
            if crate::OpenFlags::parse(name, path)? == flags {
                return self.open(path, name, mode).await;
            }
        }
        Err(crate::FsError::enotsup("open").with_path(path))
    }

    /// Like [`Self::read_file_snapshot`], with the same admission, freshness
    /// and length checks. Serve from immutable resident blocks without
    /// waiting for I/O. Callers may still have the blocks after eviction.
    /// Use None to take the ordinary snapshot or handle path.
    fn try_cached_file_snapshot(
        &self,
        _path: &str,
        _max_bytes: usize,
    ) -> Result<Option<CachedFileSnapshot>> {
        Ok(None)
    }

    /// Optionally read a small regular file and its metadata in one
    /// operation. Return `None` to use the ordinary stat and handle path.
    /// Implementations must respect normal read admission and freshness,
    /// check the limit before allocating, return exactly `stats.size`
    /// bytes and finish all cleanup before returning `Some`.
    async fn read_file_snapshot(
        &self,
        _path: &str,
        _max_bytes: usize,
    ) -> Result<Option<FileReadSnapshot>> {
        Ok(None)
    }

    /// Read a complete file to EOF, including close. A remote driver may
    /// combine the open and first reads into one request.
    async fn read_file(&self, path: &str) -> Result<Vec<u8>> {
        let handle = self.open(path, "r", 0).await?;
        read_file_from_handle(handle, path, Vec::new()).await
    }

    /// Replace a complete file through the driver's most efficient safe
    /// path. Drivers that do not have an atomic whole-file implementation use
    /// the ordinary open/write/close sequence. A specialized implementation
    /// must acknowledge only after immutable bytes are durable and the
    /// namespace publication is fenced and durable.
    async fn write_file(&self, path: &str, data: &[u8]) -> Result<()> {
        write_file_through_handle(self, path, data).await
    }

    /// The same operation as [`Self::write_file`] with ownership
    /// of the payload. A driver may hand the allocation to a write
    /// queue or cache. The default delegates to the borrowed method.
    async fn write_file_owned(&self, path: &str, data: Vec<u8>) -> Result<()> {
        self.write_file(path, &data).await
    }

    /// Creates a directory, returning the first created path for recursive
    /// creation, or `None` when a non-recursive call succeeds or a recursive
    /// call creates nothing. Existing non-recursive targets return `EEXIST`.
    async fn mkdir(&self, _path: &str, _options: MkdirOptions) -> Result<Option<String>> {
        Err(crate::error::FsError::enosys("mkdir"))
    }
    async fn rmdir(&self, _path: &str) -> Result<()> {
        Err(crate::error::FsError::enosys("rmdir"))
    }
    async fn unlink(&self, _path: &str) -> Result<()> {
        Err(crate::error::FsError::enosys("unlink"))
    }
    async fn rename(&self, _old_path: &str, _new_path: &str) -> Result<()> {
        Err(crate::error::FsError::enosys("rename"))
    }
    async fn link(&self, _existing_path: &str, _new_path: &str) -> Result<()> {
        Err(crate::error::FsError::enosys("link"))
    }
    async fn symlink(&self, _target: &str, _path: &str) -> Result<()> {
        Err(crate::error::FsError::enosys("symlink"))
    }
    async fn readlink(&self, _path: &str) -> Result<String> {
        Err(crate::error::FsError::enosys("readlink"))
    }
    async fn chmod(&self, _path: &str, _mode: u32) -> Result<()> {
        Err(crate::error::FsError::enosys("chmod"))
    }
    async fn chown(&self, _path: &str, _uid: u32, _gid: u32) -> Result<()> {
        Err(crate::error::FsError::enosys("chown"))
    }
    async fn lchown(&self, _path: &str, _uid: u32, _gid: u32) -> Result<()> {
        Err(crate::error::FsError::enosys("lchown"))
    }
    async fn truncate(&self, _path: &str, _length: u64) -> Result<()> {
        Err(crate::error::FsError::enosys("truncate"))
    }
    /// Whether the optional exact-nanosecond extension is implemented.
    fn has_utimens(&self) -> bool {
        false
    }
    /// Exact timestamps use i128 to cover the full signed 64-bit seconds
    /// carried by filesystem wire protocols. Missing extensions return ENOSYS.
    async fn utimens(
        &self,
        _path: &str,
        _atime_ns: i128,
        _mtime_ns: i128,
        _follow_symlinks: bool,
    ) -> Result<()> {
        Err(crate::error::FsError::enosys("utimens"))
    }
    async fn utimes(&self, _path: &str, _atime_ms: i64, _mtime_ms: i64) -> Result<()> {
        Err(crate::error::FsError::enosys("utime"))
    }
    async fn lutimes(&self, _path: &str, _atime_ms: i64, _mtime_ms: i64) -> Result<()> {
        Err(crate::error::FsError::enosys("lutime"))
    }
    async fn mknod(&self, _path: &str, _mode: u32, _dev: u64) -> Result<()> {
        Err(crate::error::FsError::enosys("mknod"))
    }
}

/// Which names to include in one bounded directory page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DirectoryPage<'a> {
    /// First returnable name is strictly greater than this value.
    pub after: Option<&'a str>,
    /// Omit internal names beginning with this prefix.
    pub exclude_prefix: Option<&'a str>,
    /// Maximum number of matching names to return.
    pub limit: usize,
}

impl DirectoryPage<'_> {
    /// Select from an already bounded collection. Partition before sorting
    /// so only the returned names need to be sorted. The input can be an
    /// iterator of borrowed names or an owned listing.
    pub fn select<T>(
        self,
        entries: impl IntoIterator<Item = T>,
        name: impl Fn(&T) -> &str,
    ) -> (Vec<T>, bool) {
        let mut selected: Vec<_> = entries
            .into_iter()
            .filter(|item| {
                let key = name(item);
                self.after.is_none_or(|after| key > after)
                    && self
                        .exclude_prefix
                        .is_none_or(|prefix| !key.starts_with(prefix))
            })
            .collect();
        let compare = |a: &T, b: &T| name(a).cmp(name(b));
        let more = selected.len() > self.limit;
        if more {
            selected.select_nth_unstable_by(self.limit, compare);
            selected.truncate(self.limit);
        }
        selected.sort_unstable_by(compare);
        (selected, more)
    }
}

/// Build a directory result from a lazy iterator while enforcing the caller's
/// entry bound before the result can grow beyond it.
pub fn collect_bounded_dir_entries<I>(
    path: &str,
    max_entries: usize,
    entries: I,
) -> Result<Vec<DirEntry>>
where
    I: IntoIterator<Item = DirEntry>,
{
    if max_entries == 0 {
        return Err(FsError::new(crate::error::ErrorCode::Einval)
            .with_syscall("scandir")
            .with_path(path)
            .with_message("directory entry limit must be positive"));
    }
    let mut output = Vec::new();
    for entry in entries {
        if output.len() == max_entries {
            return Err(FsError::new(crate::error::ErrorCode::Eoverflow)
                .with_syscall("scandir")
                .with_path(path)
                .with_message("directory exceeds the configured entry limit"));
        }
        output.push(entry);
    }
    Ok(output)
}

/// The loopback harness: normalize paths, expose resolved capabilities, and
/// provide whole-file helpers without involving any mount transport.
#[derive(Clone)]
pub struct Loopback {
    pub driver: Arc<dyn FsDriver>,
    pub capabilities: Capabilities,
}

impl Loopback {
    pub fn new<D>(driver: D) -> Self
    where
        D: FsDriver + 'static,
    {
        let capabilities = driver.capabilities();
        Self {
            driver: Arc::new(driver),
            capabilities,
        }
    }

    pub fn from_arc(driver: Arc<dyn FsDriver>) -> Self {
        let capabilities = driver.capabilities();
        Self {
            driver,
            capabilities,
        }
    }

    pub async fn stat(&self, path: &str) -> Result<Stats> {
        self.driver.stat(&normalize_path(path)).await
    }

    pub async fn lstat(&self, path: &str) -> Result<Stats> {
        self.driver.lstat(&normalize_path(path)).await
    }

    pub async fn statfs(&self, path: &str) -> Result<StatsFs> {
        self.driver.statfs(&normalize_path(path)).await
    }

    pub async fn syncfs(&self) -> Result<()> {
        self.driver.syncfs().await
    }

    pub async fn readdir(&self, path: &str) -> Result<Vec<DirEntry>> {
        self.driver.readdir(&normalize_path(path)).await
    }

    pub async fn readdir_bounded(&self, path: &str, max_entries: usize) -> Result<Vec<DirEntry>> {
        self.driver
            .readdir_bounded(&normalize_path(path), max_entries)
            .await
    }

    pub async fn readdir_page_bounded(
        &self,
        path: &str,
        max_entries: usize,
        page: DirectoryPage<'_>,
    ) -> Result<(Vec<DirEntry>, bool)> {
        self.driver
            .readdir_page_bounded(&normalize_path(path), max_entries, page)
            .await
    }

    pub async fn open(&self, path: &str, flags: &str, mode: u32) -> Result<Arc<dyn FileHandle>> {
        self.driver.open(&normalize_path(path), flags, mode).await
    }

    pub async fn open_flags(
        &self,
        path: &str,
        flags: crate::OpenFlags,
        mode: u32,
    ) -> Result<Arc<dyn FileHandle>> {
        self.driver
            .open_flags(&normalize_path(path), flags, mode)
            .await
    }

    pub async fn mkdir(&self, path: &str, options: MkdirOptions) -> Result<Option<String>> {
        self.driver.mkdir(&normalize_path(path), options).await
    }

    pub async fn rmdir(&self, path: &str) -> Result<()> {
        self.driver.rmdir(&normalize_path(path)).await
    }
    pub async fn unlink(&self, path: &str) -> Result<()> {
        self.driver.unlink(&normalize_path(path)).await
    }

    pub async fn rename(&self, old_path: &str, new_path: &str) -> Result<()> {
        self.driver
            .rename(&normalize_path(old_path), &normalize_path(new_path))
            .await
    }

    pub async fn link(&self, old_path: &str, new_path: &str) -> Result<()> {
        self.driver
            .link(&normalize_path(old_path), &normalize_path(new_path))
            .await
    }

    pub async fn symlink(&self, target: &str, path: &str) -> Result<()> {
        self.driver.symlink(target, &normalize_path(path)).await
    }

    pub async fn readlink(&self, path: &str) -> Result<String> {
        self.driver.readlink(&normalize_path(path)).await
    }

    pub async fn chmod(&self, path: &str, mode: u32) -> Result<()> {
        self.driver.chmod(&normalize_path(path), mode).await
    }

    pub async fn chown(&self, path: &str, uid: u32, gid: u32) -> Result<()> {
        self.driver.chown(&normalize_path(path), uid, gid).await
    }

    pub async fn lchown(&self, path: &str, uid: u32, gid: u32) -> Result<()> {
        self.driver.lchown(&normalize_path(path), uid, gid).await
    }

    pub async fn truncate(&self, path: &str, length: u64) -> Result<()> {
        self.driver.truncate(&normalize_path(path), length).await
    }

    pub async fn utimens(
        &self,
        path: &str,
        atime_ns: i128,
        mtime_ns: i128,
        follow_symlinks: bool,
    ) -> Result<()> {
        self.driver
            .utimens(&normalize_path(path), atime_ns, mtime_ns, follow_symlinks)
            .await
    }

    pub async fn utimes(&self, path: &str, atime_ms: i64, mtime_ms: i64) -> Result<()> {
        self.driver
            .utimes(&normalize_path(path), atime_ms, mtime_ms)
            .await
    }

    pub async fn lutimes(&self, path: &str, atime_ms: i64, mtime_ms: i64) -> Result<()> {
        self.driver
            .lutimes(&normalize_path(path), atime_ms, mtime_ms)
            .await
    }

    pub async fn mknod(&self, path: &str, mode: u32, dev: u64) -> Result<()> {
        self.driver.mknod(&normalize_path(path), mode, dev).await
    }

    pub async fn read_file(&self, path: &str) -> Result<Vec<u8>> {
        self.driver.read_file(&normalize_path(path)).await
    }

    pub async fn write_file(&self, path: &str, data: &[u8]) -> Result<()> {
        self.driver.write_file(&normalize_path(path), data).await
    }
}

/// Finish a whole-file read on the same open handle. `prefix` contains
/// bytes already read from offset zero. If supplying a prefix, request a
/// read version before reading it. Always attempt close on error.
pub async fn read_file_from_handle(
    handle: Arc<dyn FileHandle>,
    path: &str,
    mut prefix: Vec<u8>,
) -> Result<Vec<u8>> {
    const CHUNK: usize = 64 * 1024;
    const MAX_DIRECT: u64 = 256 * 1024;

    let operation = async {
        let read = async |buffer: &mut [u8], offset: usize| {
            let count = handle.read(buffer, Some(offset as u64)).await?;
            if count > buffer.len() {
                return Err(FsError::new(crate::error::ErrorCode::Eio)
                    .with_syscall("read")
                    .with_path(path));
            }
            Ok(count)
        };

        // Use the size from the pin we already need. Bound allocation from
        // metadata and keep the usual per-read limit even for a pinned file.
        if prefix.is_empty()
            && let Some(stats) = handle.pin_read_version().await?
            && stats.is_file()
            && stats.size <= MAX_DIRECT
        {
            prefix = vec![0; stats.size as usize];
            let mut used = 0;
            while used < prefix.len() {
                let end = prefix.len().min(used + CHUNK);
                let count = read(&mut prefix[used..end], used).await?;
                if count == 0 {
                    // An early EOF must not retain a large, unused buffer.
                    return Ok(prefix[..used].to_vec());
                }
                used += count;
            }
            // Size is only a hint. Confirm EOF, including on empty files,
            // and keep the probe byte if there is more to read.
            let mut extra = [0];
            if read(&mut extra, used).await? == 0 {
                return Ok(prefix);
            }
            prefix.push(extra[0]);
        }

        let mut buffer = vec![0; CHUNK];
        loop {
            let count = read(&mut buffer, prefix.len()).await?;
            if count == 0 {
                break;
            }
            prefix.extend_from_slice(&buffer[..count]);
        }
        Ok(prefix)
    }
    .await;
    handle.close().await?;
    operation
}

/// Replaces a file's contents by opening, writing and closing it: what
/// `FsDriver::write_file` does unless a driver has something better. A driver
/// that overrides `write_file` can still fall back to this.
pub async fn write_file_through_handle<D: FsDriver + ?Sized>(
    driver: &D,
    path: &str,
    data: &[u8],
) -> Result<()> {
    let handle = driver.open(path, "w", 0o666).await?;
    let operation = async {
        let mut written = 0;
        while written < data.len() {
            let count = handle.write(&data[written..], Some(written as u64)).await?;
            if count == 0 || count > data.len() - written {
                return Err(crate::error::FsError::new(crate::error::ErrorCode::Eio)
                    .with_syscall("write")
                    .with_path(path));
            }
            written += count;
        }
        Ok(())
    }
    .await;
    handle.close().await?;
    operation
}
