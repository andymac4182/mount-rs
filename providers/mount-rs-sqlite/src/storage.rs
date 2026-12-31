//! Independently selectable SQLite metadata and immutable block providers.
//! Each database contains one namespace. Metadata and blocks may reside in
//! different databases, or either provider may be paired with another backend.

#[cfg(test)]
#[path = "direct_io_benchmark.rs"]
mod direct_io_benchmark;

#[path = "private.rs"]
pub(super) mod private;

use super::owner::{self, Owner, Settle, SqliteWorkerPool, State};
use super::write_error;
use async_trait::async_trait;
use mount_rs_core::diagnostics::profile::{self, Event};
use mount_rs_core::storage::{
    BlockId, BlockInput, BlockRead, BlockStore, CheckoutRequest, ConcurrentBackingId,
    ConcurrentModeState, DelegatedCheckin, DelegatedPublish, DelegatedRecovery, DelegationState,
    DirectoryGrant, InodeMetadataSnapshot, InodeModeState, InodeVersion, LoadedInode,
    LoadedMetadata, MetadataStore, Namespace, NodeMetadata, SharedBlockWriter, WriterLease,
    copy_block_range, decode_inode_namespace, validate_node_kind,
};
#[cfg(unix)]
use mount_rs_core::storage::{encode_inode_namespace, validate_inode_publication};
use mount_rs_core::versioning::{
    PublicationId, ReadLease, ReadLeaseRequest, VersionHead, VersionId, VersionInfo, VersionKind,
    VersionPublication, VersionedMetadataStore, VolumeId,
};
use mount_rs_core::{ErrorCode, FsError, Result, backend_error};
use rusqlite::{Connection, OptionalExtension, Row, TransactionBehavior, params};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
#[cfg(unix)]
use std::{
    os::unix::ffi::OsStrExt,
    os::unix::fs::MetadataExt,
    path::PathBuf,
    sync::atomic::{AtomicBool, Ordering},
};

// SQLite supplies the clock inside the same statement as lease validation.
const NOW: &str = "CAST(unixepoch('subsec') * 1000 AS INTEGER)";
const NOW_SELECT: &str = "SELECT CAST(unixepoch('subsec') * 1000 AS INTEGER)";
const CONCURRENT_WRITE_MODE: &str = "MRC1";
const BOUND_WRITE_MODE: &str = "MRC2";
const DELEGATED_WRITE_MODE: &str = "MRC3";
const INODE_WRITE_MODE: &str = "MRC4";
#[cfg(unix)]
const INODE_CONDITIONAL_SQL: &str = "SELECT m.write_mode,m.backing_id,m.owner,m.fence,m.expires,m.revision,
                    m.physical_dev,m.physical_ino,m.physical_path,
                    g.structural_generation,g.inode_revision,
                    CASE WHEN g.structural_generation=?2 AND g.inode_revision=?3
                        THEN NULL ELSE g.node END
                 FROM mount_rs_metadata m INDEXED BY mount_rs_inode_authority LEFT JOIN mount_rs_inode_guards g ON g.inode=?1
                 WHERE m.id=1";
const CONCURRENT_FENCE_SENTINEL: i64 = i64::MAX;
pub(super) const DEFAULT_BUSY_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_SQLITE_BUSY_RETRIES: usize = 16;
const SQLITE_BUSY_RETRY_BUDGET: Duration = Duration::from_secs(30);
// A locked file must relinquish its worker between attempts.
// Allow more short attempts within the same elapsed-time budget.
const POOLED_BUSY_TIMEOUT: Duration = Duration::from_millis(5);
const MAX_POOLED_BUSY_RETRIES: usize = 256;
#[cfg(unix)]
const CONCURRENT_PUBLISH_BUSY_TIMEOUT: Duration = Duration::from_millis(250);

fn sqlite_busy_known_noncommit(
    error: &rusqlite::Error,
    confirmed_noncommit: bool,
    syscall: &'static str,
) -> Option<FsError> {
    // BEGIN IMMEDIATE cannot have written if it returned SQLITE_BUSY. A busy
    // COMMIT leaves the transaction active; rusqlite's default Drop rolls it
    // back. Check autocommit after Drop before allowing the caller to replay.
    (error.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy) && confirmed_noncommit)
        .then(|| {
            FsError::new(ErrorCode::Eagain)
                .with_syscall(syscall)
                .with_message("SQLite writer contention did not commit")
        })
}

async fn sqlite_busy_backoff(attempt: usize, pooled: bool) {
    let (max_shift, max_delay_us) = if pooled { (9, 200_000) } else { (6, 20_000) };
    let window = 250_u64 << attempt.min(max_shift);
    let tick = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| u64::from(duration.subsec_nanos()));
    let jitter = (tick ^ (attempt as u64).wrapping_mul(0x9e3779b97f4a7c15)) % window;
    async_io::Timer::after(Duration::from_micros((window + jitter).min(max_delay_us))).await;
}

// Only use the short busy timeout where a failed attempt can be proved
// not to have committed. Restore the connection's normal policy before
// any other job runs, including on ordinary errors.
fn short_wait<T>(
    connection: &mut Connection,
    operation: impl FnOnce(&mut Connection) -> Result<T>,
) -> Result<T> {
    connection
        .busy_timeout(POOLED_BUSY_TIMEOUT)
        .map_err(backend_error)?;
    let result = operation(connection);
    connection
        .busy_timeout(DEFAULT_BUSY_TIMEOUT)
        .map_err(backend_error)?;
    result
}

enum Attempt<I, O> {
    Done(O),
    Locked(I, FsError),
}

// Release the connection and its worker before backing off. Only a
// read or a provably uncommitted write can return Locked. Each new
// attempt rechecks any preconditions against the current database.
async fn retry_locked<I, O>(
    mut input: I,
    submit: impl Fn(I) -> owner::Reply<Result<Attempt<I, O>>>,
) -> Result<O> {
    let start = Instant::now();
    let mut attempt = 0;
    loop {
        // Finish consuming the owner reply before suspending for backoff.
        let (data, error) = match submit(input).await?? {
            Attempt::Done(output) => return Ok(output),
            Attempt::Locked(data, error) => (data, error),
        };
        if start.elapsed() >= DEFAULT_BUSY_TIMEOUT {
            return Err(error);
        }
        input = data;
        sqlite_busy_backoff(attempt, true).await;
        if start.elapsed() >= DEFAULT_BUSY_TIMEOUT {
            return Err(error);
        }
        attempt += 1;
    }
}

/// Run one fenced publication or snapshot save. Only the pooled path
/// needs explicit transaction boundaries around single-statement writes.
/// Keep the input available on a busy BEGIN or rolled-back COMMIT.
fn write_once<I, T>(
    connection: &mut Connection,
    pooled: bool,
    input: I,
    apply: impl FnOnce(&Connection, I) -> Result<T>,
    recover: fn(T) -> I,
) -> Result<Attempt<I, T>> {
    if !connection.is_autocommit() {
        return Err(backend_error("unfinished SQLite transaction before write"));
    }
    if !pooled {
        return apply(connection, input).map(Attempt::Done);
    }
    short_wait(connection, |connection| {
        let tx = match connection.transaction_with_behavior(TransactionBehavior::Immediate) {
            Ok(tx) => tx,
            Err(error) if error.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy) => {
                return Ok(Attempt::Locked(input, backend_error(error)));
            }
            Err(error) => return Err(write_error(error)),
        };
        let prepared = apply(&tx, input)?;
        match tx.commit() {
            Ok(()) => Ok(Attempt::Done(prepared)),
            Err(error)
                if connection.is_autocommit()
                    && error.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy) =>
            {
                Ok(Attempt::Locked(recover(prepared), backend_error(error)))
            }
            Err(error) => Err(write_error(error)),
        }
    })
}

/// An attempt runs to completion in one job even if its caller disappears.
/// A retry is a fresh conditional write after waiting off the worker.
pub(super) async fn write_owned<I, T, O>(
    owner: &Owner,
    input: I,
    apply: impl Fn(&Connection, Option<super::changes::Published>, I) -> Result<T> + Send + 'static,
    recover: fn(T) -> I,
    finish: fn(T) -> (Option<super::changes::Published>, O),
) -> Result<O>
where
    I: Send + 'static,
    T: 'static,
    O: Send + 'static,
{
    let pooled = owner.is_pooled();
    retry_locked((input, apply), |(input, apply)| {
        owner.run(move |state| {
            let outcome = write_once(
                &mut state.connection,
                pooled,
                input,
                |conn, data| apply(conn, state.published.take(), data),
                recover,
            )?;
            match outcome {
                Attempt::Done(prepared) => {
                    let (published, output) = finish(prepared);
                    state.published = published;
                    Ok(Attempt::Done(output))
                }
                Attempt::Locked(input, error) => Ok(Attempt::Locked((input, apply), error)),
            }
        })
    })
    .await
}

#[cfg(target_os = "macos")]
fn require_local_concurrent_backing(
    path: &Path,
    kind: &'static str,
    _expected: FileStamp,
) -> Result<()> {
    use std::{ffi::CString, mem::MaybeUninit, os::unix::ffi::OsStrExt};

    let path = path.canonicalize().map_err(|error| {
        FsError::new(ErrorCode::Eio)
            .with_syscall("inspect concurrent SQLite backing")
            .with_message(format!("cannot resolve SQLite {kind} file: {error}"))
    })?;
    let path = CString::new(path.as_os_str().as_bytes()).map_err(|_| {
        FsError::new(ErrorCode::Einval)
            .with_syscall("inspect concurrent SQLite backing")
            .with_message(format!("SQLite {kind} path contains a NUL byte"))
    })?;
    let mut filesystem = MaybeUninit::<libc::statfs>::uninit();
    if unsafe { libc::statfs(path.as_ptr(), filesystem.as_mut_ptr()) } != 0 {
        return Err(FsError::new(ErrorCode::Eio)
            .with_syscall("inspect concurrent SQLite backing")
            .with_message(format!(
                "cannot inspect SQLite {kind} filesystem: {}",
                std::io::Error::last_os_error()
            )));
    }
    let filesystem = unsafe { filesystem.assume_init() };
    if filesystem.f_flags & (libc::MNT_LOCAL as u32) == 0 {
        let verb = if kind == "blocks" {
            "require"
        } else {
            "requires"
        };
        return Err(FsError::new(ErrorCode::Enotsup)
            .with_syscall("prepare concurrent SQLite volume")
            .with_message(format!(
                "concurrent SQLite {kind} {verb} a local filesystem; NFS/network-backed databases are unsupported",
            )));
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn linux_qualified_local_fs_type(magic: u32) -> bool {
    // Linux UAPI include/uapi/linux/magic.h. TMPFS is local, but its contents
    // do not survive a host reboot; callers must choose durable backing when
    // that recovery guarantee matters.
    const EXT_FAMILY: u32 = 0x0000_ef53;
    const XFS: u32 = 0x5846_5342;
    const BTRFS: u32 = 0x9123_683e;
    const F2FS: u32 = 0xf2f5_2010;
    const TMPFS: u32 = 0x0102_1994;
    [EXT_FAMILY, XFS, BTRFS, F2FS, TMPFS].contains(&magic)
}

#[cfg(any(all(target_os = "linux", target_env = "gnu"), test))]
fn require_linux_mount_attributes(
    attributes: u64,
    supported: u64,
    kind: &'static str,
) -> Result<()> {
    // Linux UAPI include/uapi/linux/stat.h; available since Linux 5.8.
    // A clear unsupported attribute is not evidence that this is an ordinary file.
    // https://man7.org/linux/man-pages/man2/statx.2.html
    const MOUNT_ROOT: u64 = 0x2000;
    if supported & MOUNT_ROOT == 0 {
        return Err(FsError::new(ErrorCode::Enotsup)
            .with_syscall("inspect concurrent SQLite backing")
            .with_message("concurrent SQLite requires Linux 5.8 or newer with supported STATX_ATTR_MOUNT_ROOT inspection"));
    }
    if attributes & MOUNT_ROOT != 0 {
        return Err(FsError::new(ErrorCode::Enotsup)
            .with_syscall("prepare concurrent SQLite volume")
            .with_message(format!(
                "concurrent SQLite {kind} require a directory mount; individually mounted database files are unsupported"
            )));
    }
    Ok(())
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn require_linux_file_mount_status(file: &std::fs::File, kind: &'static str) -> Result<()> {
    use std::{mem::MaybeUninit, os::fd::AsRawFd};

    // Use the syscall directly so concurrent inspection does not add the
    // glibc 2.28 statx wrapper as a load-time requirement for legacy users.
    // The supported attribute mask still requires Linux 5.8 or newer.
    let mut status = MaybeUninit::<libc::statx>::uninit();
    if unsafe {
        libc::syscall(
            libc::SYS_statx,
            file.as_raw_fd(),
            c"".as_ptr(),
            libc::AT_EMPTY_PATH,
            libc::STATX_BASIC_STATS,
            status.as_mut_ptr(),
        )
    } != 0
    {
        return Err(FsError::new(ErrorCode::Enotsup)
            .with_syscall("inspect concurrent SQLite backing")
            .with_message(format!(
                "cannot inspect SQLite {kind} selected file mount status: {}",
                std::io::Error::last_os_error()
            )));
    }
    let status = unsafe { status.assume_init() };
    require_linux_mount_attributes(status.stx_attributes, status.stx_attributes_mask, kind)
}

#[cfg(all(target_os = "linux", not(target_env = "gnu")))]
fn require_linux_file_mount_status(_file: &std::fs::File, _kind: &'static str) -> Result<()> {
    // The locked libc exposes the statx UAPI type on GNU targets. Other Linux
    // environments keep legacy/exclusive operation and refuse this opt-in.
    Err(FsError::new(ErrorCode::Enotsup)
        .with_syscall("inspect concurrent SQLite backing")
        .with_message("concurrent SQLite requires a qualified GNU Linux target with supported STATX_ATTR_MOUNT_ROOT inspection"))
}

#[cfg(target_os = "linux")]
fn require_local_concurrent_backing(
    path: &Path,
    kind: &'static str,
    expected: FileStamp,
) -> Result<()> {
    use std::{mem::MaybeUninit, os::fd::AsRawFd, os::unix::fs::OpenOptionsExt};

    // SQLite does not expose its open descriptor. Open the canonical database
    // file ourselves, then require its physical stamp to match the file that
    // this provider selected at open. Never classify only the parent path.
    // Closing a regular inspection descriptor would release this process's
    // SQLite POSIX locks for the inode. O_PATH supports fstat/fstatfs without
    // the regular-descriptor close path's locks_remove_posix side effect.
    // https://man7.org/linux/man-pages/man2/open.2.html
    // https://github.com/torvalds/linux/blob/v6.18/fs/open.c#L1451-L1466
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_PATH | libc::O_CLOEXEC)
        .open(path)
        .map_err(|error| {
            FsError::new(ErrorCode::Eio)
                .with_syscall("inspect concurrent SQLite backing")
                .with_message(format!(
                    "cannot open SQLite {kind} file for inspection: {error}"
                ))
        })?;
    let metadata = file.metadata().map_err(backend_error)?;
    let inspected = FileStamp {
        dev: metadata.dev(),
        ino: metadata.ino(),
    };
    if inspected != expected {
        return Err(FsError::new(ErrorCode::Estale)
            .with_syscall("inspect concurrent SQLite backing")
            .with_message(format!(
                "SQLite {kind} inspection selected another physical file"
            )));
    }
    let mut filesystem = MaybeUninit::<libc::statfs>::uninit();
    if unsafe { libc::fstatfs(file.as_raw_fd(), filesystem.as_mut_ptr()) } != 0 {
        return Err(FsError::new(ErrorCode::Eio)
            .with_syscall("inspect concurrent SQLite backing")
            .with_message(format!(
                "cannot inspect SQLite {kind} filesystem: {}",
                std::io::Error::last_os_error()
            )));
    }
    let magic = unsafe { filesystem.assume_init() }.f_type as u32;
    // An overlay can hide a remote writable upper layer, so it is refused.
    if !linux_qualified_local_fs_type(magic) {
        return Err(FsError::new(ErrorCode::Enotsup)
            .with_syscall("prepare concurrent SQLite volume")
            .with_message(format!(
                "concurrent SQLite {kind} require a qualified local filesystem; type 0x{magic:08x} is unsupported"
            )));
    }
    // A file-only bind mount can hide a committed authority in another WAL
    // namespace. Classify the selected file independently of any SQLite row,
    // before a concurrent authority INSERT or namespace publication. Provider
    // schema open is earlier and is not promised to have zero side effects.
    // statx with AT_EMPTY_PATH classifies this descriptor's mount root directly,
    // so no pathname decoding or mountinfo/pathname comparison is required.
    // https://man7.org/linux/man-pages/man2/statx.2.html
    require_linux_file_mount_status(&file, kind)
}

enum Schema {
    Metadata,
    Blocks,
    PrivateBlocks,
}

#[derive(Clone)]
struct Database {
    /// The thread that owns the connection (see `owner`). Everything done
    /// with the connection is a job sent to it; jobs run one at a time in
    /// arrival order. The thread also keeps the namespace last stored or
    /// loaded here, and any trace-callback counters, which it drops after
    /// it has closed the connection. Dropping the last clone waits for the
    /// connection to close.
    owner: Arc<Owner>,
    /// Set for the metadata database: its namespace can have change rows on
    /// top of the stored document (see `changes`).
    namespace_changes: bool,
    durable: bool,
    repository_id: Option<Arc<str>>,
    #[cfg(unix)]
    opened_file: Option<Arc<OpenedFile>>,
    #[cfg(unix)]
    local_file_qualified: Arc<AtomicBool>,
}

#[cfg(unix)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FileStamp {
    dev: u64,
    ino: u64,
}

#[cfg(unix)]
impl FileStamp {
    fn at(path: &Path) -> Result<Self> {
        let metadata = std::fs::metadata(path).map_err(backend_error)?;
        Ok(Self {
            dev: metadata.dev(),
            ino: metadata.ino(),
        })
    }

    fn from_text(dev: Option<&str>, ino: Option<&str>) -> Result<Option<Self>> {
        match (dev, ino) {
            (None, None) => Ok(None),
            (Some(dev), Some(ino)) => Ok(Some(Self {
                dev: dev
                    .parse()
                    .map_err(|_| incompatible_schema("SQLite metadata file stamp is invalid"))?,
                ino: ino
                    .parse()
                    .map_err(|_| incompatible_schema("SQLite metadata file stamp is invalid"))?,
            })),
            _ => Err(incompatible_schema(
                "SQLite metadata file stamp is incomplete",
            )),
        }
    }
}

#[cfg(unix)]
fn require_matching_metadata_stamp(
    database: &Database,
    stored_dev: Option<&str>,
    stored_ino: Option<&str>,
    stored_path: Option<&str>,
) -> Result<FileStamp> {
    let stored = FileStamp::from_text(stored_dev, stored_ino)?
        .ok_or_else(|| incompatible_schema("SQLite metadata has no trusted file stamp for MRC2"))?;
    let actual = database.require_concurrent_local_file("metadata")?;
    if stored != actual {
        return Err(FsError::new(ErrorCode::Estale)
            .with_syscall("inspect concurrent SQLite backing")
            .with_message("SQLite metadata authority belongs to another physical file"));
    }
    require_matching_auxiliary_path(database, stored_path)?;
    Ok(actual)
}

#[cfg(unix)]
fn require_matching_auxiliary_path(database: &Database, stored: Option<&str>) -> Result<()> {
    let stored = stored
        .filter(|path| {
            !path.is_empty()
                && path.len().is_multiple_of(2)
                && path
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        })
        .ok_or_else(|| {
            incompatible_schema("SQLite MRC2 authority has no trusted auxiliary path")
        })?;
    let actual = database.current_auxiliary_path()?;
    if stored != actual {
        return Err(FsError::new(ErrorCode::Estale)
            .with_syscall("inspect concurrent SQLite backing")
            .with_message("SQLite auxiliary file authority belongs to another pathname"));
    }
    Ok(())
}

#[cfg(unix)]
fn encode_auxiliary_path(path: &Path) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let bytes = path.as_os_str().as_bytes();
    let mut encoded = String::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        encoded.push(HEX[(byte >> 4) as usize] as char);
        encoded.push(HEX[(byte & 0x0f) as usize] as char);
    }
    encoded
}

#[cfg(unix)]
struct OpenedFile {
    // SQLite does not expose its file descriptor through rusqlite. These
    // paths and stamps reject ordinary copy/restore and stable retargeting;
    // they do not prove descriptor identity across an adversarial ABA swap.
    requested: PathBuf,
    canonical: PathBuf,
    auxiliary_path: String,
    stamp: FileStamp,
    created_by_open: bool,
}

#[cfg(unix)]
fn canonical_database_path(path: &Path) -> Result<PathBuf> {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir().map_err(backend_error)?.join(path)
    };
    match absolute.canonicalize() {
        Ok(canonical) => Ok(canonical),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let parent = absolute
                .parent()
                .ok_or_else(|| backend_error("SQLite path has no parent"))?;
            let name = absolute
                .file_name()
                .ok_or_else(|| backend_error("SQLite path has no file name"))?;
            Ok(parent.canonicalize().map_err(backend_error)?.join(name))
        }
        Err(error) => Err(backend_error(error)),
    }
}

impl Database {
    fn open(path: Option<&Path>, schema: Schema, pool: Option<&SqliteWorkerPool>) -> Result<Self> {
        if let Some(path) = path
            && !matches!(schema, Schema::PrivateBlocks)
        {
            super::ensure_parent_directory(path)?;
        }
        #[cfg(unix)]
        let path_info = path
            .filter(|path| {
                !path.as_os_str().is_empty()
                    && *path != Path::new(":memory:")
                    && !path.to_str().is_some_and(|text| text.starts_with("file:"))
            })
            .map(|path| -> Result<_> {
                let requested = if path.is_absolute() {
                    path.to_path_buf()
                } else {
                    std::env::current_dir().map_err(backend_error)?.join(path)
                };
                let before = match std::fs::metadata(&requested) {
                    Ok(metadata) => Some(FileStamp {
                        dev: metadata.dev(),
                        ino: metadata.ino(),
                    }),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                    Err(error) => return Err(backend_error(error)),
                };
                let canonical = canonical_database_path(&requested)?;
                let (expected, created_by_open) = if let Some(before) = before {
                    (before, false)
                } else if matches!(schema, Schema::PrivateBlocks) {
                    return Err(FsError::new(ErrorCode::Enoent));
                } else {
                    // Claim a truly fresh database path before SQLite opens
                    // it. ENOENT alone would let an intervening copied legacy
                    // file become incorrectly enrolled as our new backing.
                    let file = std::fs::OpenOptions::new()
                        .write(true)
                        .create_new(true)
                        .open(&canonical)
                        .map_err(|error| {
                            if error.kind() == std::io::ErrorKind::AlreadyExists {
                                FsError::new(ErrorCode::Estale)
                                    .with_syscall("open SQLite backing")
                                    .with_message("SQLite file appeared during exclusive creation")
                            } else {
                                backend_error(error)
                            }
                        })?;
                    let metadata = file.metadata().map_err(backend_error)?;
                    (
                        FileStamp {
                            dev: metadata.dev(),
                            ino: metadata.ino(),
                        },
                        true,
                    )
                };
                Ok((requested, canonical, expected, created_by_open))
            })
            .transpose()?;
        let connection = match path {
            Some(path) if matches!(schema, Schema::PrivateBlocks) => {
                #[cfg(unix)]
                let path = path_info.as_ref().map_or(path, |entry| entry.1.as_path());
                Connection::open_with_flags(
                    path,
                    rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE
                        | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
                )
            }
            #[cfg(unix)]
            Some(_) if path_info.is_some() => {
                Connection::open(&path_info.as_ref().expect("checked").1)
            }
            Some(path) => Connection::open(path),
            None => Connection::open_in_memory(),
        }
        .map_err(backend_error)?;
        #[cfg(unix)]
        let opened_file = if let Some((requested, canonical, expected, created_by_open)) = path_info
        {
            let stamp = FileStamp::at(&canonical)?;
            if FileStamp::at(&requested)? != stamp || expected != stamp {
                return Err(FsError::new(ErrorCode::Estale)
                    .with_syscall("open SQLite backing")
                    .with_message("SQLite file changed while opening"));
            }
            Some(Arc::new(OpenedFile {
                auxiliary_path: encode_auxiliary_path(&canonical),
                requested,
                canonical,
                stamp,
                created_by_open,
            }))
        } else {
            None
        };
        connection
            .busy_timeout(DEFAULT_BUSY_TIMEOUT)
            .map_err(backend_error)?;
        let repository_id =
            private::check_mode(&connection, matches!(schema, Schema::PrivateBlocks))?;
        if let Some(pool) = pool {
            match schema {
                Schema::Metadata => pool.configure(&connection)?,
                Schema::Blocks | Schema::PrivateBlocks => pool.configure_blocks(&connection)?,
            }
        }
        connection
            .execute_batch("PRAGMA synchronous=FULL;")
            .map_err(backend_error)?;
        // Empty paths and :memory: are not durable even when passed to open().
        let durable = connection.path().is_some_and(|path| !path.is_empty());
        let owner = Owner::start_on(connection, pool)?;
        super::io_diagnostics::register(&owner)?;
        let database = Self {
            owner,
            namespace_changes: matches!(schema, Schema::Metadata),
            durable,
            repository_id,
            #[cfg(unix)]
            opened_file,
            #[cfg(unix)]
            local_file_qualified: Arc::new(AtomicBool::new(false)),
        };
        // Create the base tables in the same transaction as the migration
        // and compatibility checks. A rejected schema leaves no new tables
        // or triggers, and a new database only syncs one schema commit.
        database.run_blocking_unfolded(|connection| match schema {
            Schema::Metadata => initialize_version_schema(&database, connection),
            Schema::Blocks | Schema::PrivateBlocks => {
                initialize_block_schema(&database, connection)
            }
        })?;
        Ok(database)
    }

    #[cfg(unix)]
    fn current_file_stamp(&self) -> Result<FileStamp> {
        let opened = self.opened_file.as_ref().ok_or_else(|| {
            FsError::new(ErrorCode::Enotsup).with_syscall("inspect concurrent SQLite backing")
        })?;
        let requested = FileStamp::at(&opened.requested).map_err(|_| stale())?;
        let canonical = FileStamp::at(&opened.canonical).map_err(|_| stale())?;
        if requested != opened.stamp || canonical != opened.stamp {
            return Err(FsError::new(ErrorCode::Estale)
                .with_syscall("inspect concurrent SQLite backing")
                .with_message("SQLite file path no longer selects its opened physical file"));
        }
        Ok(opened.stamp)
    }

    #[cfg(unix)]
    fn current_auxiliary_path(&self) -> Result<String> {
        self.current_file_stamp()?;
        let opened = self.opened_file.as_ref().ok_or_else(|| {
            FsError::new(ErrorCode::Enotsup).with_syscall("inspect concurrent SQLite backing")
        })?;
        Ok(opened.auxiliary_path.clone())
    }

    #[cfg(unix)]
    fn require_concurrent_local_file(&self, kind: &'static str) -> Result<FileStamp> {
        let stamp = self.current_file_stamp()?;
        let opened = self.opened_file.as_ref().ok_or_else(|| {
            FsError::new(ErrorCode::Enotsup).with_syscall("inspect concurrent SQLite backing")
        })?;
        // SQLite names rollback journals, WAL and shared-memory files from
        // the opened pathname. Two hard links share dev/inode but select
        // different auxiliary files, so neither can hold MRC2 authority.
        let links = std::fs::metadata(&opened.canonical)
            .map_err(|_| stale())?
            .nlink();
        if links != 1 {
            return Err(FsError::new(ErrorCode::Enotsup)
                .with_syscall("prepare concurrent SQLite volume")
                .with_message(format!(
                    "concurrent SQLite {kind} require a single pathname; hard-linked database files are unsupported"
                )));
        }
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        require_local_concurrent_backing(&opened.canonical, kind, stamp)?;
        #[cfg(not(any(target_os = "macos", target_os = "linux")))]
        return Err(FsError::new(ErrorCode::Enotsup)
            .with_syscall("inspect concurrent SQLite backing")
            .with_message("this Unix platform has no qualified SQLite filesystem guard"));
        self.current_file_stamp()?;
        self.local_file_qualified.store(true, Ordering::Release);
        Ok(stamp)
    }

    #[cfg(unix)]
    fn require_fresh_inode_read_file(&self) -> Result<()> {
        if !self.local_file_qualified.load(Ordering::Acquire) {
            self.require_concurrent_local_file("metadata")?;
        }
        let opened = self
            .opened_file
            .as_ref()
            .ok_or_else(|| FsError::new(ErrorCode::Enotsup))?;
        // Local-filesystem qualification belongs to the opened physical file.
        // Fresh stats retain pathname, physical identity and hard-link checks
        // without repeating canonicalization/statfs for every read token.
        for path in [&opened.requested, &opened.canonical] {
            let metadata = std::fs::metadata(path).map_err(|_| stale())?;
            if (FileStamp {
                dev: metadata.dev(),
                ino: metadata.ino(),
            }) != opened.stamp
            {
                return Err(stale());
            }
            if metadata.nlink() != 1 {
                return Err(FsError::new(ErrorCode::Enotsup)
                    .with_message("concurrent SQLite metadata requires a single pathname"));
            }
        }
        Ok(())
    }

    /// What a job does first unless it asked for the connection as it is:
    /// puts the namespace in its plain single-document form, by folding the
    /// change rows into the document. Everything that reads or replaces the
    /// namespace column relies on that, and may change the namespace, so
    /// the copy kept for comparison is dropped.
    fn fold(namespace_changes: bool, state: &mut State) -> Result<()> {
        if namespace_changes {
            state.published = None;
            fold_namespace_changes(&state.connection)?;
        }
        Ok(())
    }

    /// Runs `work` as one job on the connection, with the namespace folded
    /// first in the same job. The caller waits without holding its thread.
    /// If the caller stops waiting, the job still runs to its end.
    async fn run<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let namespace_changes = self.namespace_changes;
        self.owner
            .run(move |state| {
                Self::fold(namespace_changes, state)?;
                work(&mut state.connection)
            })
            .await?
    }

    /// Runs `work` as one job on the connection as it is. For the
    /// operations that understand change rows (`load`,
    /// `load_if_changed`), which also get the namespace last stored or
    /// loaded here, and for `flush`.
    async fn run_unfolded<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut Connection, &mut Option<super::changes::Published>) -> Result<T>
        + Send
        + 'static,
    ) -> Result<T> {
        self.owner
            .run(move |state| work(&mut state.connection, &mut state.published))
            .await?
    }

    /// `run` for callers that are not async: blocks the calling thread
    /// until the job has finished. `work` may borrow from the caller.
    #[cfg(test)]
    fn run_blocking<T: Send>(
        &self,
        work: impl FnOnce(&mut Connection) -> Result<T> + Send,
    ) -> Result<T> {
        let namespace_changes = self.namespace_changes;
        self.owner.run_blocking(move |state| {
            Self::fold(namespace_changes, state)?;
            work(&mut state.connection)
        })?
    }

    /// `run`, with the shorter busy timeout of a concurrent publication
    /// around `operation`, all in one job.
    #[cfg(unix)]
    async fn with_concurrent_publish_timeout<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.run(move |connection| {
            let original_ms: i64 = connection
                .query_row("PRAGMA busy_timeout", [], |row| row.get(0))
                .map_err(backend_error)?;
            let original_ms = u64::try_from(original_ms)
                .map_err(|_| backend_error("SQLite busy timeout is negative"))?;
            connection
                .busy_timeout(CONCURRENT_PUBLISH_BUSY_TIMEOUT)
                .map_err(backend_error)?;
            let result = operation(connection);
            // Restore in the same job even when the CAS fails. If
            // restoration fails after a commit, fail closed instead of
            // reporting a success while the connection has an unexpected
            // contention policy.
            connection
                .busy_timeout(Duration::from_millis(original_ms))
                .map_err(backend_error)?;
            result
        })
        .await
    }

    /// `run_blocking` on the connection as it is. For opening a store, which
    /// must not write to a namespace another process holds the writer lease
    /// on: folding replaces the document and deletes the holder's rows.
    fn run_blocking_unfolded<T: Send>(
        &self,
        work: impl FnOnce(&mut Connection) -> Result<T> + Send,
    ) -> Result<T> {
        self.owner
            .run_blocking(move |state| work(&mut state.connection))?
    }

    /// For tests: one blocking job with the namespace folded, given the
    /// connection directly. A panic in `work` poisons the database.
    #[cfg(test)]
    fn with<T: Send>(&self, work: impl FnOnce(&mut Connection) -> T + Send) -> T {
        self.run_blocking(|connection| Ok(work(connection)))
            .unwrap()
    }

    /// For tests: `with`, on the connection as it is.
    #[cfg(test)]
    fn with_unfolded<T: Send>(&self, work: impl FnOnce(&mut Connection) -> T + Send) -> T {
        self.owner
            .run_blocking(|state| work(&mut state.connection))
            .unwrap()
    }

    async fn flush(&self) -> Result<()> {
        // Every modifying statement is an autocommit transaction with FULL
        // synchronous durability. There are no deferred writes to flush.
        self.run_unfolded(|connection, _| {
            if !connection.is_autocommit() {
                return Err(backend_error(
                    "SQLite storage has an unfinished transaction",
                ));
            }
            Ok(())
        })
        .await
    }
}

const METADATA_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS mount_rs_metadata (
 id INTEGER PRIMARY KEY CHECK(id=1),
 revision INTEGER NOT NULL CHECK(revision>=0), namespace TEXT,
 owner TEXT, fence INTEGER NOT NULL CHECK(fence>=0), expires INTEGER NOT NULL);
 INSERT OR IGNORE INTO mount_rs_metadata
 (id, revision, namespace, owner, fence, expires) VALUES(1,0,NULL,NULL,0,0);
 CREATE TABLE IF NOT EXISTS mount_rs_namespace_changes (
 revision INTEGER PRIMARY KEY NOT NULL CHECK(revision>0), changes TEXT NOT NULL);
 CREATE TRIGGER IF NOT EXISTS mount_rs_namespace_change_recorded
 AFTER INSERT ON mount_rs_namespace_changes BEGIN
  UPDATE mount_rs_schema_versions SET schema_version=schema_version+3
   WHERE schema_name='mount-rs-versioning' AND schema_version<=2;
 END;
 CREATE TRIGGER IF NOT EXISTS mount_rs_namespace_changes_unfolded
 BEFORE UPDATE OF namespace ON mount_rs_metadata
 WHEN EXISTS(SELECT 1 FROM mount_rs_namespace_changes) BEGIN
  SELECT RAISE(ABORT,'namespace changes are not folded');
 END;";
// The rows on top of the stored document (see `changes`): each is one
// publication, keyed by the revision it made current, and holds the inodes
// it set. The metadata row keeps the revision of the document. (Moving the
// revision there too would rewrite that row, document and all.) The current
// revision is therefore the last row's, or the metadata row's when there is
// none; `CURRENT_REVISION` is that as an expression. Rows that no longer
// hold the newest state of any inode are deleted as they are superseded, so
// the revisions of the rows have gaps.
//
// A store with rows cannot be read through the namespace column alone,
// which is all a build from before them knows to do. While a row exists the
// versioning schema version is raised past what such a build accepts (by
// the first trigger above), so it refuses the database instead of reading a
// namespace that is behind its revision. Folding the rows away lowers the
// version again, and a database at rest in the folded form opens in older
// builds as before. The second trigger stops anything that has not folded
// first from replacing the document underneath the rows.
const CURRENT_REVISION: &str =
    "coalesce((SELECT max(revision) FROM mount_rs_namespace_changes), revision)";
const CLEAR_NAMESPACE_CHANGES: &str = "DELETE FROM mount_rs_namespace_changes;
 UPDATE mount_rs_schema_versions SET schema_version=schema_version-3
  WHERE schema_name='mount-rs-versioning' AND schema_version>2;";

/// The namespace as stored: the document and the rows on top of it.
struct StoredNamespace {
    revision: u64,
    /// The revision of the document, which the rows follow.
    base: u64,
    mode: Option<String>,
    document: Option<String>,
    /// The rows, oldest first.
    rows: Vec<(u64, String)>,
}

impl StoredNamespace {
    /// Reads the stored namespace. `known` skips the document when the
    /// revision still equals it, as `load_if_changed` wants; the caller must
    /// provide a consistent view (a transaction or a savepoint).
    fn read(connection: &Connection, known: Option<i64>) -> Result<Self> {
        // One statement observes a coherent revision/payload pair. SQLite's
        // lazy CASE skips the namespace column on an exact integer match,
        // avoiding both materializing the JSON and reading its overflow pages.
        let (base, revision, document, mode): (u64, u64, Option<String>, Option<String>) =
            connection
                .prepare_cached(&format!(
                    "SELECT revision, {CURRENT_REVISION}, CASE
                         WHEN typeof(revision)='integer' AND {CURRENT_REVISION}>0
                              AND {CURRENT_REVISION}=?1
                         THEN NULL ELSE namespace END, write_mode
                     FROM mount_rs_metadata WHERE id=1"
                ))
                .and_then(|mut statement| {
                    statement.query_row(params![known], |row| {
                        Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
                    })
                })
                .map_err(backend_error)?;
        let mut stored = Self {
            revision,
            base,
            mode,
            document,
            rows: Vec::new(),
        };
        if known.is_some_and(|known| revision != 0 && u64::try_from(known) == Ok(revision)) {
            return Ok(stored);
        }
        let mut statement = connection
            .prepare_cached(
                "SELECT revision, changes FROM mount_rs_namespace_changes ORDER BY revision",
            )
            .map_err(backend_error)?;
        let mut rows = statement.query([]).map_err(backend_error)?;
        while let Some(row) = rows.next().map_err(backend_error)? {
            let at: u64 = row.get(0).map_err(backend_error)?;
            // Every row is for a revision after the document's.
            if at <= base {
                return Err(incompatible_schema(
                    "namespace changes do not follow the stored namespace",
                ));
            }
            stored.rows.push((at, row.get(1).map_err(backend_error)?));
        }
        if !stored.rows.is_empty() && (stored.mode.is_some() || stored.document.is_none()) {
            return Err(incompatible_schema(
                "namespace changes do not belong to the stored namespace",
            ));
        }
        Ok(stored)
    }

    fn bytes(&self) -> usize {
        self.document.as_ref().map_or(0, String::len)
    }

    fn decode(&self) -> Result<Option<(Namespace, super::changes::Log)>> {
        let Some(document) = &self.document else {
            return Ok(None);
        };
        let mut namespace: Namespace = serde_json::from_str(document).map_err(backend_error)?;
        let mut log = super::changes::Log::new(&namespace);
        for (revision, row) in &self.rows {
            super::changes::apply(&mut namespace, &mut log, *revision, row)?;
        }
        Ok(Some((namespace, log)))
    }

    /// What the next plain publication can be compared with.
    fn published(
        &self,
        namespace: &Namespace,
        log: super::changes::Log,
    ) -> Option<super::changes::Published> {
        self.mode.is_none().then(|| super::changes::Published {
            revision: self.revision,
            namespace: namespace.clone(),
            base_revision: self.base,
            base_bytes: self.bytes(),
            log,
        })
    }
}

/// Runs `work` in a savepoint, which nests inside a transaction and is one
/// on its own outside.
fn in_savepoint<T>(connection: &Connection, work: impl FnOnce() -> Result<T>) -> Result<T> {
    connection
        .execute_batch("SAVEPOINT mount_rs_namespace")
        .map_err(backend_error)?;
    let result = work();
    let finish = if result.is_ok() {
        "RELEASE mount_rs_namespace"
    } else {
        "ROLLBACK TO mount_rs_namespace; RELEASE mount_rs_namespace"
    };
    let finished = connection.execute_batch(finish).map_err(backend_error);
    result.and_then(|value| finished.map(|()| value))
}

/// Puts the namespace back into its single-document form if it has change
/// rows. A row-less store, which is every store that only ever published
/// whole documents, costs one indexed existence check.
fn fold_namespace_changes(connection: &Connection) -> Result<()> {
    let pending: bool = connection
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM mount_rs_namespace_changes)")
        .and_then(|mut statement| statement.query_row([], |row| row.get(0)))
        .map_err(write_error)?;
    if !pending {
        return Ok(());
    }
    // Folding reads the rows and then replaces them. Outside a transaction,
    // take the write lock before reading: a connection that has read and
    // then asks to write while another is waiting to commit is refused at
    // once ("database is locked") rather than after the busy timeout, so a
    // second process opening a store that its owner is writing to would
    // fail to open it instead of finding the writer lease held.
    let outermost = connection.is_autocommit();
    if outermost {
        connection
            .execute_batch("BEGIN IMMEDIATE")
            .map_err(write_error)?;
    }
    let folded = in_savepoint(connection, || {
        let stored = StoredNamespace::read(connection, None)?;
        if stored.rows.is_empty() {
            // Another process folded them since the check above.
            return Ok(());
        }
        let (namespace, _) = stored.decode()?.ok_or_else(|| {
            incompatible_schema("namespace change rows without a stored namespace")
        })?;
        let document = serde_json::to_string(&namespace).map_err(backend_error)?;
        connection
            .execute_batch(CLEAR_NAMESPACE_CHANGES)
            .map_err(write_error)?;
        let changed = connection
            .execute(
                "UPDATE mount_rs_metadata SET namespace=?1, revision=?2 WHERE id=1",
                params![document, stored.revision],
            )
            .map_err(write_error)?;
        if changed != 1 {
            return Err(incompatible_schema("the metadata row is missing"));
        }
        Ok(())
    });
    if outermost {
        let finish = if folded.is_ok() { "COMMIT" } else { "ROLLBACK" };
        let finished = connection.execute_batch(finish).map_err(write_error);
        return folded.and(finished);
    }
    folded
}
const BLOCK_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS mount_rs_blocks (
 id TEXT PRIMARY KEY NOT NULL, bytes BLOB NOT NULL);
 CREATE TABLE IF NOT EXISTS mount_rs_block_authority (
 id INTEGER PRIMARY KEY CHECK(id=1),
 backing_id TEXT NOT NULL CHECK(length(backing_id)=32 AND backing_id!='00000000000000000000000000000000'),
 physical_dev TEXT, physical_ino TEXT, physical_path TEXT,
 CHECK((physical_dev IS NULL) = (physical_ino IS NULL)));";
const SCHEMA_VERSION_TABLE: &str = "mount_rs_schema_versions";
const VERSION_SCHEMA_NAME: &str = "mount-rs-versioning";
// Version 2 marks stores that can contain the namespace-publication kind.
// Keep version 1 until the first such record commits so older readers can reopen.
const VERSION_SCHEMA_BASE_VERSION: i64 = 1;
const VERSION_SCHEMA_VERSION: i64 = 2;
/// How far the first trigger of `METADATA_SCHEMA` raises the versioning
/// schema version while a namespace change row exists.
const NAMESPACE_CHANGES_VERSION_RAISE: i64 = 3;

type MetadataModeRow = (
    Option<String>,
    Option<String>,
    Option<String>,
    i64,
    i64,
    Option<String>,
    Option<String>,
    Option<String>,
);
#[cfg(unix)]
type MetadataClaimRow = (
    Option<String>,
    Option<String>,
    i64,
    Option<String>,
    Option<String>,
    i64,
    i64,
    Option<String>,
    Option<String>,
    Option<String>,
);
#[cfg(unix)]
type MetadataPublicationRow = (
    Option<String>,
    Option<String>,
    Option<String>,
    i64,
    i64,
    i64,
    Option<String>,
    Option<String>,
    Option<String>,
);
#[cfg(unix)]
type MetadataMigrationRow = (
    Option<String>,
    Option<String>,
    i64,
    Option<String>,
    i64,
    i64,
    Option<String>,
    Option<String>,
    Option<String>,
);

#[cfg(unix)]
type TrustedMrc1MigrationRow = (
    Option<String>,
    Option<String>,
    i64,
    Option<String>,
    i64,
    i64,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
);

const VERSION_SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS mount_rs_version_state (
 id INTEGER PRIMARY KEY CHECK(id=1),
 volume_id TEXT NOT NULL,
 head_id TEXT,
 next_sequence INTEGER NOT NULL CHECK(next_sequence>0),
 next_read_fence INTEGER NOT NULL CHECK(next_read_fence>=0));
CREATE TABLE IF NOT EXISTS mount_rs_versions (
 id TEXT PRIMARY KEY NOT NULL,
 volume_id TEXT NOT NULL,
 sequence INTEGER NOT NULL CHECK(sequence>0),
 parent_id TEXT,
 restored_from TEXT,
 forked_from TEXT,
 namespace TEXT NOT NULL,
 block_store_id TEXT NOT NULL,
 kind TEXT NOT NULL,
 created_at_ms INTEGER NOT NULL,
 durable INTEGER NOT NULL CHECK(durable IN (0,1)),
 operation_id TEXT NOT NULL UNIQUE);
CREATE TABLE IF NOT EXISTS mount_rs_version_pins (
 view_id TEXT PRIMARY KEY NOT NULL,
 volume_id TEXT NOT NULL,
 version_id TEXT NOT NULL,
 owner TEXT NOT NULL,
 fence INTEGER NOT NULL CHECK(fence>0),
 expires INTEGER NOT NULL CHECK(expires>=0));";

fn expect_authority_constraint(result: rusqlite::Result<usize>) -> Result<()> {
    match result {
        Err(error)
            if error.sqlite_error_code() == Some(rusqlite::ErrorCode::ConstraintViolation) =>
        {
            Ok(())
        }
        Err(error) => Err(backend_error(error)),
        Ok(_) => Err(incompatible_schema(
            "SQLite block authority constraints are missing",
        )),
    }
}

fn require_authority_primary_key(connection: &Connection) -> Result<()> {
    let mut statement = connection
        .prepare("PRAGMA table_info(\"mount_rs_block_authority\")")
        .map_err(backend_error)?;
    let rows = statement
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(5)?,
            ))
        })
        .map_err(backend_error)?;
    let mut valid_id = false;
    for row in rows {
        let (name, kind, ordinal) = row.map_err(backend_error)?;
        if name == "id" {
            valid_id = kind.eq_ignore_ascii_case("INTEGER") && ordinal == 1;
        } else if ordinal != 0 {
            return Err(incompatible_schema(
                "SQLite block authority needs id as sole primary key",
            ));
        }
    }
    if valid_id {
        Ok(())
    } else {
        Err(incompatible_schema(
            "SQLite block authority needs id as sole primary key",
        ))
    }
}

fn initialize_block_schema(database: &Database, connection: &mut Connection) -> Result<()> {
    let tx = connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(backend_error)?;
    tx.execute_batch(BLOCK_SCHEMA).map_err(backend_error)?;
    let table = "mount_rs_block_authority";
    let columns = table_columns(&tx, table)?
        .ok_or_else(|| incompatible_schema("SQLite block authority table is missing"))?;
    require_columns(table, &columns, &["id", "backing_id"])?;
    require_authority_primary_key(&tx)?;
    if !columns.contains("physical_dev") {
        tx.execute(
            "ALTER TABLE mount_rs_block_authority ADD COLUMN physical_dev TEXT",
            [],
        )
        .map_err(backend_error)?;
    }
    if !columns.contains("physical_ino") {
        tx.execute(
            "ALTER TABLE mount_rs_block_authority ADD COLUMN physical_ino TEXT",
            [],
        )
        .map_err(backend_error)?;
    }
    if !columns.contains("physical_path") {
        tx.execute(
            "ALTER TABLE mount_rs_block_authority ADD COLUMN physical_path TEXT",
            [],
        )
        .map_err(backend_error)?;
    }
    // Probe actual constraints inside a transaction; matching column names
    // alone do not establish a unique authority row.
    let valid = "11111111111111111111111111111111";
    expect_authority_constraint(tx.execute(
        "INSERT INTO mount_rs_block_authority(id,backing_id) VALUES(2,?1)",
        params![valid],
    ))?;
    let existing: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM mount_rs_block_authority WHERE id=1)",
            [],
            |row| row.get(0),
        )
        .map_err(backend_error)?;
    for invalid in ["short", "00000000000000000000000000000000"] {
        let result = if existing {
            tx.execute(
                "UPDATE mount_rs_block_authority SET backing_id=?1 WHERE id=1",
                params![invalid],
            )
        } else {
            tx.execute(
                "INSERT INTO mount_rs_block_authority(id,backing_id) VALUES(1,?1)",
                params![invalid],
            )
        };
        expect_authority_constraint(result)?;
    }
    let null_result = if existing {
        tx.execute(
            "UPDATE mount_rs_block_authority SET backing_id=NULL WHERE id=1",
            [],
        )
    } else {
        tx.execute(
            "INSERT INTO mount_rs_block_authority(id,backing_id) VALUES(1,NULL)",
            [],
        )
    };
    expect_authority_constraint(null_result)?;
    let mut statement = tx
        .prepare("SELECT id, backing_id, physical_dev, physical_ino, physical_path FROM mount_rs_block_authority")
        .map_err(backend_error)?;
    let mut rows = statement.query([]).map_err(backend_error)?;
    if let Some(row) = rows.next().map_err(backend_error)? {
        let id: i64 = row.get(0).map_err(backend_error)?;
        let backing: String = row.get(1).map_err(backend_error)?;
        let dev: Option<String> = row.get(2).map_err(backend_error)?;
        let ino: Option<String> = row.get(3).map_err(backend_error)?;
        let path: Option<String> = row.get(4).map_err(backend_error)?;
        if id != 1
            || ConcurrentBackingId::from_hex(&backing).is_err()
            || dev.is_some() != ino.is_some()
            || dev
                .as_deref()
                .is_some_and(|dev| dev.parse::<u64>().is_err())
            || ino
                .as_deref()
                .is_some_and(|ino| ino.parse::<u64>().is_err())
            || rows.next().map_err(backend_error)?.is_some()
        {
            return Err(incompatible_schema("SQLite block authority row is invalid"));
        }
        #[cfg(unix)]
        {
            let stored = FileStamp::from_text(dev.as_deref(), ino.as_deref())?
                .ok_or_else(|| incompatible_schema("SQLite block authority has no file stamp"))?;
            if stored != database.current_file_stamp()? {
                return Err(FsError::new(ErrorCode::Estale)
                    .with_syscall("inspect concurrent SQLite backing")
                    .with_message("SQLite block authority belongs to another physical file"));
            }
            database.require_concurrent_local_file("blocks")?;
            require_matching_auxiliary_path(database, path.as_deref())?;
        }
        #[cfg(not(unix))]
        let _ = (database, path);
    }
    drop(rows);
    drop(statement);
    tx.commit().map_err(backend_error)
}

fn initialize_version_schema(database: &Database, connection: &mut Connection) -> Result<()> {
    let tx = connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(backend_error)?;
    tx.execute_batch(METADATA_SCHEMA).map_err(backend_error)?;
    // Opening does not fold: the process opening may be a standby, and the
    // rows belong to whoever holds the writer lease. While a row exists the
    // stored schema version is raised by `NAMESPACE_CHANGES_VERSION_RAISE`
    // (see `METADATA_SCHEMA`), so the checks below are made on the version
    // without that, and the raise is kept when the version is written back.
    // Nothing else can write until this transaction ends.
    let namespace_changes: bool = database.namespace_changes
        && tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM mount_rs_namespace_changes)",
                [],
                |row| row.get(0),
            )
            .map_err(backend_error)?;

    let schema_columns = table_columns(&tx, SCHEMA_VERSION_TABLE)?;
    if let Some(columns) = schema_columns {
        require_columns(
            SCHEMA_VERSION_TABLE,
            &columns,
            &["schema_name", "schema_version"],
        )?;
    } else {
        tx.execute_batch(
            "CREATE TABLE mount_rs_schema_versions (
                 schema_name TEXT PRIMARY KEY NOT NULL,
                 schema_version INTEGER NOT NULL CHECK(schema_version>=0)
             )",
        )
        .map_err(backend_error)?;
    }
    require_primary_key(&tx, SCHEMA_VERSION_TABLE, "schema_name")?;

    let stored_version: Option<i64> = tx
        .query_row(
            "SELECT schema_version FROM mount_rs_schema_versions WHERE schema_name=?1",
            params![VERSION_SCHEMA_NAME],
            |row| row.get(0),
        )
        .optional()
        .map_err(backend_error)?;
    let raised_version = stored_version;
    let stored_version = stored_version.map(|version| {
        if namespace_changes && version > VERSION_SCHEMA_VERSION {
            version - NAMESPACE_CHANGES_VERSION_RAISE
        } else {
            version
        }
    });
    if stored_version.is_some_and(|version| !(0..=VERSION_SCHEMA_VERSION).contains(&version)) {
        return Err(incompatible_schema(
            "unsupported mount-rs versioning schema version",
        ));
    }
    let schema_is_current =
        stored_version.is_some_and(|version| version >= VERSION_SCHEMA_BASE_VERSION);

    let metadata_columns = table_columns(&tx, "mount_rs_metadata")?
        .ok_or_else(|| incompatible_schema("mount_rs_metadata table is missing"))?;
    require_columns(
        "mount_rs_metadata",
        &metadata_columns,
        &["id", "revision", "namespace", "owner", "fence", "expires"],
    )?;
    require_primary_key(&tx, "mount_rs_metadata", "id")?;
    if !metadata_columns.contains("delegation_state") {
        tx.execute(
            "ALTER TABLE mount_rs_metadata ADD COLUMN delegation_state TEXT",
            [],
        )
        .map_err(backend_error)?;
    }
    let has_volume_id = metadata_columns.contains("volume_id");
    let has_write_mode = metadata_columns.contains("write_mode");
    let has_backing_id = metadata_columns.contains("backing_id");
    let has_physical_dev = metadata_columns.contains("physical_dev");
    let has_physical_ino = metadata_columns.contains("physical_ino");
    let has_physical_path = metadata_columns.contains("physical_path");
    if schema_is_current && !has_volume_id {
        return Err(incompatible_schema(
            "current versioning schema is missing metadata.volume_id",
        ));
    }
    if !has_volume_id {
        tx.execute(
            "ALTER TABLE mount_rs_metadata ADD COLUMN volume_id TEXT",
            [],
        )
        .map_err(backend_error)?;
    }
    if !has_write_mode {
        tx.execute(
            "ALTER TABLE mount_rs_metadata ADD COLUMN write_mode TEXT",
            [],
        )
        .map_err(backend_error)?;
    }
    if !has_backing_id {
        tx.execute(
            "ALTER TABLE mount_rs_metadata ADD COLUMN backing_id TEXT",
            [],
        )
        .map_err(backend_error)?;
    }
    if !has_physical_dev {
        tx.execute(
            "ALTER TABLE mount_rs_metadata ADD COLUMN physical_dev TEXT",
            [],
        )
        .map_err(backend_error)?;
    }
    if !has_physical_ino {
        tx.execute(
            "ALTER TABLE mount_rs_metadata ADD COLUMN physical_ino TEXT",
            [],
        )
        .map_err(backend_error)?;
    }
    if !has_physical_path {
        tx.execute(
            "ALTER TABLE mount_rs_metadata ADD COLUMN physical_path TEXT",
            [],
        )
        .map_err(backend_error)?;
    }
    let (mode, backing, owner, fence, expires, physical_dev, physical_ino, physical_path): MetadataModeRow = tx
        .query_row(
            "SELECT write_mode, backing_id, owner, fence, expires, physical_dev, physical_ino, physical_path FROM mount_rs_metadata WHERE id=1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?, row.get(6)?, row.get(7)?)),
        )
        .map_err(backend_error)?;
    if namespace_changes && mode.is_some() {
        // Only a lease holder adds rows, and no write mode has a lease.
        return Err(incompatible_schema(
            "namespace changes do not belong to the stored namespace",
        ));
    }
    match mode.as_deref() {
        None if backing.is_none() && fence != CONCURRENT_FENCE_SENTINEL => {}
        Some(CONCURRENT_WRITE_MODE)
            if backing.is_none()
                && owner.is_none()
                && fence == CONCURRENT_FENCE_SENTINEL
                && expires == 0 => {}
        Some(BOUND_WRITE_MODE | DELEGATED_WRITE_MODE | INODE_WRITE_MODE)
            if backing
                .as_deref()
                .is_some_and(|id| ConcurrentBackingId::from_hex(id).is_ok())
                && owner.is_none()
                && fence == CONCURRENT_FENCE_SENTINEL
                && expires == 0 => {}
        _ => {
            return Err(incompatible_schema(
                "concurrent write mode marker and legacy fence disagree",
            ));
        }
    }
    #[cfg(unix)]
    {
        let stamp = FileStamp::from_text(physical_dev.as_deref(), physical_ino.as_deref())?;
        if matches!(
            mode.as_deref(),
            Some(BOUND_WRITE_MODE | DELEGATED_WRITE_MODE | INODE_WRITE_MODE)
        ) {
            require_matching_metadata_stamp(
                database,
                physical_dev.as_deref(),
                physical_ino.as_deref(),
                physical_path.as_deref(),
            )?;
        } else if stamp.is_none()
            && database
                .opened_file
                .as_ref()
                .is_some_and(|file| file.created_by_open)
        {
            // Only a file created by this open can be enrolled automatically.
            // Restamping a historical Legacy/MRC1 file would also enroll any
            // already copied sibling with the same volume ID.
            let actual = database.current_file_stamp()?;
            let path = database.current_auxiliary_path()?;
            tx.execute(
                "UPDATE mount_rs_metadata SET physical_dev=?1, physical_ino=?2, physical_path=?3
                 WHERE id=1 AND physical_dev IS NULL AND physical_ino IS NULL AND physical_path IS NULL",
                params![actual.dev.to_string(), actual.ino.to_string(), path],
            )
            .map_err(backend_error)?;
            database.current_file_stamp()?;
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (database, &physical_dev, &physical_ino, &physical_path);
        if matches!(
            mode.as_deref(),
            Some(BOUND_WRITE_MODE | DELEGATED_WRITE_MODE | INODE_WRITE_MODE)
        ) {
            return Err(incompatible_schema(
                "this platform cannot bind MRC2 SQLite metadata to a physical file",
            ));
        }
    }
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS mount_rs_inode_guards (
        inode TEXT PRIMARY KEY NOT NULL,
        structural_generation INTEGER NOT NULL CHECK(structural_generation>0),
        inode_revision INTEGER NOT NULL CHECK(inode_revision>=0),
        node TEXT NOT NULL)",
    )
    .map_err(backend_error)?;
    // Authority columns occur after the potentially large namespace in the
    // table record. Cover these probes so SQLite never traverses namespace
    // overflow pages merely to validate an inode token.
    tx.execute_batch(
        "CREATE INDEX IF NOT EXISTS mount_rs_inode_authority
        ON mount_rs_metadata(id, write_mode, backing_id, owner, fence, expires,
            revision, physical_dev, physical_ino, physical_path)",
    )
    .map_err(backend_error)?;
    let guard_columns = table_columns(&tx, "mount_rs_inode_guards")?
        .ok_or_else(|| incompatible_schema("MRC4 inode guard table missing"))?;
    require_columns(
        "mount_rs_inode_guards",
        &guard_columns,
        &["inode", "structural_generation", "inode_revision", "node"],
    )?;
    require_primary_key(&tx, "mount_rs_inode_guards", "inode")?;
    let (delegation_json, namespace_json): (Option<String>, Option<String>) = tx
        .query_row(
            "SELECT delegation_state, namespace FROM mount_rs_metadata WHERE id=1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(backend_error)?;
    if mode.as_deref() == Some(DELEGATED_WRITE_MODE) {
        let state: DelegationState = serde_json::from_str(
            delegation_json
                .as_deref()
                .ok_or_else(|| incompatible_schema("MRC3 grant state is missing"))?,
        )
        .map_err(backend_error)?;
        let namespace: Namespace = serde_json::from_str(
            namespace_json
                .as_deref()
                .ok_or_else(|| incompatible_schema("MRC3 namespace is missing"))?,
        )
        .map_err(backend_error)?;
        if Some(state.backing.to_hex()).as_deref() != backing.as_deref() {
            return Err(incompatible_schema("MRC3 backing and grants disagree"));
        }
        state.validate(&namespace)?;
    } else if delegation_json.is_some() {
        return Err(incompatible_schema(
            "nondelegated SQLite metadata contains grants",
        ));
    }
    tx.execute(
        "UPDATE mount_rs_metadata
         SET volume_id = 'sqlite-' || lower(hex(randomblob(16)))
         WHERE id=1 AND (volume_id IS NULL OR volume_id='')",
        [],
    )
    .map_err(backend_error)?;
    let volume_text: String = tx
        .query_row(
            "SELECT volume_id FROM mount_rs_metadata WHERE id=1",
            [],
            |row| row.get(0),
        )
        .map_err(backend_error)?;
    let volume = VolumeId::new(volume_text.clone())
        .map_err(|_| incompatible_schema("stored SQLite provider volume_id is invalid"))?;

    let version_tables = [
        (
            "mount_rs_version_state",
            [
                "id",
                "volume_id",
                "head_id",
                "next_sequence",
                "next_read_fence",
            ]
            .as_slice(),
        ),
        (
            "mount_rs_versions",
            [
                "id",
                "volume_id",
                "sequence",
                "parent_id",
                "restored_from",
                "forked_from",
                "namespace",
                "block_store_id",
                "kind",
                "created_at_ms",
                "durable",
                "operation_id",
            ]
            .as_slice(),
        ),
        (
            "mount_rs_version_pins",
            [
                "view_id",
                "volume_id",
                "version_id",
                "owner",
                "fence",
                "expires",
            ]
            .as_slice(),
        ),
    ];
    for (table, columns) in version_tables {
        if let Some(existing) = table_columns(&tx, table)? {
            require_columns(table, &existing, columns)?;
        } else if schema_is_current {
            return Err(incompatible_schema(format!(
                "current versioning schema is missing {table}"
            )));
        }
    }
    if !schema_is_current {
        tx.execute_batch(VERSION_SCHEMA).map_err(backend_error)?;
    }
    for (table, columns) in version_tables {
        let existing = table_columns(&tx, table)?
            .ok_or_else(|| incompatible_schema(format!("{table} table is missing")))?;
        require_columns(table, &existing, columns)?;
    }
    require_primary_key(&tx, "mount_rs_version_state", "id")?;
    require_primary_key(&tx, "mount_rs_versions", "id")?;
    require_unique_column(&tx, "mount_rs_versions", "operation_id")?;
    require_primary_key(&tx, "mount_rs_version_pins", "view_id")?;

    let state_volume: Option<String> = tx
        .query_row(
            "SELECT volume_id FROM mount_rs_version_state WHERE id=1",
            [],
            |row| row.get(0),
        )
        .optional()
        .map_err(backend_error)?;
    match state_volume {
        Some(state_volume) if state_volume != volume_text => {
            return Err(incompatible_schema(
                "version state belongs to another provider volume",
            ));
        }
        Some(_) => {}
        None => {
            tx.execute(
                "INSERT INTO mount_rs_version_state
                 (id, volume_id, head_id, next_sequence, next_read_fence)
                 VALUES (1, ?1, NULL, 1, 0)",
                params![volume_text],
            )
            .map_err(backend_error)?;
        }
    }
    let invalid_state: bool = tx
        .query_row(
            "SELECT next_sequence<=0 OR next_read_fence<0
             FROM mount_rs_version_state WHERE id=1",
            [],
            |row| row.get::<_, Option<bool>>(0),
        )
        .map_err(backend_error)?
        .unwrap_or(true);
    if invalid_state {
        return Err(incompatible_schema("version state counters are invalid"));
    }
    let invalid_versions: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM mount_rs_versions
             WHERE volume_id IS NULL OR volume_id<>?1)",
            params![volume.0],
            |row| row.get(0),
        )
        .map_err(backend_error)?;
    let invalid_pins: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM mount_rs_version_pins
             WHERE volume_id IS NULL OR volume_id<>?1)",
            params![volume.0],
            |row| row.get(0),
        )
        .map_err(backend_error)?;
    if invalid_versions || invalid_pins {
        return Err(incompatible_schema(
            "version records or pins cross provider volumes",
        ));
    }
    let persisted_head: Option<String> = tx
        .query_row(
            "SELECT head_id FROM mount_rs_version_state WHERE id=1",
            [],
            |row| row.get(0),
        )
        .map_err(backend_error)?;
    if let Some(head_id) = persisted_head {
        let head = VersionId::decode(&head_id)
            .map_err(|_| incompatible_schema("stored version head is malformed"))?;
        if head.volume != volume {
            return Err(incompatible_schema(
                "stored version head belongs to another provider volume",
            ));
        }
        if !stored_version_is_loadable(&tx, &head)? {
            return Err(incompatible_schema(
                "stored version head references an unreadable version",
            ));
        }
    }

    let schema_version = if stored_version == Some(VERSION_SCHEMA_VERSION) {
        VERSION_SCHEMA_VERSION
    } else {
        VERSION_SCHEMA_BASE_VERSION
    } + if namespace_changes {
        NAMESPACE_CHANGES_VERSION_RAISE
    } else {
        0
    };
    // Written only when it changes, so that opening a store that is already
    // current does not modify the file.
    if raised_version != Some(schema_version) {
        tx.execute(
            "INSERT INTO mount_rs_schema_versions(schema_name, schema_version)
             VALUES (?1, ?2)
             ON CONFLICT(schema_name) DO UPDATE SET schema_version=excluded.schema_version",
            params![VERSION_SCHEMA_NAME, schema_version],
        )
        .map_err(backend_error)?;
    }
    tx.commit().map_err(backend_error)
}

fn table_columns(connection: &Connection, table: &str) -> Result<Option<BTreeSet<String>>> {
    let exists: bool = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
            params![table],
            |row| row.get(0),
        )
        .map_err(backend_error)?;
    if !exists {
        return Ok(None);
    }
    let mut statement = connection
        .prepare(&format!("PRAGMA table_info(\"{table}\")"))
        .map_err(backend_error)?;
    let rows = statement
        .query_map([], |row| row.get::<_, String>(1))
        .map_err(backend_error)?;
    let mut columns = BTreeSet::new();
    for row in rows {
        columns.insert(row.map_err(backend_error)?);
    }
    Ok(Some(columns))
}

fn require_primary_key(connection: &Connection, table: &str, column: &str) -> Result<()> {
    let mut statement = connection
        .prepare(&format!("PRAGMA table_info(\"{table}\")"))
        .map_err(backend_error)?;
    let rows = statement
        .query_map([], |row| {
            Ok((row.get::<_, String>(1)?, row.get::<_, i64>(5)? > 0))
        })
        .map_err(backend_error)?;
    for row in rows {
        let (name, primary_key) = row.map_err(backend_error)?;
        if name == column && primary_key {
            return Ok(());
        }
    }
    Err(incompatible_schema(format!(
        "{table}.{column} must be a primary key"
    )))
}

fn require_unique_column(connection: &Connection, table: &str, column: &str) -> Result<()> {
    let indexes = {
        let mut statement = connection
            .prepare(&format!("PRAGMA index_list(\"{table}\")"))
            .map_err(backend_error)?;
        let rows = statement
            .query_map([], |row| {
                Ok((row.get::<_, String>(1)?, row.get::<_, i64>(2)? != 0))
            })
            .map_err(backend_error)?;
        let mut indexes = Vec::new();
        for row in rows {
            indexes.push(row.map_err(backend_error)?);
        }
        indexes
    };

    for (index, unique) in indexes {
        if !unique {
            continue;
        }
        let pragma_index = index.replace('"', "\"\"");
        let mut statement = connection
            .prepare(&format!("PRAGMA index_info(\"{pragma_index}\")"))
            .map_err(backend_error)?;
        let rows = statement
            .query_map([], |row| row.get::<_, Option<String>>(2))
            .map_err(backend_error)?;
        let mut columns = Vec::new();
        for row in rows {
            if let Some(name) = row.map_err(backend_error)? {
                columns.push(name);
            }
        }
        if columns.len() == 1 && columns[0] == column {
            return Ok(());
        }
    }

    Err(incompatible_schema(format!(
        "{table}.{column} must have a unique constraint"
    )))
}

fn require_columns(table: &str, actual: &BTreeSet<String>, expected: &[&str]) -> Result<()> {
    let missing = expected
        .iter()
        .filter(|column| !actual.contains(**column))
        .copied()
        .collect::<Vec<_>>();
    if missing.is_empty() {
        Ok(())
    } else {
        Err(incompatible_schema(format!(
            "{table} is missing required columns: {}",
            missing.join(", ")
        )))
    }
}

fn incompatible_schema(message: impl Into<String>) -> FsError {
    FsError::new(ErrorCode::Enotsup)
        .with_syscall("sqlite schema")
        .with_message(message.into())
}

fn load_volume_id(database: &Database) -> Result<VolumeId> {
    let value: String = database.run_blocking_unfolded(|connection| {
        connection
            .query_row(
                "SELECT volume_id FROM mount_rs_metadata WHERE id=1",
                [],
                |row| row.get(0),
            )
            .map_err(backend_error)
    })?;
    VolumeId::new(value)
}

/// Fenced single-writer metadata transactions; no file bytes are stored here.
#[derive(Clone)]
pub struct SqliteMetadataStore(Database, VolumeId);

impl SqliteMetadataStore {
    pub fn open_with_pool(path: impl AsRef<Path>, pool: &SqliteWorkerPool) -> Result<Self> {
        Self::connect(Some(path.as_ref()), Some(pool))
    }

    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::connect(Some(path.as_ref()), None)
    }
    pub fn in_memory() -> Result<Self> {
        Self::connect(None, None)
    }

    fn connect(path: Option<&Path>, pool: Option<&SqliteWorkerPool>) -> Result<Self> {
        let database = Database::open(path, Schema::Metadata, pool)?;
        let volume_id = load_volume_id(&database)?;
        Ok(Self(database, volume_id))
    }

    /// Keep each lease change in one immediate transaction. A busy attempt
    /// that yielded its worker must check the exact token and the database
    /// clock again. Renewing or releasing a lease preserves the cached
    /// namespace. A successful acquisition folds the previous owner's rows.
    async fn change_lease<T: Send + 'static>(
        &self,
        change: impl Fn(&Connection, &mut Option<super::changes::Published>) -> Result<T>
        + Send
        + 'static,
    ) -> Result<T> {
        write_owned(
            &self.0.owner,
            (),
            move |connection, mut published, ()| {
                let transaction = immediate_unless_active(connection)?;
                let value = change(connection, &mut published)?;
                if let Some(transaction) = transaction {
                    transaction.commit().map_err(write_error)?;
                }
                Ok((published, value))
            },
            |_| (),
            std::convert::identity,
        )
        .await
    }

    /// The current namespace, or `None` when its revision is still `known`.
    /// Reads the document and its change rows in one transaction and keeps a
    /// copy for the next publication to be compared with.
    async fn load_stored(&self, known: Option<i64>) -> Result<Option<LoadedMetadata>> {
        self.0
            .run_unfolded(move |connection, published| {
                let transaction = connection.unchecked_transaction().map_err(backend_error)?;
                let stored = StoredNamespace::read(&transaction, known)?;
                drop(transaction);
                if stored.mode.as_deref() == Some(INODE_WRITE_MODE) {
                    return Err(stale());
                }
                if known.is_some_and(|known| {
                    stored.revision != 0 && u64::try_from(known) == Ok(stored.revision)
                }) {
                    return Ok(None);
                }
                if stored.document.is_some() {
                    profile::add(Event::NamespaceReturned, stored.bytes() as u64);
                }
                let (namespace, log) = stored.decode()?.unzip();
                // Kept in the same job as the read, so the copy always matches
                // what this connection last saw, whether or not the caller is
                // still waiting.
                *published = namespace
                    .as_ref()
                    .zip(log)
                    .and_then(|(namespace, log)| stored.published(namespace, log));
                Ok(Some(LoadedMetadata {
                    revision: stored.revision,
                    namespace,
                }))
            })
            .await
    }
}

/// Immutable blocks, independently configurable from the metadata database.
#[derive(Clone)]
pub struct SqliteBlockStore(Database, Arc<PutGroup>);

const GET_BLOCK: &str = "SELECT bytes FROM mount_rs_blocks WHERE id=?1";
// length(blob) can inspect the record without reading all its overflow
// pages. Only materialize a small block or a mostly complete read. For a
// small slice of a large block, return the rowid and open a read-only
// incremental blob while this SELECT still holds the same read snapshot.
const GET_RANGE: &str = "SELECT rowid,
    CASE WHEN length(bytes)>?2 AND typeof(bytes)='blob' THEN NULL ELSE bytes END
    FROM mount_rs_blocks WHERE id=?1";
const READ_BATCH_BLOCKS: usize = 8;
const READ_BATCH_BYTES: usize = 256 * 1024;

struct ReadRange {
    id: BlockId,
    offset: usize,
    length: usize,
}

// A multi-block request normally needs whole chunks. Keep its simple
// lookup below, and use incremental I/O for individual slices.
fn read_range_row(
    connection: &Connection,
    row: &Row<'_>,
    offset: usize,
    length: usize,
) -> rusqlite::Result<Result<Vec<u8>>> {
    use rusqlite::types::ValueRef;
    let end = offset.saturating_add(length);
    let invalid =
        || FsError::new(ErrorCode::Eio).with_message("block extent exceeds immutable block length");
    match row.get_ref(1)? {
        ValueRef::Blob(bytes) => Ok(bytes
            .get(offset..end)
            .map(<[u8]>::to_vec)
            .ok_or_else(invalid)),
        ValueRef::Null => {
            let blob = connection.blob_open(
                rusqlite::MAIN_DB,
                c"mount_rs_blocks",
                c"bytes",
                row.get(0)?,
                true,
            )?;
            if end > blob.len() {
                return Ok(Err(invalid()));
            }
            let mut output = vec![0; length];
            blob.read_at_exact(&mut output, offset)?;
            blob.close()?;
            Ok(Ok(output))
        }
        _ => Ok(Err(FsError::new(ErrorCode::Eio).with_syscall("get block"))),
    }
}

// The owner must never hold a pointer into the caller's buffer. Copy only
// the requested slices out of SQLite and scatter on the awaiting task.
fn read_ranges(connection: &Connection, ranges: &[ReadRange]) -> rusqlite::Result<Result<Vec<u8>>> {
    let mut output = vec![0; ranges.iter().map(|range| range.length).sum()];
    let mut remaining = output.as_mut_slice();
    let tx = connection.unchecked_transaction()?;
    {
        let mut stmt = tx.prepare_cached(GET_BLOCK)?;
        for range in ranges {
            let (destination, rest) = remaining.split_at_mut(range.length);
            let copied = stmt.query_row([&range.id.0], |row| {
                Ok(match row.get_ref(0)? {
                    rusqlite::types::ValueRef::Blob(bytes) => {
                        copy_block_range(bytes, range.offset, destination)
                    }
                    _ => Err(FsError::new(ErrorCode::Eio).with_syscall("get block")),
                })
            })?;
            if let Err(error) = copied {
                return Ok(Err(error));
            }
            remaining = rest;
        }
    }
    tx.commit()?;
    Ok(Ok(output))
}

/// Puts waiting to share a transaction.
///
/// Every put is durable when it returns, which costs a commit, and commits
/// on one connection run one at a time, on the connection's thread. A put
/// leaves its bytes here and sends the worker a job. The job takes a
/// batch, commits it in one transaction and answers each put. If it
/// empties the queue, the other jobs can finish without touching SQLite.
///
/// Priority reads can pass queued writes, but cannot interrupt a commit.
/// After a read, serve follow-up reads and limit the next batch. A large
/// write-only backlog can still share a single commit.
///
/// Callers that put in a loop come back a moment after they are answered.
/// A commit that started the instant the first of them returned would hold
/// one block, and the rest would wait for it and share the one after: two
/// commits where one would do. So a job that finds fewer puts than were
/// in flight when the last transaction committed (the ones it held and the
/// ones that were waiting behind it) waits for the rest, for at most a
/// fraction of what that commit took.
#[derive(Default)]
struct PutGroup {
    pooled: bool,
    content_addressed: bool,
    queued: crossbeam_queue::SegQueue<QueuedPut>,
}

// Yield after this much input when serving reads. A single block can
// cross the byte threshold. Bound the work for tiny and empty blocks too.
const MIXED_PUT_BYTES: usize = 640 * 1024;
const MIXED_PUT_BLOCKS: usize = 64;
// Private stores also hash every input before BEGIN. Bound a write-only
// turn so new arrivals cannot extend a single hashing pass indefinitely.
const PRIVATE_PUT_BYTES: usize = 4 * 1024 * 1024;

#[derive(Default)]
pub(super) struct PutHints {
    expected: usize,
    gather_puts: Duration,
    gather_reads: Duration,
}

impl PutHints {
    /// Write-only turns spin briefly for returning writers. If a read
    /// overlapped the puts, use a timed receive instead. A full batch
    /// already has work waiting, while small blocks can use a longer
    /// read turn to assemble a batch. Never extend the wait on a slow
    /// commit or wait to group a single oversized block.
    fn after_commit(elapsed: Duration, expected: usize, committed: usize, full: bool) -> Self {
        let quarter = elapsed / 4;
        let gather_reads = if full && committed == 1 {
            Duration::ZERO
        } else if full {
            (quarter * 3).min(Duration::from_micros(875))
        } else {
            let factor = (expected / 2).clamp(1, 8) as u32;
            quarter
                .saturating_mul(factor)
                .min(Duration::from_micros(1250))
        };
        Self {
            expected,
            gather_puts: quarter.min(Duration::from_micros(250)),
            gather_reads,
        }
    }
}

impl PutGroup {
    /// Return whether the next batch should make room for reads. With only
    /// writes, return as soon as the previous number in flight is queued.
    fn gather(&self, state: &mut State) -> bool {
        if state.gather_reads(state.puts.gather_reads) {
            return true;
        }
        let expected = state.puts.expected;
        if self.queued.len() >= expected {
            return false;
        }
        let wait = state.puts.gather_puts;
        let started = Instant::now();
        while self.queued.len() < expected && started.elapsed() < wait {
            std::hint::spin_loop();
        }
        false
    }
}

struct QueuedPut {
    bytes: Vec<u8>,
    /// Set on a retry: the block gets a transaction of its own.
    alone: bool,
    answer: Settle<PutOutcome>,
}

enum PutOutcome {
    Stored(BlockId),
    Failed(FsError),
    /// Contention known not to have committed anything. The bytes go back
    /// to the caller, which waits off the connection's thread and tries
    /// again.
    Busy {
        error: FsError,
        bytes: Vec<u8>,
        /// The block was the only one in its transaction.
        single: bool,
    },
}

/// The job a put sends. If it is dropped without running, because the
/// connection is poisoned or the job could not be sent, it lets go of the
/// queued puts, whose callers are then told what any caller of a job that
/// did not run is told.
struct CommitQueued {
    group: Arc<PutGroup>,
    namespace_changes: bool,
    ran: bool,
}

impl CommitQueued {
    fn run(mut self, state: &mut State) {
        if self.group.queued.is_empty() {
            self.ran = true;
            return;
        }
        // If a priority read panics during gathering, Drop must still
        // release the queued puts before the owner is poisoned.
        let mixed = self.group.gather(state);
        self.ran = true;
        let mut shared = Vec::new();
        let mut alone = None;
        let mut remaining = if !mixed && self.group.content_addressed {
            PRIVATE_PUT_BYTES
        } else {
            MIXED_PUT_BYTES
        };
        while let Some(put) = self.group.queued.pop() {
            if put.alone {
                // Each retry needs a private transaction and can take
                // another full busy wait. Give other drives and reads
                // a turn after one. Every remaining put has its own job
                // to continue draining this queue.
                alone = Some(put);
                break;
            }
            remaining = remaining.saturating_sub(put.bytes.len());
            shared.push(put);
            if (mixed || self.group.content_addressed)
                && (remaining == 0 || shared.len() == MIXED_PUT_BLOCKS)
            {
                break;
            }
        }
        // Each transaction stores all of its blocks or none, and its puts
        // are answered here, on the thread that committed it, whether or
        // not their callers still wait. If this unwinds, the puts it had
        // taken are dropped unanswered and the connection is poisoned.
        if !shared.is_empty() {
            let started = Instant::now();
            let stored = self.store(state, &shared);
            // Counted before the answers go out, so that a caller that
            // comes straight back is not counted twice.
            state.puts = PutHints::after_commit(
                started.elapsed(),
                shared.len() + self.group.queued.len(),
                shared.len(),
                remaining == 0 || shared.len() >= MIXED_PUT_BLOCKS,
            );
            SqliteBlockStore::answer(shared, stored);
        }
        if let Some(put) = alone {
            let put = vec![put];
            let stored = self.store(state, &put);
            SqliteBlockStore::answer(put, stored);
        }
    }

    fn store(&self, state: &mut State, puts: &[QueuedPut]) -> Result<Vec<BlockId>> {
        Database::fold(self.namespace_changes, state)?;
        let connection = &mut state.connection;
        let store = |connection: &mut Connection| {
            SqliteBlockStore::put_once_on(
                connection,
                puts.iter().map(|put| put.bytes.as_slice()),
                self.group.content_addressed,
            )
        };
        if self.group.pooled {
            short_wait(connection, store)
        } else {
            store(connection)
        }
    }
}

impl Drop for CommitQueued {
    fn drop(&mut self) {
        if !self.ran {
            while self.group.queued.pop().is_some() {}
        }
    }
}

impl SqliteBlockStore {
    pub fn open_with_pool(path: impl AsRef<Path>, pool: &SqliteWorkerPool) -> Result<Self> {
        Self::connect(Some(path.as_ref()), Some(pool))
    }

    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::connect(Some(path.as_ref()), None)
    }
    pub fn in_memory() -> Result<Self> {
        Self::connect(None, None)
    }

    fn connect(path: Option<&Path>, pool: Option<&SqliteWorkerPool>) -> Result<Self> {
        let database = Database::open(path, Schema::Blocks, pool)?;
        Ok(Self::from_database(database))
    }

    fn from_database(database: Database) -> Self {
        let group = PutGroup {
            pooled: database.owner.is_pooled(),
            content_addressed: database.repository_id.is_some(),
            ..Default::default()
        };
        Self(database, Arc::new(group))
    }

    /// Queues `bytes` for the next transaction and waits for the answer
    /// without holding a thread.
    async fn put_queued(&self, bytes: Vec<u8>, alone: bool) -> Result<PutOutcome> {
        let (answer, reply) = owner::reply();
        // Queued before the job is sent, so some job always runs after the
        // block is here: this one, if no earlier one takes it.
        self.1.queued.push(QueuedPut {
            bytes,
            alone,
            answer,
        });
        let job = CommitQueued {
            group: Arc::clone(&self.1),
            namespace_changes: self.0.namespace_changes,
            ran: false,
        };
        self.0.owner.submit(move |state| job.run(state));
        reply.await
    }

    /// Tells each of `puts` what became of their transaction. Contention
    /// known not to have committed is answered as busy.
    fn answer(puts: Vec<QueuedPut>, stored: Result<Vec<BlockId>>) {
        let single = puts.len() == 1;
        match stored {
            Ok(ids) => {
                for (put, id) in puts.into_iter().zip(ids) {
                    put.answer.send(PutOutcome::Stored(id));
                }
            }
            Err(error) if error.code == ErrorCode::Eagain => {
                for put in puts {
                    put.answer.send(PutOutcome::Busy {
                        error: error.clone(),
                        bytes: put.bytes,
                        single,
                    });
                }
            }
            Err(error) => {
                for put in puts {
                    put.answer.send(PutOutcome::Failed(error.clone()));
                }
            }
        }
    }

    // Forward the retry future itself. An extra async layer would carry
    // another copy of each range request in the caller's boxed future.
    fn read_blocks<I: Send + 'static, T: Send + 'static>(
        &self,
        input: I,
        query: fn(&Connection, &I) -> rusqlite::Result<T>,
    ) -> impl std::future::Future<Output = Result<T>> {
        // A reader can be blocked by an exclusive lock on a rollback
        // journal database. Keep even the reserved reader available.
        let pooled = self.1.pooled;
        let namespace_changes = self.0.namespace_changes;
        retry_locked(input, move |input| {
            let group = self.1.clone();
            self.0.owner.run_first(move |state| {
                Database::fold(namespace_changes, state)?;
                let result = if pooled {
                    short_wait(&mut state.connection, |connection| {
                        Ok(query(connection, &input))
                    })?
                } else {
                    query(&state.connection, &input)
                };
                if !group.queued.is_empty() {
                    state.note_competing_read();
                }
                match result {
                    Ok(bytes) => Ok(Attempt::Done(bytes)),
                    Err(rusqlite::Error::QueryReturnedNoRows) => {
                        Err(FsError::new(ErrorCode::Enoent).with_syscall("get block"))
                    }
                    Err(error)
                        if pooled
                            && error.sqlite_error_code()
                                == Some(rusqlite::ErrorCode::DatabaseBusy) =>
                    {
                        Ok(Attempt::Locked(input, backend_error(error)))
                    }
                    Err(error) => Err(backend_error(error)),
                }
            })
        })
    }

    fn put_once_on<'a>(
        connection: &mut Connection,
        blocks: impl ExactSizeIterator<Item = &'a [u8]> + Clone,
        content_addressed: bool,
    ) -> Result<Vec<BlockId>> {
        let mut trace = mount_rs_core::diagnostics::RequestTrace::new("sqlite", "put_batch");
        let count = blocks.len();
        let mut ids = Vec::with_capacity(count);
        if content_addressed {
            // Hash on the worker, outside the SQLite write transaction. This
            // also keeps the per-request queue entry unchanged for all stores.
            ids.extend(blocks.clone().map(private::content_id));
        }
        let was_autocommit = connection.is_autocommit();
        let transaction = match connection.transaction_with_behavior(TransactionBehavior::Immediate)
        {
            Ok(transaction) => transaction,
            Err(error) => {
                return Err(
                    sqlite_busy_known_noncommit(&error, was_autocommit, "put block")
                        .unwrap_or_else(|| write_error(error)),
                );
            }
        };
        if content_addressed {
            private::insert_blocks(&transaction, blocks, &ids)?;
        } else {
            let mut generate = transaction
                .prepare_cached("SELECT lower(hex(randomblob(32)))")
                .map_err(write_error)?;
            let mut insert = transaction
                .prepare_cached("INSERT INTO mount_rs_blocks(id,bytes) VALUES(?1,?2)")
                .map_err(write_error)?;
            for bytes in blocks {
                let mut id: String = generate
                    .query_row([], |row| row.get(0))
                    .map_err(write_error)?;
                // Cluster this transaction's inserts in the primary key index.
                // Scattering them across the tree journals many more old pages
                // as the database grows. Share the first two random bytes and
                // keep 30 independently random bytes per block. A collision
                // still fails the entire transaction without overwriting data.
                if let Some(first) = ids.first() {
                    id.replace_range(..4, &first.0[..4]);
                }
                let inserted = insert.execute(params![id, bytes]).map_err(write_error)?;
                if inserted != 1 {
                    return Err(FsError::new(ErrorCode::Eio)
                        .with_syscall("put block")
                        .with_message("SQLite block insert was not applied"));
                }
                ids.push(BlockId(id));
            }
        }
        trace.stage("inserted", format_args!("blocks={count}"));
        if let Err(error) = transaction.commit() {
            return Err(sqlite_busy_known_noncommit(
                &error,
                connection.is_autocommit(),
                "put block",
            )
            .unwrap_or_else(|| write_error(error)));
        }
        trace.finish(format_args!("blocks={count}"));
        Ok(ids)
    }
}

fn ttl_ms(ttl: Duration) -> Result<i64> {
    let value = i64::try_from(ttl.as_millis()).map_err(|_| FsError::new(ErrorCode::Einval))?;
    if value == 0 {
        return Err(FsError::new(ErrorCode::Einval));
    }
    Ok(value)
}

fn lease_numbers(lease: &WriterLease) -> Result<(i64, i64)> {
    Ok((
        i64::try_from(lease.fence).map_err(|_| stale())?,
        i64::try_from(lease.expires_at_ms).map_err(|_| stale())?,
    ))
}
fn stale() -> FsError {
    FsError::new(ErrorCode::Estale).with_syscall("metadata lease")
}

/// Multi-statement operations need an immediate transaction unless
/// write_once has already opened one. Either way the connection stays
/// exclusively owned by this job through the commit or rollback.
fn immediate_unless_active(connection: &Connection) -> Result<Option<rusqlite::Transaction<'_>>> {
    connection
        .is_autocommit()
        .then(|| rusqlite::Transaction::new_unchecked(connection, TransactionBehavior::Immediate))
        .transpose()
        .map_err(write_error)
}

/// Why a plain publication's conditional statement changed nothing. The
/// statement is the successful-path CAS; only this exceptional path needs a
/// read, to tell a lost lease from a revision conflict.
fn publish_refusal(
    connection: &Connection,
    lease: &WriterLease,
    fence: i64,
    expires: i64,
    expected: i64,
) -> FsError {
    let classify = || -> Result<FsError> {
        let _tx = immediate_unless_active(connection)?;
        let (valid, actual_revision): (bool, i64) = connection
            .query_row(
                &format!(
                    "SELECT write_mode IS NULL AND owner=?1 AND fence=?2 AND expires=?3 AND expires>{NOW},
                            {CURRENT_REVISION}
                     FROM mount_rs_metadata WHERE id=1"
                ),
                params![lease.owner, fence, expires],
                |row| Ok((row.get::<_, Option<bool>>(0)?.unwrap_or(false), row.get(1)?)),
            )
            .map_err(backend_error)?;
        if valid && actual_revision != expected {
            return Ok(FsError::new(ErrorCode::Eagain).with_syscall("publish metadata"));
        }
        // Either the lease is gone, or the row was still valid and at the
        // expected revision, and an unexplained zero-row CAS fails closed.
        Ok(stale())
    };
    classify().unwrap_or_else(|error| error)
}

struct PinRenewalIdentity {
    volume_matches: bool,
    version_matches: bool,
    request_owner_matches: bool,
    lease_owner_matches: bool,
}

struct PinRenewalToken {
    fence: i64,
    expires_at_ms: i64,
}

fn plan_view_pin_renewal(
    identity: PinRenewalIdentity,
    current: PinRenewalToken,
    lease: PinRenewalToken,
    now_ms: i64,
    ttl_ms: i64,
) -> Result<i64> {
    if !identity.volume_matches
        || !identity.version_matches
        || !identity.request_owner_matches
        || !identity.lease_owner_matches
        || current.fence != lease.fence
        || current.expires_at_ms != lease.expires_at_ms
        || current.expires_at_ms <= now_ms
    {
        return Err(FsError::new(ErrorCode::Estale).with_syscall("renew view"));
    }
    now_ms
        .checked_add(ttl_ms)
        .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))
}

#[cfg(unix)]
fn mrc1_migration_required() -> FsError {
    FsError::new(ErrorCode::Ebusy)
        .with_syscall("bound concurrent SQLite metadata")
        .with_message("MRC1 requires migrate-concurrent-backing")
}

fn version_kind_name(kind: &VersionKind) -> &'static str {
    match kind {
        VersionKind::Initial => "initial",
        VersionKind::Snapshot => "snapshot",
        VersionKind::NamespacePublication => "namespace-publication",
        VersionKind::Restore => "restore",
        VersionKind::Fork => "fork",
    }
}

fn parse_version_kind(value: &str) -> Result<VersionKind> {
    match value {
        "initial" => Ok(VersionKind::Initial),
        "snapshot" => Ok(VersionKind::Snapshot),
        "namespace-publication" => Ok(VersionKind::NamespacePublication),
        "restore" => Ok(VersionKind::Restore),
        "fork" => Ok(VersionKind::Fork),
        _ => Err(FsError::new(ErrorCode::Enotsup)
            .with_syscall("load version")
            .with_message(format!("unknown version kind '{value}'"))),
    }
}

#[derive(Debug)]
struct RawVersion {
    id: String,
    parent_id: Option<String>,
    restored_from: Option<String>,
    forked_from: Option<String>,
    namespace: String,
    block_store_id: String,
    kind: String,
    created_at_ms: i64,
    durable: bool,
    volume_id: String,
    sequence: u64,
}

fn raw_version(row: &Row<'_>) -> rusqlite::Result<RawVersion> {
    Ok(RawVersion {
        id: row.get(0)?,
        parent_id: row.get(1)?,
        restored_from: row.get(2)?,
        forked_from: row.get(3)?,
        namespace: row.get(4)?,
        block_store_id: row.get(5)?,
        kind: row.get(6)?,
        created_at_ms: row.get(7)?,
        durable: row.get::<_, i64>(8)? != 0,
        volume_id: row.get(9)?,
        sequence: row.get(10)?,
    })
}

fn decode_raw_version(raw: RawVersion) -> Result<VersionInfo> {
    let volume = VolumeId::new(raw.volume_id)?;
    let id = VersionId::new(volume.clone(), raw.sequence)?;
    if raw.id != id.encode() {
        return Err(FsError::new(ErrorCode::Einval)
            .with_syscall("load version")
            .with_message("stored version id does not match its volume and sequence"));
    }
    let parent = raw
        .parent_id
        .as_deref()
        .map(VersionId::decode)
        .transpose()?;
    let restored_from = raw
        .restored_from
        .as_deref()
        .map(VersionId::decode)
        .transpose()?;
    let forked_from = raw
        .forked_from
        .as_deref()
        .map(VersionId::decode)
        .transpose()?;
    let namespace = serde_json::from_str(&raw.namespace).map_err(backend_error)?;
    let block_store_id = mount_rs_core::versioning::BlockStoreId::new(raw.block_store_id)?;
    let info = VersionInfo {
        id,
        parent,
        restored_from,
        forked_from,
        kind: parse_version_kind(&raw.kind)?,
        namespace,
        block_store_id,
        created_at_ms: raw.created_at_ms,
        durable: raw.durable,
    };
    info.validate()?;
    Ok(info)
}

const VERSION_SELECT: &str = "SELECT id, parent_id, restored_from, forked_from,
 namespace, block_store_id, kind, created_at_ms, durable, volume_id, sequence
 FROM mount_rs_versions";

fn raw_version_from_connection(
    connection: &Connection,
    id: &VersionId,
) -> Result<Option<RawVersion>> {
    connection
        .query_row(
            &format!("{VERSION_SELECT} WHERE id=?1"),
            params![id.encode()],
            raw_version,
        )
        .optional()
        .map_err(backend_error)
}

fn decode_version_for_id(raw: RawVersion, id: &VersionId) -> Result<VersionInfo> {
    let info = decode_raw_version(raw)?;
    info.validate_for_volume(&id.volume)?;
    if info.id != *id {
        return Err(FsError::new(ErrorCode::Enoent).with_syscall("load version"));
    }
    Ok(info)
}

fn load_version_from_connection(connection: &Connection, id: &VersionId) -> Result<VersionInfo> {
    let raw = raw_version_from_connection(connection, id)?
        .ok_or_else(|| FsError::new(ErrorCode::Enoent).with_syscall("load version"))?;
    decode_version_for_id(raw, id)
}

fn stored_version_is_loadable(connection: &Connection, id: &VersionId) -> Result<bool> {
    let Some(raw) = raw_version_from_connection(connection, id)? else {
        return Ok(false);
    };
    Ok(decode_version_for_id(raw, id).is_ok())
}

#[cfg(unix)]
struct DelegatedRow {
    revision: u64,
    namespace: Namespace,
    state: DelegationState,
}

#[cfg(unix)]
fn load_delegated(
    database: &Database,
    connection: &Connection,
    backing: Option<ConcurrentBackingId>,
) -> Result<DelegatedRow> {
    let (mode, stored, owner, fence, expires, revision, dev, ino, path): MetadataPublicationRow = connection.query_row(
        "SELECT write_mode, backing_id, owner, fence, expires, revision, physical_dev, physical_ino, physical_path FROM mount_rs_metadata WHERE id=1", [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?, row.get(6)?, row.get(7)?, row.get(8)?)),
    ).map_err(backend_error)?;
    if mode.as_deref() != Some(DELEGATED_WRITE_MODE)
        || backing.is_some_and(|id| Some(id.to_hex()).as_deref() != stored.as_deref())
    {
        return Err(stale());
    }
    if owner.is_some() || fence != CONCURRENT_FENCE_SENTINEL || expires != 0 {
        return Err(incompatible_schema("MRC3 legacy fence is invalid"));
    }
    require_matching_metadata_stamp(database, dev.as_deref(), ino.as_deref(), path.as_deref())?;
    let (namespace, state): (String, String) = connection
        .query_row(
            "SELECT namespace, delegation_state FROM mount_rs_metadata WHERE id=1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(backend_error)?;
    let namespace: Namespace = serde_json::from_str(&namespace).map_err(backend_error)?;
    let state: DelegationState = serde_json::from_str(&state).map_err(backend_error)?;
    if Some(state.backing.to_hex()).as_deref() != stored.as_deref() {
        return Err(stale());
    }
    state.validate(&namespace)?;
    Ok(DelegatedRow {
        revision: u64::try_from(revision).map_err(backend_error)?,
        namespace,
        state,
    })
}

#[cfg(unix)]
impl SqliteMetadataStore {
    async fn mutate_delegation<T: Send + 'static>(
        &self,
        backing: ConcurrentBackingId,
        expected: Option<u64>,
        mutation: impl FnOnce(&mut DelegatedRow) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let this = self.clone();
        self.0.with_concurrent_publish_timeout(move |connection| {
            let was_autocommit = connection.is_autocommit();
            let tx = match connection.transaction_with_behavior(TransactionBehavior::Immediate) {
                Ok(tx) => tx,
                Err(error) => return Err(sqlite_busy_known_noncommit(&error, was_autocommit, "mutate delegated SQLite metadata").unwrap_or_else(|| backend_error(error))),
            };
            let mut row = load_delegated(&this.0, &tx, Some(backing))?;
            if expected.is_some_and(|expected| row.revision != expected) { return Err(FsError::new(ErrorCode::Eagain)); }
            let previous = (row.revision, serde_json::to_string(&row.namespace).map_err(backend_error)?, serde_json::to_string(&row.state).map_err(backend_error)?);
            let result = mutation(&mut row)?;
            row.state.validate(&row.namespace)?;
            let revision = i64::try_from(row.revision).map_err(|_| FsError::new(ErrorCode::Eoverflow))?;
            let namespace_json = serde_json::to_string(&row.namespace).map_err(backend_error)?;
            let state_json = serde_json::to_string(&row.state).map_err(backend_error)?;
            if previous != (row.revision, namespace_json.clone(), state_json.clone()) {
                let changed = tx.execute("UPDATE mount_rs_metadata SET revision=?1, namespace=?2, delegation_state=?3 WHERE id=1 AND write_mode='MRC3'", params![revision, namespace_json, state_json]).map_err(backend_error)?;
                if changed != 1 { return Err(backend_error("SQLite delegation update returned zero rows")); }
            }
            this.0.current_file_stamp()?;
            if let Err(error) = tx.commit() {
                return Err(sqlite_busy_known_noncommit(&error, connection.is_autocommit(), "mutate delegated SQLite metadata").unwrap_or_else(|| backend_error(error)));
            }
            this.0.current_file_stamp()?;
            Ok(result)
        }).await
    }
}

#[cfg(unix)]
fn inode_conflict() -> FsError {
    FsError::new(ErrorCode::Eagain).with_syscall("publish SQLite inode metadata")
}

#[cfg(unix)]
fn checked_sqlite_next(revision: u64) -> Result<i64> {
    i64::try_from(revision)
        .ok()
        .and_then(|value| value.checked_add(1))
        .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))
}

#[cfg(unix)]
type InodeConditionalRow = (
    MetadataPublicationRow,
    (Option<u64>, Option<u64>, Option<String>),
);

fn inode_authority(
    database: &Database,
    connection: &Connection,
    backing: ConcurrentBackingId,
) -> Result<u64> {
    #[cfg(not(unix))]
    {
        let _ = (database, connection, backing);
        Err(FsError::new(ErrorCode::Enotsup))
    }
    #[cfg(unix)]
    {
        let row: MetadataPublicationRow = connection.query_row(
            "SELECT write_mode,backing_id,owner,fence,expires,revision,physical_dev,physical_ino,physical_path FROM mount_rs_metadata INDEXED BY mount_rs_inode_authority WHERE id=1",[],
            |row|Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?,row.get(5)?,row.get(6)?,row.get(7)?,row.get(8)?))).map_err(backend_error)?;
        validate_inode_authority(database, backing, row)
    }
}

#[cfg(unix)]
fn validate_inode_authority(
    database: &Database,
    backing: ConcurrentBackingId,
    row: MetadataPublicationRow,
) -> Result<u64> {
    require_matching_metadata_stamp(
        database,
        row.6.as_deref(),
        row.7.as_deref(),
        row.8.as_deref(),
    )?;
    validate_inode_authority_fields(database, backing, row)
}

#[cfg(unix)]
fn validate_inode_authority_fields(
    database: &Database,
    backing: ConcurrentBackingId,
    row: MetadataPublicationRow,
) -> Result<u64> {
    let (mode, stored, owner, fence, expires, revision, dev, ino, path) = row;
    if mode.as_deref() != Some(INODE_WRITE_MODE)
        || stored.as_deref() != Some(backing.to_hex().as_str())
    {
        return Err(stale());
    }
    let opened = database
        .opened_file
        .as_ref()
        .ok_or_else(|| FsError::new(ErrorCode::Enotsup))?;
    let persisted = FileStamp::from_text(dev.as_deref(), ino.as_deref())?
        .ok_or_else(|| incompatible_schema("MRC4 metadata has no trusted physical stamp"))?;
    if persisted != opened.stamp || path.as_deref() != Some(opened.auxiliary_path.as_str()) {
        return Err(stale());
    }
    if owner.is_some() || fence != CONCURRENT_FENCE_SENTINEL || expires != 0 || revision <= 0 {
        return Err(incompatible_schema(
            "invalid MRC4 authority fence or generation",
        ));
    }
    Ok(revision as u64)
}

#[cfg(unix)]
fn inode_guard_versions(
    connection: &Connection,
    generation: u64,
    namespace: &mut Namespace,
) -> Result<BTreeMap<u64, u64>> {
    let mut statement = connection
        .prepare(
            "SELECT inode,structural_generation,inode_revision,node FROM mount_rs_inode_guards",
        )
        .map_err(backend_error)?;
    let mut rows = statement.query([]).map_err(backend_error)?;
    let mut versions = BTreeMap::new();
    while let Some(row) = rows.next().map_err(backend_error)? {
        let inode: String = row.get(0).map_err(backend_error)?;
        let inode = inode.parse::<u64>().map_err(backend_error)?;
        let actual: u64 = row.get(1).map_err(backend_error)?;
        let revision: u64 = row.get(2).map_err(backend_error)?;
        let json: String = row.get(3).map_err(backend_error)?;
        if actual != generation
            || !namespace.nodes.contains_key(&inode)
            || versions.insert(inode, revision).is_some()
        {
            return Err(incompatible_schema(
                "MRC4 inode guard generation or identity invalid",
            ));
        }
        namespace
            .nodes
            .insert(inode, decode_inode_guard(inode, &json)?);
    }
    if !versions.keys().eq(namespace.nodes.keys()) {
        return Err(incompatible_schema(
            "MRC4 guard membership differs from namespace",
        ));
    }
    namespace.validate()?;
    Ok(versions)
}

fn decode_inode_guard(inode: u64, json: &str) -> Result<NodeMetadata> {
    profile::add(Event::InodeReturned, json.len() as u64);
    let node: NodeMetadata = serde_json::from_str(json).map_err(backend_error)?;
    if inode == 0 || node.stats.ino != inode {
        return Err(incompatible_schema("MRC4 inode guard identity mismatch"));
    }
    validate_node_kind(&node)?;
    Ok(node)
}

#[cfg(unix)]
fn rebuild_inode_guards(
    connection: &Connection,
    generation: u64,
    namespace: &Namespace,
) -> Result<()> {
    let generation = i64::try_from(generation).map_err(|_| FsError::new(ErrorCode::Eoverflow))?;
    let mut statement = connection.prepare("INSERT INTO mount_rs_inode_guards(inode,structural_generation,inode_revision,node) VALUES(?1,?2,0,?3)").map_err(backend_error)?;
    for (inode, node) in &namespace.nodes {
        let json = serde_json::to_string(node).map_err(backend_error)?;
        profile::add(Event::InodeSerialized, json.len() as u64);
        if statement
            .execute(params![inode.to_string(), generation, json])
            .map_err(backend_error)?
            != 1
        {
            return Err(stale());
        }
    }
    Ok(())
}

#[async_trait]
impl MetadataStore for SqliteMetadataStore {
    fn durable(&self) -> bool {
        self.0.durable
    }

    fn publish_includes_flush_barrier(&self) -> bool {
        // SQLite is opened with synchronous=FULL and publish commits an
        // autocommit transaction before returning.
        true
    }

    async fn load(&self) -> Result<LoadedMetadata> {
        Ok(self
            .load_stored(None)
            .await?
            .expect("a load without a known revision returns the namespace"))
    }

    async fn delegation_state(&self) -> Result<Option<DelegationState>> {
        #[cfg(not(unix))]
        {
            Err(FsError::new(ErrorCode::Enotsup))
        }
        #[cfg(unix)]
        {
            if !self.0.durable {
                return Err(FsError::new(ErrorCode::Enotsup));
            }
            let this = self.clone();
            self.0
                .run(move |connection| {
                    let mode: Option<String> = connection
                        .query_row(
                            "SELECT write_mode FROM mount_rs_metadata WHERE id=1",
                            [],
                            |row| row.get(0),
                        )
                        .map_err(backend_error)?;
                    if mode.as_deref() != Some(DELEGATED_WRITE_MODE) {
                        return Ok(None);
                    }
                    Ok(Some(load_delegated(&this.0, connection, None)?.state))
                })
                .await
        }
    }

    async fn prepare_delegated_mode(
        &self,
        backing: ConcurrentBackingId,
        expected_revision: u64,
    ) -> Result<()> {
        #[cfg(not(unix))]
        {
            let _ = (backing, expected_revision);
            Err(FsError::new(ErrorCode::Enotsup))
        }
        #[cfg(unix)]
        {
            if !self.0.durable {
                return Err(FsError::new(ErrorCode::Enotsup));
            }
            let this = self.clone();
            self.0.run(move |connection| {
            let tx = connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(backend_error)?;
            let (mode, stored, revision, namespace, owner, fence, expires, dev, ino, path): MetadataClaimRow = tx.query_row(
                "SELECT write_mode, backing_id, revision, namespace, owner, fence, expires, physical_dev, physical_ino, physical_path FROM mount_rs_metadata WHERE id=1", [],
                |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?,row.get(5)?,row.get(6)?,row.get(7)?,row.get(8)?,row.get(9)?)),
            ).map_err(backend_error)?;
            if mode.as_deref() == Some(DELEGATED_WRITE_MODE) {
                let current = load_delegated(&this.0, &tx, Some(backing))?;
                return if current.revision == expected_revision {
                    Ok(())
                } else {
                    Err(FsError::new(ErrorCode::Eagain))
                };
            }
            if owner.is_some() || expires != 0 {
                return Err(FsError::new(ErrorCode::Ebusy));
            }
            match mode.as_deref() {
                None if stored.is_none() && fence != CONCURRENT_FENCE_SENTINEL => {}
                Some(BOUND_WRITE_MODE)
                    if stored.as_deref() == Some(backing.to_hex().as_str())
                        && fence == CONCURRENT_FENCE_SENTINEL => {}
                _ => return Err(FsError::new(ErrorCode::Ebusy)),
            }
            if u64::try_from(revision).map_err(backend_error)? != expected_revision {
                return Err(FsError::new(ErrorCode::Eagain));
            }
            require_matching_metadata_stamp(
                &this.0,
                dev.as_deref(),
                ino.as_deref(),
                path.as_deref(),
            )?;
            let namespace: Namespace =
                serde_json::from_str(namespace.as_deref().ok_or_else(|| {
                    FsError::new(ErrorCode::Ebusy)
                        .with_message("initialize namespace before offline MRC3 enrollment")
                })?)
                .map_err(backend_error)?;
            namespace.validate()?;
            if namespace.nodes.values().any(|node| node.stats.nlink == 0) {
                return Err(FsError::new(ErrorCode::Ebusy)
                    .with_message("unowned orphan nodes prevent MRC3 enrollment"));
            }
            let (head, versions, pins): (Option<String>, i64, i64) = tx.query_row("SELECT head_id, (SELECT count(*) FROM mount_rs_versions), (SELECT count(*) FROM mount_rs_version_pins) FROM mount_rs_version_state WHERE id=1", [], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?))).map_err(backend_error)?;
            if head.is_some() || versions != 0 || pins != 0 {
                return Err(FsError::new(ErrorCode::Ebusy));
            }
            let state = DelegationState::new(backing);
            state.validate(&namespace)?;
            let changed = tx.execute("UPDATE mount_rs_metadata SET write_mode='MRC3', backing_id=?1, fence=?2, delegation_state=?3 WHERE id=1", params![backing.to_hex(), CONCURRENT_FENCE_SENTINEL, serde_json::to_string(&state).map_err(backend_error)?]).map_err(backend_error)?;
            if changed != 1 {
                return Err(backend_error(
                    "SQLite delegation enrollment returned zero rows",
                ));
            }
            this.0.current_file_stamp()?;
            tx.commit().map_err(backend_error)?;
            this.0.current_file_stamp()?;
            Ok(())
            }).await
        }
    }

    async fn checkout(&self, request: &CheckoutRequest) -> Result<DirectoryGrant> {
        #[cfg(not(unix))]
        {
            let _ = request;
            Err(FsError::new(ErrorCode::Enotsup))
        }
        #[cfg(unix)]
        {
            let request = request.clone();
            self.mutate_delegation(request.backing, None, move |row| {
                row.state
                    .checkout(&row.namespace, request.root, &request.owner)
            })
            .await
        }
    }

    async fn publish_delegated(
        &self,
        publication: &DelegatedPublish,
        namespace: Namespace,
    ) -> Result<u64> {
        #[cfg(not(unix))]
        {
            let _ = (publication, namespace);
            Err(FsError::new(ErrorCode::Enotsup))
        }
        #[cfg(unix)]
        {
            let publication = publication.clone();
            self.mutate_delegation(
                publication.backing,
                Some(publication.expected_revision),
                move |row| {
                    row.state
                        .authorize_publish(&row.namespace, &namespace, &publication.token)?;
                    row.revision = row
                        .revision
                        .checked_add(1)
                        .filter(|revision| *revision <= i64::MAX as u64)
                        .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
                    row.namespace = namespace;
                    Ok(row.revision)
                },
            )
            .await
        }
    }

    async fn checkin(&self, release: &DelegatedCheckin) -> Result<()> {
        #[cfg(not(unix))]
        {
            let _ = release;
            Err(FsError::new(ErrorCode::Enotsup))
        }
        #[cfg(unix)]
        {
            let release = release.clone();
            self.mutate_delegation(release.backing, None, move |row| {
                if row.state.retired.contains(&release.token) {
                    return Ok(());
                }
                if row.revision != release.expected_revision {
                    return Err(FsError::new(ErrorCode::Eagain));
                }
                row.state.checkin(&release.token, &row.namespace)
            })
            .await
        }
    }

    async fn recover(&self, recovery: &DelegatedRecovery) -> Result<()> {
        #[cfg(not(unix))]
        {
            let _ = recovery;
            Err(FsError::new(ErrorCode::Enotsup))
        }
        #[cfg(unix)]
        {
            let recovery = recovery.clone();
            self.mutate_delegation(recovery.backing, None, move |row| {
                let old_namespace = serde_json::to_string(&row.namespace).map_err(backend_error)?;
                row.state
                    .recover(recovery.root, recovery.expected_fence, &mut row.namespace)?;
                if serde_json::to_string(&row.namespace).map_err(backend_error)? != old_namespace {
                    row.revision = row
                        .revision
                        .checked_add(1)
                        .filter(|revision| *revision <= i64::MAX as u64)
                        .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
                }
                Ok(())
            })
            .await
        }
    }

    async fn load_if_changed(&self, known_revision: u64) -> Result<Option<LoadedMetadata>> {
        // Out-of-range caller revisions cannot match SQLite's integer domain.
        self.load_stored(Some(i64::try_from(known_revision).unwrap_or(-1)))
            .await
    }

    async fn inode_mode_state(&self) -> Result<Option<InodeModeState>> {
        let this = self.clone();
        self.0
            .run(move |connection| {
                let tx = connection.transaction().map_err(backend_error)?;
                let mode: Option<String> = tx
                    .query_row(
                        "SELECT write_mode FROM mount_rs_metadata WHERE id=1",
                        [],
                        |row| row.get(0),
                    )
                    .map_err(backend_error)?;
                if mode.as_deref() != Some(INODE_WRITE_MODE) {
                    return Ok(None);
                }
                let backing: String = tx
                    .query_row(
                        "SELECT backing_id FROM mount_rs_metadata WHERE id=1",
                        [],
                        |row| row.get(0),
                    )
                    .map_err(backend_error)?;
                let backing = ConcurrentBackingId::from_hex(&backing).map_err(backend_error)?;
                let structural_generation = inode_authority(&this.0, &tx, backing)?;
                Ok(Some(InodeModeState {
                    backing,
                    structural_generation,
                }))
            })
            .await
    }

    async fn prepare_inode_mode(
        &self,
        backing: ConcurrentBackingId,
        expected_revision: u64,
    ) -> Result<()> {
        #[cfg(not(unix))]
        {
            let _ = (backing, expected_revision);
            return Err(FsError::new(ErrorCode::Enotsup));
        }
        #[cfg(unix)]
        {
            let this = self.clone();
            self.0.with_concurrent_publish_timeout(move |connection| {
                let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate).map_err(backend_error)?;
                let (mode, stored, owner, fence, expires, revision, dev, ino, path): MetadataPublicationRow = tx.query_row(
                    "SELECT write_mode, backing_id, owner, fence, expires, revision, physical_dev, physical_ino, physical_path FROM mount_rs_metadata WHERE id=1", [],
                    |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?,row.get(5)?,row.get(6)?,row.get(7)?,row.get(8)?))).map_err(backend_error)?;
                if mode.as_deref() != Some(BOUND_WRITE_MODE) || stored.as_deref() != Some(backing.to_hex().as_str()) { return Err(stale()); }
                require_matching_metadata_stamp(&this.0,dev.as_deref(),ino.as_deref(),path.as_deref())?;
                if owner.is_some() || fence != CONCURRENT_FENCE_SENTINEL || expires != 0 { return Err(incompatible_schema("invalid MRC4 enrollment fence")); }
                if revision <= 0 || u64::try_from(revision).ok() != Some(expected_revision) { return Err(inode_conflict()); }
                let json: String = tx.query_row("SELECT namespace FROM mount_rs_metadata WHERE id=1",[],|row|row.get(0)).map_err(backend_error)?;
                let namespace: Namespace = serde_json::from_str(&json).map_err(backend_error)?;
                namespace.validate()?;
                tx.execute("DELETE FROM mount_rs_inode_guards",[]).map_err(backend_error)?;
                let next = checked_sqlite_next(expected_revision)?;
                let wrapped = encode_inode_namespace(&namespace)?;
                profile::add(Event::NamespaceSerialized, wrapped.len() as u64);
                let wrapped = String::from_utf8(wrapped).map_err(backend_error)?;
                rebuild_inode_guards(&tx, next as u64, &namespace)?;
                if tx.execute("UPDATE mount_rs_metadata SET write_mode='MRC4', revision=?1, namespace=?2 WHERE id=1 AND write_mode='MRC2' AND revision=?3",params![next,wrapped,expected_revision]).map_err(backend_error)? != 1 { return Err(stale()); }
                this.0.current_file_stamp()?;
                tx.commit().map_err(backend_error)?;
                this.0.current_file_stamp()?;
                Ok(())
            }).await
        }
    }

    async fn load_inode_snapshot(
        &self,
        backing: ConcurrentBackingId,
    ) -> Result<InodeMetadataSnapshot> {
        let this = self.clone();
        self.0.run(move |connection| {
        let tx = connection.transaction().map_err(backend_error)?;
        let structural_generation = inode_authority(&this.0, &tx, backing)?;
        let json: String = tx
            .query_row(
                "SELECT namespace FROM mount_rs_metadata WHERE id=1",
                [],
                |row| row.get(0),
            )
            .map_err(backend_error)?;
        profile::add(Event::NamespaceReturned, json.len() as u64);
        let mut namespace: Namespace = decode_inode_namespace(json.as_bytes())?;
        let mut inode_revisions = BTreeMap::new();
        let mut statement = tx.prepare("SELECT inode, structural_generation, inode_revision, node FROM mount_rs_inode_guards").map_err(backend_error)?;
        let mut rows = statement.query([]).map_err(backend_error)?;
        while let Some(row) = rows.next().map_err(backend_error)? {
            let inode: String = row.get(0).map_err(backend_error)?;
            let inode = inode.parse::<u64>().map_err(backend_error)?;
            let generation: u64 = row.get(1).map_err(backend_error)?;
            let revision: u64 = row.get(2).map_err(backend_error)?;
            let json: String = row.get(3).map_err(backend_error)?;
            if generation != structural_generation
                || !namespace.nodes.contains_key(&inode)
                || inode_revisions.insert(inode, revision).is_some()
            {
                return Err(incompatible_schema(
                    "MRC4 inode membership or generation mismatch",
                ));
            }
            namespace
                .nodes
                .insert(inode, decode_inode_guard(inode, &json)?);
        }
        let snapshot = InodeMetadataSnapshot {
            structural_generation,
            namespace,
            inode_revisions,
        };
        snapshot.validate()?;
        Ok(snapshot)
        }).await
    }

    async fn load_inode(&self, backing: ConcurrentBackingId, inode: u64) -> Result<LoadedInode> {
        self.load_inode_if_changed(backing, inode, None)
            .await?
            .ok_or_else(|| incompatible_schema("unconditional inode load omitted payload"))
    }

    async fn load_inode_if_changed(
        &self,
        backing: ConcurrentBackingId,
        inode: u64,
        known: Option<InodeVersion>,
    ) -> Result<Option<LoadedInode>> {
        #[cfg(not(unix))]
        {
            let _ = (backing, inode, known);
            Err(FsError::new(ErrorCode::Enotsup))
        }
        #[cfg(unix)]
        {
            self.0.require_fresh_inode_read_file()?;
            let this = self.clone();
            self.0
                .run(move |connection| {
                    let known_generation =
                        known.and_then(|version| i64::try_from(version.structural_generation).ok());
                    let known_revision =
                        known.and_then(|version| i64::try_from(version.inode_revision).ok());
                    // One statement reads root authority and the selected guard from
                    // the same SQLite snapshot. CASE avoids fetching the JSON overflow
                    // pages entirely on an exact token match.
                    let (authority, guard): InodeConditionalRow = connection
                        .query_row(
                            INODE_CONDITIONAL_SQL,
                            params![inode.to_string(), known_generation, known_revision],
                            |row| {
                                Ok((
                                    (
                                        row.get(0)?,
                                        row.get(1)?,
                                        row.get(2)?,
                                        row.get(3)?,
                                        row.get(4)?,
                                        row.get(5)?,
                                        row.get(6)?,
                                        row.get(7)?,
                                        row.get(8)?,
                                    ),
                                    (row.get(9)?, row.get(10)?, row.get(11)?),
                                ))
                            },
                        )
                        .map_err(backend_error)?;
                    let generation = validate_inode_authority_fields(&this.0, backing, authority)?;
                    this.0.require_fresh_inode_read_file()?;
                    let (structural_generation, inode_revision, json) = guard;
                    let structural_generation = structural_generation.ok_or_else(stale)?;
                    let inode_revision = inode_revision.ok_or_else(stale)?;
                    if structural_generation != generation {
                        return Err(incompatible_schema("MRC4 inode generation mismatch"));
                    }
                    let version = InodeVersion {
                        structural_generation,
                        inode_revision,
                    };
                    if known == Some(version) {
                        return Ok(None);
                    }
                    let json =
                        json.ok_or_else(|| incompatible_schema("MRC4 inode payload missing"))?;
                    Ok(Some(LoadedInode {
                        version,
                        node: decode_inode_guard(inode, &json)?,
                    }))
                })
                .await
        }
    }

    async fn publish_inode_if_version(
        &self,
        backing: ConcurrentBackingId,
        inode: u64,
        expected: InodeVersion,
        node: NodeMetadata,
    ) -> Result<InodeVersion> {
        #[cfg(not(unix))]
        {
            let _ = (backing, inode, expected, node);
            return Err(FsError::new(ErrorCode::Enotsup));
        }
        #[cfg(unix)]
        {
            let this = self.clone();
            self.0.with_concurrent_publish_timeout(move |connection| {
                let was_autocommit = connection.is_autocommit();
                let tx = match connection.transaction_with_behavior(TransactionBehavior::Immediate) {
                    Ok(tx) => tx,
                    Err(error) => return Err(sqlite_busy_known_noncommit(&error,was_autocommit,"publish SQLite inode").unwrap_or_else(||backend_error(error))),
                };
                let generation = inode_authority(&this.0,&tx,backing)?;
                if generation != expected.structural_generation { return Err(inode_conflict()); }
                let row: Option<(u64,u64,String)> = tx.query_row("SELECT structural_generation,inode_revision,node FROM mount_rs_inode_guards WHERE inode=?1",params![inode.to_string()],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?))).optional().map_err(backend_error)?;
                let (stored_generation,revision,json) = row.ok_or_else(stale)?;
                if stored_generation != generation { return Err(incompatible_schema("MRC4 inode generation mismatch")); }
                if revision != expected.inode_revision { return Err(inode_conflict()); }
                let original = decode_inode_guard(inode, &json)?;
                validate_inode_publication(inode,&original,&node)?;
                let next = checked_sqlite_next(revision)?;
                let json = serde_json::to_string(&node).map_err(backend_error)?;
                profile::add(Event::InodeSerialized, json.len() as u64);
                if tx.execute("UPDATE mount_rs_inode_guards SET inode_revision=?1,node=?2 WHERE inode=?3 AND structural_generation=?4 AND inode_revision=?5",params![next,json,inode.to_string(),generation,revision]).map_err(backend_error)? != 1 { return Err(inode_conflict()); }
                this.0.current_file_stamp()?;
                if let Err(error) = tx.commit() { return Err(sqlite_busy_known_noncommit(&error,connection.is_autocommit(),"publish SQLite inode").unwrap_or_else(||backend_error(error))); }
                this.0.current_file_stamp()?;
                Ok(InodeVersion { structural_generation:generation,inode_revision:next as u64 })
            }).await
        }
    }

    async fn publish_structure_if_versions(
        &self,
        backing: ConcurrentBackingId,
        expected_generation: u64,
        expected_inode_revisions: &BTreeMap<u64, u64>,
        namespace: Namespace,
    ) -> Result<u64> {
        #[cfg(not(unix))]
        {
            let _ = (
                backing,
                expected_generation,
                expected_inode_revisions,
                namespace,
            );
            return Err(FsError::new(ErrorCode::Enotsup));
        }
        #[cfg(unix)]
        {
            namespace.validate()?;
            let next = checked_sqlite_next(expected_generation)?;
            let json =
                String::from_utf8(encode_inode_namespace(&namespace)?).map_err(backend_error)?;
            profile::add(Event::NamespaceSerialized, json.len() as u64);
            let this = self.clone();
            let expected_inode_revisions = expected_inode_revisions.clone();
            self.0.with_concurrent_publish_timeout(move |connection| {
                let expected_inode_revisions = &expected_inode_revisions;
                let was_autocommit = connection.is_autocommit();
                let tx = match connection.transaction_with_behavior(TransactionBehavior::Immediate) {
                    Ok(tx) => tx,
                    Err(error) => return Err(sqlite_busy_known_noncommit(&error,was_autocommit,"publish SQLite structure").unwrap_or_else(||backend_error(error))),
                };
                if inode_authority(&this.0,&tx,backing)? != expected_generation { return Err(inode_conflict()); }
                let base: String = tx.query_row("SELECT namespace FROM mount_rs_metadata WHERE id=1", [], |row| row.get(0)).map_err(backend_error)?;
                profile::add(Event::NamespaceReturned, base.len() as u64);
                let mut base = decode_inode_namespace(base.as_bytes())?;
                let actual = inode_guard_versions(&tx,expected_generation,&mut base)?;

                if &actual != expected_inode_revisions { return Err(inode_conflict()); }
                if tx.execute("UPDATE mount_rs_metadata SET revision=?1,namespace=?2 WHERE id=1 AND write_mode='MRC4' AND revision=?3",params![next,json,expected_generation]).map_err(backend_error)? != 1 { return Err(inode_conflict()); }
                tx.execute("DELETE FROM mount_rs_inode_guards",[]).map_err(backend_error)?;
                rebuild_inode_guards(&tx,next as u64,&namespace)?;
                this.0.current_file_stamp()?;
                if let Err(error) = tx.commit() { return Err(sqlite_busy_known_noncommit(&error,connection.is_autocommit(),"publish SQLite structure").unwrap_or_else(||backend_error(error))); }
                this.0.current_file_stamp()?;
                Ok(next as u64)
            }).await
        }
    }

    async fn concurrent_mode_state(&self) -> Result<ConcurrentModeState> {
        let this = self.clone();
        self.0.run(move |connection| {
        #[cfg(not(unix))]
        let _ = &this;
        let (mode, backing, physical_dev, physical_ino, physical_path):
            (Option<String>, Option<String>, Option<String>, Option<String>, Option<String>) = connection
            .query_row(
                "SELECT write_mode, backing_id, physical_dev, physical_ino, physical_path FROM mount_rs_metadata WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
            )
            .map_err(backend_error)?;
        match (mode.as_deref(), backing) {
            (None, None) => Ok(ConcurrentModeState::Legacy),
            (Some(CONCURRENT_WRITE_MODE), None) => Ok(ConcurrentModeState::Mrc1),
            (Some(BOUND_WRITE_MODE), Some(id)) => {
                #[cfg(unix)]
                {
                    require_matching_metadata_stamp(
                        &this.0,
                        physical_dev.as_deref(),
                        physical_ino.as_deref(),
                        physical_path.as_deref(),
                    )?;
                    ConcurrentBackingId::from_hex(&id)
                        .map(ConcurrentModeState::Mrc2)
                        .map_err(|_| incompatible_schema("invalid bound SQLite backing ID"))
                }
                #[cfg(not(unix))]
                {
                    let _ = (id, physical_dev, physical_ino, physical_path);
                    Err(incompatible_schema(
                        "MRC2 SQLite metadata requires a Unix file stamp",
                    ))
                }
            }
            _ => Err(incompatible_schema(
                "invalid SQLite concurrent mode and backing ID",
            )),
        }
        }).await
    }

    async fn preflight_new_bound_mode(&self) -> Result<()> {
        if !self.0.durable {
            return Err(FsError::new(ErrorCode::Enotsup)
                .with_syscall("preflight new bound SQLite metadata")
                .with_message("concurrent SQLite metadata requires a file-backed database"));
        }
        #[cfg(not(unix))]
        {
            Err(incompatible_schema(
                "MRC2 SQLite metadata requires a Unix file stamp",
            ))
        }
        #[cfg(unix)]
        {
            let this = self.clone();
            self.0.run(move |connection| {
            let (mode, backing, revision, namespace, owner, fence, expires, dev, ino, path):
                MetadataClaimRow = connection
                .query_row(
                    "SELECT write_mode, backing_id, revision, namespace, owner, fence, expires,
                            physical_dev, physical_ino, physical_path FROM mount_rs_metadata WHERE id=1",
                    [],
                    |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                            row.get(5)?,
                            row.get(6)?,
                            row.get(7)?,
                            row.get(8)?,
                            row.get(9)?,
                        ))
                    },
                )
                .map_err(backend_error)?;
            if mode.is_some() || backing.is_some() {
                return Err(FsError::new(ErrorCode::Ebusy)
                    .with_syscall("preflight new bound SQLite metadata"));
            }
            require_matching_metadata_stamp(
                &this.0,
                dev.as_deref(),
                ino.as_deref(),
                path.as_deref(),
            )?;
            let (head, versions, pins): (Option<String>, i64, i64) = connection
                .query_row(
                    "SELECT head_id, (SELECT count(*) FROM mount_rs_versions),
                        (SELECT count(*) FROM mount_rs_version_pins)
                 FROM mount_rs_version_state WHERE id=1",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .map_err(backend_error)?;
            if revision != 0
                || namespace.is_some()
                || owner.is_some()
                || fence != 0
                || expires != 0
                || head.is_some()
                || versions != 0
                || pins != 0
            {
                return Err(FsError::new(ErrorCode::Ebusy)
                    .with_syscall("preflight new bound SQLite metadata")
                    .with_message(
                        "a populated or fenced Legacy volume needs an offline migration",
                    ));
            }
            this.0.current_file_stamp()?;
            Ok(())
            }).await
        }
    }

    async fn prepare_bound_concurrent_mode(&self, backing: ConcurrentBackingId) -> Result<()> {
        if !self.0.durable {
            return Err(FsError::new(ErrorCode::Enotsup)
                .with_syscall("prepare bound concurrent SQLite volume")
                .with_message(
                    "independent concurrent writers require a file-backed SQLite database",
                ));
        }
        #[cfg(not(unix))]
        {
            let _ = backing;
            Err(incompatible_schema(
                "MRC2 SQLite metadata requires a Unix file stamp",
            ))
        }
        #[cfg(unix)]
        {
            let this = self.clone();
            self.0.run(move |connection| {
            let tx = connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(backend_error)?;
            let (mode, stored, revision, namespace, owner, fence, expires, physical_dev, physical_ino, physical_path):
            MetadataClaimRow = tx
            .query_row("SELECT write_mode, backing_id, revision, namespace, owner, fence, expires, physical_dev, physical_ino, physical_path FROM mount_rs_metadata WHERE id=1", [], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?, row.get(6)?, row.get(7)?, row.get(8)?, row.get(9)?))
            }).map_err(backend_error)?;
            if mode.as_deref() == Some(BOUND_WRITE_MODE) {
                if stored.as_deref() != Some(backing.to_hex().as_str()) {
                    return Err(stale());
                }
                require_matching_metadata_stamp(
                    &this.0,
                    physical_dev.as_deref(),
                    physical_ino.as_deref(),
                    physical_path.as_deref(),
                )?;
                if owner.is_none() && fence == CONCURRENT_FENCE_SENTINEL && expires == 0 {
                    return Ok(());
                }
                return Err(incompatible_schema(
                    "bound concurrent marker and fence disagree",
                ));
            }
            if mode.as_deref() == Some(CONCURRENT_WRITE_MODE) {
                return Err(mrc1_migration_required());
            }
            if mode.is_some() || stored.is_some() {
                return Err(incompatible_schema(
                    "unsupported SQLite concurrent write mode",
                ));
            }
            let physical = require_matching_metadata_stamp(
                &this.0,
                physical_dev.as_deref(),
                physical_ino.as_deref(),
                physical_path.as_deref(),
            )?;
            let (head, versions, pins): (Option<String>, i64, i64) = tx.query_row(
            "SELECT head_id, (SELECT count(*) FROM mount_rs_versions), (SELECT count(*) FROM mount_rs_version_pins) FROM mount_rs_version_state WHERE id=1",
            [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        ).map_err(backend_error)?;
            if revision != 0
                || namespace.is_some()
                || owner.is_some()
                || fence != 0
                || expires != 0
                || head.is_some()
                || versions != 0
                || pins != 0
            {
                return Err(FsError::new(ErrorCode::Ebusy)
                    .with_syscall("prepare bound concurrent SQLite volume")
                    .with_message("a fenced legacy volume needs an offline migration"));
            }
            let changed = tx.execute(
            "UPDATE mount_rs_metadata SET write_mode='MRC2', backing_id=?1, fence=?2
             WHERE id=1 AND write_mode IS NULL AND backing_id IS NULL AND revision=0 AND namespace IS NULL
               AND owner IS NULL AND fence=0 AND expires=0 AND physical_dev=?3 AND physical_ino=?4 AND physical_path=?5",
            params![backing.to_hex(), CONCURRENT_FENCE_SENTINEL, physical.dev.to_string(), physical.ino.to_string(), physical_path],
        ).map_err(backend_error)?;
            if changed != 1 {
                return Err(backend_error("SQLite bound mode update returned zero rows"));
            }
            this.0.current_file_stamp()?;
            tx.commit().map_err(backend_error)?;
            this.0.current_file_stamp()?;
            Ok(())
            }).await
        }
    }

    async fn acquire_writer(&self, owner: &str, ttl: Duration) -> Result<WriterLease> {
        if owner.is_empty() {
            return Err(FsError::new(ErrorCode::Einval));
        }
        let ttl = ttl_ms(ttl)?;
        let sql = format!(
            "UPDATE mount_rs_metadata SET owner=?1, fence=fence+1, expires={NOW}+?2
            WHERE id=1 AND write_mode IS NULL AND (owner IS NULL OR expires<={NOW})
              AND fence<9223372036854775807 AND ?2<=9223372036854775807-{NOW}"
        );
        let owner = owner.to_owned();
        let namespace_changes = self.0.namespace_changes;
        // Not folded first: an attempt that finds the lease held must leave
        // the holder's rows alone.
        self.change_lease(move |tx, published| {
            let owner = owner.as_str();
            let changed = tx.execute(&sql, params![owner, ttl]).map_err(write_error)?;
            if changed > 1 {
                return Err(backend_error(
                    "SQLite writer acquisition changed multiple rows",
                ));
            }
            if changed == 1 && namespace_changes {
                // The lease is this caller's once the transaction
                // commits, and it commits with the rows folded or not at
                // all: the new writer starts from a plain document.
                *published = None;
                fold_namespace_changes(tx)?;
            }
            if changed == 1 {
                let (fence, expires_at_ms): (u64, u64) = tx
                    .query_row(
                        "SELECT fence, expires FROM mount_rs_metadata WHERE id=1 AND owner=?1",
                        params![owner],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .map_err(write_error)?;
                return Ok(WriterLease {
                    owner: owner.to_owned(),
                    fence,
                    expires_at_ms,
                });
            }
            let mode: Option<String> = tx
                .query_row(
                    "SELECT write_mode FROM mount_rs_metadata WHERE id=1",
                    [],
                    |row| row.get(0),
                )
                .map_err(write_error)?;
            if mode.is_some() {
                return Err(FsError::new(ErrorCode::Ebusy)
                    .with_syscall("acquire writer")
                    .with_message("SQLite volume is in concurrent write mode"));
            }
            Err(FsError::new(ErrorCode::Eagain).with_syscall("acquire writer"))
        })
        .await
    }

    async fn renew_writer(&self, lease: &WriterLease, ttl: Duration) -> Result<WriterLease> {
        let ttl = ttl_ms(ttl)?;
        let (fence, expires) = lease_numbers(lease)?;
        let lease = lease.clone();
        let sql = format!(
            "UPDATE mount_rs_metadata SET expires={NOW}+?4
            WHERE id=1 AND write_mode IS NULL AND owner=?1 AND fence=?2 AND expires=?3 AND expires>{NOW}
              AND ?4<=9223372036854775807-{NOW}"
        );
        self.change_lease(move |tx, _published| {
            let changed = tx
                .execute(&sql, params![lease.owner, fence, expires, ttl])
                .map_err(write_error)?;
            if changed == 0 {
                return Err(stale());
            }
            if changed > 1 {
                return Err(backend_error("SQLite writer renewal changed multiple rows"));
            }
            let expires_at_ms = tx
                .query_row(
                    "SELECT expires FROM mount_rs_metadata WHERE id=1 AND owner=?1 AND fence=?2",
                    params![lease.owner, fence],
                    |row| row.get(0),
                )
                .map_err(write_error)?;
            Ok(WriterLease {
                expires_at_ms,
                ..lease.clone()
            })
        })
        .await
    }

    async fn release_writer(&self, lease: &WriterLease) -> Result<()> {
        let (fence, expires) = lease_numbers(lease)?;
        let lease = lease.clone();
        let sql = format!(
            "UPDATE mount_rs_metadata SET owner=NULL, expires=0
            WHERE id=1 AND write_mode IS NULL AND owner=?1 AND fence=?2 AND expires=?3 AND expires>{NOW}"
        );
        self.change_lease(move |tx, _published| {
            let changed = tx
                .execute(&sql, params![lease.owner, fence, expires])
                .map_err(write_error)?;
            if changed != 1 {
                return Err(stale());
            }
            Ok(())
        })
        .await
    }

    async fn publish(
        &self,
        expected_revision: u64,
        lease: &WriterLease,
        namespace: Namespace,
    ) -> Result<u64> {
        let expected =
            i64::try_from(expected_revision).map_err(|_| FsError::new(ErrorCode::Eoverflow))?;
        let next = expected
            .checked_add(1)
            .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
        let (fence, expires) = lease_numbers(lease)?;
        let lease = lease.clone();
        // One job from taking the copy to putting the new one back: the
        // copy always describes what this connection stored, whether or
        // not the caller is still waiting when the statement commits.
        write_owned(
            &self.0.owner,
            namespace,
            move |connection, published, namespace| {
                let lease = &lease;
                // What this connection stored or loaded at the expected revision, if
                // it did: the publication is then the difference from it.
                let mut prior = published.filter(|prior| prior.revision == expected_revision);
                let append = match &prior {
                    Some(prior) => super::changes::encode(prior, &namespace)?
                        .filter(|append| prior.appends(append.row.len())),
                    None => None,
                };
                if let Some(append) = append {
                    profile::add(Event::NamespaceSerialized, append.row.len() as u64);
                    let base = prior.as_ref().map(|prior| prior.base_revision as i64);
                    // The fenced conditional INSERT decides the publication, as the
                    // conditional UPDATE does for a whole document. The covering
                    // index answers the fence without touching the row that holds
                    // the document. The document must also be the one the rows kept
                    // here were counted against: another connection may have folded
                    // them into it since.
                    let insert = |connection: &Connection| {
                        connection
                            .prepare_cached(&format!(
                                "INSERT INTO mount_rs_namespace_changes(revision, changes)
                         SELECT ?1, ?2 FROM mount_rs_metadata INDEXED BY mount_rs_inode_authority
                         WHERE id=1 AND write_mode IS NULL AND {CURRENT_REVISION}=?3 AND owner=?4
                           AND fence=?5 AND expires=?6 AND expires>{NOW} AND revision=?7"
                            ))
                            .and_then(|mut statement| {
                                statement.execute(params![
                                    next,
                                    append.row,
                                    expected,
                                    lease.owner,
                                    fence,
                                    expires,
                                    base
                                ])
                            })
                            .map_err(write_error)
                    };
                    let changed = if append.dead.is_empty() {
                        // One statement, as for a whole document.
                        insert(connection)?
                    } else {
                        // The rows this one supersedes go in the same transaction.
                        let transaction = immediate_unless_active(connection)?;
                        let changed = insert(connection)?;
                        if changed == 1 {
                            {
                                let mut delete = connection
                                    .prepare_cached(
                                        "DELETE FROM mount_rs_namespace_changes WHERE revision=?1",
                                    )
                                    .map_err(write_error)?;
                                for revision in &append.dead {
                                    delete
                                        .execute(params![*revision as i64])
                                        .map_err(write_error)?;
                                }
                            }
                            if let Some(transaction) = transaction {
                                transaction.commit().map_err(write_error)?;
                            }
                        }
                        changed
                    };
                    if changed == 1
                        && let Some(mut prior) = prior.take()
                    {
                        prior.log.stored(next as u64, append);
                        prior.revision = next as u64;
                        prior.namespace = namespace;
                        return Ok(prior);
                    }
                    // Refused. The whole-document path below finds out why, and
                    // stores the document if the only reason is that the rows are
                    // not the ones known here.
                    prior = None;
                }
                let document = serde_json::to_string(&namespace).map_err(backend_error)?;
                profile::add(Event::NamespaceSerialized, document.len() as u64);
                // `at` is the revision the metadata row holds, which is the
                // document's.
                let publish = |connection: &Connection, at: i64| {
                    connection
                        .prepare_cached(&format!(
                            "UPDATE mount_rs_metadata SET revision=?1, namespace=?2
                     WHERE id=1 AND write_mode IS NULL AND revision=?3 AND owner=?4 AND fence=?5
                       AND expires=?6 AND expires>{NOW}"
                        ))
                        .and_then(|mut statement| {
                            statement.execute(params![
                                next,
                                document,
                                at,
                                lease.owner,
                                fence,
                                expires
                            ])
                        })
                        .map_err(write_error)
                };
                let changed = if prior.as_ref().is_some_and(|prior| prior.log.is_empty()) {
                    // Dedicated owners keep the single autocommit statement.
                    publish(connection, expected)?
                } else {
                    // There are change rows, or there may be (this connection has
                    // not seen the stored namespace at this revision). The document
                    // replaces them, in one transaction.
                    let transaction = immediate_unless_active(connection)?;
                    // With rows, the current revision is the last row's and the
                    // metadata row still holds the document's. Compare the first
                    // here, and let the conditional statement match the second once
                    // the rows are gone: nothing else can write in between.
                    let (document_revision, current): (i64, i64) = connection
                        .query_row(
                            &format!(
                                "SELECT revision, {CURRENT_REVISION} FROM mount_rs_metadata
                         INDEXED BY mount_rs_inode_authority WHERE id=1"
                            ),
                            [],
                            |row| Ok((row.get(0)?, row.get(1)?)),
                        )
                        .map_err(write_error)?;
                    let changed = if current == expected {
                        connection
                            .execute_batch(CLEAR_NAMESPACE_CHANGES)
                            .map_err(write_error)?;
                        publish(connection, document_revision)?
                    } else {
                        0
                    };
                    if changed == 1
                        && let Some(transaction) = transaction
                    {
                        transaction.commit().map_err(write_error)?;
                    }
                    if changed != 1 && current == expected {
                        // Under the writer lock, a refused CAS at exactly
                        // this revision is stale or unexplained. The
                        // enclosing transaction must roll back any clears.
                        return Err(stale());
                    }
                    changed
                };
                if changed != 1 {
                    return Err(publish_refusal(connection, lease, fence, expires, expected));
                }
                Ok(super::changes::Published {
                    revision: next as u64,
                    base_revision: next as u64,
                    base_bytes: document.len(),
                    log: super::changes::Log::new(&namespace),
                    namespace,
                })
            },
            |prepared| prepared.namespace,
            |published| {
                let revision = published.revision;
                (Some(published), revision)
            },
        )
        .await
    }

    async fn publish_bound_if_revision(
        &self,
        backing: ConcurrentBackingId,
        expected_revision: u64,
        namespace: Namespace,
    ) -> Result<u64> {
        #[cfg(not(unix))]
        {
            let _ = (backing, expected_revision, namespace);
            Err(incompatible_schema(
                "MRC2 SQLite metadata requires a Unix file stamp",
            ))
        }
        #[cfg(unix)]
        {
            namespace.validate()?;
            let expected =
                i64::try_from(expected_revision).map_err(|_| FsError::new(ErrorCode::Eoverflow))?;
            let next = expected
                .checked_add(1)
                .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
            let namespace_json = serde_json::to_string(&namespace).map_err(backend_error)?;
            profile::add(Event::NamespaceSerialized, namespace_json.len() as u64);
            let backing_text = backing.to_hex();
            let this = self.clone();
            self.0.with_concurrent_publish_timeout(move |connection| {
            let was_autocommit = connection.is_autocommit();
            let tx = match connection.transaction_with_behavior(TransactionBehavior::Immediate) {
                Ok(tx) => tx,
                Err(error) => return Err(sqlite_busy_known_noncommit(
                    &error, was_autocommit, "publish bound concurrent SQLite metadata"
                ).unwrap_or_else(|| backend_error(error))),
            };
            let (mode, stored, owner, fence, expires, actual_revision, physical_dev, physical_ino, physical_path):
                MetadataPublicationRow = tx.query_row(
                    "SELECT write_mode, backing_id, owner, fence, expires, revision, physical_dev, physical_ino, physical_path FROM mount_rs_metadata WHERE id=1",
                    [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?, row.get(6)?, row.get(7)?, row.get(8)?))
                ).map_err(backend_error)?;
            if mode.as_deref() == Some(CONCURRENT_WRITE_MODE) { return Err(mrc1_migration_required()); }
            if mode.as_deref() != Some(BOUND_WRITE_MODE) || stored.as_deref() != Some(&backing_text) {
                return Err(stale());
            }
            let physical = require_matching_metadata_stamp(
                &this.0,
                physical_dev.as_deref(),
                physical_ino.as_deref(),
                physical_path.as_deref(),
            )?;
            if owner.is_some() || fence != CONCURRENT_FENCE_SENTINEL || expires != 0 {
                return Err(incompatible_schema("bound concurrent mode fence is invalid"));
            }
            if actual_revision != expected {
                return Err(FsError::new(ErrorCode::Eagain).with_syscall("publish bound concurrent SQLite metadata"));
            }
            let changed = tx.execute(
                "UPDATE mount_rs_metadata SET revision=?1, namespace=?2
                 WHERE id=1 AND write_mode='MRC2' AND backing_id=?3 AND owner IS NULL
                   AND fence=?4 AND expires=0 AND revision=?5
                   AND physical_dev=?6 AND physical_ino=?7 AND physical_path=?8",
                params![next, namespace_json, backing_text, CONCURRENT_FENCE_SENTINEL, expected, physical.dev.to_string(), physical.ino.to_string(), physical_path],
            ).map_err(backend_error)?;
            if changed != 1 { return Err(stale()); }
            this.0.current_file_stamp()?;
            if let Err(error) = tx.commit() {
                return Err(sqlite_busy_known_noncommit(
                    &error, connection.is_autocommit(), "publish bound concurrent SQLite metadata"
                ).unwrap_or_else(|| backend_error(error)));
            }
            this.0.current_file_stamp()?;
            Ok(next as u64)
        }).await
        }
    }

    async fn migrate_mrc1_to_bound_mode(
        &self,
        backing: ConcurrentBackingId,
        expected_revision: u64,
    ) -> Result<()> {
        if !self.0.durable {
            return Err(FsError::new(ErrorCode::Enotsup)
                .with_syscall("migrate concurrent SQLite metadata")
                .with_message("concurrent SQLite metadata requires a file-backed database"));
        }
        #[cfg(not(unix))]
        {
            let _ = (backing, expected_revision);
            Err(incompatible_schema(
                "MRC2 SQLite metadata requires a Unix file stamp",
            ))
        }
        #[cfg(unix)]
        {
            let expected =
                i64::try_from(expected_revision).map_err(|_| FsError::new(ErrorCode::Eoverflow))?;
            let this = self.clone();
            self.0.run(move |connection| {
            let tx = connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(backend_error)?;
            let (mode, stored, revision, owner, fence, expires, physical_dev, physical_ino, physical_path):
            MetadataMigrationRow = tx.query_row(
                "SELECT write_mode, backing_id, revision, owner, fence, expires, physical_dev, physical_ino, physical_path FROM mount_rs_metadata WHERE id=1",
                [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?, row.get(6)?, row.get(7)?, row.get(8)?))
            ).map_err(backend_error)?;
            if mode.as_deref() == Some(BOUND_WRITE_MODE) {
                if stored.as_deref() != Some(backing.to_hex().as_str()) {
                    return Err(stale());
                }
                require_matching_metadata_stamp(
                    &this.0,
                    physical_dev.as_deref(),
                    physical_ino.as_deref(),
                    physical_path.as_deref(),
                )?;
                if owner.is_some() || fence != CONCURRENT_FENCE_SENTINEL || expires != 0 {
                    return Err(incompatible_schema(
                        "bound concurrent marker and fence disagree",
                    ));
                }
                return if revision == expected {
                    Ok(())
                } else {
                    Err(FsError::new(ErrorCode::Eagain)
                        .with_syscall("migrate concurrent SQLite metadata"))
                };
            }
            if mode.as_deref() != Some(CONCURRENT_WRITE_MODE)
                || stored.is_some()
                || owner.is_some()
                || fence != CONCURRENT_FENCE_SENTINEL
                || expires != 0
            {
                return Err(FsError::new(ErrorCode::Ebusy)
                    .with_syscall("migrate concurrent SQLite metadata"));
            }
            if revision != expected {
                return Err(FsError::new(ErrorCode::Eagain)
                    .with_syscall("migrate concurrent SQLite metadata"));
            }
            let physical = require_matching_metadata_stamp(
                &this.0,
                physical_dev.as_deref(),
                physical_ino.as_deref(),
                physical_path.as_deref(),
            )?;
            let (head, versions, pins): (Option<String>, i64, i64) = tx.query_row(
            "SELECT head_id, (SELECT count(*) FROM mount_rs_versions), (SELECT count(*) FROM mount_rs_version_pins) FROM mount_rs_version_state WHERE id=1",
            [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        ).map_err(backend_error)?;
            if head.is_some() || versions != 0 || pins != 0 {
                return Err(FsError::new(ErrorCode::Ebusy)
                    .with_syscall("migrate concurrent SQLite metadata")
                    .with_message("version state prevents concurrent backing migration"));
            }
            let changed = tx
                .execute(
                    "UPDATE mount_rs_metadata SET write_mode='MRC2', backing_id=?1
             WHERE id=1 AND write_mode='MRC1' AND backing_id IS NULL AND revision=?2
               AND owner IS NULL AND fence=?3 AND expires=0
               AND physical_dev=?4 AND physical_ino=?5 AND physical_path=?6",
                    params![
                        backing.to_hex(),
                        expected,
                        CONCURRENT_FENCE_SENTINEL,
                        physical.dev.to_string(),
                        physical.ino.to_string(),
                        physical_path
                    ],
                )
                .map_err(backend_error)?;
            if changed != 1 {
                return Err(stale());
            }
            this.0.current_file_stamp()?;
            tx.commit().map_err(backend_error)?;
            this.0.current_file_stamp()?;
            Ok(())
            }).await
        }
    }

    async fn preflight_mrc1_to_bound_mode(&self, expected_revision: u64) -> Result<()> {
        if !self.0.durable {
            return Err(FsError::new(ErrorCode::Enotsup)
                .with_syscall("preflight MRC1 SQLite metadata")
                .with_message("concurrent SQLite metadata requires a file-backed database"));
        }
        #[cfg(not(unix))]
        {
            let _ = expected_revision;
            Err(incompatible_schema(
                "MRC2 SQLite metadata requires a Unix file stamp",
            ))
        }
        #[cfg(unix)]
        {
            let expected =
                i64::try_from(expected_revision).map_err(|_| FsError::new(ErrorCode::Eoverflow))?;
            let this = self.clone();
            self.0.run(move |connection| {
            let (mode, backing, revision, owner, fence, expires, dev, ino, path):
                MetadataMigrationRow = connection
                .query_row(
                    "SELECT write_mode, backing_id, revision, owner, fence, expires,
                            physical_dev, physical_ino, physical_path FROM mount_rs_metadata WHERE id=1",
                    [],
                    |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                            row.get(5)?,
                            row.get(6)?,
                            row.get(7)?,
                            row.get(8)?,
                        ))
                    },
                )
                .map_err(backend_error)?;
            if mode.as_deref() != Some(CONCURRENT_WRITE_MODE)
                || backing.is_some()
                || owner.is_some()
                || fence != CONCURRENT_FENCE_SENTINEL
                || expires != 0
            {
                return Err(
                    FsError::new(ErrorCode::Ebusy).with_syscall("preflight MRC1 SQLite metadata")
                );
            }
            if revision != expected {
                return Err(
                    FsError::new(ErrorCode::Eagain).with_syscall("preflight MRC1 SQLite metadata")
                );
            }
            require_matching_metadata_stamp(
                &this.0,
                dev.as_deref(),
                ino.as_deref(),
                path.as_deref(),
            )?;
            let (head, versions, pins): (Option<String>, i64, i64) = connection
                .query_row(
                    "SELECT head_id, (SELECT count(*) FROM mount_rs_versions),
                        (SELECT count(*) FROM mount_rs_version_pins)
                 FROM mount_rs_version_state WHERE id=1",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .map_err(backend_error)?;
            if head.is_some() || versions != 0 || pins != 0 {
                return Err(FsError::new(ErrorCode::Ebusy)
                    .with_syscall("preflight MRC1 SQLite metadata")
                    .with_message("version state prevents concurrent backing migration"));
            }
            this.0.current_file_stamp()?;
            Ok(())
            }).await
        }
    }

    async fn preflight_trusted_unstamped_mrc1(
        &self,
        expected_revision: u64,
        expected_volume: VolumeId,
    ) -> Result<()> {
        if !self.0.durable {
            return Err(FsError::new(ErrorCode::Enotsup)
                .with_syscall("preflight trusted SQLite MRC1 reenrollment"));
        }
        #[cfg(not(unix))]
        {
            let _ = (expected_revision, expected_volume);
            Err(incompatible_schema(
                "trusted SQLite MRC1 reenrollment requires a Unix file stamp",
            ))
        }
        #[cfg(unix)]
        {
            let expected =
                i64::try_from(expected_revision).map_err(|_| FsError::new(ErrorCode::Eoverflow))?;
            let this = self.clone();
            self.0
                .run(move |connection| {
                    let (mode, backing, revision, owner, fence, expires, volume, dev, ino, path):
                TrustedMrc1MigrationRow = connection
                .query_row(
                    "SELECT write_mode, backing_id, revision, owner, fence, expires,
                            volume_id, physical_dev, physical_ino, physical_path
                     FROM mount_rs_metadata WHERE id=1",
                    [],
                    |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                            row.get(5)?,
                            row.get(6)?,
                            row.get(7)?,
                            row.get(8)?,
                            row.get(9)?,
                        ))
                    },
                )
                .map_err(backend_error)?;
                    if mode.as_deref() != Some(CONCURRENT_WRITE_MODE)
                        || backing.is_some()
                        || owner.is_some()
                        || fence != CONCURRENT_FENCE_SENTINEL
                        || expires != 0
                    {
                        return Err(FsError::new(ErrorCode::Ebusy)
                            .with_syscall("preflight trusted SQLite MRC1 reenrollment"));
                    }
                    if revision != expected {
                        return Err(FsError::new(ErrorCode::Eagain)
                            .with_syscall("preflight trusted SQLite MRC1 reenrollment"));
                    }
                    if volume != expected_volume.as_str() {
                        return Err(FsError::new(ErrorCode::Estale)
                            .with_syscall("preflight trusted SQLite MRC1 reenrollment")
                            .with_message(
                                "expected SQLite volume ID selects a different timeline",
                            ));
                    }
                    if FileStamp::from_text(dev.as_deref(), ino.as_deref())?.is_some()
                        || path.is_some()
                    {
                        return Err(FsError::new(ErrorCode::Enotsup)
                            .with_syscall("preflight trusted SQLite MRC1 reenrollment")
                            .with_message("stamped MRC1 metadata uses ordinary migration"));
                    }
                    this.0.require_concurrent_local_file("metadata")?;
                    this.0.current_auxiliary_path()?;
                    let (head, versions, pins): (Option<String>, i64, i64) = connection
                        .query_row(
                            "SELECT head_id, (SELECT count(*) FROM mount_rs_versions),
                        (SELECT count(*) FROM mount_rs_version_pins)
                 FROM mount_rs_version_state WHERE id=1",
                            [],
                            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                        )
                        .map_err(backend_error)?;
                    if head.is_some() || versions != 0 || pins != 0 {
                        return Err(FsError::new(ErrorCode::Ebusy)
                            .with_syscall("preflight trusted SQLite MRC1 reenrollment")
                            .with_message("version state prevents trusted reenrollment"));
                    }
                    this.0.current_file_stamp()?;
                    Ok(())
                })
                .await
        }
    }

    async fn migrate_trusted_unstamped_mrc1(
        &self,
        backing: ConcurrentBackingId,
        expected_revision: u64,
        expected_volume: VolumeId,
    ) -> Result<()> {
        if !self.0.durable {
            return Err(FsError::new(ErrorCode::Enotsup)
                .with_syscall("migrate trusted SQLite MRC1 metadata"));
        }
        #[cfg(not(unix))]
        {
            let _ = (backing, expected_revision, expected_volume);
            Err(incompatible_schema(
                "trusted SQLite MRC1 reenrollment requires a Unix file stamp",
            ))
        }
        #[cfg(unix)]
        {
            let expected =
                i64::try_from(expected_revision).map_err(|_| FsError::new(ErrorCode::Eoverflow))?;
            let this = self.clone();
            self.0
                .run(move |connection| {
                    let tx = connection
                        .transaction_with_behavior(TransactionBehavior::Immediate)
                        .map_err(backend_error)?;
                    let (mode, stored, revision, owner, fence, expires, volume, dev, ino, path):
                TrustedMrc1MigrationRow = tx
                .query_row(
                    "SELECT write_mode, backing_id, revision, owner, fence, expires,
                            volume_id, physical_dev, physical_ino, physical_path
                     FROM mount_rs_metadata WHERE id=1",
                    [],
                    |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                            row.get(5)?,
                            row.get(6)?,
                            row.get(7)?,
                            row.get(8)?,
                            row.get(9)?,
                        ))
                    },
                )
                .map_err(backend_error)?;
                    if mode.as_deref() != Some(CONCURRENT_WRITE_MODE)
                        || stored.is_some()
                        || owner.is_some()
                        || fence != CONCURRENT_FENCE_SENTINEL
                        || expires != 0
                    {
                        return Err(FsError::new(ErrorCode::Ebusy)
                            .with_syscall("migrate trusted SQLite MRC1 metadata"));
                    }
                    if revision != expected {
                        return Err(FsError::new(ErrorCode::Eagain)
                            .with_syscall("migrate trusted SQLite MRC1 metadata"));
                    }
                    if volume != expected_volume.as_str() {
                        return Err(FsError::new(ErrorCode::Estale)
                            .with_syscall("migrate trusted SQLite MRC1 metadata")
                            .with_message(
                                "expected SQLite volume ID selects a different timeline",
                            ));
                    }
                    if FileStamp::from_text(dev.as_deref(), ino.as_deref())?.is_some()
                        || path.is_some()
                    {
                        return Err(FsError::new(ErrorCode::Enotsup)
                            .with_syscall("migrate trusted SQLite MRC1 metadata")
                            .with_message("stamped MRC1 metadata uses ordinary migration"));
                    }
                    let physical = this.0.require_concurrent_local_file("metadata")?;
                    let physical_path = this.0.current_auxiliary_path()?;
                    let (head, versions, pins): (Option<String>, i64, i64) = tx
                        .query_row(
                            "SELECT head_id, (SELECT count(*) FROM mount_rs_versions),
                        (SELECT count(*) FROM mount_rs_version_pins)
                 FROM mount_rs_version_state WHERE id=1",
                            [],
                            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                        )
                        .map_err(backend_error)?;
                    if head.is_some() || versions != 0 || pins != 0 {
                        return Err(FsError::new(ErrorCode::Ebusy)
                            .with_syscall("migrate trusted SQLite MRC1 metadata")
                            .with_message("version state prevents trusted reenrollment"));
                    }
                    let changed = tx
                        .execute(
                            "UPDATE mount_rs_metadata SET write_mode='MRC2', backing_id=?1,
                        physical_dev=?2, physical_ino=?3, physical_path=?4
                 WHERE id=1 AND write_mode='MRC1' AND backing_id IS NULL
                   AND revision=?5 AND volume_id=?6 AND owner IS NULL
                   AND fence=?7 AND expires=0
                   AND physical_dev IS NULL AND physical_ino IS NULL AND physical_path IS NULL",
                            params![
                                backing.to_hex(),
                                physical.dev.to_string(),
                                physical.ino.to_string(),
                                physical_path,
                                expected,
                                expected_volume.as_str(),
                                CONCURRENT_FENCE_SENTINEL
                            ],
                        )
                        .map_err(backend_error)?;
                    if changed != 1 {
                        return Err(FsError::new(ErrorCode::Eagain)
                            .with_syscall("migrate trusted SQLite MRC1 metadata"));
                    }
                    this.0.current_file_stamp()?;
                    tx.commit().map_err(backend_error)?;
                    this.0.current_file_stamp()?;
                    Ok(())
                })
                .await
        }
    }

    async fn flush(&self) -> Result<()> {
        self.0.flush().await
    }
}

#[async_trait]
impl VersionedMetadataStore for SqliteMetadataStore {
    fn volume_id(&self) -> VolumeId {
        self.1.clone()
    }

    async fn version_head(&self) -> Result<Option<VersionHead>> {
        let this = self.clone();
        self.0
            .run(move |connection| {
                let tx = connection
                    .transaction_with_behavior(TransactionBehavior::Deferred)
                    .map_err(backend_error)?;
                let revision: i64 = tx
                    .query_row(
                        "SELECT revision FROM mount_rs_metadata WHERE id=1",
                        [],
                        |row| row.get(0),
                    )
                    .map_err(backend_error)?;
                let head_id: Option<String> = tx
                    .query_row(
                        "SELECT head_id FROM mount_rs_version_state WHERE id=1",
                        [],
                        |row| row.get(0),
                    )
                    .map_err(backend_error)?;
                let head = if let Some(id) = head_id {
                    let version = VersionId::decode(&id).map_err(|_| {
                        FsError::new(ErrorCode::Eio)
                            .with_syscall("version head")
                            .with_message("stored version head is malformed")
                    })?;
                    if version.volume != this.1 {
                        return Err(FsError::new(ErrorCode::Eio)
                            .with_syscall("version head")
                            .with_message("stored version head belongs to another volume"));
                    }
                    if !stored_version_is_loadable(&tx, &version)? {
                        return Err(FsError::new(ErrorCode::Eio)
                            .with_syscall("version head")
                            .with_message("stored version head references an unreadable version"));
                    }
                    Some(VersionHead {
                        version,
                        revision: u64::try_from(revision)
                            .map_err(|_| FsError::new(ErrorCode::Eio))?,
                    })
                } else {
                    None
                };
                tx.commit().map_err(backend_error)?;
                Ok(head)
            })
            .await
    }

    async fn load_version(&self, id: &VersionId) -> Result<VersionInfo> {
        if id.volume != self.1 {
            return Err(FsError::new(ErrorCode::Enoent).with_syscall("load version"));
        }
        let id = id.clone();
        self.0
            .run(move |connection| {
                let id = &id;
                load_version_from_connection(connection, id)
            })
            .await
    }

    async fn list_versions(&self) -> Result<Vec<VersionInfo>> {
        let this = self.clone();
        self.0
            .run(move |connection| {
                let mut statement = connection
                    .prepare(&format!("{VERSION_SELECT} ORDER BY sequence"))
                    .map_err(backend_error)?;
                let rows = statement
                    .query_map([], raw_version)
                    .map_err(backend_error)?;
                let mut versions = Vec::new();
                for row in rows {
                    let version = decode_raw_version(row.map_err(backend_error)?)?;
                    version.validate_for_volume(&this.1)?;
                    versions.push(version);
                }
                Ok(versions)
            })
            .await
    }

    async fn find_publication(&self, operation_id: &PublicationId) -> Result<Option<VersionInfo>> {
        let operation_id = operation_id.clone();
        self.0
            .run(move |connection| {
                let operation_id = &operation_id;
                let id: Option<String> = connection
                    .query_row(
                        "SELECT id FROM mount_rs_versions WHERE operation_id=?1",
                        params![operation_id.0],
                        |row| row.get(0),
                    )
                    .optional()
                    .map_err(backend_error)?;
                id.map(|id| {
                    let version = VersionId::decode(&id)?;
                    load_version_from_connection(connection, &version)
                })
                .transpose()
            })
            .await
    }

    async fn publish_version(
        &self,
        lease: &WriterLease,
        publication: VersionPublication,
    ) -> Result<VersionInfo> {
        let this = self.clone();
        let lease = lease.clone();
        self.0.run(move |connection| {
            let lease = &lease;
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(backend_error)?;

        let existing_id: Option<String> = tx
            .query_row(
                "SELECT id FROM mount_rs_versions WHERE operation_id=?1",
                params![publication.operation_id.0],
                |row| row.get(0),
            )
            .optional()
            .map_err(backend_error)?;
        if let Some(existing_id) = existing_id {
            let raw = tx
                .query_row(
                    &format!("{VERSION_SELECT} WHERE id=?1"),
                    params![existing_id],
                    raw_version,
                )
                .map_err(backend_error)?;
            let existing = decode_raw_version(raw)?;
            existing.validate_for_volume(&this.1)?;
            if !publication.matches_committed(&existing)? {
                return Err(FsError::new(ErrorCode::Eexist)
                    .with_syscall("publish version")
                    .with_message("publication id was reused with a different payload"));
            }
            tx.commit().map_err(backend_error)?;
            return Ok(existing);
        }

        // Only a new publication reaches the writer-lease and CAS checks.
        // A committed operation is immutable and may be reconciled after the
        // original writer lease has expired.
        publication.validate(&this.1)?;
        if publication.durable && !this.0.durable {
            return Err(FsError::new(ErrorCode::Enotsup)
                .with_syscall("publish version")
                .with_message("in-memory SQLite cannot publish a durable version"));
        }
        let expected_revision = i64::try_from(publication.expected_revision)
            .map_err(|_| FsError::new(ErrorCode::Eoverflow))?;
        let (fence, expires) = lease_numbers(lease)?;
        let valid: bool = tx
            .query_row(
                &format!(
                    "SELECT write_mode IS NULL AND owner=?1 AND fence=?2 AND expires=?3 AND expires>{NOW}
                     FROM mount_rs_metadata WHERE id=1"
                ),
                params![lease.owner, fence, expires],
                |row| Ok(row.get::<_, Option<bool>>(0)?.unwrap_or(false)),
            )
            .map_err(backend_error)?;
        if !valid {
            return Err(stale());
        }
        let (actual_revision, head_id): (i64, Option<String>) = tx
            .query_row(
                "SELECT revision, (SELECT head_id FROM mount_rs_version_state WHERE id=1)
                 FROM mount_rs_metadata WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(backend_error)?;
        if actual_revision != expected_revision {
            return Err(FsError::new(ErrorCode::Eagain)
                .with_syscall("publish version")
                .with_message(format!(
                    "metadata revision conflict: expected {}, actual {actual_revision}",
                    publication.expected_revision
                )));
        }
        if let Some(head_id) = head_id.as_deref() {
            let head = VersionId::decode(head_id).map_err(|_| {
                FsError::new(ErrorCode::Eio)
                    .with_syscall("publish version")
                    .with_message("stored version head is malformed")
            })?;
            if head.volume != this.1 || !stored_version_is_loadable(&tx, &head)? {
                return Err(FsError::new(ErrorCode::Eio)
                    .with_syscall("publish version")
                    .with_message("stored version head references an unreadable version"));
            }
        }
        let expected_parent = publication.expected_parent.as_ref().map(VersionId::encode);
        if head_id != expected_parent {
            return Err(FsError::new(ErrorCode::Eagain)
                .with_syscall("publish version")
                .with_message("version head changed concurrently"));
        }

        let next_sequence: i64 = tx
            .query_row(
                "SELECT next_sequence FROM mount_rs_version_state WHERE id=1",
                [],
                |row| row.get(0),
            )
            .map_err(backend_error)?;
        let sequence = u64::try_from(next_sequence)
            .map_err(|_| FsError::new(ErrorCode::Eio).with_message("invalid version sequence"))?;
        let id = VersionId::new(this.1.clone(), sequence)?;
        let created_at_ms: i64 = tx
            .query_row(NOW_SELECT, [], |row| row.get(0))
            .map_err(backend_error)?;
        let namespace = serde_json::to_string(&publication.namespace).map_err(backend_error)?;
        let parent_id = publication.expected_parent.as_ref().map(VersionId::encode);
        let restored_from = publication.restored_from.as_ref().map(VersionId::encode);
        let forked_from = publication.forked_from.as_ref().map(VersionId::encode);
        tx.execute(
            "INSERT INTO mount_rs_versions
             (id, volume_id, sequence, parent_id, restored_from, forked_from,
              namespace, block_store_id, kind, created_at_ms, durable, operation_id)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
            params![
                id.encode(),
                this.1.0,
                i64::try_from(sequence).map_err(|_| FsError::new(ErrorCode::Eoverflow))?,
                parent_id,
                restored_from,
                forked_from,
                namespace,
                publication.block_store_id.0,
                version_kind_name(&publication.kind),
                created_at_ms,
                if publication.durable { 1_i64 } else { 0_i64 },
                publication.operation_id.0,
            ],
        )
        .map_err(backend_error)?;
        if publication.kind == VersionKind::NamespacePublication {
            let changed = tx
                .execute(
                    "UPDATE mount_rs_schema_versions SET schema_version=?1
                     WHERE schema_name=?2 AND schema_version BETWEEN ?3 AND ?1",
                    params![
                        VERSION_SCHEMA_VERSION,
                        VERSION_SCHEMA_NAME,
                        VERSION_SCHEMA_BASE_VERSION
                    ],
                )
                .map_err(backend_error)?;
            if changed != 1 {
                return Err(incompatible_schema("version kind schema gate is missing"));
            }
        }
        let revision = expected_revision
            .checked_add(1)
            .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
        let namespace_json =
            serde_json::to_string(&publication.namespace).map_err(backend_error)?;
        let changed = tx
            .execute(
                "UPDATE mount_rs_metadata SET revision=?1, namespace=?2
                 WHERE id=1 AND write_mode IS NULL AND revision=?3",
                params![revision, namespace_json, expected_revision],
            )
            .map_err(backend_error)?;
        if changed != 1 {
            return Err(FsError::new(ErrorCode::Eagain).with_syscall("publish version"));
        }
        tx.execute(
            "UPDATE mount_rs_version_state SET head_id=?1, next_sequence=?2 WHERE id=1",
            params![
                id.encode(),
                next_sequence
                    .checked_add(1)
                    .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?
            ],
        )
        .map_err(backend_error)?;
        tx.commit().map_err(backend_error)?;

        Ok(VersionInfo {
            id,
            parent: publication.expected_parent,
            restored_from: publication.restored_from,
            forked_from: publication.forked_from,
            kind: publication.kind,
            namespace: publication.namespace,
            block_store_id: publication.block_store_id,
            created_at_ms,
            durable: publication.durable,
        })
        }).await
    }

    async fn open_view_pin(&self, id: &VersionId, request: ReadLeaseRequest) -> Result<ReadLease> {
        let ttl_ms = request.validate()?;
        let ttl_ms = i64::try_from(ttl_ms).map_err(|_| FsError::new(ErrorCode::Eoverflow))?;
        if id.volume != self.1 {
            return Err(FsError::new(ErrorCode::Enoent).with_syscall("open version view"));
        }
        let this = self.clone();
        let id = id.clone();
        self.0
            .run(move |connection| {
                let id = &id;
                let tx = connection
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .map_err(backend_error)?;
                let raw = raw_version_from_connection(&tx, id)?;
                let Some(raw) = raw else {
                    return Err(FsError::new(ErrorCode::Enoent).with_syscall("open version view"));
                };
                decode_version_for_id(raw, id).map_err(|_| {
                    FsError::new(ErrorCode::Eio)
                        .with_syscall("open version view")
                        .with_message("stored version is unreadable")
                })?;
                let now_ms: i64 = tx
                    .query_row(NOW_SELECT, [], |row| row.get(0))
                    .map_err(backend_error)?;
                let next_fence: i64 = tx
                    .query_row(
                        "SELECT next_read_fence FROM mount_rs_version_state WHERE id=1",
                        [],
                        |row| row.get::<_, i64>(0),
                    )
                    .map_err(backend_error)?
                    .checked_add(1)
                    .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
                let expires = now_ms
                    .checked_add(ttl_ms)
                    .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
                let view_id = format!("{}-view-{next_fence}", this.1);
                tx.execute(
                    "UPDATE mount_rs_version_state SET next_read_fence=?1 WHERE id=1",
                    params![next_fence],
                )
                .map_err(backend_error)?;
                tx.execute(
                    "INSERT INTO mount_rs_version_pins
             (view_id, volume_id, version_id, owner, fence, expires)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![
                        view_id,
                        this.1.0,
                        id.encode(),
                        request.owner,
                        next_fence,
                        expires
                    ],
                )
                .map_err(backend_error)?;
                tx.commit().map_err(backend_error)?;
                Ok(ReadLease {
                    volume: this.1.clone(),
                    version: id.clone(),
                    view_id,
                    owner: request.owner,
                    fence: u64::try_from(next_fence).map_err(|_| FsError::new(ErrorCode::Eio))?,
                    expires_at_ms: u64::try_from(expires)
                        .map_err(|_| FsError::new(ErrorCode::Eio))?,
                })
            })
            .await
    }

    async fn renew_view_pin(
        &self,
        lease: &ReadLease,
        request: ReadLeaseRequest,
    ) -> Result<ReadLease> {
        if lease.volume != self.1 || lease.version.volume != self.1 {
            return Err(FsError::new(ErrorCode::Estale).with_syscall("renew view"));
        }
        let ttl_ms = request.validate()?;
        let ttl_ms = i64::try_from(ttl_ms).map_err(|_| FsError::new(ErrorCode::Eoverflow))?;
        let fence = i64::try_from(lease.fence).map_err(|_| FsError::new(ErrorCode::Estale))?;
        let expires =
            i64::try_from(lease.expires_at_ms).map_err(|_| FsError::new(ErrorCode::Estale))?;
        let this = self.clone();
        let lease = lease.clone();
        self.0
            .run(move |connection| {
                let lease = &lease;
                let tx = connection
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .map_err(backend_error)?;
                let current: Option<(String, String, String, i64, i64)> = tx
                    .query_row(
                        "SELECT volume_id, version_id, owner, fence, expires
                 FROM mount_rs_version_pins WHERE view_id=?1",
                        params![lease.view_id],
                        |row| {
                            Ok((
                                row.get(0)?,
                                row.get(1)?,
                                row.get(2)?,
                                row.get(3)?,
                                row.get(4)?,
                            ))
                        },
                    )
                    .optional()
                    .map_err(backend_error)?;
                let Some((volume, version, owner, current_fence, current_expires)) = current else {
                    return Err(FsError::new(ErrorCode::Estale).with_syscall("renew view"));
                };
                let now_ms: i64 = tx
                    .query_row(NOW_SELECT, [], |row| row.get(0))
                    .map_err(backend_error)?;
                let next_expires = plan_view_pin_renewal(
                    PinRenewalIdentity {
                        volume_matches: volume == this.1.0,
                        version_matches: version == lease.version.encode(),
                        request_owner_matches: owner == request.owner,
                        lease_owner_matches: owner == lease.owner,
                    },
                    PinRenewalToken {
                        fence: current_fence,
                        expires_at_ms: current_expires,
                    },
                    PinRenewalToken {
                        fence,
                        expires_at_ms: expires,
                    },
                    now_ms,
                    ttl_ms,
                )?;
                tx.execute(
                    "UPDATE mount_rs_version_pins SET expires=?1 WHERE view_id=?2
             AND fence=?3 AND expires=?4",
                    params![next_expires, lease.view_id, fence, expires],
                )
                .map_err(backend_error)?;
                tx.commit().map_err(backend_error)?;
                Ok(ReadLease {
                    expires_at_ms: u64::try_from(next_expires)
                        .map_err(|_| FsError::new(ErrorCode::Eio))?,
                    ..lease.clone()
                })
            })
            .await
    }

    async fn close_view_pin(&self, lease: &ReadLease) -> Result<()> {
        let fence = i64::try_from(lease.fence).map_err(|_| FsError::new(ErrorCode::Estale))?;
        let expires =
            i64::try_from(lease.expires_at_ms).map_err(|_| FsError::new(ErrorCode::Estale))?;
        let this = self.clone();
        let lease = lease.clone();
        self.0
            .run(move |connection| {
                let lease = &lease;
                let tx = connection
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .map_err(backend_error)?;
                let changed = tx
                    .execute(
                        "DELETE FROM mount_rs_version_pins
                 WHERE view_id=?1 AND volume_id=?2 AND version_id=?3 AND owner=?4
                   AND fence=?5 AND expires=?6 AND ?7=?2 AND ?8=?2",
                        params![
                            lease.view_id,
                            this.1.0,
                            lease.version.encode(),
                            lease.owner,
                            fence,
                            expires,
                            lease.volume.0,
                            lease.version.volume.0,
                        ],
                    )
                    .map_err(backend_error)?;
                if changed == 1 {
                    tx.commit().map_err(backend_error)?;
                    return Ok(());
                }
                let exists: bool = tx
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM mount_rs_version_pins WHERE view_id=?1)",
                        params![lease.view_id],
                        |row| row.get(0),
                    )
                    .map_err(backend_error)?;
                tx.commit().map_err(backend_error)?;
                if exists {
                    Err(FsError::new(ErrorCode::Estale).with_syscall("close view"))
                } else {
                    // Missing pins are intentionally idempotent so cleanup after a
                    // provider expiry or an earlier close does not fail the caller.
                    Ok(())
                }
            })
            .await
    }

    async fn delete_version(&self, lease: &WriterLease, id: &VersionId) -> Result<()> {
        if id.volume != self.1 {
            return Err(FsError::new(ErrorCode::Enoent).with_syscall("delete version"));
        }
        let (fence, expires) = lease_numbers(lease)?;
        let lease = lease.clone();
        let id = id.clone();
        self.0.run(move |connection| {
            let lease = &lease;
            let id = &id;
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(backend_error)?;
        let valid: bool = tx
            .query_row(
                &format!(
                    "SELECT write_mode IS NULL AND owner=?1 AND fence=?2 AND expires=?3 AND expires>{NOW}
                     FROM mount_rs_metadata WHERE id=1"
                ),
                params![lease.owner, fence, expires],
                |row| Ok(row.get::<_, Option<bool>>(0)?.unwrap_or(false)),
            )
            .map_err(backend_error)?;
        if !valid {
            return Err(stale());
        }
        let head_id: Option<String> = tx
            .query_row(
                "SELECT head_id FROM mount_rs_version_state WHERE id=1",
                [],
                |row| row.get(0),
            )
            .map_err(backend_error)?;
        if head_id.as_deref() == Some(&id.encode()) {
            return Err(FsError::new(ErrorCode::Ebusy)
                .with_syscall("delete version")
                .with_message("current version cannot be deleted"));
        }
        let protected: bool = tx
            .query_row(
                &format!(
                    "SELECT EXISTS(SELECT 1 FROM mount_rs_version_pins
                     WHERE version_id=?1 AND expires>{NOW})"
                ),
                params![id.encode()],
                |row| row.get(0),
            )
            .map_err(backend_error)?;
        if protected {
            return Err(FsError::new(ErrorCode::Ebusy)
                .with_syscall("delete version")
                .with_message("version has an active read lease"));
        }
        let changed = tx
            .execute(
                "DELETE FROM mount_rs_versions WHERE id=?1",
                params![id.encode()],
            )
            .map_err(backend_error)?;
        if changed != 1 {
            return Err(FsError::new(ErrorCode::Enoent).with_syscall("delete version"));
        }
        tx.commit().map_err(backend_error)?;
        Ok(())
        }).await
    }
}

impl SqliteBlockStore {
    fn require_concurrent_local_backing(&self) -> Result<()> {
        if !self.0.durable {
            return Err(FsError::new(ErrorCode::Enotsup)
                .with_syscall("prepare concurrent SQLite blocks")
                .with_message(
                    "independent concurrent writers require a file-backed SQLite block database",
                ));
        }
        #[cfg(not(unix))]
        {
            Err(FsError::new(ErrorCode::Enotsup)
                .with_syscall("prepare concurrent SQLite blocks")
                .with_message("this platform cannot bind a SQLite block ID to a physical file"))
        }
        #[cfg(unix)]
        {
            self.0.require_concurrent_local_file("blocks")?;
            Ok(())
        }
    }
}

#[async_trait]
impl SharedBlockWriter for SqliteBlockStore {
    fn accepts_batches(&self) -> bool {
        self.1.content_addressed
    }

    async fn try_put_barrier_batch(
        &self,
        expected: Option<ConcurrentBackingId>,
        inputs: &[BlockInput<'_>],
    ) -> Result<Option<Vec<BlockId>>> {
        if expected.is_some()
            || !self.accepts_batches()
            || !(2..=256).contains(&inputs.len())
            || inputs
                .iter()
                .map(|input| input.as_ref().len())
                .fold(0usize, usize::saturating_add)
                > PRIVATE_PUT_BYTES
        {
            return Ok(None);
        }

        // A branch worker sends a complete group in one request. Queue
        // that group as one FULL transaction so its receipt can cover
        // every immutable block without an fsync per block.
        let payloads: Vec<_> = inputs.iter().map(|input| input.as_ref().to_vec()).collect();
        let namespace_changes = self.0.namespace_changes;
        let pooled = self.1.pooled;
        retry_locked(payloads, |payloads| {
            self.0.owner.run(move |state| {
                Database::fold(namespace_changes, state)?;
                let store = |connection: &mut Connection| {
                    Self::put_once_on(connection, payloads.iter().map(Vec::as_slice), true)
                };
                let result = if pooled {
                    short_wait(&mut state.connection, store)
                } else {
                    store(&mut state.connection)
                };
                match result {
                    Ok(ids) => Ok(Attempt::Done(Some(ids))),
                    Err(error) if error.is(ErrorCode::Eagain) => {
                        Ok(Attempt::Locked(payloads, error))
                    }
                    Err(error) => Err(error),
                }
            })
        })
        .await
    }

    async fn put_shared(&self, bytes: &Arc<Vec<u8>>) -> Result<BlockId> {
        self.put(bytes).await
    }
}

#[async_trait]
impl BlockStore for SqliteBlockStore {
    fn uses_sha256_block_ids(&self) -> bool {
        self.1.content_addressed
    }

    fn repository_id(&self) -> Option<&str> {
        self.0.repository_id.as_deref()
    }

    fn shared_writer(&self) -> Option<&dyn SharedBlockWriter> {
        self.1.content_addressed.then_some(self)
    }

    fn durable(&self) -> bool {
        self.0.durable
    }

    fn put_includes_flush_barrier(&self) -> bool {
        // The owner replies only after the transaction commits with FULL
        // synchronous durability. A queued flush would just check autocommit
        // after possibly waiting for the next, unrelated transaction.
        true
    }

    async fn prepare_concurrent_backing(&self) -> Result<ConcurrentBackingId> {
        self.require_concurrent_local_backing()?;
        #[cfg(unix)]
        let physical = self.0.current_file_stamp()?;
        #[cfg(unix)]
        let physical_path = self.0.current_auxiliary_path()?;
        let this = self.clone();
        self.0.run(move |connection| {
        #[cfg(not(unix))]
        let _ = &this;
        #[cfg(unix)]
        this.0.current_file_stamp()?;
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(backend_error)?;
        #[cfg(unix)]
        let (dev, ino) = (physical.dev.to_string(), physical.ino.to_string());
        #[cfg(unix)]
        tx.execute(
            "INSERT OR IGNORE INTO mount_rs_block_authority(id,backing_id,physical_dev,physical_ino,physical_path)
             VALUES(1,lower(hex(randomblob(16))),?1,?2,?3)",
            params![dev, ino, physical_path]
        ).map_err(backend_error)?;
        #[cfg(not(unix))]
        tx.execute(
            "INSERT OR IGNORE INTO mount_rs_block_authority(id,backing_id) VALUES(1,lower(hex(randomblob(16))))",
            []
        ).map_err(backend_error)?;
        let (text, stored_dev, stored_ino, stored_path): (String, Option<String>, Option<String>, Option<String>) = tx
            .query_row(
                "SELECT backing_id, physical_dev, physical_ino, physical_path FROM mount_rs_block_authority WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .map_err(backend_error)?;
        let id = ConcurrentBackingId::from_hex(&text)
            .map_err(|_| incompatible_schema("stored SQLite block authority ID is invalid"))?;
        #[cfg(unix)]
        if stored_dev.as_deref() != Some(dev.as_str())
            || stored_ino.as_deref() != Some(ino.as_str())
        {
            return Err(FsError::new(ErrorCode::Estale)
                .with_syscall("prepare concurrent SQLite backing")
                .with_message("SQLite block authority belongs to another physical file"));
        }
        #[cfg(unix)]
        require_matching_auxiliary_path(&this.0, stored_path.as_deref())?;
        #[cfg(not(unix))]
        let _ = (stored_dev, stored_ino, stored_path);
        #[cfg(unix)]
        this.0.current_file_stamp()?;
        tx.commit().map_err(backend_error)?;
        Ok(id)
        }).await
    }

    async fn verify_concurrent_backing(&self, expected: ConcurrentBackingId) -> Result<()> {
        self.require_concurrent_local_backing()?;
        let this = self.clone();
        self.0.run(move |connection| {
        #[cfg(not(unix))]
        let _ = &this;
        #[cfg(unix)]
        let physical = this.0.current_file_stamp()?;
        let row: Option<(String, Option<String>, Option<String>, Option<String>)> = connection
            .query_row(
                "SELECT backing_id, physical_dev, physical_ino, physical_path FROM mount_rs_block_authority WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()
            .map_err(backend_error)?;
        #[cfg(unix)]
        this.0.current_file_stamp()?;
        #[cfg(unix)]
        let matches = row.as_ref().is_some_and(|(id, dev, ino, _)| {
            id == &expected.to_hex()
                && dev.as_deref() == Some(physical.dev.to_string().as_str())
                && ino.as_deref() == Some(physical.ino.to_string().as_str())
        });
        #[cfg(unix)]
        if let Some((_, _, _, stored_path)) = row.as_ref() {
            require_matching_auxiliary_path(&this.0, stored_path.as_deref())?;
        }
        #[cfg(not(unix))]
        let matches = row
            .as_ref()
            .is_some_and(|(id, _, _, _)| id == &expected.to_hex());
        if matches { Ok(()) } else { Err(stale()) }
        }).await
    }

    async fn get_for_migration(&self, id: &BlockId) -> Result<Vec<u8>> {
        self.get(id).await
    }

    async fn put(&self, bytes: &[u8]) -> Result<BlockId> {
        // The job that stores the block runs on the connection's thread
        // and may outlive this call, so it has its own copy of the bytes.
        let mut bytes = bytes.to_vec();
        // The first attempt shares a transaction with whatever else is
        // queued. After contention known not to have committed, the block
        // goes in a transaction of its own, with bounded retries.
        let mut alone = false;
        let mut started = Instant::now();
        let mut attempt = 0;
        loop {
            match self.put_queued(bytes, alone).await? {
                PutOutcome::Stored(id) => return Ok(id),
                PutOutcome::Failed(error) => return Err(error),
                PutOutcome::Busy {
                    error,
                    bytes: returned,
                    single,
                } => {
                    bytes = returned;
                    alone = true;
                    if !single {
                        // The shared transaction: the bounded retries
                        // start now.
                        started = Instant::now();
                        continue;
                    }
                    let max_attempts = if self.1.pooled {
                        MAX_POOLED_BUSY_RETRIES
                    } else {
                        MAX_SQLITE_BUSY_RETRIES
                    };
                    if attempt + 1 == max_attempts || started.elapsed() >= SQLITE_BUSY_RETRY_BUDGET
                    {
                        return Err(error.with_message(
                            "SQLite block writer remained busy after bounded retries",
                        ));
                    }
                    // Waited here, not on the connection's thread: the
                    // connection is free between attempts, for its other
                    // jobs and for another writer to finish.
                    sqlite_busy_backoff(attempt, self.1.pooled).await;
                    attempt += 1;
                }
            }
        }
    }

    async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
        self.read_blocks(id.clone(), |connection, id| {
            connection
                .prepare_cached(GET_BLOCK)?
                .query_row([&id.0], |row| row.get(0))
        })
        .await
    }

    async fn read_into(&self, id: &BlockId, offset: usize, buffer: &mut [u8]) -> Result<()> {
        let range = ReadRange {
            id: id.clone(),
            offset,
            length: buffer.len(),
        };
        let bytes = self
            .read_blocks(range, |db, range| {
                let threshold = range.length.saturating_mul(2).max(16 * 1024);
                db.prepare_cached(GET_RANGE)?
                    .query_row(params![range.id.0, threshold], |row| {
                        read_range_row(db, row, range.offset, range.length)
                    })
            })
            .await??;
        buffer.copy_from_slice(&bytes);
        Ok(())
    }

    fn read_batch_size(&self) -> usize {
        READ_BATCH_BLOCKS
    }

    async fn read_batch(&self, reads: &mut [BlockRead<'_>]) -> Result<()> {
        for batch in reads.chunks_mut(READ_BATCH_BLOCKS) {
            let bytes = batch
                .iter()
                .fold(0usize, |n, r| n.saturating_add(r.buffer.len()));
            if batch.len() == 1 || bytes > READ_BATCH_BYTES {
                for read in batch {
                    self.read_into(read.id, read.offset, read.buffer).await?;
                }
                continue;
            }
            let ranges: Vec<_> = batch
                .iter()
                .map(|r| ReadRange {
                    id: r.id.clone(),
                    offset: r.offset,
                    length: r.buffer.len(),
                })
                .collect();
            let result = self
                .read_blocks(ranges, |db, ranges| read_ranges(db, ranges))
                .await??;
            let mut remaining = result.as_slice();
            for read in batch {
                let (data, rest) = remaining.split_at(read.buffer.len());
                read.buffer.copy_from_slice(data);
                remaining = rest;
            }
        }
        Ok(())
    }

    async fn flush(&self) -> Result<()> {
        self.0.flush().await
    }

    async fn delete(&self, id: &BlockId) -> Result<()> {
        let id = id.clone();
        self.0
            .run(move |connection| {
                connection
                    .execute("DELETE FROM mount_rs_blocks WHERE id=?1", params![id.0])
                    .map_err(backend_error)?;
                Ok(())
            })
            .await
    }
}

#[cfg(kani)]
mod verification {
    use super::*;

    #[kani::proof]
    #[kani::unwind(8)]
    fn view_pin_renewal_requires_exact_live_token_and_checked_expiry() {
        let volume_matches: bool = kani::any();
        let version_matches: bool = kani::any();
        let request_owner_matches: bool = kani::any();
        let lease_owner_matches: bool = kani::any();
        let current_fence: i64 = kani::any();
        let lease_fence: i64 = kani::any();
        let current_expires: i64 = kani::any();
        let lease_expires: i64 = kani::any();
        let now_ms: i64 = kani::any();
        let ttl_ms: i64 = kani::any();
        kani::assume(current_fence > 0);
        kani::assume(lease_fence >= 0);
        kani::assume(current_expires >= 0);
        kani::assume(lease_expires >= 0);
        kani::assume(now_ms >= 0);
        kani::assume(ttl_ms > 0);

        let observed = plan_view_pin_renewal(
            PinRenewalIdentity {
                volume_matches,
                version_matches,
                request_owner_matches,
                lease_owner_matches,
            },
            PinRenewalToken {
                fence: current_fence,
                expires_at_ms: current_expires,
            },
            PinRenewalToken {
                fence: lease_fence,
                expires_at_ms: lease_expires,
            },
            now_ms,
            ttl_ms,
        )
        .map_err(|error| error.code);
        let exact_identity = volume_matches
            && version_matches
            && request_owner_matches
            && lease_owner_matches
            && current_fence == lease_fence
            && current_expires == lease_expires;
        let wide_expiry = i128::from(now_ms) + i128::from(ttl_ms);
        let expected = if !exact_identity || current_expires <= now_ms {
            Err(ErrorCode::Estale)
        } else if wide_expiry > i128::from(i64::MAX) {
            Err(ErrorCode::Eoverflow)
        } else {
            Ok(wide_expiry as i64)
        };

        kani::cover!(exact_identity && current_expires > now_ms && observed.is_ok());
        kani::cover!(exact_identity && current_expires == now_ms && observed.is_err());
        kani::cover!(
            exact_identity && current_expires < now_ms && observed == Err(ErrorCode::Estale)
        );
        kani::cover!(
            !volume_matches
                && version_matches
                && request_owner_matches
                && lease_owner_matches
                && current_fence == lease_fence
                && current_expires == lease_expires
                && current_expires > now_ms
        );
        kani::cover!(
            volume_matches
                && !version_matches
                && request_owner_matches
                && lease_owner_matches
                && current_fence == lease_fence
                && current_expires == lease_expires
                && current_expires > now_ms
        );
        kani::cover!(
            volume_matches
                && version_matches
                && !request_owner_matches
                && lease_owner_matches
                && current_fence == lease_fence
                && current_expires == lease_expires
                && current_expires > now_ms
        );
        kani::cover!(
            volume_matches
                && version_matches
                && request_owner_matches
                && lease_owner_matches
                && current_fence != lease_fence
                && current_expires == lease_expires
                && current_expires > now_ms
        );
        kani::cover!(
            volume_matches
                && version_matches
                && request_owner_matches
                && !lease_owner_matches
                && current_fence == lease_fence
                && current_expires == lease_expires
                && current_expires > now_ms
        );
        kani::cover!(
            volume_matches
                && version_matches
                && request_owner_matches
                && lease_owner_matches
                && current_fence == lease_fence
                && current_expires != lease_expires
                && current_expires > now_ms
        );
        kani::cover!(
            exact_identity
                && current_expires > now_ms
                && wide_expiry > i128::from(i64::MAX)
                && observed == Err(ErrorCode::Eoverflow)
        );
        kani::cover!(
            exact_identity && current_expires > now_ms && wide_expiry == i128::from(i64::MAX)
        );
        assert_eq!(observed, expected);
    }

    #[kani::proof]
    #[kani::unwind(8)]
    fn signed_writer_lease_boundaries_are_checked() {
        let seconds: u64 = kani::any();
        let nanos: u32 = kani::any();
        let fence: u64 = kani::any();
        let expiry: u64 = kani::any();
        kani::assume(nanos < 1_000_000_000);

        let exact_ms = u128::from(seconds) * 1_000 + u128::from(nanos / 1_000_000);
        let observed_ttl = ttl_ms(Duration::new(seconds, nanos)).map_err(|error| error.code);
        let expected_ttl = if exact_ms == 0 || exact_ms > i64::MAX as u128 {
            Err(ErrorCode::Einval)
        } else {
            Ok(exact_ms as i64)
        };
        assert_eq!(observed_ttl, expected_ttl);

        let lease = WriterLease {
            owner: "writer".to_owned(),
            fence,
            expires_at_ms: expiry,
        };
        let observed_token = lease_numbers(&lease).map_err(|error| error.code);
        let expected_token = if fence > i64::MAX as u64 || expiry > i64::MAX as u64 {
            Err(ErrorCode::Estale)
        } else {
            Ok((fence as i64, expiry as i64))
        };
        assert_eq!(observed_token, expected_token);

        kani::cover!(exact_ms == 0 && observed_ttl == Err(ErrorCode::Einval));
        kani::cover!(exact_ms == 1 && observed_ttl == Ok(1));
        kani::cover!(exact_ms == i64::MAX as u128 && observed_ttl == Ok(i64::MAX));
        kani::cover!(exact_ms > i64::MAX as u128 && observed_ttl == Err(ErrorCode::Einval));
        kani::cover!(
            fence <= i64::MAX as u64 && expiry <= i64::MAX as u64 && observed_token.is_ok()
        );
        kani::cover!(
            fence > i64::MAX as u64 && expiry <= i64::MAX as u64 && observed_token.is_err()
        );
        kani::cover!(
            fence <= i64::MAX as u64 && expiry > i64::MAX as u64 && observed_token.is_err()
        );
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::remove_test_database;
    use super::*;
    // The parent imports these on Unix only.
    #[cfg(not(unix))]
    use std::sync::atomic::{AtomicBool, Ordering};

    #[cfg(target_os = "linux")]
    #[test]
    fn linux_sqlite_mrc2_filesystem_type_guard_fails_closed() {
        for magic in [
            0x0000_ef53,
            0x5846_5342,
            0x9123_683e,
            0xf2f5_2010,
            0x0102_1994,
        ] {
            assert!(
                linux_qualified_local_fs_type(magic),
                "local type {magic:#x}"
            );
        }
        for magic in [
            0x0000_6969, // NFS
            0xff53_4d42, // CIFS
            0x6573_5546, // FUSE
            0x0102_1997, // 9P
            0x794c_7630, // overlayfs
            0,           // unknown
        ] {
            assert!(
                !linux_qualified_local_fs_type(magic),
                "remote/unknown type {magic:#x}"
            );
        }
    }
    use mount_rs_core::{
        FsDriver,
        chunking::{Chunker, FixedSizeChunker},
        storage::{ConcurrentBackingId, NodeData, NodeMetadata},
    };
    use mount_rs_memfs::MemoryFs;
    use std::{collections::BTreeMap, future::Future, sync::Barrier, thread, time::Instant};

    /// Waits for a store operation. Each one is a job on the connection's
    /// thread, so its future is pending until that thread has answered.
    fn run<T>(future: impl Future<Output = T>) -> T {
        futures_lite::future::block_on(future)
    }

    #[test]
    fn bundled_sqlite_has_wal_reset_fix() {
        // The WAL-reset race affects concurrent writers/checkpointers through
        // SQLite 3.51.2. Our bundled line must include the upstream fix:
        // https://sqlite.org/wal.html#the_wal_reset_bug
        assert!(
            rusqlite::version_number() >= 3_051_003,
            "bundled SQLite {} lacks the WAL-reset fix",
            rusqlite::version(),
        );
        assert_eq!(
            rusqlite::version_number(),
            rusqlite::ffi::SQLITE_VERSION_NUMBER,
            "runtime SQLite must match the bundled headers",
        );
    }

    #[test]
    fn wal_checkpoint_contention_preserves_acknowledged_blocks() {
        struct OwnedDirectory(std::path::PathBuf);
        impl Drop for OwnedDirectory {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }

        let owned = OwnedDirectory(super::super::tests::unique_database_path());
        std::fs::create_dir(&owned.0).unwrap();
        let path = owned.0.join("blocks.sqlite");
        let first = SqliteBlockStore::open(&path).unwrap();
        first.0.with(|connection| {
            let journal: String = connection
                .query_row("PRAGMA journal_mode=WAL", [], |row| row.get(0))
                .unwrap();
            assert_eq!(journal, "wal");
            connection
                .execute_batch("PRAGMA wal_autocheckpoint=0")
                .unwrap();
        });
        let second = SqliteBlockStore::open(&path).unwrap();
        second
            .0
            .with(|connection| connection.execute_batch("PRAGMA wal_autocheckpoint=0"))
            .unwrap();
        let initial = b"before the pinned reader".to_vec();
        let initial_id = futures_lite::future::block_on(first.put(&initial)).unwrap();
        let mut acknowledged = vec![(initial_id, initial)];

        let reader = Connection::open(&path).unwrap();
        reader.execute_batch("BEGIN").unwrap();
        let count: i64 = reader
            .query_row("SELECT count(*) FROM mount_rs_blocks", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 1);
        let after_reader = b"after the pinned reader".to_vec();
        let id = futures_lite::future::block_on(second.put(&after_reader)).unwrap();
        acknowledged.push((id, after_reader));

        let checkpointer = Connection::open(&path).unwrap();
        checkpointer
            .busy_timeout(Duration::from_millis(10))
            .unwrap();
        let blocked: (i64, i64, i64) = checkpointer
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .unwrap();
        assert_eq!(blocked.0, 1, "the pinned reader prevents WAL reset");
        assert!(
            blocked.1 > blocked.2,
            "new frames remain after the reader snapshot"
        );

        // Interleave real provider commits with each checkpoint mode. Every
        // checkpoint runs while a provider connection holds a reserved writer
        // transaction, and the next round waits for the preceding commit ACK.
        // This bounded edge test is not a deterministic reproducer for SQLite's
        // rare upstream race; the version gate above ensures its fix is present.
        thread::scope(|scope| {
            let (round_tx, round_rx) = std::sync::mpsc::channel();
            let (completed_tx, completed_rx) = std::sync::mpsc::channel();
            let worker_path = &path;
            let worker = scope.spawn(move || {
                let connection = Connection::open(worker_path).unwrap();
                connection.busy_timeout(Duration::from_millis(10)).unwrap();
                let mut attempted = 0;
                let mut saw_frames = false;
                for attempt in 0..64 {
                    assert_eq!(
                        round_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
                        attempt,
                    );
                    let mode = ["PASSIVE", "FULL", "RESTART", "TRUNCATE"][attempt % 4];
                    let result = connection.query_row(
                        &format!("PRAGMA wal_checkpoint({mode})"),
                        [],
                        |row| {
                            Ok((
                                row.get::<_, i64>(0)?,
                                row.get::<_, i64>(1)?,
                                row.get::<_, i64>(2)?,
                            ))
                        },
                    );
                    match result {
                        Ok((busy, frames, copied)) => {
                            assert!([0, 1].contains(&busy));
                            if mode != "PASSIVE" {
                                assert_eq!(busy, 1, "a reserved writer prevents {mode}");
                            }
                            assert!(frames >= 0 && copied >= 0 && copied <= frames);
                            saw_frames |= frames > 0;
                        }
                        Err(error) => assert_eq!(
                            error.sqlite_error_code(),
                            Some(rusqlite::ErrorCode::DatabaseBusy),
                            "only checkpoint contention is retryable: {error}",
                        ),
                    }
                    attempted += 1;
                    completed_tx.send(attempt).unwrap();
                }
                (attempted, saw_frames)
            });
            for index in 0..64_u8 {
                let store = if index % 2 == 0 { &first } else { &second };
                {
                    store
                        .0
                        .with(|connection| connection.execute_batch("BEGIN IMMEDIATE"))
                        .unwrap();
                    round_tx.send(usize::from(index)).unwrap();
                    assert_eq!(
                        completed_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
                        usize::from(index),
                    );
                    store
                        .0
                        .with(|connection| connection.execute_batch("ROLLBACK"))
                        .unwrap();
                }
                let bytes = vec![index; 4096];
                let id = futures_lite::future::block_on(store.put(&bytes)).unwrap();
                assert_eq!(
                    futures_lite::future::block_on(second.get(&id)).unwrap(),
                    bytes,
                    "acknowledged blocks are immediately visible",
                );
                acknowledged.push((id, bytes));
            }
            let (attempted, saw_frames) = worker.join().unwrap();
            assert_eq!(attempted, 64);
            assert!(saw_frames, "checkpoints must inspect a nonempty WAL");
        });
        let pinned_count: i64 = reader
            .query_row("SELECT count(*) FROM mount_rs_blocks", [], |row| row.get(0))
            .unwrap();
        assert_eq!(pinned_count, 1, "the reader retains its original snapshot");
        reader.execute_batch("ROLLBACK").unwrap();
        let reset: (i64, i64, i64) = checkpointer
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .unwrap();
        assert_eq!(
            reset,
            (0, 0, 0),
            "WAL resets after the pinned reader closes"
        );
        drop(checkpointer);
        drop(reader);
        drop(second);
        drop(first);

        let reopened = SqliteBlockStore::open(&path).unwrap();
        for (id, bytes) in &acknowledged {
            assert_eq!(
                futures_lite::future::block_on(reopened.get(id)).unwrap(),
                *bytes
            );
        }
        drop(reopened);
        let fresh = Connection::open(&path).unwrap();
        let count: i64 = fresh
            .query_row("SELECT count(*) FROM mount_rs_blocks", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, acknowledged.len() as i64);
        let integrity: String = fresh
            .query_row("PRAGMA integrity_check", [], |row| row.get(0))
            .unwrap();
        assert_eq!(integrity, "ok");
    }

    #[test]
    fn conditional_load_omits_payload_only_for_a_fresh_nonzero_revision_match() {
        let store = SqliteMetadataStore::in_memory().unwrap();
        let initial = run(store.load_if_changed(0)).unwrap().unwrap();
        assert_eq!(initial.revision, 0);
        assert!(initial.namespace.is_none());
        let lease = run(store.acquire_writer("reader-test", Duration::from_secs(60))).unwrap();
        run(store.publish(0, &lease, namespace())).unwrap();
        assert!(run(store.load_if_changed(1)).unwrap().is_none());

        // An unchanged revision check omits the payload; unconditional reads
        // remain the audit path for out-of-band payload changes.
        store
            .0
            .with(|connection| {
                connection.execute(
                    "UPDATE mount_rs_metadata SET namespace='not-json' WHERE id=1",
                    [],
                )
            })
            .unwrap();
        assert!(run(store.load_if_changed(1)).unwrap().is_none());
        assert!(run(store.load()).unwrap_err().is(ErrorCode::Eio));
        assert!(
            run(store.load_if_changed(0))
                .unwrap_err()
                .is(ErrorCode::Eio)
        );
        assert!(
            run(store.load_if_changed(2))
                .unwrap_err()
                .is(ErrorCode::Eio)
        );

        let expected = namespace();
        store
            .0
            .with(|connection| {
                connection.execute(
                    "UPDATE mount_rs_metadata SET revision=2, namespace=?1 WHERE id=1",
                    params![serde_json::to_string(&expected).unwrap()],
                )
            })
            .unwrap();
        let changed = run(store.load_if_changed(1)).unwrap().unwrap();
        assert_eq!(changed.revision, 2);
        assert_eq!(
            serde_json::to_value(changed.namespace).unwrap(),
            serde_json::to_value(Some(expected)).unwrap()
        );
        assert!(run(store.load_if_changed(2)).unwrap().is_none());
        assert!(run(store.load_if_changed(u64::MAX)).unwrap().is_some());
    }

    #[test]
    fn conditional_load_rejects_missing_and_malformed_revisions() {
        let store = SqliteMetadataStore::in_memory().unwrap();
        store
            .0
            .with(|connection| connection.execute_batch("PRAGMA ignore_check_constraints=ON"))
            .unwrap();
        for revision in ["-1", "'invalid'", "X'31'"] {
            store
                .0
                .with(|connection| {
                    connection.execute(
                        &format!("UPDATE mount_rs_metadata SET revision={revision} WHERE id=1"),
                        [],
                    )
                })
                .unwrap();
            assert!(
                run(store.load_if_changed(1))
                    .unwrap_err()
                    .is(ErrorCode::Eio)
            );
        }
        store
            .0
            .with(|connection| connection.execute("DELETE FROM mount_rs_metadata WHERE id=1", []))
            .unwrap();
        assert!(
            run(store.load_if_changed(1))
                .unwrap_err()
                .is(ErrorCode::Eio)
        );
    }

    fn namespace() -> Namespace {
        let stats = run(MemoryFs::empty().stat("/")).unwrap();
        let root = stats.ino;
        Namespace {
            format_version: 1,
            root,
            next_inode: root + 1,
            default_uid: 0,
            default_gid: 0,
            umask: 0o022,
            default_chunker: FixedSizeChunker::new(4096).unwrap().config(),
            nodes: BTreeMap::from([(
                root,
                NodeMetadata {
                    stats,
                    data: NodeData::Directory { entries: vec![] },
                },
            )])
            .into(),
        }
    }

    #[cfg(unix)]
    fn inode_namespace() -> Namespace {
        let mut ns = namespace();
        for inode in [ns.root + 1, ns.root + 2] {
            let mut stats = ns.nodes[&ns.root].stats.clone();
            stats.ino = inode;
            stats.mode = mount_rs_core::S_IFREG | 0o644;
            stats.nlink = 1;
            stats.size = 0;
            stats.blocks = 0;
            ns.nodes.insert(
                inode,
                NodeMetadata {
                    stats,
                    data: NodeData::File(mount_rs_core::storage::FileLayout {
                        chunker: ns.default_chunker.clone(),
                        extents: vec![],
                    }),
                },
            );
            let NodeData::Directory { entries } = &mut ns.nodes.get_mut(&ns.root).unwrap().data
            else {
                unreachable!()
            };
            entries.push(mount_rs_core::storage::DirectoryEntry {
                name: format!("file-{inode}"),
                inode,
            });
        }
        ns.next_inode = ns.root + 3;
        ns.validate().unwrap();
        ns
    }

    #[cfg(unix)]
    fn prepare_inode_metadata(store: &SqliteMetadataStore) -> ConcurrentBackingId {
        let backing = prepare_bound_metadata(store);
        run(store.publish_bound_if_revision(backing, 0, inode_namespace())).unwrap();
        run(store.prepare_inode_mode(backing, 1)).unwrap();
        backing
    }

    #[cfg(unix)]
    #[test]
    fn inode_writers_have_independent_cas_and_same_inode_has_one_loser() {
        use std::sync::Barrier;
        let path = super::super::tests::unique_database_path();
        let setup = SqliteMetadataStore::open(&path).unwrap();
        let backing = prepare_inode_metadata(&setup);
        let ns = run(setup.load_inode_snapshot(backing)).unwrap().namespace;
        let ids = [ns.root + 1, ns.root + 2];
        let expected = InodeVersion {
            structural_generation: 2,
            inode_revision: 0,
        };
        let barrier = Arc::new(Barrier::new(2));
        let workers: Vec<_> = ids
            .into_iter()
            .map(|inode| {
                let store = SqliteMetadataStore::open(&path).unwrap();
                let barrier = Arc::clone(&barrier);
                let mut node = ns.nodes[&inode].clone();
                node.stats.size = inode;
                std::thread::spawn(move || {
                    barrier.wait();
                    run(store.publish_inode_if_version(backing, inode, expected, node))
                })
            })
            .collect();
        for worker in workers {
            assert_eq!(worker.join().unwrap().unwrap().inode_revision, 1);
        }
        let snapshot = run(setup.load_inode_snapshot(backing)).unwrap();
        assert_eq!(snapshot.structural_generation, 2);
        assert_eq!(snapshot.inode_revisions[&ns.root], 0);
        assert_eq!(snapshot.inode_revisions[&ids[0]], 1);
        assert_eq!(snapshot.inode_revisions[&ids[1]], 1);
        let barrier = Arc::new(Barrier::new(2));
        let expected = InodeVersion {
            structural_generation: 2,
            inode_revision: 1,
        };
        let workers: Vec<_> = [31, 32]
            .into_iter()
            .map(|size| {
                let store = SqliteMetadataStore::open(&path).unwrap();
                let barrier = Arc::clone(&barrier);
                let mut node = snapshot.namespace.nodes[&ids[0]].clone();
                node.stats.size = size;
                std::thread::spawn(move || {
                    barrier.wait();
                    run(store.publish_inode_if_version(backing, ids[0], expected, node))
                })
            })
            .collect();
        let results: Vec<_> = workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .collect();
        assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
        assert_eq!(
            results
                .iter()
                .filter(|result| result
                    .as_ref()
                    .is_err_and(|error| error.is(ErrorCode::Eagain)))
                .count(),
            1
        );
    }

    #[cfg(unix)]
    #[test]
    fn inode_structure_fences_content_and_reopen_preserves_guard_payload() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        let backing = prepare_inode_metadata(&store);
        let before = run(store.load_inode_snapshot(backing)).unwrap();
        let inode = before.namespace.root + 1;
        let loaded = run(store.load_inode(backing, inode)).unwrap();
        let mut node = loaded.node.clone();
        node.stats.size = 77;
        let version =
            run(store.publish_inode_if_version(backing, inode, loaded.version, node)).unwrap();
        assert!(
            run(store.publish_structure_if_versions(
                backing,
                2,
                &before.inode_revisions,
                before.namespace
            ))
            .unwrap_err()
            .is(ErrorCode::Eagain)
        );
        assert!(
            run(store.load_inode_if_changed(backing, inode, Some(version)))
                .unwrap()
                .is_none()
        );
        assert!(run(store.load()).unwrap_err().is(ErrorCode::Estale));
        assert!(
            run(store.load_if_changed(1))
                .unwrap_err()
                .is(ErrorCode::Estale)
        );
        assert!(run(store.concurrent_mode_state()).is_err());
        assert!(
            run(store.publish_bound_if_revision(backing, 1, inode_namespace()))
                .unwrap_err()
                .is(ErrorCode::Estale)
        );
        drop(store);
        let reopened = SqliteMetadataStore::open(&path).unwrap();
        let snapshot = run(reopened.load_inode_snapshot(backing)).unwrap();
        assert_eq!(snapshot.namespace.nodes[&inode].stats.size, 77);
        assert_eq!(snapshot.inode_revisions[&inode], 1);
        let generation = run(reopened.publish_structure_if_versions(
            backing,
            2,
            &snapshot.inode_revisions,
            snapshot.namespace,
        ))
        .unwrap();
        assert_eq!(generation, 3);
        assert!(
            run(reopened.publish_inode_if_version(backing, inode, version, loaded.node))
                .unwrap_err()
                .is(ErrorCode::Eagain)
        );
        let after = run(reopened.load_inode_snapshot(backing)).unwrap();
        assert!(
            after
                .inode_revisions
                .values()
                .all(|revision| *revision == 0)
        );
        assert_eq!(after.namespace.nodes[&inode].stats.size, 77);
        assert!(
            run(reopened.load_inode_if_changed(backing, inode, Some(version)))
                .unwrap()
                .is_some()
        );
    }

    #[cfg(unix)]
    #[test]
    fn inode_fresh_conditional_reads_validate_authority_and_failed_structure_rolls_back() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        let backing = prepare_inode_metadata(&store);
        let snapshot = run(store.load_inode_snapshot(backing)).unwrap();
        let inode = snapshot.namespace.root + 1;
        let loaded = run(store.load_inode(backing, inode)).unwrap();
        store.0.with(|connection| {
            connection
                .execute("UPDATE mount_rs_metadata SET fence=0 WHERE id=1", [])
                .unwrap();
        });
        assert!(run(store.load_inode_if_changed(backing, inode, Some(loaded.version))).is_err());
        store.0.with(|connection| {
            connection
                .execute(
                    "UPDATE mount_rs_metadata SET fence=?1 WHERE id=1",
                    params![CONCURRENT_FENCE_SENTINEL],
                )
                .unwrap();
            connection.execute_batch("CREATE TRIGGER abort_inode_rebuild BEFORE INSERT ON mount_rs_inode_guards BEGIN SELECT RAISE(ABORT,'injected structure failure'); END;").unwrap();
        });
        assert!(
            run(store.publish_structure_if_versions(
                backing,
                2,
                &snapshot.inode_revisions,
                snapshot.namespace
            ))
            .is_err()
        );
        store.0.with(|connection| {
            connection
                .execute_batch("DROP TRIGGER abort_inode_rebuild")
                .unwrap();
        });
        drop(store);
        let reopened = SqliteMetadataStore::open(&path).unwrap();
        let after = run(reopened.load_inode_snapshot(backing)).unwrap();
        assert_eq!(after.structural_generation, 2);
        assert!(
            after
                .inode_revisions
                .values()
                .all(|revision| *revision == 0)
        );
        assert_eq!(
            run(reopened.load_inode(backing, inode)).unwrap().node,
            loaded.node
        );
        assert!(
            run(reopened.load_inode_if_changed(
                ConcurrentBackingId::from_bytes([0x43; 16]).unwrap(),
                inode,
                Some(loaded.version)
            ))
            .is_err()
        );
    }

    #[cfg(unix)]
    #[test]
    fn inode_structure_rejects_same_version_corrupt_guards_without_overwriting_them() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        let backing = prepare_inode_metadata(&store);
        let snapshot = run(store.load_inode_snapshot(backing)).unwrap();
        let inode = snapshot.namespace.root + 1;
        let mut invalid = snapshot.namespace.nodes[&inode].clone();
        invalid.stats.size = 1;
        let NodeData::File(layout) = &mut invalid.data else {
            unreachable!()
        };
        layout.extents.push(mount_rs_core::storage::BlockExtent {
            file_offset: 0,
            block: BlockId("invalid-layout".into()),
            block_offset: 0,
            length: 2,
        });
        let invalid_layout = serde_json::to_string(&invalid).unwrap();
        for corrupt in ["not JSON".to_owned(), invalid_layout] {
            let before: (u64, String) = store.0.with(|connection| {
                connection
                    .execute(
                        "UPDATE mount_rs_inode_guards SET node=?1 WHERE inode=?2",
                        params![corrupt, inode.to_string()],
                    )
                    .unwrap();
                connection
                    .query_row(
                        "SELECT revision,namespace FROM mount_rs_metadata WHERE id=1",
                        [],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .unwrap()
            });
            assert!(
                run(store.publish_structure_if_versions(
                    backing,
                    2,
                    &snapshot.inode_revisions,
                    snapshot.namespace.clone()
                ))
                .is_err()
            );
            store.0.with(|connection| {
            let after: (u64, String) = connection
                .query_row(
                    "SELECT revision,namespace FROM mount_rs_metadata WHERE id=1",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .unwrap();
            let guard: (u64,u64,String) = connection.query_row("SELECT structural_generation,inode_revision,node FROM mount_rs_inode_guards WHERE inode=?1",params![inode.to_string()],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?))).unwrap();
            assert_eq!(after, before);
            assert_eq!(guard, (2, 0, corrupt));
            });
        }
    }

    #[cfg(unix)]
    #[test]
    fn inode_conditional_query_covers_root_authority_without_namespace_pages() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        prepare_inode_metadata(&store);
        store.0.with(|connection| {
            let mut statement = connection
                .prepare(&format!("EXPLAIN QUERY PLAN {INODE_CONDITIONAL_SQL}"))
                .unwrap();
            let plan: Vec<String> = statement
                .query_map(params!["2", 1, 0], |row| row.get(3))
                .unwrap()
                .map(|row| row.unwrap())
                .collect();
            assert!(
                plan.iter()
                    .any(|line| line.contains("COVERING INDEX mount_rs_inode_authority")),
                "{plan:?}"
            );
            assert!(
                plan.iter()
                    .any(|line| line.contains("SEARCH g USING INDEX")),
                "{plan:?}"
            );
            assert!(!plan.iter().any(|line| line.contains("SCAN")), "{plan:?}");
        });
    }

    #[cfg(unix)]
    #[test]
    fn inode_cached_local_qualification_keeps_fresh_link_and_persisted_path_checks() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        let backing = prepare_inode_metadata(&store);
        let inode = inode_namespace().root + 1;
        let version = run(store.load_inode(backing, inode)).unwrap().version;
        let link = path.with_extension("inode-hot-read-link");
        std::fs::hard_link(&path, &link).unwrap();
        assert!(
            run(store.load_inode_if_changed(backing, inode, Some(version)))
                .unwrap_err()
                .is(ErrorCode::Enotsup)
        );
        std::fs::remove_file(link).unwrap();
        assert!(
            run(store.load_inode_if_changed(backing, inode, Some(version)))
                .unwrap()
                .is_none()
        );
        store.0.with(|connection| {
            connection
                .execute(
                    "UPDATE mount_rs_metadata SET physical_path='00' WHERE id=1",
                    [],
                )
                .unwrap();
        });
        assert!(
            run(store.load_inode_if_changed(backing, inode, Some(version)))
                .unwrap_err()
                .is(ErrorCode::Estale)
        );
    }

    #[cfg(unix)]
    #[test]
    fn inode_enrollment_fences_already_running_old_conditional_and_full_readers() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        let backing = prepare_bound_metadata(&store);
        let old_revision =
            run(store.publish_bound_if_revision(backing, 0, inode_namespace())).unwrap();
        run(store.prepare_inode_mode(backing, old_revision)).unwrap();
        store.0.with(|connection| {
        // Exact pre-MRC4 query: it has no write_mode check. The transition
        // must change the revision and return an old-format-incompatible body.
        let (revision, namespace): (u64, Option<String>) = connection.query_row(
            "SELECT revision, CASE WHEN typeof(revision)='integer' AND revision>0 AND revision=?1 THEN NULL ELSE namespace END FROM mount_rs_metadata WHERE id=1",
            params![old_revision], |row| Ok((row.get(0)?, row.get(1)?))).unwrap();
        assert_eq!(revision, old_revision + 1);
        let namespace = namespace.unwrap();
        assert!(serde_json::from_str::<Namespace>(&namespace).is_err());
        let unconditional: String = connection
            .query_row(
                "SELECT namespace FROM mount_rs_metadata WHERE id=1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(serde_json::from_str::<Namespace>(&unconditional).is_err());
        assert!(decode_inode_namespace(unconditional.as_bytes()).is_ok());
        });
        let snapshot = run(store.load_inode_snapshot(backing)).unwrap();
        assert_eq!(snapshot.structural_generation, old_revision + 1);
        let next = run(store.publish_structure_if_versions(
            backing,
            snapshot.structural_generation,
            &snapshot.inode_revisions,
            snapshot.namespace,
        ))
        .unwrap();
        store.0.with(|connection| {
            let (revision, json): (u64, String) = connection
                .query_row(
                    "SELECT revision,namespace FROM mount_rs_metadata WHERE id=1",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .unwrap();
            assert_eq!(revision, next);
            assert!(serde_json::from_str::<Namespace>(&json).is_err());
            assert!(decode_inode_namespace(json.as_bytes()).is_ok());
        });
    }

    #[cfg(unix)]
    #[test]
    fn delegated_authority_is_durable_and_fences_old_writers() {
        use mount_rs_core::storage::{CheckoutRequest, DelegatedCheckin, DelegatedPublish};
        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        let backing = prepare_bound_metadata(&store);
        let ns = namespace();
        run(store.publish_bound_if_revision(backing, 0, ns.clone())).unwrap();
        run(store.prepare_delegated_mode(backing, 1)).unwrap();
        assert_eq!(
            run(store.acquire_writer("old", Duration::from_secs(30)))
                .unwrap_err()
                .code,
            ErrorCode::Ebusy
        );
        assert_eq!(
            run(store.publish_bound_if_revision(backing, 1, ns.clone()))
                .unwrap_err()
                .code,
            ErrorCode::Estale
        );
        let request = CheckoutRequest {
            backing,
            root: ns.clone().root,
            owner: "session-a".into(),
        };
        let grant = run(store.checkout(&request)).unwrap();
        assert_eq!(run(store.checkout(&request)).unwrap().token, grant.token);
        assert_eq!(
            run(store.checkout(&CheckoutRequest {
                owner: "session-b".into(),
                ..request
            }))
            .unwrap_err()
            .code,
            ErrorCode::Estale
        );
        drop(store);
        let reopened = SqliteMetadataStore::open(&path).unwrap();
        assert_eq!(
            run(reopened.delegation_state())
                .unwrap()
                .unwrap()
                .grants
                .get(&grant.token.root)
                .unwrap()
                .token,
            grant.token
        );
        let publication = DelegatedPublish {
            backing,
            token: grant.token.clone(),
            expected_revision: 1,
        };
        assert_eq!(
            run(reopened.publish_delegated(&publication, ns.clone())).unwrap(),
            2
        );
        let release = DelegatedCheckin {
            backing,
            token: grant.token.clone(),
            expected_revision: 2,
        };
        run(reopened.checkin(&release)).unwrap();
        run(reopened.checkin(&release)).unwrap();
        let next = run(reopened.checkout(&CheckoutRequest {
            backing,
            root: ns.clone().root,
            owner: "session-b".into(),
        }))
        .unwrap();
        assert!(next.token.fence > grant.token.fence);
        let current = run(reopened.load()).unwrap().namespace.unwrap();
        assert_eq!(
            run(reopened.publish_delegated(
                &DelegatedPublish {
                    backing,
                    token: next.token,
                    expected_revision: 2
                },
                current
            ))
            .unwrap(),
            3
        );
        run(reopened.checkin(&release)).unwrap();

        assert_eq!(
            run(reopened.publish_delegated(
                &DelegatedPublish {
                    expected_revision: 3,
                    ..publication
                },
                ns.clone()
            ))
            .unwrap_err()
            .code,
            ErrorCode::Estale
        );
        let _ = std::fs::remove_file(path);
    }

    #[cfg(unix)]
    #[test]
    fn delegated_publication_checks_header_backing_and_revision_inside_transaction() {
        use mount_rs_core::storage::{CheckoutRequest, DelegatedPublish, DelegatedRecovery};
        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        let backing = prepare_bound_metadata(&store);
        run(store.publish_bound_if_revision(backing, 0, namespace())).unwrap();
        run(store.prepare_delegated_mode(backing, 1)).unwrap();
        let grant = run(store.checkout(&CheckoutRequest {
            backing,
            root: namespace().root,
            owner: "session".into(),
        }))
        .unwrap();
        let publication = DelegatedPublish {
            backing,
            token: grant.token.clone(),
            expected_revision: 1,
        };
        let mut hostile = namespace();
        hostile.umask = 0o077;
        assert!(run(store.publish_delegated(&publication, hostile)).is_err());
        assert_eq!(
            run(store.publish_delegated(
                &DelegatedPublish {
                    expected_revision: 0,
                    ..publication.clone()
                },
                namespace()
            ))
            .unwrap_err()
            .code,
            ErrorCode::Eagain
        );
        assert_eq!(
            run(store.publish_delegated(
                &DelegatedPublish {
                    backing: ConcurrentBackingId::from_bytes([0x43; 16]).unwrap(),
                    ..publication.clone()
                },
                namespace()
            ))
            .unwrap_err()
            .code,
            ErrorCode::Estale
        );
        assert_eq!(
            run(store.recover(&DelegatedRecovery {
                backing,
                root: grant.token.root,
                expected_fence: grant.token.fence + 1
            }))
            .unwrap_err()
            .code,
            ErrorCode::Estale
        );
        run(store.recover(&DelegatedRecovery {
            backing,
            root: grant.token.root,
            expected_fence: grant.token.fence,
        }))
        .unwrap();
        assert_eq!(
            run(store.publish_delegated(&publication, namespace()))
                .unwrap_err()
                .code,
            ErrorCode::Estale
        );
        let _ = std::fs::remove_file(path);
    }

    #[cfg(unix)]
    fn delegated_two_directories() -> Namespace {
        use mount_rs_core::storage::DirectoryEntry;
        let mut ns = namespace();
        let root = ns.root;
        for inode in [root + 1, root + 2] {
            let mut node = ns.nodes[&root].clone();
            node.stats.ino = inode;
            node.stats.nlink = 2;
            ns.nodes.insert(inode, node);
        }
        ns.nodes.get_mut(&root).unwrap().stats.nlink = 4;
        ns.nodes.get_mut(&root).unwrap().data = NodeData::Directory {
            entries: vec![
                DirectoryEntry {
                    name: "a".into(),
                    inode: root + 1,
                },
                DirectoryEntry {
                    name: "b".into(),
                    inode: root + 2,
                },
            ],
        };
        ns.next_inode = root + 3;
        ns.validate().unwrap();
        ns
    }

    #[cfg(unix)]
    #[test]
    fn delegated_subtree_blocks_hostile_outside_edits_and_allocation_reuse() {
        use mount_rs_core::storage::{CheckoutRequest, DelegatedPublish};
        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        let backing = prepare_bound_metadata(&store);
        let ns = delegated_two_directories();
        run(store.publish_bound_if_revision(backing, 0, ns.clone())).unwrap();
        run(store.prepare_delegated_mode(backing, 1)).unwrap();
        let a = run(store.checkout(&CheckoutRequest {
            backing,
            root: ns.root + 1,
            owner: "a".into(),
        }))
        .unwrap();
        let _b = run(store.checkout(&CheckoutRequest {
            backing,
            root: ns.root + 2,
            owner: "b".into(),
        }))
        .unwrap();
        assert!(
            run(store.checkout(&CheckoutRequest {
                backing,
                root: ns.root,
                owner: "parent".into()
            }))
            .is_err()
        );
        let publish = DelegatedPublish {
            backing,
            token: a.token,
            expected_revision: 1,
        };
        let mut hostile = ns.clone();
        hostile.nodes.get_mut(&(ns.root + 2)).unwrap().stats.uid = 123;
        assert!(run(store.publish_delegated(&publish, hostile)).is_err());
        let mut hostile = ns.clone();
        hostile.next_inode -= 1;
        assert!(run(store.publish_delegated(&publish, hostile)).is_err());
        let mut allowed = ns;
        allowed
            .nodes
            .get_mut(&(allowed.root + 1))
            .unwrap()
            .stats
            .uid = 123;
        assert_eq!(run(store.publish_delegated(&publish, allowed)).unwrap(), 2);
        let _ = std::fs::remove_file(path);
    }

    #[cfg(unix)]
    #[test]
    fn delegated_failed_claim_commit_retains_no_authority_and_copy_is_rejected() {
        use mount_rs_core::storage::CheckoutRequest;
        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        let backing = prepare_bound_metadata(&store);
        run(store.publish_bound_if_revision(backing, 0, namespace())).unwrap();
        run(store.prepare_delegated_mode(backing, 1)).unwrap();
        // A rollback-journal reader permits BEGIN IMMEDIATE but prevents COMMIT.
        store
            .0
            .with(|connection| connection.execute_batch("PRAGMA journal_mode=DELETE"))
            .unwrap();
        let reader = Connection::open(&path).unwrap();
        reader
            .execute_batch("BEGIN; SELECT namespace FROM mount_rs_metadata")
            .unwrap();
        let request = CheckoutRequest {
            backing,
            root: namespace().root,
            owner: "retry".into(),
        };
        assert_eq!(
            run(store.checkout(&request)).unwrap_err().code,
            ErrorCode::Eagain
        );
        reader.execute_batch("ROLLBACK").unwrap();
        assert!(
            run(store.delegation_state())
                .unwrap()
                .unwrap()
                .grants
                .is_empty()
        );
        let granted = run(store.checkout(&request)).unwrap();
        assert_eq!(granted.token.fence, 1);
        reader
            .execute_batch("BEGIN; SELECT namespace FROM mount_rs_metadata")
            .unwrap();
        let release = mount_rs_core::storage::DelegatedCheckin {
            backing,
            token: granted.token.clone(),
            expected_revision: 1,
        };
        assert_eq!(
            run(store.checkin(&release)).unwrap_err().code,
            ErrorCode::Eagain
        );
        reader.execute_batch("ROLLBACK").unwrap();
        assert_eq!(
            run(store.delegation_state())
                .unwrap()
                .unwrap()
                .grants
                .get(&granted.token.root)
                .unwrap()
                .token,
            granted.token
        );
        run(store.checkin(&release)).unwrap();
        drop(store);
        let copy = super::super::tests::unique_database_path();
        std::fs::copy(&path, &copy).unwrap();
        assert!(SqliteMetadataStore::open(&copy).is_err());
        let _ = std::fs::remove_file(path);
        let _ = std::fs::remove_file(copy);
    }

    #[cfg(unix)]
    #[test]
    fn delegated_ignored_updates_cannot_acknowledge_authority() {
        use mount_rs_core::storage::CheckoutRequest;
        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        let backing = prepare_bound_metadata(&store);
        run(store.publish_bound_if_revision(backing, 0, namespace())).unwrap();
        store.0.with(|connection| connection.execute_batch("CREATE TRIGGER ignore_delegation BEFORE UPDATE ON mount_rs_metadata BEGIN SELECT RAISE(IGNORE); END")).unwrap();
        assert!(run(store.prepare_delegated_mode(backing, 1)).is_err());
        store
            .0
            .with(|connection| connection.execute_batch("DROP TRIGGER ignore_delegation"))
            .unwrap();
        run(store.prepare_delegated_mode(backing, 1)).unwrap();
        store.0.with(|connection| connection.execute_batch("CREATE TRIGGER ignore_delegation BEFORE UPDATE ON mount_rs_metadata BEGIN SELECT RAISE(IGNORE); END")).unwrap();
        assert!(
            run(store.checkout(&CheckoutRequest {
                backing,
                root: namespace().root,
                owner: "ignored".into()
            }))
            .is_err()
        );
        assert!(
            run(store.delegation_state())
                .unwrap()
                .unwrap()
                .grants
                .is_empty()
        );
        let _ = std::fs::remove_file(path);
    }

    #[cfg(unix)]
    fn test_backing_id() -> ConcurrentBackingId {
        ConcurrentBackingId::from_bytes([0x42; 16]).unwrap()
    }

    #[cfg(unix)]
    fn prepare_bound_metadata(store: &SqliteMetadataStore) -> ConcurrentBackingId {
        let backing = test_backing_id();
        run(store.prepare_bound_concurrent_mode(backing)).unwrap();
        backing
    }

    #[cfg(unix)]
    #[test]
    fn trusted_mrc1_claim_rechecks_absent_path_and_preserves_timeline() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        let volume: String = store
            .0
            .with(|connection| {
                connection.query_row(
                    "SELECT volume_id FROM mount_rs_metadata WHERE id=1",
                    [],
                    |row| row.get(0),
                )
            })
            .unwrap();
        let volume = VolumeId::new(volume).unwrap();
        store
            .0
            .with(|connection| {
                connection.execute(
                    "UPDATE mount_rs_metadata SET write_mode='MRC1', fence=9223372036854775807,
                physical_dev=NULL, physical_ino=NULL, physical_path=NULL WHERE id=1",
                    [],
                )
            })
            .unwrap();
        run(store.preflight_trusted_unstamped_mrc1(0, volume.clone())).unwrap();
        // A stamp appearing after advisory preflight must never be overwritten.
        store
            .0
            .with(|connection| {
                connection.execute(
                    "UPDATE mount_rs_metadata SET physical_path='2f6f6c642d70617468' WHERE id=1",
                    [],
                )
            })
            .unwrap();
        assert_eq!(
            run(store.preflight_trusted_unstamped_mrc1(0, volume.clone()))
                .unwrap_err()
                .code,
            ErrorCode::Enotsup
        );
        assert_eq!(
            run(store.migrate_trusted_unstamped_mrc1(test_backing_id(), 0, volume.clone()))
                .unwrap_err()
                .code,
            ErrorCode::Enotsup
        );
        let row: (String, Option<String>, String) = store
            .0
            .with(|connection| {
                connection.query_row(
                "SELECT write_mode, backing_id, physical_path FROM mount_rs_metadata WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            })
            .unwrap();
        assert_eq!(row, ("MRC1".into(), None, "2f6f6c642d70617468".into()));
        store
            .0
            .with(|connection| {
                connection.execute(
                    "UPDATE mount_rs_metadata SET physical_path=NULL, revision=1 WHERE id=1",
                    [],
                )
            })
            .unwrap();
        assert_eq!(
            run(store.migrate_trusted_unstamped_mrc1(test_backing_id(), 0, volume.clone()))
                .unwrap_err()
                .code,
            ErrorCode::Eagain
        );
        run(store.migrate_trusted_unstamped_mrc1(test_backing_id(), 1, volume.clone())).unwrap();
        let row: (String, i64, String) = store
            .0
            .with(|connection| {
                connection.query_row(
                    "SELECT volume_id, revision, physical_path FROM mount_rs_metadata WHERE id=1",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
            })
            .unwrap();
        assert_eq!(
            row,
            (
                volume.as_str().into(),
                1,
                store.0.current_auxiliary_path().unwrap()
            )
        );
        drop(store);
        assert!(SqliteMetadataStore::open(&path).is_ok());
        std::fs::remove_file(path).unwrap();
    }

    // The retired MRC1 writer API is deliberately unavailable. Seed only an
    // owned test volume to exercise the offline migration and old-client fence.
    #[cfg(unix)]
    fn seed_mrc1_metadata(
        store: &SqliteMetadataStore,
        revision: u64,
        namespace: Option<Namespace>,
    ) {
        let revision = i64::try_from(revision).unwrap();
        let namespace = namespace.map(|value| serde_json::to_string(&value).unwrap());
        assert_eq!(
            store
                .0
                .with(|connection| connection.execute(
                    "UPDATE mount_rs_metadata
                     SET write_mode='MRC1', fence=?1, revision=?2, namespace=?3
                     WHERE id=1 AND write_mode IS NULL AND backing_id IS NULL
                       AND revision=0 AND namespace IS NULL AND owner IS NULL
                       AND fence=0 AND expires=0",
                    params![CONCURRENT_FENCE_SENTINEL, revision, namespace],
                ))
                .unwrap(),
            1
        );
        assert_eq!(
            run(store.concurrent_mode_state()).unwrap(),
            ConcurrentModeState::Mrc1
        );
    }

    fn snapshot_publication(
        expected_revision: u64,
        expected_parent: Option<VersionId>,
        operation_id: &str,
        durable: bool,
    ) -> VersionPublication {
        VersionPublication {
            expected_revision,
            expected_parent,
            operation_id: PublicationId::new(operation_id).unwrap(),
            namespace: namespace(),
            block_store_id: mount_rs_core::versioning::BlockStoreId::new("blocks").unwrap(),
            kind: VersionKind::Snapshot,
            restored_from: None,
            forked_from: None,
            durable,
        }
    }

    fn reader_request() -> ReadLeaseRequest {
        ReadLeaseRequest {
            owner: "reader".to_owned(),
            ttl: Duration::from_secs(60),
        }
    }

    #[cfg(unix)]
    #[test]
    fn concurrent_backing_identity_is_persisted_in_block_database() {
        let first_path = super::super::tests::unique_database_path();
        let second_path = super::super::tests::unique_database_path();
        let first = SqliteBlockStore::open(&first_path).unwrap();
        let reopened = SqliteBlockStore::open(&first_path).unwrap();
        let second = SqliteBlockStore::open(&second_path).unwrap();
        let id = run(first.prepare_concurrent_backing()).unwrap();
        assert_eq!(
            run(second.verify_concurrent_backing(id)).unwrap_err().code,
            ErrorCode::Estale
        );
        assert_eq!(run(reopened.prepare_concurrent_backing()).unwrap(), id);
        assert_ne!(run(second.prepare_concurrent_backing()).unwrap(), id);
        run(reopened.verify_concurrent_backing(id)).unwrap();
        assert_eq!(
            run(second.verify_concurrent_backing(id)).unwrap_err().code,
            ErrorCode::Estale
        );
        let rows: i64 = first
            .0
            .with(|connection| {
                connection.query_row("SELECT count(*) FROM mount_rs_block_authority", [], |row| {
                    row.get(0)
                })
            })
            .unwrap();
        assert_eq!(rows, 1);
        drop((first, reopened, second));
        let fresh = SqliteBlockStore::open(&first_path).unwrap();
        assert_eq!(run(fresh.prepare_concurrent_backing()).unwrap(), id);
        drop(fresh);
        std::fs::remove_file(first_path).unwrap();
        std::fs::remove_file(second_path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn bound_metadata_rejects_wrong_authority_before_revision_conflict() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        let a = ConcurrentBackingId::from_bytes([1; 16]).unwrap();
        let b = ConcurrentBackingId::from_bytes([2; 16]).unwrap();
        run(store.prepare_bound_concurrent_mode(a)).unwrap();
        assert_eq!(
            run(store.concurrent_mode_state()).unwrap(),
            mount_rs_core::storage::ConcurrentModeState::Mrc2(a)
        );
        assert_eq!(
            run(store.prepare_bound_concurrent_mode(b))
                .unwrap_err()
                .code,
            ErrorCode::Estale
        );
        assert_eq!(
            run(store.publish_bound_if_revision(b, 99, namespace()))
                .unwrap_err()
                .code,
            ErrorCode::Estale
        );
        assert_eq!(run(store.load()).unwrap().revision, 0);
        assert_eq!(
            run(store.publish_bound_if_revision(a, 0, namespace())).unwrap(),
            1
        );
        drop(store);
        let store = SqliteMetadataStore::open(&path).unwrap();
        assert_eq!(
            run(store.concurrent_mode_state()).unwrap(),
            ConcurrentModeState::Mrc2(a)
        );
        assert_eq!(
            run(store.publish_bound_if_revision(a, 0, namespace()))
                .unwrap_err()
                .code,
            ErrorCode::Eagain
        );
        drop(store);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn malformed_mrc2_marker_fails_schema_validation() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        store
            .0
            .with(|connection| {
                connection.execute(
            "UPDATE mount_rs_metadata SET write_mode='MRC2', backing_id=NULL, fence=?1 WHERE id=1",
            params![CONCURRENT_FENCE_SENTINEL]
        )
            })
            .unwrap();
        drop(store);
        assert!(SqliteMetadataStore::open(&path).is_err());
        std::fs::remove_file(path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn mrc1_requires_explicit_bound_migration() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        let id = ConcurrentBackingId::from_bytes([3; 16]).unwrap();
        seed_mrc1_metadata(&store, 0, None);
        let error = run(store.prepare_bound_concurrent_mode(id)).unwrap_err();
        assert_eq!(error.code, ErrorCode::Ebusy);
        assert!(error.to_string().contains("migrate-concurrent-backing"));
        assert_eq!(
            run(store.publish_bound_if_revision(id, 0, namespace()))
                .unwrap_err()
                .code,
            ErrorCode::Ebusy
        );
        run(store.migrate_mrc1_to_bound_mode(id, 0)).unwrap();
        assert_eq!(
            run(store.concurrent_mode_state()).unwrap(),
            mount_rs_core::storage::ConcurrentModeState::Mrc2(id)
        );
        drop(store);
        std::fs::remove_file(path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn migration_rejects_version_records_and_revision_conflict() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        let id = ConcurrentBackingId::from_bytes([4; 16]).unwrap();
        seed_mrc1_metadata(&store, 1, Some(namespace()));
        assert_eq!(
            run(store.migrate_mrc1_to_bound_mode(id, 0))
                .unwrap_err()
                .code,
            ErrorCode::Eagain
        );
        store
            .0
            .with(|connection| {
                connection.execute(
                    "UPDATE mount_rs_version_state SET head_id='occupied' WHERE id=1",
                    [],
                )
            })
            .unwrap();
        assert_eq!(
            run(store.migrate_mrc1_to_bound_mode(id, 1))
                .unwrap_err()
                .code,
            ErrorCode::Ebusy
        );
        store
            .0
            .with(|connection| {
                connection.execute(
                    "UPDATE mount_rs_version_state SET head_id=NULL WHERE id=1",
                    [],
                )
            })
            .unwrap();
        run(store.migrate_mrc1_to_bound_mode(id, 1)).unwrap();
        assert_eq!(run(store.load()).unwrap().revision, 1);
        assert!(run(store.load()).unwrap().namespace.is_some());
        assert_eq!(
            run(store.migrate_mrc1_to_bound_mode(id, 0))
                .unwrap_err()
                .code,
            ErrorCode::Eagain
        );
        drop(store);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn migration_rejects_volatile_mrc1_metadata_before_mode_change() {
        let store = SqliteMetadataStore::in_memory().unwrap();
        store
            .0
            .with(|connection| {
                connection.execute(
                    "UPDATE mount_rs_metadata SET write_mode='MRC1', fence=?1 WHERE id=1",
                    params![CONCURRENT_FENCE_SENTINEL],
                )
            })
            .unwrap();
        let id = ConcurrentBackingId::from_bytes([5; 16]).unwrap();
        assert_eq!(
            run(store.migrate_mrc1_to_bound_mode(id, 0))
                .unwrap_err()
                .code,
            ErrorCode::Enotsup
        );
        assert_eq!(
            run(store.concurrent_mode_state()).unwrap(),
            ConcurrentModeState::Mrc1
        );
    }

    #[test]
    fn malformed_authority_table_with_duplicate_id_is_rejected() {
        let path = super::super::tests::unique_database_path();
        let connection = Connection::open(&path).unwrap();
        connection
            .execute_batch(
                "CREATE TABLE mount_rs_block_authority(id INTEGER, backing_id TEXT);
             INSERT INTO mount_rs_block_authority VALUES(1,'11111111111111111111111111111111');
             INSERT INTO mount_rs_block_authority VALUES(1,'22222222222222222222222222222222');",
            )
            .unwrap();
        drop(connection);
        assert!(SqliteBlockStore::open(&path).is_err());
        let connection = Connection::open(&path).unwrap();
        assert!(
            table_columns(&connection, "mount_rs_blocks")
                .unwrap()
                .is_none()
        );
        let rows: i64 = connection
            .query_row("SELECT count(*) FROM mount_rs_block_authority", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(rows, 2);
        drop(connection);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn authority_table_requires_id_as_sole_primary_key() {
        let path = super::super::tests::unique_database_path();
        let connection = Connection::open(&path).unwrap();
        connection.execute_batch(
            "CREATE TABLE mount_rs_block_authority(
                id INTEGER CHECK(id=1),
                backing_id TEXT NOT NULL CHECK(length(backing_id)=32 AND backing_id!='00000000000000000000000000000000'),
                PRIMARY KEY(id, backing_id));"
        ).unwrap();
        drop(connection);
        assert!(SqliteBlockStore::open(&path).is_err());
        std::fs::remove_file(path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn unclaimed_old_block_database_receives_physical_stamp_columns() {
        let path = super::super::tests::unique_database_path();
        let connection = Connection::open(&path).unwrap();
        connection.execute_batch(
            "CREATE TABLE mount_rs_block_authority(
                id INTEGER PRIMARY KEY CHECK(id=1),
                backing_id TEXT NOT NULL CHECK(length(backing_id)=32 AND backing_id!='00000000000000000000000000000000'));"
        ).unwrap();
        drop(connection);
        let store = SqliteBlockStore::open(&path).unwrap();
        let id = run(store.prepare_concurrent_backing()).unwrap();
        run(store.verify_concurrent_backing(id)).unwrap();
        drop(store);
        std::fs::remove_file(path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn symlink_retarget_after_open_cannot_reuse_authority() {
        use std::os::unix::fs::symlink;
        let original_path = super::super::tests::unique_database_path();
        let copy_path = super::super::tests::unique_database_path();
        let link_path = super::super::tests::unique_database_path();
        let original = SqliteBlockStore::open(&original_path).unwrap();
        let id = run(original.prepare_concurrent_backing()).unwrap();
        drop(original);
        std::fs::copy(&original_path, &copy_path).unwrap();
        symlink(&original_path, &link_path).unwrap();
        let linked = SqliteBlockStore::open(&link_path).unwrap();
        std::fs::remove_file(&link_path).unwrap();
        symlink(&copy_path, &link_path).unwrap();
        assert!(run(linked.verify_concurrent_backing(id)).is_err());
        assert!(run(linked.prepare_concurrent_backing()).is_err());
        drop(linked);
        std::fs::remove_file(original_path).unwrap();
        std::fs::remove_file(copy_path).unwrap();
        std::fs::remove_file(link_path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn idempotent_migration_rejects_corrupted_mrc2_fence() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        let id = ConcurrentBackingId::from_bytes([6; 16]).unwrap();
        run(store.prepare_bound_concurrent_mode(id)).unwrap();
        store
            .0
            .with(|connection| {
                connection.execute(
                    "UPDATE mount_rs_metadata SET owner='stale', fence=0, expires=123 WHERE id=1",
                    [],
                )
            })
            .unwrap();
        assert!(run(store.migrate_mrc1_to_bound_mode(id, 0)).is_err());
        drop(store);
        std::fs::remove_file(path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn copied_block_database_cannot_reuse_authority() {
        let original_path = super::super::tests::unique_database_path();
        let copy_path = super::super::tests::unique_database_path();
        let original = SqliteBlockStore::open(&original_path).unwrap();
        run(original.prepare_concurrent_backing()).unwrap();
        drop(original);
        std::fs::copy(&original_path, &copy_path).unwrap();
        match SqliteBlockStore::open(&copy_path) {
            Err(error) => assert_eq!(error.code, ErrorCode::Estale),
            Ok(_) => panic!("copied block authority reopened"),
        }
        std::fs::remove_file(original_path).unwrap();
        std::fs::remove_file(copy_path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn hard_linked_block_database_cannot_claim_or_verify_authority() {
        let original_path = super::super::tests::unique_database_path();
        let alias_path = super::super::tests::unique_database_path();
        let store = SqliteBlockStore::open(&original_path).unwrap();
        std::fs::hard_link(&original_path, &alias_path).unwrap();

        assert_eq!(
            run(store.prepare_concurrent_backing()).unwrap_err().code,
            ErrorCode::Enotsup
        );
        let markers: i64 = store
            .0
            .with(|connection| {
                connection.query_row("SELECT count(*) FROM mount_rs_block_authority", [], |row| {
                    row.get(0)
                })
            })
            .unwrap();
        assert_eq!(markers, 0, "rejected alias must not claim authority");

        std::fs::remove_file(&alias_path).unwrap();
        let backing = run(store.prepare_concurrent_backing()).unwrap();
        std::fs::hard_link(&original_path, &alias_path).unwrap();
        assert_eq!(
            run(store.verify_concurrent_backing(backing))
                .unwrap_err()
                .code,
            ErrorCode::Enotsup
        );
        match SqliteBlockStore::open(&alias_path) {
            Err(error) => assert_eq!(error.code, ErrorCode::Enotsup),
            Ok(_) => panic!("hard-linked block authority reopened through another pathname"),
        }

        std::fs::remove_file(&alias_path).unwrap();
        run(store.verify_concurrent_backing(backing)).unwrap();
        drop(store);
        std::fs::remove_file(original_path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn hard_linked_wal_metadata_cannot_claim_or_publish_authority() {
        let original_path = super::super::tests::unique_database_path();
        let alias_path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&original_path).unwrap();
        let journal: String = store
            .0
            .with(|connection| {
                connection.query_row("PRAGMA journal_mode=WAL", [], |row| row.get(0))
            })
            .unwrap();
        assert_eq!(journal.to_ascii_lowercase(), "wal");
        let backing = test_backing_id();
        std::fs::hard_link(&original_path, &alias_path).unwrap();

        assert_eq!(
            run(store.prepare_bound_concurrent_mode(backing))
                .unwrap_err()
                .code,
            ErrorCode::Enotsup
        );
        assert_eq!(
            run(store.concurrent_mode_state()).unwrap(),
            ConcurrentModeState::Legacy
        );
        assert_eq!(run(store.load()).unwrap().revision, 0);

        std::fs::remove_file(&alias_path).unwrap();
        run(store.prepare_bound_concurrent_mode(backing)).unwrap();
        std::fs::hard_link(&original_path, &alias_path).unwrap();
        assert_eq!(
            run(store.publish_bound_if_revision(backing, 0, namespace()))
                .unwrap_err()
                .code,
            ErrorCode::Enotsup
        );
        assert_eq!(run(store.load()).unwrap().revision, 0);
        drop(store);
        match SqliteMetadataStore::open(&original_path) {
            Err(error) => assert_eq!(error.code, ErrorCode::Enotsup),
            Ok(_) => panic!("hard-linked bound WAL database reopened"),
        }

        std::fs::remove_file(&alias_path).unwrap();
        let reopened = SqliteMetadataStore::open(&original_path).unwrap();
        assert_eq!(
            run(reopened.publish_bound_if_revision(backing, 0, namespace())).unwrap(),
            1
        );
        drop(reopened);
        std::fs::remove_file(original_path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn bound_metadata_rejects_another_auxiliary_path_without_mutation() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        let backing = test_backing_id();
        run(store.prepare_bound_concurrent_mode(backing)).unwrap();
        store
            .0
            .with(|connection| connection.execute(
                "UPDATE mount_rs_metadata SET physical_path=lower(hex(CAST(?1 AS BLOB))) WHERE id=1",
                params!["/private/tmp/mount-rs-bind-alias.db"],
            ))
            .unwrap();

        assert_eq!(
            run(store.concurrent_mode_state()).unwrap_err().code,
            ErrorCode::Estale
        );
        assert_eq!(
            run(store.prepare_bound_concurrent_mode(backing))
                .unwrap_err()
                .code,
            ErrorCode::Estale
        );
        assert_eq!(
            run(store.publish_bound_if_revision(backing, 0, namespace()))
                .unwrap_err()
                .code,
            ErrorCode::Estale
        );
        let row: (String, i64) = store
            .0
            .with(|connection| {
                connection.query_row(
                    "SELECT physical_path, revision FROM mount_rs_metadata WHERE id=1",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
            })
            .unwrap();
        assert_eq!(row.1, 0);
        drop(store);
        match SqliteMetadataStore::open(&path) {
            Err(error) => assert_eq!(error.code, ErrorCode::Estale),
            Ok(_) => panic!("bound metadata opened through a different auxiliary path"),
        }
        assert_eq!(
            Connection::open(&path)
                .unwrap()
                .query_row(
                    "SELECT physical_path, revision FROM mount_rs_metadata WHERE id=1",
                    [],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
                )
                .unwrap(),
            row
        );
        std::fs::remove_file(path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn bound_block_authority_rejects_another_auxiliary_path_without_mutation() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteBlockStore::open(&path).unwrap();
        let backing = run(store.prepare_concurrent_backing()).unwrap();
        store
            .0
            .with(|connection| connection.execute(
                "UPDATE mount_rs_block_authority SET physical_path=lower(hex(CAST(?1 AS BLOB))) WHERE id=1",
                params!["/private/tmp/mount-rs-bind-alias.db"],
            ))
            .unwrap();

        assert_eq!(
            run(store.verify_concurrent_backing(backing))
                .unwrap_err()
                .code,
            ErrorCode::Estale
        );
        assert_eq!(
            run(store.prepare_concurrent_backing()).unwrap_err().code,
            ErrorCode::Estale
        );
        let row: (String, String) = store
            .0
            .with(|connection| {
                connection.query_row(
                    "SELECT backing_id, physical_path FROM mount_rs_block_authority WHERE id=1",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
            })
            .unwrap();
        drop(store);
        match SqliteBlockStore::open(&path) {
            Err(error) => assert_eq!(error.code, ErrorCode::Estale),
            Ok(_) => panic!("block authority opened through a different auxiliary path"),
        }
        assert_eq!(
            Connection::open(&path)
                .unwrap()
                .query_row(
                    "SELECT backing_id, physical_path FROM mount_rs_block_authority WHERE id=1",
                    [],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
                )
                .unwrap(),
            row
        );
        std::fs::remove_file(path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn unstamped_auxiliary_paths_cannot_reopen_old_bound_markers() {
        let metadata_path = super::super::tests::unique_database_path();
        let blocks_path = super::super::tests::unique_database_path();
        let metadata = SqliteMetadataStore::open(&metadata_path).unwrap();
        let blocks = SqliteBlockStore::open(&blocks_path).unwrap();
        let backing = run(blocks.prepare_concurrent_backing()).unwrap();
        run(metadata.prepare_bound_concurrent_mode(backing)).unwrap();
        metadata
            .0
            .with(|connection| {
                connection.execute(
                    "UPDATE mount_rs_metadata SET physical_path=NULL WHERE id=1",
                    [],
                )
            })
            .unwrap();
        blocks
            .0
            .with(|connection| {
                connection.execute(
                    "UPDATE mount_rs_block_authority SET physical_path=NULL WHERE id=1",
                    [],
                )
            })
            .unwrap();

        assert_eq!(
            run(metadata.publish_bound_if_revision(backing, 0, namespace()))
                .unwrap_err()
                .code,
            ErrorCode::Enotsup
        );
        assert_eq!(
            run(blocks.verify_concurrent_backing(backing))
                .unwrap_err()
                .code,
            ErrorCode::Enotsup
        );
        drop((metadata, blocks));
        match SqliteMetadataStore::open(&metadata_path) {
            Err(error) => assert_eq!(error.code, ErrorCode::Enotsup),
            Ok(_) => panic!("old bound metadata marker reopened without an auxiliary path"),
        }
        match SqliteBlockStore::open(&blocks_path) {
            Err(error) => assert_eq!(error.code, ErrorCode::Enotsup),
            Ok(_) => panic!("old bound block marker reopened without an auxiliary path"),
        }
        let revision: i64 = Connection::open(&metadata_path)
            .unwrap()
            .query_row(
                "SELECT revision FROM mount_rs_metadata WHERE id=1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(revision, 0);
        std::fs::remove_file(metadata_path).unwrap();
        std::fs::remove_file(blocks_path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn symlink_aliases_resolve_to_the_same_auxiliary_path() {
        use std::os::unix::fs::symlink;

        let metadata_path = super::super::tests::unique_database_path();
        let blocks_path = super::super::tests::unique_database_path();
        let metadata_alias = super::super::tests::unique_database_path();
        let blocks_alias = super::super::tests::unique_database_path();
        let metadata = SqliteMetadataStore::open(&metadata_path).unwrap();
        let blocks = SqliteBlockStore::open(&blocks_path).unwrap();
        let backing = run(blocks.prepare_concurrent_backing()).unwrap();
        run(metadata.prepare_bound_concurrent_mode(backing)).unwrap();
        symlink(&metadata_path, &metadata_alias).unwrap();
        symlink(&blocks_path, &blocks_alias).unwrap();

        let aliased_metadata = SqliteMetadataStore::open(&metadata_alias).unwrap();
        let aliased_blocks = SqliteBlockStore::open(&blocks_alias).unwrap();
        assert_eq!(
            run(aliased_metadata.concurrent_mode_state()).unwrap(),
            ConcurrentModeState::Mrc2(backing)
        );
        run(aliased_blocks.verify_concurrent_backing(backing)).unwrap();
        run(aliased_metadata.publish_bound_if_revision(backing, 0, namespace())).unwrap();
        assert_eq!(run(metadata.load()).unwrap().revision, 1);

        drop((metadata, blocks, aliased_metadata, aliased_blocks));
        std::fs::remove_file(metadata_alias).unwrap();
        std::fs::remove_file(blocks_alias).unwrap();
        std::fs::remove_file(metadata_path).unwrap();
        std::fs::remove_file(blocks_path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn auxiliary_path_identity_preserves_non_utf8_unix_bytes() {
        use std::{ffi::OsString, os::unix::ffi::OsStringExt};

        let mut raw = b"/private/tmp/mount-rs-non-utf8-".to_vec();
        raw.push(0xff);
        raw.extend_from_slice(b".db");
        let path = PathBuf::from(OsString::from_vec(raw.clone()));
        let encoded = encode_auxiliary_path(&path);
        assert_eq!(encoded.len(), raw.len() * 2);
        assert!(encoded.ends_with("ff2e6462"));
        assert!(!encoded.contains("efbfbd"), "non-UTF8 byte was replaced");
    }

    #[cfg(target_os = "linux")]
    fn run_linux_sqlite_worker(command: &mut std::process::Command) -> std::process::Output {
        use std::process::Stdio;

        let mut child = command
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if child.try_wait().unwrap().is_some() {
                return child.wait_with_output().unwrap();
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let output = child.wait_with_output().unwrap();
                panic!(
                    "SQLite worker timed out: {} {}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn linux_inspection_preserves_reserved_sqlite_locks() {
        struct OwnedFile(PathBuf);
        impl Drop for OwnedFile {
            fn drop(&mut self) {
                for suffix in ["-journal", "-wal", "-shm"] {
                    let mut sidecar = self.0.as_os_str().to_os_string();
                    sidecar.push(suffix);
                    let _ = std::fs::remove_file(PathBuf::from(sidecar));
                }
                let _ = std::fs::remove_file(&self.0);
            }
        }
        let path = super::super::tests::unique_database_path();
        let _cleanup = OwnedFile(path.clone());
        let metadata = SqliteMetadataStore::open(&path).unwrap();
        // One job holds the transaction open across the probes.
        metadata.0.with(|connection| {
            connection
                .execute_batch("PRAGMA journal_mode=DELETE; PRAGMA locking_mode=NORMAL;")
                .unwrap();
            connection.busy_timeout(Duration::ZERO).unwrap();
            let tx = connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .unwrap();
            let probe = |expect_busy: bool| {
                let output = run_linux_sqlite_worker(
                    std::process::Command::new(std::env::current_exe().unwrap())
                        .args([
                            "--ignored",
                            "--exact",
                            "storage::tests::linux_reserved_lock_probe_worker",
                            "--nocapture",
                        ])
                        .env("MOUNT_RS_SQLITE_RESERVED_LOCK_PROBE", &path)
                        .env(
                            "MOUNT_RS_SQLITE_LOCK_EXPECT_BUSY",
                            if expect_busy { "1" } else { "0" },
                        ),
                );
                assert!(
                    output.status.success(),
                    "reserved lock probe failed: {} {}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
            };
            probe(true);
            metadata
                .0
                .require_concurrent_local_file("metadata")
                .unwrap();
            assert!(
                !tx.is_autocommit(),
                "inspection must preserve the SQLite transaction"
            );
            probe(true);
            tx.rollback().unwrap();
            probe(false);
        });
        drop(metadata);
        std::fs::remove_file(path).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    #[ignore = "worker invoked by the owned distinct-process SQLite lock fixture"]
    fn linux_reserved_lock_probe_worker() {
        let path = std::env::var_os("MOUNT_RS_SQLITE_RESERVED_LOCK_PROBE")
            .expect("worker requires its owned fixture path");
        let connection = Connection::open(Path::new(&path)).unwrap();
        connection.busy_timeout(Duration::ZERO).unwrap();
        let result = connection.execute(
            "UPDATE mount_rs_metadata SET revision=revision WHERE id=1",
            [],
        );
        if std::env::var("MOUNT_RS_SQLITE_LOCK_EXPECT_BUSY").unwrap() == "1" {
            let error =
                result.expect_err("another process must retain its BEGIN IMMEDIATE reserved lock");
            assert_eq!(
                error.sqlite_error_code(),
                Some(rusqlite::ErrorCode::DatabaseBusy)
            );
        } else {
            assert_eq!(
                result.expect("write must succeed after the owner rolls back"),
                1
            );
        }
    }

    #[test]
    fn linux_mount_root_attributes_fail_closed_without_rejecting_ordinary_files() {
        assert!(require_linux_mount_attributes(0, 0x2000, "blocks").is_ok());
        assert!(require_linux_mount_attributes(0x1000, 0x3000, "metadata").is_ok());
        let mounted = require_linux_mount_attributes(0x2000, 0x2000, "blocks").unwrap_err();
        assert_eq!(mounted.code, ErrorCode::Enotsup);
        assert!(mounted.to_string().contains("individually mounted"));
        for (attributes, supported) in [(0, 0), (0x2000, 0), (0, 0x1000)] {
            let unsupported =
                require_linux_mount_attributes(attributes, supported, "blocks").unwrap_err();
            assert_eq!(unsupported.code, ErrorCode::Enotsup);
            assert!(unsupported.to_string().contains("Linux 5.8"));
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    #[ignore = "worker invoked by the owned active-WAL Linux file bind fixture"]
    fn linux_active_wal_bind_alias_worker() {
        let block_alias = std::env::var_os("MOUNT_RS_SQLITE_ACTIVE_WAL_BLOCK_ALIAS")
            .expect("worker requires its owned block alias");
        let metadata_alias = std::env::var_os("MOUNT_RS_SQLITE_ACTIVE_WAL_METADATA_ALIAS")
            .expect("worker requires its owned metadata alias");
        let backing = ConcurrentBackingId::from_hex(
            &std::env::var("MOUNT_RS_SQLITE_ACTIVE_WAL_BACKING").unwrap(),
        )
        .unwrap();
        let snapshot = std::env::var_os("MOUNT_RS_SQLITE_ACTIVE_WAL_SNAPSHOT")
            .expect("worker requires its owned snapshot path");
        // Main-file inspection belongs to this distinct process. Opening and
        // closing its source must not release the canonical owner's POSIX locks.
        std::fs::copy(Path::new(&block_alias), Path::new(&snapshot)).unwrap();
        let checkpointed = Connection::open_with_flags(
            Path::new(&snapshot),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let checkpointed_count: i64 = checkpointed
            .query_row("SELECT count(*) FROM mount_rs_block_authority", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(
            checkpointed_count, 0,
            "canonical authority must exist only in its active WAL"
        );
        drop(checkpointed);
        let blocks = SqliteBlockStore::open(Path::new(&block_alias)).unwrap();
        let count = || {
            blocks
                .0
                .with(|connection| {
                    connection.query_row(
                        "SELECT count(*) FROM mount_rs_block_authority",
                        [],
                        |row| row.get::<_, i64>(0),
                    )
                })
                .unwrap()
        };
        assert_eq!(
            count(),
            0,
            "alias must not see the uncheckpointed canonical authority"
        );
        assert_eq!(
            run(blocks.prepare_concurrent_backing()).unwrap_err().code,
            ErrorCode::Enotsup
        );
        assert_eq!(
            run(blocks.verify_concurrent_backing(backing))
                .unwrap_err()
                .code,
            ErrorCode::Enotsup
        );
        assert_eq!(
            count(),
            0,
            "rejected alias must not install a second authority"
        );
        let metadata = SqliteMetadataStore::open(Path::new(&metadata_alias)).unwrap();
        assert_eq!(
            run(metadata.concurrent_mode_state()).unwrap(),
            ConcurrentModeState::Legacy
        );
        assert_eq!(
            run(metadata.prepare_bound_concurrent_mode(backing))
                .unwrap_err()
                .code,
            ErrorCode::Enotsup
        );
        let row: (Option<String>, Option<String>, i64, Option<String>) = metadata
            .0
            .with(|connection| {
                connection.query_row(
                "SELECT write_mode,backing_id,revision,namespace FROM mount_rs_metadata WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            })
            .unwrap();
        assert_eq!(
            row,
            (None, None, 0, None),
            "rejected metadata alias changed protocol or namespace"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    #[ignore = "requires a Linux mount namespace with CAP_SYS_ADMIN and qualified local /tmp backing"]
    fn linux_file_bind_alias_with_one_link_cannot_reuse_bound_authority() {
        use std::{ffi::CString, os::unix::ffi::OsStrExt};

        struct OwnedFile(PathBuf);
        impl Drop for OwnedFile {
            fn drop(&mut self) {
                for suffix in ["-journal", "-wal", "-shm"] {
                    let mut sidecar = self.0.as_os_str().to_os_string();
                    sidecar.push(suffix);
                    let _ = std::fs::remove_file(PathBuf::from(sidecar));
                }
                let _ = std::fs::remove_file(&self.0);
            }
        }
        struct BindMount {
            target: CString,
            mounted: bool,
        }
        impl BindMount {
            fn new(source: &Path, target: &Path) -> Self {
                let source = CString::new(source.as_os_str().as_bytes()).unwrap();
                let target = CString::new(target.as_os_str().as_bytes()).unwrap();
                assert_eq!(
                    unsafe {
                        libc::mount(
                            source.as_ptr(),
                            target.as_ptr(),
                            std::ptr::null(),
                            libc::MS_BIND as _,
                            std::ptr::null(),
                        )
                    },
                    0,
                    "bind mount failed: {}",
                    std::io::Error::last_os_error()
                );
                Self {
                    target,
                    mounted: true,
                }
            }
            fn unmount(&mut self) {
                assert_eq!(
                    unsafe { libc::umount2(self.target.as_ptr(), 0) },
                    0,
                    "bind unmount failed: {}",
                    std::io::Error::last_os_error()
                );
                self.mounted = false;
            }
        }
        impl Drop for BindMount {
            fn drop(&mut self) {
                if self.mounted {
                    let _ = unsafe { libc::umount2(self.target.as_ptr(), libc::MNT_DETACH) };
                }
            }
        }

        let metadata_path = super::super::tests::unique_database_path();
        let blocks_path = super::super::tests::unique_database_path();
        let metadata_alias = super::super::tests::unique_database_path();
        let blocks_alias = super::super::tests::unique_database_path();
        let _metadata_cleanup = OwnedFile(metadata_path.clone());
        let _blocks_cleanup = OwnedFile(blocks_path.clone());
        let _metadata_alias_cleanup = OwnedFile(metadata_alias.clone());
        let _blocks_alias_cleanup = OwnedFile(blocks_alias.clone());

        let metadata = SqliteMetadataStore::open(&metadata_path).unwrap();
        let blocks = SqliteBlockStore::open(&blocks_path).unwrap();
        let backing = run(blocks.prepare_concurrent_backing()).unwrap();
        run(metadata.prepare_bound_concurrent_mode(backing)).unwrap();
        drop((metadata, blocks));
        std::fs::File::create(&metadata_alias).unwrap();
        std::fs::File::create(&blocks_alias).unwrap();
        let mut metadata_mount = BindMount::new(&metadata_path, &metadata_alias);
        let mut blocks_mount = BindMount::new(&blocks_path, &blocks_alias);
        assert_eq!(
            FileStamp::at(&metadata_path).unwrap(),
            FileStamp::at(&metadata_alias).unwrap()
        );
        assert_eq!(
            FileStamp::at(&blocks_path).unwrap(),
            FileStamp::at(&blocks_alias).unwrap()
        );
        assert_eq!(std::fs::metadata(&metadata_alias).unwrap().nlink(), 1);
        assert_eq!(std::fs::metadata(&blocks_alias).unwrap().nlink(), 1);

        match SqliteMetadataStore::open(&metadata_alias) {
            Err(error) => assert_eq!(error.code, ErrorCode::Enotsup),
            Ok(_) => panic!("bind alias reopened bound metadata authority"),
        }
        match SqliteBlockStore::open(&blocks_alias) {
            Err(error) => assert_eq!(error.code, ErrorCode::Enotsup),
            Ok(_) => panic!("bind alias reopened bound block authority"),
        }
        blocks_mount.unmount();
        metadata_mount.unmount();

        // Keep both canonical providers open with their authority only in WAL.
        // A distinct process is required: SQLite reuses inode bookkeeping and
        // shared-memory state for connections within a single process.
        // The first case has checkpointed authority. Use new owned files for
        // the active-WAL case so the checkpointed block table starts empty.
        std::fs::remove_file(&metadata_path).unwrap();
        std::fs::remove_file(&blocks_path).unwrap();
        let metadata = SqliteMetadataStore::open(&metadata_path).unwrap();
        let blocks = SqliteBlockStore::open(&blocks_path).unwrap();
        for database in [&metadata.0, &blocks.0] {
            database.with(|connection| {
                connection
                    .execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;")
                    .unwrap();
                let checkpoint: (i64, i64, i64) = connection
                    .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                        Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                    })
                    .unwrap();
                assert_eq!(checkpoint, (0, 0, 0));
            });
        }
        let backing = run(blocks.prepare_concurrent_backing()).unwrap();
        run(metadata.prepare_bound_concurrent_mode(backing)).unwrap();
        let snapshot = super::super::tests::unique_database_path();
        let _snapshot_cleanup = OwnedFile(snapshot.clone());
        let mut metadata_mount = BindMount::new(&metadata_path, &metadata_alias);
        let mut blocks_mount = BindMount::new(&blocks_path, &blocks_alias);
        assert_eq!(std::fs::metadata(&blocks_alias).unwrap().nlink(), 1);
        let output = run_linux_sqlite_worker(
            std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--ignored",
                    "--exact",
                    "storage::tests::linux_active_wal_bind_alias_worker",
                    "--nocapture",
                ])
                .env("MOUNT_RS_SQLITE_ACTIVE_WAL_BLOCK_ALIAS", &blocks_alias)
                .env("MOUNT_RS_SQLITE_ACTIVE_WAL_METADATA_ALIAS", &metadata_alias)
                .env("MOUNT_RS_SQLITE_ACTIVE_WAL_SNAPSHOT", &snapshot)
                .env("MOUNT_RS_SQLITE_ACTIVE_WAL_BACKING", backing.to_hex()),
        );
        assert!(
            output.status.success(),
            "active WAL alias worker failed: {} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        run(blocks.verify_concurrent_backing(backing)).unwrap();
        assert_eq!(
            run(metadata.concurrent_mode_state()).unwrap(),
            ConcurrentModeState::Mrc2(backing)
        );
        blocks_mount.unmount();
        metadata_mount.unmount();
        drop((metadata, blocks));
    }

    #[cfg(unix)]
    #[test]
    fn copied_bound_metadata_database_cannot_reuse_claim() {
        let original_path = super::super::tests::unique_database_path();
        let copy_path = super::super::tests::unique_database_path();
        let original = SqliteMetadataStore::open(&original_path).unwrap();
        let backing = test_backing_id();
        run(original.prepare_bound_concurrent_mode(backing)).unwrap();
        run(original.publish_bound_if_revision(backing, 0, namespace())).unwrap();
        drop(original);

        std::fs::copy(&original_path, &copy_path).unwrap();
        let before: (String, String, i64) = Connection::open(&copy_path)
            .unwrap()
            .query_row(
                "SELECT write_mode, backing_id, revision FROM mount_rs_metadata WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(before, (BOUND_WRITE_MODE.to_owned(), backing.to_hex(), 1));
        match SqliteMetadataStore::open(&copy_path) {
            Err(error) => assert_eq!(error.code, ErrorCode::Estale),
            Ok(_) => panic!("copied claimed metadata database opened"),
        }
        let after: (String, String, i64) = Connection::open(&copy_path)
            .unwrap()
            .query_row(
                "SELECT write_mode, backing_id, revision FROM mount_rs_metadata WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(after, before, "rejected copy changed the claimed database");
        assert!(SqliteMetadataStore::open(&original_path).is_ok());
        std::fs::remove_file(original_path).unwrap();
        std::fs::remove_file(copy_path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn copied_legacy_metadata_cannot_claim_the_same_block_authority() {
        let original_path = super::super::tests::unique_database_path();
        let copy_path = super::super::tests::unique_database_path();
        let original = SqliteMetadataStore::open(&original_path).unwrap();
        let volume = original.volume_id();
        drop(original);
        std::fs::copy(&original_path, &copy_path).unwrap();

        let original = SqliteMetadataStore::open(&original_path).unwrap();
        let copied = SqliteMetadataStore::open(&copy_path).unwrap();
        assert_eq!(copied.volume_id(), volume);
        let backing = test_backing_id();
        run(original.prepare_bound_concurrent_mode(backing)).unwrap();
        assert_eq!(
            run(copied.prepare_bound_concurrent_mode(backing))
                .unwrap_err()
                .code,
            ErrorCode::Estale
        );
        assert_eq!(
            run(copied.concurrent_mode_state()).unwrap(),
            ConcurrentModeState::Legacy
        );
        assert_eq!(run(copied.load()).unwrap().revision, 0);
        drop((original, copied));
        std::fs::remove_file(original_path).unwrap();
        std::fs::remove_file(copy_path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn historical_unstamped_legacy_metadata_stays_readable_without_concurrent_enrollment() {
        let path = super::super::tests::unique_database_path();
        // An already existing database file has no trusted creation record.
        drop(Connection::open(&path).unwrap());
        let store = SqliteMetadataStore::open(&path).unwrap();
        assert_eq!(
            run(store.concurrent_mode_state()).unwrap(),
            ConcurrentModeState::Legacy
        );
        assert_eq!(run(store.load()).unwrap().revision, 0);
        assert_eq!(
            run(store.prepare_bound_concurrent_mode(test_backing_id()))
                .unwrap_err()
                .code,
            ErrorCode::Enotsup
        );
        let row: (Option<String>, Option<String>, Option<String>, Option<String>, i64, i64) =
            store
                .0
                .with(|connection| connection.query_row(
                    "SELECT write_mode, backing_id, physical_dev, physical_ino, revision, fence FROM mount_rs_metadata WHERE id=1",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?)),
                ))
                .unwrap();
        assert_eq!(row, (None, None, None, None, 0, 0));
        let lease =
            run(store.acquire_writer("legacy-still-usable", Duration::from_secs(30))).unwrap();
        assert_eq!(lease.owner, "legacy-still-usable");
        drop(store);
        let reopened = SqliteMetadataStore::open(&path).unwrap();
        assert_eq!(run(reopened.load()).unwrap().revision, 0);
        drop(reopened);
        std::fs::remove_file(path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn historical_unstamped_mrc1_metadata_cannot_migrate_without_claiming() {
        let path = super::super::tests::unique_database_path();
        drop(Connection::open(&path).unwrap());
        let store = SqliteMetadataStore::open(&path).unwrap();
        store
            .0
            .with(|connection| {
                connection.execute(
                    "UPDATE mount_rs_metadata SET write_mode='MRC1', fence=?1 WHERE id=1",
                    params![CONCURRENT_FENCE_SENTINEL],
                )
            })
            .unwrap();
        assert_eq!(
            run(store.concurrent_mode_state()).unwrap(),
            ConcurrentModeState::Mrc1
        );
        assert_eq!(
            run(store.migrate_mrc1_to_bound_mode(test_backing_id(), 0))
                .unwrap_err()
                .code,
            ErrorCode::Enotsup
        );
        let row: (String, Option<String>, Option<String>, Option<String>, i64, i64) = store
            .0
            .with(|connection| connection.query_row(
                "SELECT write_mode, backing_id, physical_dev, physical_ino, revision, fence FROM mount_rs_metadata WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?)),
            ))
            .unwrap();
        assert_eq!(
            row,
            (
                CONCURRENT_WRITE_MODE.to_owned(),
                None,
                None,
                None,
                0,
                CONCURRENT_FENCE_SENTINEL
            )
        );
        drop(store);
        let reopened = SqliteMetadataStore::open(&path).unwrap();
        assert_eq!(
            run(reopened.concurrent_mode_state()).unwrap(),
            ConcurrentModeState::Mrc1
        );
        drop(reopened);
        std::fs::remove_file(path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn retargeted_bound_metadata_handle_cannot_publish() {
        use std::os::unix::fs::symlink;

        let original_path = super::super::tests::unique_database_path();
        let copy_path = super::super::tests::unique_database_path();
        let link_path = super::super::tests::unique_database_path();
        let original = SqliteMetadataStore::open(&original_path).unwrap();
        let backing = test_backing_id();
        run(original.prepare_bound_concurrent_mode(backing)).unwrap();
        drop(original);
        std::fs::copy(&original_path, &copy_path).unwrap();
        symlink(&original_path, &link_path).unwrap();
        let linked = SqliteMetadataStore::open(&link_path).unwrap();
        std::fs::remove_file(&link_path).unwrap();
        symlink(&copy_path, &link_path).unwrap();

        assert_eq!(
            run(linked.publish_bound_if_revision(backing, 0, namespace()))
                .unwrap_err()
                .code,
            ErrorCode::Estale
        );
        let original = SqliteMetadataStore::open(&original_path).unwrap();
        assert_eq!(run(original.load()).unwrap().revision, 0);
        drop((linked, original));
        std::fs::remove_file(original_path).unwrap();
        std::fs::remove_file(copy_path).unwrap();
        std::fs::remove_file(link_path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn concurrent_publish_begin_busy_is_a_known_noncommit() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        let backing = prepare_bound_metadata(&store);
        store
            .0
            .with(|connection| connection.busy_timeout(Duration::from_millis(40)))
            .unwrap();
        let holder = Connection::open(&path).unwrap();
        holder.execute_batch("BEGIN IMMEDIATE").unwrap();

        let error = run(store.publish_bound_if_revision(backing, 0, namespace())).unwrap_err();
        assert_eq!(error.code, ErrorCode::Eagain, "{error:?}");
        assert!(store.0.with(|connection| connection.is_autocommit()));
        holder.execute_batch("ROLLBACK").unwrap();
        let unloaded = run(store.load()).unwrap();
        assert_eq!(unloaded.revision, 0);
        assert!(unloaded.namespace.is_none());
        assert_eq!(
            run(store.publish_bound_if_revision(backing, 0, namespace())).unwrap(),
            1
        );

        drop(holder);
        drop(store);
        std::fs::remove_file(path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn concurrent_publish_commit_busy_rolls_back_before_retry() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        let backing = prepare_bound_metadata(&store);
        store
            .0
            .with(|connection| connection.busy_timeout(Duration::from_millis(40)))
            .unwrap();
        let reader = Connection::open(&path).unwrap();
        reader.execute_batch("BEGIN").unwrap();
        let revision: i64 = reader
            .query_row(
                "SELECT revision FROM mount_rs_metadata WHERE id=1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(revision, 0);

        let error = run(store.publish_bound_if_revision(backing, 0, namespace())).unwrap_err();
        assert_eq!(error.code, ErrorCode::Eagain, "{error:?}");
        assert!(store.0.with(|connection| connection.is_autocommit()));
        reader.execute_batch("ROLLBACK").unwrap();
        let unloaded = run(store.load()).unwrap();
        assert_eq!(unloaded.revision, 0);
        assert!(unloaded.namespace.is_none());
        assert_eq!(
            run(store.publish_bound_if_revision(backing, 0, namespace())).unwrap(),
            1
        );

        drop(reader);
        drop(store);
        std::fs::remove_file(path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn concurrent_publish_begin_busy_uses_scoped_short_timeout() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        let backing = prepare_bound_metadata(&store);
        let holder = Connection::open(&path).unwrap();
        holder.execute_batch("BEGIN IMMEDIATE").unwrap();

        let started = Instant::now();
        let error = run(store.publish_bound_if_revision(backing, 0, namespace())).unwrap_err();
        assert_eq!(error.code, ErrorCode::Eagain, "{error:?}");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "one CAS contention attempt should be shorter than the default 5s"
        );
        let timeout: i64 = store
            .0
            .with(|connection| connection.query_row("PRAGMA busy_timeout", [], |row| row.get(0)))
            .unwrap();
        assert_eq!(timeout, 5000, "scoped CAS timeout must be restored");
        holder.execute_batch("ROLLBACK").unwrap();
        assert_eq!(
            run(store.publish_bound_if_revision(backing, 0, namespace())).unwrap(),
            1
        );

        drop(holder);
        drop(store);
        std::fs::remove_file(path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn concurrent_publish_commit_busy_uses_scoped_short_timeout() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        let backing = prepare_bound_metadata(&store);
        let reader = Connection::open(&path).unwrap();
        reader.execute_batch("BEGIN").unwrap();
        assert_eq!(
            reader
                .query_row(
                    "SELECT revision FROM mount_rs_metadata WHERE id=1",
                    [],
                    |row| { row.get::<_, i64>(0) }
                )
                .unwrap(),
            0
        );

        let started = Instant::now();
        let error = run(store.publish_bound_if_revision(backing, 0, namespace())).unwrap_err();
        assert_eq!(error.code, ErrorCode::Eagain, "{error:?}");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "one CAS contention attempt should be shorter than the default 5s"
        );
        assert!(store.0.with(|connection| connection.is_autocommit()));
        let timeout: i64 = store
            .0
            .with(|connection| connection.query_row("PRAGMA busy_timeout", [], |row| row.get(0)))
            .unwrap();
        assert_eq!(timeout, 5000, "scoped CAS timeout must be restored");
        reader.execute_batch("ROLLBACK").unwrap();
        let unloaded = run(store.load()).unwrap();
        assert_eq!(unloaded.revision, 0);
        assert!(unloaded.namespace.is_none());
        assert_eq!(
            run(store.publish_bound_if_revision(backing, 0, namespace())).unwrap(),
            1
        );

        drop(reader);
        drop(store);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn lease_fencing_revision_conflicts_and_expiry_fail_closed() {
        let store = SqliteMetadataStore::in_memory().unwrap();
        assert!(!store.durable());
        assert!(run(store.load()).unwrap().namespace.is_none());
        assert!(
            run(store.acquire_writer("", Duration::from_secs(60)))
                .unwrap_err()
                .is(ErrorCode::Einval)
        );
        assert!(
            run(store.acquire_writer("a", Duration::ZERO))
                .unwrap_err()
                .is(ErrorCode::Einval)
        );
        let first = run(store.acquire_writer("a", Duration::from_secs(60))).unwrap();
        assert!(
            run(store.acquire_writer("a", Duration::from_secs(60)))
                .unwrap_err()
                .is(ErrorCode::Eagain)
        );
        assert_eq!(run(store.publish(0, &first, namespace())).unwrap(), 1);
        assert!(
            run(store.publish(0, &first, namespace()))
                .unwrap_err()
                .is(ErrorCode::Eagain)
        );
        let renewed = run(store.renew_writer(&first, Duration::from_secs(120))).unwrap();
        assert!(
            run(store.publish(1, &first, namespace()))
                .unwrap_err()
                .is(ErrorCode::Estale)
        );
        assert_eq!(run(store.publish(1, &renewed, namespace())).unwrap(), 2);
        // Deterministic provider-clock expiration: no timing-sensitive sleeps.
        store
            .0
            .with(|connection| connection.execute("UPDATE mount_rs_metadata SET expires=0", []))
            .unwrap();
        assert!(
            run(store.renew_writer(&renewed, Duration::from_secs(60)))
                .unwrap_err()
                .is(ErrorCode::Estale)
        );
        assert!(
            run(store.publish(2, &renewed, namespace()))
                .unwrap_err()
                .is(ErrorCode::Estale)
        );
        let second = run(store.acquire_writer("b", Duration::from_secs(60))).unwrap();
        assert!(second.fence > renewed.fence);
        assert!(
            run(store.release_writer(&renewed))
                .unwrap_err()
                .is(ErrorCode::Estale)
        );
        assert_eq!(run(store.publish(2, &second, namespace())).unwrap(), 3);
        run(store.release_writer(&second)).unwrap();
        assert!(
            run(store.publish(3, &second, namespace()))
                .unwrap_err()
                .is(ErrorCode::Estale)
        );
        let third = run(store.acquire_writer("a", Duration::from_secs(60))).unwrap();
        assert!(third.fence > second.fence);
        run(store.flush()).unwrap();
        assert_eq!(run(store.load()).unwrap().revision, 3);
    }

    #[test]
    fn acquire_writer_does_not_acknowledge_a_lease_before_rollback_journal_commit() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        store.0.with(|connection| {
            let journal: String = connection
                .query_row("PRAGMA journal_mode=DELETE", [], |row| row.get(0))
                .unwrap();
            assert_eq!(journal, "delete");
            connection.busy_timeout(Duration::from_millis(40)).unwrap();
        });
        let reader = Connection::open(&path).unwrap();
        reader.execute_batch("BEGIN").unwrap();
        let initial: (Option<String>, i64, i64) = reader
            .query_row(
                "SELECT owner, fence, expires FROM mount_rs_metadata WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(initial, (None, 0, 0));

        let result = run(store.acquire_writer("ghost-owner", Duration::from_secs(30)));
        reader.execute_batch("ROLLBACK").unwrap();
        drop(reader);
        drop(store);
        let reopened = Connection::open(&path).unwrap();
        let durable: (Option<String>, i64, i64) = reopened
            .query_row(
                "SELECT owner, fence, expires FROM mount_rs_metadata WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        drop(reopened);
        std::fs::remove_file(path).unwrap();
        assert_eq!(durable, initial, "failed commit must leave lease unchanged");
        assert!(
            result.is_err(),
            "acquire acknowledged an uncommitted lease: {result:?}"
        );
    }

    #[test]
    fn renew_writer_does_not_acknowledge_an_expiry_before_rollback_journal_commit() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        let lease = run(store.acquire_writer("original-owner", Duration::from_secs(30))).unwrap();
        store.0.with(|connection| {
            let journal: String = connection
                .query_row("PRAGMA journal_mode=DELETE", [], |row| row.get(0))
                .unwrap();
            assert_eq!(journal, "delete");
            connection.busy_timeout(Duration::from_millis(40)).unwrap();
        });
        let reader = Connection::open(&path).unwrap();
        reader.execute_batch("BEGIN").unwrap();
        let initial_expiry: i64 = reader
            .query_row(
                "SELECT expires FROM mount_rs_metadata WHERE id=1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(initial_expiry as u64, lease.expires_at_ms);

        let result = run(store.renew_writer(&lease, Duration::from_secs(120)));
        reader.execute_batch("ROLLBACK").unwrap();
        drop(reader);
        drop(store);
        let reopened = Connection::open(&path).unwrap();
        let durable_expiry: i64 = reopened
            .query_row(
                "SELECT expires FROM mount_rs_metadata WHERE id=1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        drop(reopened);
        std::fs::remove_file(path).unwrap();
        assert_eq!(
            durable_expiry, initial_expiry,
            "failed commit must leave expiry unchanged"
        );
        assert!(
            result.is_err(),
            "renew acknowledged an uncommitted expiry: {result:?}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn separate_connections_share_persisted_concurrent_mode_and_cas() {
        let path = super::super::tests::unique_database_path();
        let first = SqliteMetadataStore::open(&path).unwrap();
        let second = SqliteMetadataStore::open(&path).unwrap();
        let backing = test_backing_id();

        run(first.prepare_bound_concurrent_mode(backing)).unwrap();
        run(second.prepare_bound_concurrent_mode(backing)).unwrap();
        assert!(
            run(second.acquire_writer("legacy", Duration::from_secs(60)))
                .unwrap_err()
                .is(ErrorCode::Ebusy)
        );

        assert_eq!(
            run(first.publish_bound_if_revision(backing, 0, namespace())).unwrap(),
            1
        );
        assert!(
            run(second.publish_bound_if_revision(backing, 0, namespace()))
                .unwrap_err()
                .is(ErrorCode::Eagain)
        );
        assert_eq!(run(second.load()).unwrap().revision, 1);
        assert_eq!(
            run(second.publish_bound_if_revision(backing, 1, namespace())).unwrap(),
            2
        );
        drop(first);
        drop(second);

        let reopened = SqliteMetadataStore::open(&path).unwrap();
        assert_eq!(run(reopened.load()).unwrap().revision, 2);
        run(reopened.prepare_bound_concurrent_mode(backing)).unwrap();
        reopened.0.with(|connection| {
            let (mode, fence): (Option<String>, i64) = connection
                .query_row(
                    "SELECT write_mode, fence FROM mount_rs_metadata WHERE id=1",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .unwrap();
            assert_eq!(mode.as_deref(), Some("MRC2"));
            assert_eq!(fence, i64::MAX);
            assert_eq!(
                connection
                    .execute(
                        "UPDATE mount_rs_metadata SET owner='old', fence=fence+1
                     WHERE id=1 AND owner IS NULL AND fence<9223372036854775807",
                        [],
                    )
                    .unwrap(),
                0,
                "the old acquisition query must stay fenced"
            );
        });
        drop(reopened);
        std::fs::remove_file(path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn concurrent_mode_rejects_non_durable_and_historically_fenced_volumes() {
        let memory = SqliteMetadataStore::in_memory().unwrap();
        assert!(
            run(memory.prepare_bound_concurrent_mode(test_backing_id()))
                .unwrap_err()
                .is(ErrorCode::Enotsup)
        );

        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        let lease = run(store.acquire_writer("old", Duration::from_secs(60))).unwrap();
        run(store.release_writer(&lease)).unwrap();
        assert!(
            run(store.prepare_bound_concurrent_mode(test_backing_id()))
                .unwrap_err()
                .is(ErrorCode::Ebusy)
        );
        let (mode, fence): (Option<String>, i64) = store
            .0
            .with(|connection| {
                connection.query_row(
                    "SELECT write_mode, fence FROM mount_rs_metadata WHERE id=1",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
            })
            .unwrap();
        assert!(mode.is_none());
        assert_eq!(fence, lease.fence as i64);
        drop(store);
        std::fs::remove_file(path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn concurrent_publication_fails_closed_on_corrupt_fence_and_sqlite_io_error() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        let backing = prepare_bound_metadata(&store);

        store
            .0
            .with(|connection| {
                connection.execute("UPDATE mount_rs_metadata SET fence=0 WHERE id=1", [])
            })
            .unwrap();
        assert!(
            run(store.publish_bound_if_revision(backing, 0, namespace()))
                .unwrap_err()
                .is(ErrorCode::Enotsup)
        );
        assert_eq!(run(store.load()).unwrap().revision, 0);
        store
            .0
            .with(|connection| {
                connection.execute(
                    "UPDATE mount_rs_metadata SET fence=9223372036854775807 WHERE id=1",
                    [],
                )
            })
            .unwrap();
        store
            .0
            .with(|connection| connection.execute_batch("PRAGMA query_only=ON"))
            .unwrap();
        let error = run(store.publish_bound_if_revision(backing, 0, namespace())).unwrap_err();
        assert!(!error.is(ErrorCode::Eagain));
        assert_eq!(run(store.load()).unwrap().revision, 0);
        drop(store);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn legacy_version_mutations_reject_a_concurrent_mode_marker() {
        let store = SqliteMetadataStore::in_memory().unwrap();
        let lease = run(store.acquire_writer("old", Duration::from_secs(60))).unwrap();
        let first = run(store.publish_version(
            &lease,
            VersionPublication {
                expected_revision: 0,
                expected_parent: None,
                operation_id: PublicationId::new("first-old-version").unwrap(),
                namespace: namespace(),
                block_store_id: mount_rs_core::versioning::BlockStoreId::new("blocks").unwrap(),
                kind: VersionKind::Snapshot,
                restored_from: None,
                forked_from: None,
                durable: false,
            },
        ))
        .unwrap();
        let second = run(store.publish_version(
            &lease,
            VersionPublication {
                expected_revision: 1,
                expected_parent: Some(first.id.clone()),
                operation_id: PublicationId::new("second-old-version").unwrap(),
                namespace: namespace(),
                block_store_id: mount_rs_core::versioning::BlockStoreId::new("blocks").unwrap(),
                kind: VersionKind::Snapshot,
                restored_from: None,
                forked_from: None,
                durable: false,
            },
        ))
        .unwrap();
        store
            .0
            .with(|connection| {
                connection.execute(
                    "UPDATE mount_rs_metadata SET write_mode='MRC1' WHERE id=1",
                    [],
                )
            })
            .unwrap();

        assert!(
            run(store.delete_version(&lease, &first.id))
                .unwrap_err()
                .is(ErrorCode::Estale)
        );
        assert!(
            run(store.publish_version(
                &lease,
                VersionPublication {
                    expected_revision: 2,
                    expected_parent: Some(second.id),
                    operation_id: PublicationId::new("third-old-version").unwrap(),
                    namespace: namespace(),
                    block_store_id: mount_rs_core::versioning::BlockStoreId::new("blocks").unwrap(),
                    kind: VersionKind::Snapshot,
                    restored_from: None,
                    forked_from: None,
                    durable: false,
                },
            ))
            .unwrap_err()
            .is(ErrorCode::Estale)
        );
        assert_eq!(run(store.load()).unwrap().revision, 2);
    }

    #[cfg(unix)]
    #[test]
    fn legacy_acquire_and_mode_conversion_race_without_dual_authority() {
        use std::sync::{Arc, Barrier};

        for journal in ["DELETE", "WAL"] {
            for _ in 0..8 {
                let path = super::super::tests::unique_database_path();
                let old = SqliteMetadataStore::open(&path).unwrap();
                old.0
                    .with(|connection| {
                        connection.execute_batch(&format!("PRAGMA journal_mode={journal};"))
                    })
                    .unwrap();
                let concurrent = SqliteMetadataStore::open(&path).unwrap();
                let backing = test_backing_id();
                let start = Arc::new(Barrier::new(3));
                let old_start = Arc::clone(&start);
                let concurrent_start = Arc::clone(&start);
                let old_task = std::thread::spawn(move || {
                    old_start.wait();
                    run(old.acquire_writer("old", Duration::from_secs(60)))
                });
                let concurrent_task = std::thread::spawn(move || {
                    concurrent_start.wait();
                    run(concurrent.prepare_bound_concurrent_mode(backing))
                });
                start.wait();
                let old_result = old_task.join().unwrap();
                let concurrent_result = concurrent_task.join().unwrap();
                let reopened = SqliteMetadataStore::open(&path).unwrap();
                match (old_result, concurrent_result) {
                    (Ok(lease), Err(error)) if error.is(ErrorCode::Ebusy) => {
                        assert_eq!(
                            run(reopened.acquire_writer("new", Duration::from_secs(60)))
                                .unwrap_err()
                                .code,
                            ErrorCode::Eagain
                        );
                        run(reopened.release_writer(&lease)).unwrap();
                        assert!(
                            run(reopened.prepare_bound_concurrent_mode(backing))
                                .unwrap_err()
                                .is(ErrorCode::Ebusy)
                        );
                    }
                    (Err(error), Ok(())) if error.is(ErrorCode::Ebusy) => {
                        assert_eq!(
                            run(reopened.publish_bound_if_revision(backing, 0, namespace()))
                                .unwrap(),
                            1
                        );
                    }
                    (old_result, concurrent_result) => panic!(
                        "journal {journal}: both modes must not win or both fail: {old_result:?}, {concurrent_result:?}"
                    ),
                }
                drop(reopened);
                std::fs::remove_file(&path).unwrap();
                for sidecar in ["-wal", "-shm"] {
                    let _ = std::fs::remove_file(format!("{}{sidecar}", path.display()));
                }
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn ignored_mode_update_must_not_report_concurrent_authority() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        store
            .0
            .with(|connection| {
                connection.execute_batch(
                    "CREATE TRIGGER suppress_concurrent_mode
                 BEFORE UPDATE OF write_mode ON mount_rs_metadata
                 BEGIN SELECT RAISE(IGNORE); END;",
                )
            })
            .unwrap();
        let error = run(store.prepare_bound_concurrent_mode(test_backing_id())).unwrap_err();
        assert!(!error.is(ErrorCode::Eagain));
        let (mode, fence): (Option<String>, i64) = store
            .0
            .with(|connection| {
                connection.query_row(
                    "SELECT write_mode, fence FROM mount_rs_metadata WHERE id=1",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
            })
            .unwrap();
        assert!(mode.is_none());
        assert_eq!(fence, 0);
        drop(store);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn concurrent_sqlite_blocks_require_shared_file_backing() {
        let memory = SqliteBlockStore::in_memory().unwrap();
        let error = run(memory.prepare_concurrent_backing()).unwrap_err();
        assert!(error.is(ErrorCode::Enotsup));
        assert!(
            error
                .to_string()
                .contains("file-backed SQLite block database")
        );

        let path = super::super::tests::unique_database_path();
        let file = SqliteBlockStore::open(&path).unwrap();
        #[cfg(unix)]
        {
            let id = run(file.prepare_concurrent_backing()).unwrap();
            run(file.verify_concurrent_backing(id)).unwrap();
        }
        #[cfg(not(unix))]
        assert!(
            run(file.prepare_concurrent_backing())
                .unwrap_err()
                .is(ErrorCode::Enotsup)
        );
        drop(file);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn block_put_does_not_acknowledge_a_returning_row_before_rollback_journal_commit() {
        let path = super::super::tests::unique_database_path();
        let blocks = SqliteBlockStore::open(&path).unwrap();
        blocks.0.with(|connection| {
            connection
                .execute_batch("PRAGMA journal_mode=DELETE;")
                .unwrap();
            connection.busy_timeout(Duration::from_millis(40)).unwrap();
            let journal: String = connection
                .query_row("PRAGMA journal_mode", [], |row| row.get(0))
                .unwrap();
            assert_eq!(journal, "delete");
        });

        let reader = Connection::open(&path).unwrap();
        reader.execute_batch("BEGIN;").unwrap();
        let count: i64 = reader
            .query_row("SELECT count(*) FROM mount_rs_blocks", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 0, "reader must hold a SHARED snapshot before put");

        let result = futures_lite::future::block_on(
            blocks.put(b"commit must precede block acknowledgement"),
        );
        let reader_count: i64 = reader
            .query_row("SELECT count(*) FROM mount_rs_blocks", [], |row| row.get(0))
            .unwrap();
        reader.execute_batch("ROLLBACK;").unwrap();
        drop(reader);
        drop(blocks);

        let reopened = SqliteBlockStore::open(&path).unwrap();
        let committed_count: i64 = reopened
            .0
            .with(|connection| {
                connection.query_row("SELECT count(*) FROM mount_rs_blocks", [], |row| row.get(0))
            })
            .unwrap();
        drop(reopened);
        std::fs::remove_file(&path).unwrap();
        assert_eq!(reader_count, 0, "locked reader cannot see the insert");
        assert_eq!(
            committed_count, 0,
            "failed commit must not publish the insert"
        );
        assert!(
            result.is_err(),
            "put acknowledged an uncommitted RETURNING row: {result:?}"
        );
    }

    #[test]
    fn block_put_retries_busy_begin_after_writer_releases() {
        let path = super::super::tests::unique_database_path();
        let blocks = SqliteBlockStore::open(&path).unwrap();
        blocks
            .0
            .with(|connection| connection.busy_timeout(Duration::from_millis(40)))
            .unwrap();
        let holder = Connection::open(&path).unwrap();
        holder.execute_batch("BEGIN IMMEDIATE").unwrap();
        let release = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(150));
            holder.execute_batch("ROLLBACK").unwrap();
        });

        let id = futures_lite::future::block_on(blocks.put(b"begin-busy-retry"))
            .expect("transient writer lock must permit one acknowledged block");
        release.join().unwrap();
        let reopened = SqliteBlockStore::open(&path).unwrap();
        assert_eq!(run(reopened.get(&id)).unwrap(), b"begin-busy-retry");
        drop(reopened);
        drop(blocks);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn block_put_retries_busy_commit_after_reader_releases() {
        let path = super::super::tests::unique_database_path();
        let blocks = SqliteBlockStore::open(&path).unwrap();
        blocks
            .0
            .with(|connection| connection.busy_timeout(Duration::from_millis(40)))
            .unwrap();
        let reader = Connection::open(&path).unwrap();
        reader.execute_batch("BEGIN").unwrap();
        assert_eq!(
            reader
                .query_row("SELECT count(*) FROM mount_rs_blocks", [], |row| row
                    .get::<_, i64>(0))
                .unwrap(),
            0
        );
        let release = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(150));
            reader.execute_batch("ROLLBACK").unwrap();
        });

        let id = futures_lite::future::block_on(blocks.put(b"commit-busy-retry"))
            .expect("transient reader lock must permit one acknowledged block");
        release.join().unwrap();
        let reopened = SqliteBlockStore::open(&path).unwrap();
        assert_eq!(run(reopened.get(&id)).unwrap(), b"commit-busy-retry");
        let durable_count: i64 = reopened
            .0
            .with(|connection| {
                connection.query_row("SELECT count(*) FROM mount_rs_blocks", [], |row| row.get(0))
            })
            .unwrap();
        assert_eq!(
            durable_count, 1,
            "a rolled-back attempt must not leave a duplicate block"
        );
        drop(reopened);
        drop(blocks);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn sqlite_slices_cover_overflow_pages_and_validate_even_empty_ranges() {
        let store = SqliteBlockStore::in_memory().unwrap();
        let data: Vec<u8> = (0..131075).map(|i| (i % 251) as u8).collect();
        let id = run(store.put(&data)).unwrap();
        for (offset, len) in [
            (0, 0),
            (data.len(), 0),
            (0, 1),
            (4090, 16),
            (64000, 4096),
            (data.len() - 7, 7),
            (1, data.len() / 2),
            (0, data.len()),
        ] {
            let mut bytes = vec![0xFF; len];
            run(store.read_into(&id, offset, &mut bytes)).unwrap();
            assert_eq!(bytes, data[offset..offset + len]);
        }
        for (offset, len) in [(data.len(), 1), (data.len() + 1, 0), (usize::MAX, 3)] {
            let mut bytes = vec![0xFF; len];
            assert!(
                run(store.read_into(&id, offset, &mut bytes))
                    .unwrap_err()
                    .is(ErrorCode::Eio)
            );
            assert_eq!(bytes, vec![0xFF; len]);
            assert!(store.0.with(|db| db.is_autocommit()));
        }
        let small = run(store.put(b"abc")).unwrap();
        let (mut tail, mut head) = ([0; 17], [0; 3]);
        run(store.read_batch(&mut [
            BlockRead {
                id: &id,
                offset: data.len() - 17,
                buffer: &mut tail,
            },
            BlockRead {
                id: &small,
                offset: 0,
                buffer: &mut head,
            },
        ]))
        .unwrap();
        assert_eq!(tail, data[data.len() - 17..]);
        assert_eq!(&head, b"abc");
        store.0.with(|db| {
            db.execute(
                "UPDATE mount_rs_blocks SET bytes=printf('%070000d', 3) WHERE id=?1",
                [&id.0],
            )
            .unwrap();
        });
        assert!(
            run(store.read_into(&id, 0, &mut head))
                .unwrap_err()
                .is(ErrorCode::Eio)
        );
        run(store.delete(&id)).unwrap();
        assert!(
            run(store.read_into(&id, 0, &mut []))
                .unwrap_err()
                .is(ErrorCode::Enoent)
        );
    }

    #[test]
    fn range_reads_are_lazy_and_never_save_the_destination_in_the_owner() {
        let store = SqliteBlockStore::in_memory().unwrap();
        let id = run(store.put(b"original")).unwrap();
        let mut bytes = [0xa5; 4];
        let release = hold_connection(&store.0);
        {
            let mut pending = Box::pin(store.read_into(&id, 1, &mut bytes));
            assert!(!poll_once(&mut pending));
        }
        release.send(()).unwrap();
        run(store.flush()).unwrap();
        assert_eq!(bytes, [0xa5; 4]);

        // Construction alone must not submit a job ahead of deletion.
        let unpolled = store.read_into(&id, 1, &mut bytes);
        run(store.delete(&id)).unwrap();
        assert!(run(unpolled).unwrap_err().is(ErrorCode::Enoent));
        assert_eq!(bytes, [0xa5; 4]);
        assert!(store.0.with(|c| c.is_autocommit()));
    }

    #[test]
    fn retry_locked_preserves_returned_input_and_stops_on_a_terminal_failure() {
        let owner = Owner::start(Connection::open_in_memory().unwrap()).unwrap();
        for fail in [false, true] {
            let calls = std::cell::Cell::new(0);
            let result = run(retry_locked(7, |value| {
                let attempt = calls.get();
                calls.set(attempt + 1);
                owner.run(move |_| {
                    assert_eq!(value, 7 + attempt);
                    if attempt < 2 {
                        Ok(Attempt::Locked(value + 1, FsError::new(ErrorCode::Eagain)))
                    } else if fail {
                        Err(FsError::new(ErrorCode::Eio))
                    } else {
                        Ok(Attempt::Done(value))
                    }
                })
            }));
            if fail {
                assert!(result.unwrap_err().is(ErrorCode::Eio));
            } else {
                assert_eq!(result.unwrap(), 9);
            }
            assert_eq!(calls.get(), 3);
        }
    }

    #[test]
    fn sqlite_range_cannot_read_a_reused_rowid_from_a_later_transaction() {
        let path = crate::tests::unique_database_path();
        let db = Connection::open(&path).unwrap();
        db.execute_batch("PRAGMA journal_mode=WAL").unwrap();
        db.execute_batch(BLOCK_SCHEMA).unwrap();
        db.execute(
            "INSERT INTO mount_rs_blocks(rowid,id,bytes) VALUES(7,'old',?1)",
            [vec![11_u8; 65536]],
        )
        .unwrap();
        let other = Connection::open(&path).unwrap();
        let dest = db
            .query_row(GET_RANGE, params!["old", 16384], |row| {
                assert!(matches!(row.get_ref(1)?, rusqlite::types::ValueRef::Null));
                other.execute(
                    "INSERT OR REPLACE INTO mount_rs_blocks(rowid,id,bytes) VALUES(7,'new',?1)",
                    [vec![22_u8; 65536]],
                )?;
                read_range_row(&db, row, 65504, 32)
            })
            .unwrap()
            .unwrap();
        assert_eq!(dest, [11; 32]);
        assert!(db.is_autocommit());
        let dest = db
            .query_row(GET_RANGE, params!["new", 16384], |row| {
                read_range_row(&db, row, 65504, 32)
            })
            .unwrap()
            .unwrap();
        assert_eq!(dest, [22; 32]);
        drop(other);
        drop(db);
        remove_test_database(&path).unwrap();
    }

    #[test]
    fn range_batches_validate_every_block_and_release_the_read_transaction() {
        let store = SqliteBlockStore::in_memory().unwrap();
        let a = run(store.put(b"abc")).unwrap();
        let b = run(store.put(b"012345")).unwrap();
        let mut chunks = [[0; 2]; READ_BATCH_BLOCKS + 3];
        let mut reads: Vec<_> = chunks
            .iter_mut()
            .enumerate()
            .map(|(i, buf)| BlockRead {
                id: if i % 2 == 0 { &a } else { &b },
                offset: if i % 2 == 0 { 1 } else { 3 },
                buffer: buf,
            })
            .collect();
        run(store.read_batch(&mut reads)).unwrap();
        for (i, read) in reads.iter().enumerate() {
            assert_eq!(read.buffer, if i % 2 == 0 { b"bc" } else { b"34" });
        }
        for offset in [5, usize::MAX] {
            reads[3].offset = offset;
            assert!(
                run(store.read_batch(&mut reads))
                    .unwrap_err()
                    .is(ErrorCode::Eio)
            );
            assert!(store.0.with(|c| c.is_autocommit()));
        }
        reads[3].offset = 3;
        run(store.delete(&b)).unwrap();
        assert!(
            run(store.read_batch(&mut reads))
                .unwrap_err()
                .is(ErrorCode::Enoent)
        );
        assert!(store.0.with(|c| c.is_autocommit()));
        assert_eq!(run(store.get(&a)).unwrap(), b"abc");
        run(store.read_batch(&mut [])).unwrap();
    }

    #[test]
    fn cancelling_a_queued_range_read_never_writes_the_callers_buffers() {
        let store = SqliteBlockStore::in_memory().unwrap();
        let id = run(store.put(b"data")).unwrap();
        let mut first = [0; 2];
        let mut last = [0; 2];
        let release = hold_connection(&store.0);
        {
            let mut reads = [
                BlockRead {
                    id: &id,
                    offset: 0,
                    buffer: &mut first,
                },
                BlockRead {
                    id: &id,
                    offset: 2,
                    buffer: &mut last,
                },
            ];
            let mut pending = Box::pin(store.read_batch(&mut reads));
            assert!(!poll_once(&mut pending));
        }
        release.send(()).unwrap();
        run(store.flush()).unwrap();
        assert_eq!((first, last), ([0; 2], [0; 2]));
        assert!(store.0.with(|c| c.is_autocommit()));
    }

    #[test]
    fn pooled_reads_yield_when_a_different_process_holds_an_exclusive_lock() {
        let pool = SqliteWorkerPool::new(1).unwrap();
        let path = super::super::tests::unique_database_path();
        let other_path = path.with_extension("independent.db");
        let store = SqliteBlockStore::open_with_pool(&path, &pool).unwrap();
        let other = SqliteBlockStore::open_with_pool(&other_path, &pool).unwrap();
        let id = run(store.put(b"original")).unwrap();
        let other_id = run(other.put(b"independent")).unwrap();
        let holder = Connection::open(&path).unwrap();
        holder.execute_batch("BEGIN EXCLUSIVE").unwrap();
        let release = hold_connection(&other.0);
        let mut get = Box::pin(store.get(&id));
        assert!(!poll_once(&mut get));
        release.send(()).unwrap();
        let start = Instant::now();
        assert_eq!(run(other.get(&other_id)).unwrap(), b"independent");
        assert!(start.elapsed() < Duration::from_secs(3));
        assert!(!poll_once(&mut get));
        holder.execute_batch("ROLLBACK").unwrap();
        assert_eq!(run(get).unwrap(), b"original");
        assert!(run(store.get(&other_id)).unwrap_err().is(ErrorCode::Enoent));

        holder.execute_batch("BEGIN EXCLUSIVE").unwrap();
        let release = hold_connection(&other.0);
        let mut first = [0; 4];
        let mut last = [0; 3];
        let mut reads = [
            BlockRead {
                id: &id,
                offset: 0,
                buffer: &mut first,
            },
            BlockRead {
                id: &id,
                offset: 5,
                buffer: &mut last,
            },
        ];
        let mut pending = Box::pin(store.read_batch(&mut reads));
        assert!(!poll_once(&mut pending));
        release.send(()).unwrap();
        let start = Instant::now();
        assert_eq!(run(other.get(&other_id)).unwrap(), b"independent");
        assert!(start.elapsed() < Duration::from_secs(3));
        assert!(!poll_once(&mut pending));
        holder.execute_batch("ROLLBACK").unwrap();
        run(pending).unwrap();
        assert_eq!(&first, b"orig");
        assert_eq!(&last, b"nal");
        drop((holder, store, other));
        remove_test_database(&path).unwrap();
        remove_test_database(&other_path).unwrap();
    }

    #[test]
    fn pooled_lease_attempts_yield_and_recheck_the_token_before_renewal() {
        fn while_locked<F: Future>(
            holder: &Connection,
            other: &SqliteBlockStore,
            lock: &str,
            operation: F,
        ) -> std::pin::Pin<Box<F>> {
            holder.execute_batch(lock).unwrap();
            let release = hold_connection(&other.0);
            let mut pending = Box::pin(operation);
            assert!(!poll_once(&mut pending));
            release.send(()).unwrap();
            let start = Instant::now();
            run(other.put(b"independent")).unwrap();
            assert!(start.elapsed() < Duration::from_secs(3), "{lock}");
            assert!(!poll_once(&mut pending));
            holder.execute_batch("ROLLBACK").unwrap();
            pending
        }
        let pool = SqliteWorkerPool::new(1).unwrap();
        let path = super::super::tests::unique_database_path();
        let other_path = path.with_extension("independent.db");
        let store = SqliteMetadataStore::open_with_pool(&path, &pool).unwrap();
        let other = SqliteBlockStore::open_with_pool(&other_path, &pool).unwrap();
        let holder = Connection::open(&path).unwrap();
        let ttl = Duration::from_secs(60);
        let acquire = while_locked(
            &holder,
            &other,
            "BEGIN IMMEDIATE",
            store.acquire_writer("first", ttl),
        );
        let lease = run(acquire).unwrap();
        let renew = while_locked(
            &holder,
            &other,
            "BEGIN; SELECT * FROM mount_rs_metadata",
            store.renew_writer(&lease, ttl),
        );
        let renewed = run(renew).unwrap();
        assert_eq!(renewed.fence, lease.fence);
        assert!(renewed.expires_at_ms > lease.expires_at_ms);
        let late = while_locked(
            &holder,
            &other,
            "BEGIN IMMEDIATE",
            store.renew_writer(&renewed, ttl),
        );
        let release = while_locked(
            &holder,
            &other,
            "BEGIN IMMEDIATE",
            store.release_writer(&renewed),
        );
        run(release).unwrap();
        let successor = run(store.acquire_writer("second", ttl)).unwrap();
        assert!(run(late).unwrap_err().is(ErrorCode::Estale));
        run(store.release_writer(&successor)).unwrap();
        drop((holder, store, other));
        remove_test_database(&path).unwrap();
        remove_test_database(&other_path).unwrap();
    }

    #[test]
    fn pooled_block_retries_give_another_drive_a_turn_between_transactions() {
        let pool = SqliteWorkerPool::new(1).unwrap();
        let blocks = SqliteBlockStore::open_with_pool(":memory:", &pool).unwrap();
        let other = SqliteBlockStore::open_with_pool(":memory:", &pool).unwrap();
        let release = hold_connection(&other.0);
        // Simulate the separate transaction attempts after a contended
        // group. Queue all retries before the other connection's next job.
        let payloads: Vec<_> = (0..32).map(|i| vec![i]).collect();
        let mut puts = Vec::new();
        for bytes in &payloads {
            let mut attempt = Box::pin(blocks.put_queued(bytes.clone(), true));
            assert!(!poll_once(&mut attempt));
            puts.push(attempt);
        }
        let group = blocks.1.clone();
        let pending = other.0.owner.run(move |_| group.queued.len());
        release.send(()).unwrap();
        assert_eq!(run(pending).unwrap(), payloads.len() - 1);
        for put in puts {
            assert!(matches!(run(put).unwrap(), PutOutcome::Stored(_)));
        }
        assert_eq!(block_rows(&blocks), payloads);
    }

    #[test]
    fn pooled_puts_yield_to_other_databases_during_begin_and_commit_contention() {
        let pool = SqliteWorkerPool::new(1).unwrap();
        for held in ["BEGIN IMMEDIATE", "BEGIN; SELECT * FROM mount_rs_blocks"] {
            let path = super::super::tests::unique_database_path();
            let other = path.with_extension("independent.db");
            let blocked = SqliteBlockStore::open_with_pool(&path, &pool).unwrap();
            let available = SqliteBlockStore::open_with_pool(&other, &pool).unwrap();
            let holder = Connection::open(&path).unwrap();
            holder.execute_batch(held).unwrap();

            // Two connections, one worker. Queue the locked one first.
            let release = hold_connection(&available.0);
            let mut put = Box::pin(blocked.put(b"once"));
            assert!(!poll_once(&mut put));
            let start = Instant::now();
            release.send(()).unwrap();
            let id = run(available.put(b"other")).unwrap();
            assert!(start.elapsed() < Duration::from_secs(3), "{held}");
            assert_eq!(run(available.get(&id)).unwrap(), b"other");
            assert!(!poll_once(&mut put));
            let timeout: i64 = blocked.0.with(|connection| {
                assert!(connection.is_autocommit());
                connection
                    .query_row("PRAGMA busy_timeout", [], |row| row.get(0))
                    .unwrap()
            });
            assert_eq!(timeout, DEFAULT_BUSY_TIMEOUT.as_millis() as i64);
            assert!(block_rows(&blocked).is_empty());
            holder.execute_batch("ROLLBACK").unwrap();
            let id = run(put).unwrap();
            assert_eq!(run(blocked.get(&id)).unwrap(), b"once");
            assert_eq!(block_rows(&blocked), [b"once".to_vec()]);
            drop((holder, blocked, available));
            remove_test_database(&path).unwrap();
            remove_test_database(&other).unwrap();
        }
    }

    #[test]
    fn block_put_bounds_persistent_writer_lock_without_acknowledgement() {
        let path = super::super::tests::unique_database_path();
        let blocks = SqliteBlockStore::open(&path).unwrap();
        blocks
            .0
            .with(|connection| connection.busy_timeout(Duration::from_millis(40)))
            .unwrap();
        let holder = Connection::open(&path).unwrap();
        holder.execute_batch("BEGIN IMMEDIATE").unwrap();

        let started = Instant::now();
        let error = futures_lite::future::block_on(blocks.put(b"never-acknowledged")).unwrap_err();
        assert_eq!(error.code, ErrorCode::Eagain, "{error:?}");
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_secs(15),
            "short SQLite busy timeout must bound retries; elapsed_ms={}",
            elapsed.as_millis()
        );
        assert!(blocks.0.with(|connection| connection.is_autocommit()));
        holder.execute_batch("ROLLBACK").unwrap();
        let reopened = SqliteBlockStore::open(&path).unwrap();
        let count: i64 = reopened
            .0
            .with(|connection| {
                connection.query_row("SELECT count(*) FROM mount_rs_blocks", [], |row| row.get(0))
            })
            .unwrap();
        assert_eq!(count, 0);
        drop(reopened);
        drop(holder);
        drop(blocks);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn block_ids_are_immutable_and_separate_from_metadata() {
        let blocks = SqliteBlockStore::in_memory().unwrap();
        assert!(!blocks.durable());
        let a = run(blocks.put(&[0, 255, 1, 2])).unwrap();
        let b = run(blocks.put(&[9])).unwrap();
        assert_ne!(a, b);
        assert_eq!(run(blocks.get(&a)).unwrap(), [0, 255, 1, 2]);
        assert_eq!(run(blocks.get(&b)).unwrap(), [9]);
        run(blocks.flush()).unwrap();
        run(blocks.delete(&a)).unwrap();
        assert!(run(blocks.get(&a)).unwrap_err().is(ErrorCode::Enoent));
        assert_eq!(run(blocks.get(&b)).unwrap(), [9]);
        let other = SqliteBlockStore::in_memory().unwrap();
        assert!(run(other.get(&b)).unwrap_err().is(ErrorCode::Enoent));
        let tables: u64 = blocks
            .0
            .with(|connection| {
                connection.query_row(
                    "SELECT count(*) FROM sqlite_master WHERE name='mount_rs_metadata'",
                    [],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_eq!(tables, 0);
    }

    #[test]
    fn version_schema_migrates_legacy_six_column_metadata_and_reopens_idempotently() {
        let path = super::super::tests::unique_database_path();
        let legacy_namespace = serde_json::to_string(&namespace()).unwrap();
        let connection = Connection::open(&path).unwrap();
        connection
            .execute_batch(
                "CREATE TABLE mount_rs_metadata (
                     id INTEGER PRIMARY KEY CHECK(id=1),
                     revision INTEGER NOT NULL CHECK(revision>=0),
                     namespace TEXT,
                     owner TEXT,
                     fence INTEGER NOT NULL CHECK(fence>=0),
                     expires INTEGER NOT NULL
                 );
                 INSERT INTO mount_rs_metadata
                 (id, revision, namespace, owner, fence, expires)
                 VALUES (1, 7, NULL, NULL, 0, 0);",
            )
            .unwrap();
        connection
            .execute(
                "UPDATE mount_rs_metadata SET namespace=?1 WHERE id=1",
                params![legacy_namespace],
            )
            .unwrap();
        drop(connection);

        let store = SqliteMetadataStore::open(&path).unwrap();
        let volume = store.volume_id();
        let loaded = run(store.load()).unwrap();
        assert_eq!(loaded.revision, 7);
        assert!(loaded.namespace.is_some());
        drop(store);

        let reopened = SqliteMetadataStore::open(&path).unwrap();
        assert_eq!(reopened.volume_id(), volume);
        reopened.0.with(|connection| {
            assert_eq!(
                connection
                    .query_row(
                        "SELECT schema_version FROM mount_rs_schema_versions
                     WHERE schema_name=?1",
                        params![VERSION_SCHEMA_NAME],
                        |row| row.get::<_, i64>(0),
                    )
                    .unwrap(),
                VERSION_SCHEMA_BASE_VERSION
            );
            assert!(
                connection
                    .query_row(
                        "SELECT write_mode FROM mount_rs_metadata WHERE id=1",
                        [],
                        |row| { row.get::<_, Option<String>>(0) }
                    )
                    .unwrap()
                    .is_none()
            );
            assert_eq!(
                connection
                    .query_row(
                        "SELECT count(*) FROM mount_rs_version_state WHERE id=1",
                        [],
                        |row| row.get::<_, i64>(0),
                    )
                    .unwrap(),
                1
            );
        });
        drop(reopened);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn version_one_schema_stays_readable_until_namespace_publication() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        let volume = store.volume_id();
        let lease = run(store.acquire_writer("schema-upgrade", Duration::from_secs(60))).unwrap();
        let first = run(store.publish_version(
            &lease,
            snapshot_publication(0, None, "before-upgrade", false),
        ))
        .unwrap();
        run(store.release_writer(&lease)).unwrap();
        drop(store);

        let connection = Connection::open(&path).unwrap();
        assert_eq!(
            connection
                .query_row(
                    "SELECT schema_version FROM mount_rs_schema_versions WHERE schema_name=?1",
                    params![VERSION_SCHEMA_NAME],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap(),
            VERSION_SCHEMA_BASE_VERSION
        );
        drop(connection);

        let reopened = SqliteMetadataStore::open(&path).unwrap();
        assert_eq!(reopened.volume_id(), volume);
        assert_eq!(
            run(reopened.version_head()).unwrap().unwrap().version,
            first.id
        );
        assert_eq!(run(reopened.list_versions()).unwrap().len(), 1);
        assert_eq!(
            reopened
                .0
                .with(|connection| connection.query_row(
                    "SELECT schema_version FROM mount_rs_schema_versions WHERE schema_name=?1",
                    params![VERSION_SCHEMA_NAME],
                    |row| row.get::<_, i64>(0),
                ))
                .unwrap(),
            VERSION_SCHEMA_BASE_VERSION
        );
        let lease =
            run(reopened.acquire_writer("schema-upgrade", Duration::from_secs(60))).unwrap();
        let mut next = snapshot_publication(1, Some(first.id), "after-upgrade", false);
        next.kind = VersionKind::NamespacePublication;
        reopened
            .0
            .with(|connection| {
                connection.execute_batch(
                    "CREATE TRIGGER fail_namespace_activation
                 BEFORE UPDATE OF revision ON mount_rs_metadata
                 BEGIN SELECT RAISE(ABORT, 'injected activation failure'); END;",
                )
            })
            .unwrap();
        assert!(
            run(reopened.publish_version(&lease, next.clone()))
                .unwrap_err()
                .is(ErrorCode::Eio)
        );
        reopened.0.with(|connection| {
            assert_eq!(
                connection
                    .query_row(
                        "SELECT schema_version FROM mount_rs_schema_versions WHERE schema_name=?1",
                        params![VERSION_SCHEMA_NAME],
                        |row| row.get::<_, i64>(0),
                    )
                    .unwrap(),
                VERSION_SCHEMA_BASE_VERSION
            );
            assert_eq!(
                connection
                    .query_row(
                        "SELECT count(*) FROM mount_rs_versions WHERE operation_id='after-upgrade'",
                        [],
                        |row| row.get::<_, i64>(0),
                    )
                    .unwrap(),
                0
            );
            connection
                .execute_batch("DROP TRIGGER fail_namespace_activation")
                .unwrap();
        });
        let second = run(reopened.publish_version(&lease, next)).unwrap();
        run(reopened.release_writer(&lease)).unwrap();
        reopened.0.with(|connection| {
            assert_eq!(
                connection
                    .query_row(
                        "SELECT schema_version FROM mount_rs_schema_versions WHERE schema_name=?1",
                        params![VERSION_SCHEMA_NAME],
                        |row| row.get::<_, i64>(0),
                    )
                    .unwrap(),
                VERSION_SCHEMA_VERSION
            );
            assert_eq!(
                connection
                    .query_row(
                        "SELECT kind FROM mount_rs_versions WHERE id=?1",
                        params![second.id.encode()],
                        |row| row.get::<_, String>(0),
                    )
                    .unwrap(),
                "namespace-publication"
            );
        });
        drop(reopened);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn incompatible_version_schema_is_rejected_without_partial_migration() {
        let path = super::super::tests::unique_database_path();
        let connection = Connection::open(&path).unwrap();
        connection
            .execute_batch(
                "CREATE TABLE mount_rs_metadata (
                     id INTEGER PRIMARY KEY CHECK(id=1),
                     revision INTEGER NOT NULL CHECK(revision>=0),
                     namespace TEXT,
                     owner TEXT,
                     fence INTEGER NOT NULL CHECK(fence>=0),
                     expires INTEGER NOT NULL
                 );
                 INSERT INTO mount_rs_metadata
                 (id, revision, namespace, owner, fence, expires)
                 VALUES (1, 0, NULL, NULL, 0, 0);
                 CREATE TABLE mount_rs_versions (id TEXT PRIMARY KEY NOT NULL);",
            )
            .unwrap();
        drop(connection);

        let error = match SqliteMetadataStore::open(&path) {
            Ok(_) => panic!("incompatible version schema must be rejected"),
            Err(error) => error,
        };
        assert!(error.is(ErrorCode::Enotsup));

        let connection = Connection::open(&path).unwrap();
        let metadata_has_volume: bool = connection
            .query_row(
                "SELECT EXISTS(
                     SELECT 1 FROM pragma_table_info('mount_rs_metadata')
                     WHERE name='volume_id'
                 )",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(!metadata_has_volume);
        let version_table_columns: i64 = connection
            .query_row(
                "SELECT count(*) FROM pragma_table_info('mount_rs_versions')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(version_table_columns, 1);
        let partial_migration: bool = connection
            .query_row(
                "SELECT EXISTS(
                     SELECT 1 FROM sqlite_master
                     WHERE name IN ('mount_rs_schema_versions', 'mount_rs_namespace_changes',
                                    'mount_rs_namespace_change_recorded',
                                    'mount_rs_namespace_changes_unfolded')
                 )",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(!partial_migration);
        drop(connection);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn version_schema_rejects_missing_operation_id_uniqueness_without_partial_migration() {
        let path = super::super::tests::unique_database_path();
        let connection = Connection::open(&path).unwrap();
        connection
            .execute_batch(
                "CREATE TABLE mount_rs_metadata (
                     id INTEGER PRIMARY KEY CHECK(id=1),
                     revision INTEGER NOT NULL CHECK(revision>=0),
                     namespace TEXT,
                     owner TEXT,
                     fence INTEGER NOT NULL CHECK(fence>=0),
                     expires INTEGER NOT NULL
                 );
                 INSERT INTO mount_rs_metadata
                 (id, revision, namespace, owner, fence, expires)
                 VALUES (1, 0, NULL, NULL, 0, 0);
                 CREATE TABLE mount_rs_versions (
                     id TEXT PRIMARY KEY NOT NULL,
                     volume_id TEXT NOT NULL,
                     sequence INTEGER NOT NULL,
                     parent_id TEXT,
                     restored_from TEXT,
                     forked_from TEXT,
                     namespace TEXT NOT NULL,
                     block_store_id TEXT NOT NULL,
                     kind TEXT NOT NULL,
                     created_at_ms INTEGER NOT NULL,
                     durable INTEGER NOT NULL,
                     operation_id TEXT NOT NULL
                 );",
            )
            .unwrap();
        drop(connection);

        let error = match SqliteMetadataStore::open(&path) {
            Ok(_) => panic!("missing operation uniqueness must be rejected"),
            Err(error) => error,
        };
        assert!(error.is(ErrorCode::Enotsup));

        let connection = Connection::open(&path).unwrap();
        let metadata_has_volume: bool = connection
            .query_row(
                "SELECT EXISTS(
                     SELECT 1 FROM pragma_table_info('mount_rs_metadata')
                     WHERE name='volume_id'
                 )",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(!metadata_has_volume);
        for table in [
            SCHEMA_VERSION_TABLE,
            "mount_rs_version_state",
            "mount_rs_version_pins",
        ] {
            let exists: bool = connection
                .query_row(
                    "SELECT EXISTS(
                         SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1
                     )",
                    params![table],
                    |row| row.get(0),
                )
                .unwrap();
            assert!(!exists, "migration left table {table}");
        }
        drop(connection);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn future_version_schema_is_rejected_and_preserved() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        store
            .0
            .with(|connection| {
                connection.execute(
                    "UPDATE mount_rs_schema_versions SET schema_version=99
                 WHERE schema_name=?1",
                    params![VERSION_SCHEMA_NAME],
                )
            })
            .unwrap();
        drop(store);

        let error = match SqliteMetadataStore::open(&path) {
            Ok(_) => panic!("future version schema must be rejected"),
            Err(error) => error,
        };
        assert!(error.is(ErrorCode::Enotsup));
        let connection = Connection::open(&path).unwrap();
        assert_eq!(
            connection
                .query_row(
                    "SELECT schema_version FROM mount_rs_schema_versions
                     WHERE schema_name=?1",
                    params![VERSION_SCHEMA_NAME],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap(),
            99
        );
        drop(connection);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn version_head_and_read_lease_validate_persisted_identities() {
        let metadata = SqliteMetadataStore::in_memory().unwrap();
        let writer =
            run(metadata.acquire_writer("version-writer", Duration::from_secs(60))).unwrap();
        let publication = VersionPublication {
            expected_revision: 0,
            expected_parent: None,
            operation_id: PublicationId::new("sqlite-integrity").unwrap(),
            namespace: namespace(),
            block_store_id: mount_rs_core::versioning::BlockStoreId::new("sqlite-blocks").unwrap(),
            kind: VersionKind::Snapshot,
            restored_from: None,
            forked_from: None,
            durable: false,
        };
        let version = run(metadata.publish_version(&writer, publication)).unwrap();
        let pin = run(metadata.open_view_pin(
            &version.id,
            ReadLeaseRequest {
                owner: "reader".to_owned(),
                ttl: Duration::from_secs(60),
            },
        ))
        .unwrap();
        let forged = ReadLease {
            owner: "forged".to_owned(),
            ..pin.clone()
        };
        assert!(
            run(metadata.renew_view_pin(
                &forged,
                ReadLeaseRequest {
                    owner: pin.owner.clone(),
                    ttl: Duration::from_secs(60),
                },
            ))
            .unwrap_err()
            .is(ErrorCode::Estale)
        );

        metadata
            .0
            .with(|connection| {
                connection.execute(
                    "UPDATE mount_rs_version_state SET head_id=?1 WHERE id=1",
                    params![format!("{}:999", metadata.volume_id())],
                )
            })
            .unwrap();
        assert!(run(metadata.version_head()).unwrap_err().is(ErrorCode::Eio));
    }

    #[test]
    fn version_head_rejects_a_record_whose_sequence_disagrees_with_its_id() {
        let path = super::super::tests::unique_database_path();
        let metadata = SqliteMetadataStore::open(&path).unwrap();
        let writer = run(metadata.acquire_writer("head-writer", Duration::from_secs(60))).unwrap();
        let version = run(metadata.publish_version(
            &writer,
            snapshot_publication(0, None, "head-identity", true),
        ))
        .unwrap();
        assert_eq!(
            run(metadata.version_head()).unwrap().unwrap().version,
            version.id
        );
        metadata
            .0
            .with(|connection| {
                connection.execute(
                    "UPDATE mount_rs_versions SET sequence=sequence+1 WHERE id=?1",
                    params![version.id.encode()],
                )
            })
            .unwrap();

        assert!(run(metadata.version_head()).unwrap_err().is(ErrorCode::Eio));
        drop(metadata);
        let error = match SqliteMetadataStore::open(&path) {
            Ok(_) => panic!("a head with mismatched row identity must be rejected during open"),
            Err(error) => error,
        };
        assert!(error.is(ErrorCode::Enotsup));
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn publication_rejects_a_head_with_mismatched_row_identity() {
        let metadata = SqliteMetadataStore::in_memory().unwrap();
        let writer = run(metadata.acquire_writer("head-writer", Duration::from_secs(60))).unwrap();
        let version =
            run(metadata
                .publish_version(&writer, snapshot_publication(0, None, "first-head", false)))
            .unwrap();
        metadata
            .0
            .with(|connection| {
                connection.execute(
                    "UPDATE mount_rs_versions SET sequence=sequence+1 WHERE id=?1",
                    params![version.id.encode()],
                )
            })
            .unwrap();
        let result = run(metadata.publish_version(
            &writer,
            snapshot_publication(1, Some(version.id.clone()), "second-head", false),
        ));
        assert!(result.unwrap_err().is(ErrorCode::Eio));
        assert_eq!(run(metadata.load()).unwrap().revision, 1);
    }

    #[test]
    fn head_lookup_and_publication_reject_an_unloadable_head_record() {
        let path = super::super::tests::unique_database_path();
        let metadata = SqliteMetadataStore::open(&path).unwrap();
        let writer = run(metadata.acquire_writer("writer", Duration::from_secs(60))).unwrap();
        let first =
            run(metadata
                .publish_version(&writer, snapshot_publication(0, None, "valid-head", true)))
            .unwrap();
        metadata
            .0
            .with(|connection| {
                connection.execute(
                    "UPDATE mount_rs_versions SET namespace='not-json' WHERE id=?1",
                    params![first.id.encode()],
                )
            })
            .unwrap();
        assert!(run(metadata.version_head()).unwrap_err().is(ErrorCode::Eio));
        assert!(
            run(metadata.publish_version(
                &writer,
                snapshot_publication(1, Some(first.id), "child-of-corrupt-head", true),
            ))
            .unwrap_err()
            .is(ErrorCode::Eio)
        );
        assert_eq!(run(metadata.load()).unwrap().revision, 1);
        drop(metadata);
        let error = match SqliteMetadataStore::open(&path) {
            Ok(_) => panic!("an unloadable version head must be rejected during open"),
            Err(error) => error,
        };
        assert!(error.is(ErrorCode::Enotsup));
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn open_pin_rejects_an_unloadable_historical_record_without_a_pin() {
        let metadata = SqliteMetadataStore::in_memory().unwrap();
        let writer = run(metadata.acquire_writer("writer", Duration::from_secs(60))).unwrap();
        let first = run(metadata.publish_version(
            &writer,
            snapshot_publication(0, None, "historical-first", false),
        ))
        .unwrap();
        run(metadata.publish_version(
            &writer,
            snapshot_publication(1, Some(first.id.clone()), "historical-second", false),
        ))
        .unwrap();
        metadata
            .0
            .with(|connection| {
                connection.execute(
                    "UPDATE mount_rs_versions SET namespace='not-json' WHERE id=?1",
                    params![first.id.encode()],
                )
            })
            .unwrap();
        assert!(
            run(metadata.open_view_pin(&first.id, reader_request()))
                .unwrap_err()
                .is(ErrorCode::Eio)
        );
        let pins: i64 = metadata
            .0
            .with(|connection| {
                connection.query_row("SELECT count(*) FROM mount_rs_version_pins", [], |row| {
                    row.get(0)
                })
            })
            .unwrap();
        assert_eq!(pins, 0);
        run(metadata.delete_version(&writer, &first.id)).unwrap();
    }

    #[test]
    fn read_lease_rejects_a_forged_volume_on_renew_and_close() {
        let metadata = SqliteMetadataStore::in_memory().unwrap();
        let writer = run(metadata.acquire_writer("writer", Duration::from_secs(60))).unwrap();
        let version =
            run(metadata
                .publish_version(&writer, snapshot_publication(0, None, "pin-volume", false)))
            .unwrap();
        let pin = run(metadata.open_view_pin(&version.id, reader_request())).unwrap();
        let forged = ReadLease {
            volume: VolumeId::new("other-volume").unwrap(),
            ..pin.clone()
        };
        assert!(
            run(metadata.renew_view_pin(&forged, reader_request()))
                .unwrap_err()
                .is(ErrorCode::Estale)
        );
        assert!(
            run(metadata.close_view_pin(&forged))
                .unwrap_err()
                .is(ErrorCode::Estale)
        );
        run(metadata.close_view_pin(&pin)).unwrap();
        run(metadata.close_view_pin(&forged)).unwrap();
    }

    #[test]
    fn concurrent_pin_and_delete_have_only_serial_outcomes_across_connections() {
        let path = super::super::tests::unique_database_path();
        let metadata = SqliteMetadataStore::open(&path).unwrap();
        let writer = run(metadata.acquire_writer("writer", Duration::from_secs(60))).unwrap();
        let first = run(metadata.publish_version(
            &writer,
            snapshot_publication(0, None, "first-version", true),
        ))
        .unwrap();
        let second = run(metadata.publish_version(
            &writer,
            snapshot_publication(1, Some(first.id.clone()), "second-version", true),
        ))
        .unwrap();
        let third = run(metadata.publish_version(
            &writer,
            snapshot_publication(2, Some(second.id.clone()), "third-version", true),
        ))
        .unwrap();
        assert_eq!(
            run(metadata.version_head()).unwrap(),
            Some(VersionHead {
                version: third.id.clone(),
                revision: 3,
            })
        );

        let pin_store = SqliteMetadataStore::open(&path).unwrap();
        let delete_store = SqliteMetadataStore::open(&path).unwrap();
        let barrier = Arc::new(Barrier::new(3));
        let pin_barrier = Arc::clone(&barrier);
        let pin_id = first.id.clone();
        let pin_thread = thread::spawn(move || {
            pin_barrier.wait();
            run(pin_store.open_view_pin(&pin_id, reader_request()))
        });
        let delete_barrier = Arc::clone(&barrier);
        let delete_id = first.id.clone();
        let delete_writer = writer.clone();
        let delete_thread = thread::spawn(move || {
            delete_barrier.wait();
            run(delete_store.delete_version(&delete_writer, &delete_id))
        });
        barrier.wait();
        let pin_result = pin_thread.join().unwrap();
        let delete_result = delete_thread.join().unwrap();
        match (pin_result, delete_result) {
            (Ok(pin), Err(error)) if error.is(ErrorCode::Ebusy) => {
                assert_eq!(run(metadata.load_version(&first.id)).unwrap().id, first.id);
                run(metadata.close_view_pin(&pin)).unwrap();
                run(metadata.delete_version(&writer, &first.id)).unwrap();
                assert!(
                    run(metadata.open_view_pin(&first.id, reader_request()))
                        .unwrap_err()
                        .is(ErrorCode::Enoent)
                );
            }
            (Err(error), Ok(())) if error.is(ErrorCode::Enoent) => {
                assert!(
                    run(metadata.load_version(&first.id))
                        .unwrap_err()
                        .is(ErrorCode::Enoent)
                );
            }
            (pin, delete) => panic!("non-serial pin/delete result: pin={pin:?}, delete={delete:?}"),
        }
        let pin = run(metadata.open_view_pin(&second.id, reader_request())).unwrap();
        assert!(
            run(metadata.delete_version(&writer, &second.id))
                .unwrap_err()
                .is(ErrorCode::Ebusy)
        );
        run(metadata.close_view_pin(&pin)).unwrap();
        run(metadata.delete_version(&writer, &second.id)).unwrap();
        assert!(
            run(metadata.open_view_pin(&second.id, reader_request()))
                .unwrap_err()
                .is(ErrorCode::Enoent)
        );
        assert_eq!(
            run(metadata.version_head()).unwrap(),
            Some(VersionHead {
                version: third.id,
                revision: 3,
            })
        );
        drop(metadata);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn concurrent_head_read_observes_a_committed_version_revision_pair() {
        let path = super::super::tests::unique_database_path();
        let metadata = SqliteMetadataStore::open(&path).unwrap();
        let writer = run(metadata.acquire_writer("writer", Duration::from_secs(60))).unwrap();
        run(metadata.publish_version(&writer, snapshot_publication(0, None, "initial-head", true)))
            .unwrap();

        for iteration in 0..8 {
            let before = run(metadata.version_head()).unwrap().unwrap();
            let reader = SqliteMetadataStore::open(&path).unwrap();
            let barrier = Arc::new(Barrier::new(2));
            let read_barrier = Arc::clone(&barrier);
            let read_thread = thread::spawn(move || {
                read_barrier.wait();
                run(reader.version_head())
            });
            barrier.wait();
            let committed = run(metadata.publish_version(
                &writer,
                snapshot_publication(
                    before.revision,
                    Some(before.version.clone()),
                    &format!("head-race-{iteration}"),
                    true,
                ),
            ))
            .unwrap();
            let after = VersionHead {
                version: committed.id,
                revision: before.revision + 1,
            };
            let observed = read_thread.join().unwrap().unwrap();
            assert!(
                observed == Some(before) || observed == Some(after.clone()),
                "version_head returned a mixed revision/version pair: {observed:?}"
            );
            assert_eq!(run(metadata.version_head()).unwrap(), Some(after));
        }
        drop(metadata);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn opening_version_schema_rejects_a_dangling_head_atomically() {
        let path = super::super::tests::unique_database_path();
        let metadata = SqliteMetadataStore::open(&path).unwrap();
        let lease = run(metadata.acquire_writer("head-writer", Duration::from_secs(60))).unwrap();
        let publication = VersionPublication {
            expected_revision: 0,
            expected_parent: None,
            operation_id: PublicationId::new("dangling-head").unwrap(),
            namespace: namespace(),
            block_store_id: mount_rs_core::versioning::BlockStoreId::new("head-blocks").unwrap(),
            kind: VersionKind::Snapshot,
            restored_from: None,
            forked_from: None,
            durable: true,
        };
        run(metadata.publish_version(&lease, publication)).unwrap();
        drop(metadata);

        let connection = Connection::open(&path).unwrap();
        connection
            .execute(
                "UPDATE mount_rs_version_state SET head_id=?1 WHERE id=1",
                params!["missing-volume:999"],
            )
            .unwrap();
        drop(connection);

        let error = match SqliteMetadataStore::open(&path) {
            Ok(_) => panic!("dangling version head must be rejected during open"),
            Err(error) => error,
        };
        assert!(error.is(ErrorCode::Enotsup));
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn block_max_bytes_bounds_only_the_selected_store_in_whole_pages() {
        for wal in [false, true] {
            let pool = SqliteWorkerPool::for_databases(2, 2000, wal).unwrap();
            assert!(pool.with_block_max_bytes(511).is_err());
            let page = if wal { 16384 } else { 4096 };
            let limit = 8 * page + page - 1;
            let capped = pool.with_block_max_bytes(limit).unwrap();
            assert!(pool != capped);
            let custom = if wal {
                let first = capped.with_block_page_bytes(page as usize).unwrap();
                assert!(
                    first
                        == pool
                            .with_block_page_bytes(page as usize)
                            .unwrap()
                            .with_block_max_bytes(limit)
                            .unwrap()
                );
                first
            } else {
                capped.clone()
            };
            let path = super::super::tests::unique_database_path();
            let meta = path.with_extension("meta.db");
            let plain = path.with_extension("plain.db");
            let capacity = |db: &Database| {
                db.with(|connection| {
                    connection
                        .query_row("PRAGMA max_page_count", [], |r| r.get::<_, u64>(0))
                        .unwrap()
                })
            };
            let blocks = SqliteBlockStore::open_with_pool(&path, &custom).unwrap();
            let metadata = SqliteMetadataStore::open_with_pool(&meta, &custom).unwrap();
            let other = SqliteBlockStore::open_with_pool(&plain, &pool).unwrap();
            assert_eq!(capacity(&blocks.0), 8);
            assert!(capacity(&metadata.0) > 8);
            assert!(capacity(&other.0) > 8);
            let old = run(blocks.put(b"previous")).unwrap();
            let data = vec![0x1f; 256 * 1024];
            let err = run(blocks.put(&data)).unwrap_err();
            assert!(err.is(ErrorCode::Enospc), "{err}");
            let neighbor = run(other.put(&data)).unwrap();
            assert_eq!(run(other.get(&neighbor)).unwrap(), data);
            drop((other, metadata, blocks));
            assert!(std::fs::metadata(&path).unwrap().len() <= limit);

            // Reopen without explicitly requesting the original page size.
            let reopened = SqliteBlockStore::open_with_pool(&path, &capped).unwrap();
            assert_eq!(capacity(&reopened.0), 8);
            assert_eq!(run(reopened.get(&old)).unwrap(), b"previous");
            drop(reopened);
            let before = std::fs::read(&path).unwrap();
            for bytes in [page - 1, page] {
                let too_small = pool.with_block_max_bytes(bytes).unwrap();
                let Err(error) = SqliteBlockStore::open_with_pool(&path, &too_small) else {
                    panic!("database larger than the configured limit");
                };
                assert!(error.is(ErrorCode::Einval), "{error}");
                assert_eq!(std::fs::read(&path).unwrap(), before);
            }
            let raised = pool.with_block_max_bytes(u64::MAX).unwrap();
            let recovered = SqliteBlockStore::open_with_pool(&path, &raised).unwrap();
            let id = run(recovered.put(&data)).unwrap();
            assert_eq!(run(recovered.get(&id)).unwrap(), data);
            drop(recovered);
            for db in [path, meta, plain] {
                remove_test_database(&db).unwrap();
            }
        }
    }

    #[test]
    fn explicit_block_pages_are_local_to_one_handle_and_survive_reopen() {
        let pool = SqliteWorkerPool::for_databases(2, 2, true).unwrap();
        for invalid in [0, 256, 513, 4095, 65537, 131072] {
            assert!(pool.with_block_page_bytes(invalid).is_err());
        }
        assert!(
            SqliteWorkerPool::new(1)
                .unwrap()
                .with_block_page_bytes(16384)
                .is_err()
        );
        let custom = pool.with_block_page_bytes(16384).unwrap();
        assert!(pool != custom);
        assert!(custom == pool.with_block_page_bytes(16384).unwrap());
        let path = super::super::tests::unique_database_path();
        let meta = path.with_extension("meta.db");
        let plain = path.with_extension("plain.db");
        let settings = |db: &Database| {
            db.with(|connection| {
                ["page_size", "wal_autocheckpoint", "synchronous"].map(|name| {
                    connection
                        .query_row(&format!("PRAGMA {name}"), [], |r| r.get::<_, usize>(0))
                        .unwrap()
                })
            })
        };
        let blocks = SqliteBlockStore::open_with_pool(&path, &custom).unwrap();
        let metadata = SqliteMetadataStore::open_with_pool(&meta, &custom).unwrap();
        let other = SqliteBlockStore::open_with_pool(&plain, &pool).unwrap();
        assert_eq!(settings(&blocks.0), [16384, 256, 2]);
        assert_eq!(settings(&metadata.0), settings(&other.0));
        assert_ne!(settings(&other.0)[0], 16384);
        let payload = vec![0xa5; 131072];
        let id = run(blocks.put(&payload)).unwrap();
        drop((blocks, metadata, other));
        let mismatch = pool.with_block_page_bytes(8192).unwrap();
        let Err(error) = SqliteBlockStore::open_with_pool(&path, &mismatch) else {
            panic!("existing layout changed");
        };
        assert!(error.is(ErrorCode::Einval), "{error}");
        let reopened = SqliteBlockStore::open_with_pool(&path, &custom).unwrap();
        assert_eq!(settings(&reopened.0), [16384, 256, 2]);
        assert_eq!(run(reopened.get(&id)).unwrap(), payload);
        drop(reopened);
        let implicit = SqliteBlockStore::open_with_pool(&path, &pool).unwrap();
        assert_eq!(settings(&implicit.0)[0], 16384);
        assert_eq!(run(implicit.get(&id)).unwrap(), payload);
        drop(implicit);
        for db in [path, meta, plain] {
            remove_test_database(&db).unwrap();
        }
    }

    #[test]
    fn explicit_block_pages_reject_an_incompatible_file_before_switching_to_wal() {
        let path = super::super::tests::unique_database_path();
        let db = Connection::open(&path).unwrap();
        db.execute_batch("PRAGMA page_size=8192; CREATE TABLE original(id INTEGER); INSERT INTO original VALUES(7)").unwrap();
        drop(db);
        let pool = SqliteWorkerPool::for_databases(2, 2000, true)
            .unwrap()
            .with_block_page_bytes(16384)
            .unwrap();
        let Err(error) = SqliteBlockStore::open_with_pool(&path, &pool) else {
            panic!("incompatible block page size was accepted");
        };
        assert!(error.is(ErrorCode::Einval), "{error}");
        let db = Connection::open(&path).unwrap();
        let mode: String = db
            .query_row("PRAGMA journal_mode", [], |r| r.get(0))
            .unwrap();
        assert_eq!(mode, "delete");
        let tables: usize = db
            .query_row(
                "SELECT count(*) FROM sqlite_schema WHERE type='table'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(tables, 1);
        let value: i64 = db
            .query_row("SELECT id FROM original", [], |r| r.get(0))
            .unwrap();
        assert_eq!(value, 7);
        drop(db);
        remove_test_database(&path).unwrap();
    }

    #[test]
    fn explicit_block_pages_keep_staggered_checkpoints_within_the_byte_budget() {
        for (databases, bytes, expected) in [
            (64, 8192, 307..=512),
            (2000, 16384, 96..=159),
            (2000, 65536, 39..=64),
            (2000, 512, 96..=159),
        ] {
            let pool = SqliteWorkerPool::for_databases(2, databases, true)
                .unwrap()
                .with_block_page_bytes(bytes)
                .unwrap();
            let path = super::super::tests::unique_database_path();
            let blocks = SqliteBlockStore::open_with_pool(&path, &pool).unwrap();
            let (size, pages): (usize, usize) = blocks.0.with(|connection| {
                (
                    connection
                        .query_row("PRAGMA page_size", [], |row| row.get(0))
                        .unwrap(),
                    connection
                        .query_row("PRAGMA wal_autocheckpoint", [], |row| row.get(0))
                        .unwrap(),
                )
            });
            assert_eq!(size, bytes);
            assert!(expected.contains(&pages), "{pages} pages of {bytes} bytes");
            assert!(pages * bytes <= 4 * 1024 * 1024);
            drop(blocks);
            remove_test_database(&path).unwrap();
        }
    }

    #[test]
    fn pooled_stores_keep_full_durability_fencing_and_the_configured_journal() {
        for wal in [false, true] {
            let pool = SqliteWorkerPool::for_databases(2, 2000, wal).unwrap();
            let path = super::super::tests::unique_database_path();
            let block_path = path.with_extension("blocks.db");
            let metadata = SqliteMetadataStore::open_with_pool(&path, &pool).unwrap();
            let blocks = SqliteBlockStore::open_with_pool(&block_path, &pool).unwrap();
            for db in [&metadata.0, &blocks.0] {
                let (mode, sync, cache, checkpoint) = db
                    .with(|connection| -> rusqlite::Result<_> {
                        let mode = connection
                            .query_row("PRAGMA journal_mode", [], |row| row.get::<_, String>(0))?;
                        let sync = connection
                            .query_row("PRAGMA synchronous", [], |row| row.get::<_, i64>(0))?;
                        let cache = connection
                            .query_row("PRAGMA cache_size", [], |row| row.get::<_, i64>(0))?;
                        let checkpoint =
                            connection.query_row("PRAGMA wal_autocheckpoint", [], |row| {
                                row.get::<_, i64>(0)
                            })?;
                        Ok((mode, sync, cache, checkpoint))
                    })
                    .unwrap();
                assert_eq!(mode, if wal { "wal" } else { "truncate" });
                assert_eq!(sync, 2);
                assert_eq!(cache, -256);
                assert!((96..160).contains(&checkpoint));
            }
            let lease = run(metadata.acquire_writer("original", Duration::from_secs(60))).unwrap();
            let competitor = SqliteMetadataStore::open_with_pool(&path, &pool).unwrap();
            assert!(
                run(competitor.acquire_writer("second", Duration::from_secs(60)))
                    .unwrap_err()
                    .is(ErrorCode::Eagain)
            );
            let id = run(blocks.put(b"durable")).unwrap();
            assert_eq!(run(metadata.publish(0, &lease, namespace())).unwrap(), 1);
            run(metadata.release_writer(&lease)).unwrap();
            let next = run(competitor.acquire_writer("second", Duration::from_secs(60))).unwrap();
            assert!(next.fence > lease.fence);
            assert!(
                run(metadata.publish(1, &lease, namespace()))
                    .unwrap_err()
                    .is(ErrorCode::Estale)
            );
            run(competitor.release_writer(&next)).unwrap();
            drop((metadata, blocks, competitor, pool));
            // A rollback connection uses TRUNCATE only for its own
            // lifetime. Reopening a WAL database without an explicit
            // request must never convert it back to rollback mode.
            let normal = SqliteWorkerPool::new(2).unwrap();
            for path in [&path, &block_path] {
                let connection = rusqlite::Connection::open(path).unwrap();
                let mode = || {
                    connection
                        .query_row("PRAGMA journal_mode", [], |r| r.get::<_, String>(0))
                        .unwrap()
                };
                assert_eq!(mode(), if wal { "wal" } else { "delete" });
                normal.configure(&connection).unwrap();
                assert_eq!(mode(), if wal { "wal" } else { "truncate" });
                assert!(connection.is_autocommit());
            }
            let reopened = SqliteMetadataStore::open(&path).unwrap();
            assert_eq!(run(reopened.load()).unwrap().revision, 1);
            let blocks = SqliteBlockStore::open(&block_path).unwrap();
            assert_eq!(run(blocks.get(&id)).unwrap(), b"durable");
            drop((reopened, blocks));
            remove_test_database(&path).unwrap();
            remove_test_database(&block_path).unwrap();
        }
        let pool = SqliteWorkerPool::for_databases(1, 1, true).unwrap();
        assert!(SqliteMetadataStore::open_with_pool(":memory:", &pool).is_err());
    }

    #[test]
    fn separate_files_reopen_and_independent_connections_enforce_one_writer() {
        let path = super::super::tests::unique_database_path();
        let block_path = path.with_extension("blocks.db");
        let metadata = SqliteMetadataStore::open(&path).unwrap();
        let competitor = SqliteMetadataStore::open(&path).unwrap();
        let blocks = SqliteBlockStore::open(&block_path).unwrap();
        assert!(metadata.durable());
        assert!(blocks.durable());
        let lease = run(metadata.acquire_writer("first", Duration::from_secs(60))).unwrap();
        assert!(
            run(competitor.acquire_writer("second", Duration::from_secs(60)))
                .unwrap_err()
                .is(ErrorCode::Eagain)
        );
        let id = run(blocks.put(&[1, 2, 3, 0, 255])).unwrap();
        run(blocks.flush()).unwrap();
        assert_eq!(run(metadata.publish(0, &lease, namespace())).unwrap(), 1);
        run(metadata.flush()).unwrap();
        run(metadata.release_writer(&lease)).unwrap();
        let new_lease = run(competitor.acquire_writer("second", Duration::from_secs(60))).unwrap();
        assert!(new_lease.fence > lease.fence);
        assert!(
            run(metadata.publish(1, &lease, namespace()))
                .unwrap_err()
                .is(ErrorCode::Estale)
        );
        drop(metadata);
        drop(competitor);
        drop(blocks);
        let reopened = SqliteMetadataStore::open(&path).unwrap();
        assert_eq!(run(reopened.load()).unwrap().revision, 1);
        let reopened_blocks = SqliteBlockStore::open(&block_path).unwrap();
        assert_eq!(run(reopened_blocks.get(&id)).unwrap(), [1, 2, 3, 0, 255]);
        assert_eq!(
            reopened
                .0
                .with(|connection| connection
                    .query_row("PRAGMA integrity_check", [], |row| row.get::<_, String>(0)))
                .unwrap(),
            "ok"
        );
        drop(reopened);
        drop(reopened_blocks);
        std::fs::remove_file(path).unwrap();
        std::fs::remove_file(block_path).unwrap();
    }

    /// A namespace big enough for a one-inode change to be worth a row.
    fn wide_namespace(files: u64) -> Namespace {
        let mut ns = namespace();
        for inode in ns.root + 1..=ns.root + files {
            let mut stats = ns.nodes[&ns.root].stats.clone();
            stats.ino = inode;
            stats.mode = mount_rs_core::S_IFREG | 0o644;
            stats.nlink = 1;
            ns.nodes.insert(
                inode,
                NodeMetadata {
                    stats,
                    data: NodeData::File(mount_rs_core::storage::FileLayout {
                        chunker: ns.default_chunker.clone(),
                        extents: vec![],
                    }),
                },
            );
        }
        ns.next_inode = ns.root + files + 1;
        ns
    }

    fn change_rows(store: &SqliteMetadataStore) -> i64 {
        store
            .0
            .with_unfolded(|connection| {
                connection.query_row(
                    "SELECT count(*) FROM mount_rs_namespace_changes",
                    [],
                    |row| row.get(0),
                )
            })
            .unwrap()
    }

    fn versioning_schema(store: &SqliteMetadataStore) -> i64 {
        store
            .0
            .with_unfolded(|connection| {
                connection.query_row(
                    "SELECT schema_version FROM mount_rs_schema_versions WHERE schema_name=?1",
                    params![VERSION_SCHEMA_NAME],
                    |row| row.get(0),
                )
            })
            .unwrap()
    }

    fn stored_document(store: &SqliteMetadataStore) -> Namespace {
        let json: String = store
            .0
            .with_unfolded(|connection| {
                connection.query_row(
                    "SELECT namespace FROM mount_rs_metadata WHERE id=1",
                    [],
                    |row| row.get(0),
                )
            })
            .unwrap();
        serde_json::from_str(&json).unwrap()
    }

    #[test]
    fn capacity_exhaustion_preserves_the_published_revision_and_its_changes() {
        for wal in [false, true] {
            let pool = SqliteWorkerPool::for_databases(1, 2, wal).unwrap();
            let path = super::super::tests::unique_database_path();
            let store = SqliteMetadataStore::open_with_pool(&path, &pool).unwrap();
            let lease = run(store.acquire_writer("writer", Duration::from_secs(60))).unwrap();
            let mut prior = wide_namespace(64);
            run(store.publish(0, &lease, prior.clone())).unwrap();
            prior.nodes.get_mut(&(prior.root + 1)).unwrap().stats.size = 23;
            run(store.publish(1, &lease, prior.clone())).unwrap();
            assert_eq!(change_rows(&store), 1);
            // Refuse growth on this one connection, without filling the
            // host disk. The replacement must roll back clearing the log.
            store.0.with_unfolded(|connection| {
                connection.execute_batch("PRAGMA max_page_count=1").unwrap();
            });
            let error = run(store.publish(2, &lease, wide_namespace(512))).unwrap_err();
            assert_eq!(change_rows(&store), 1);
            // Even releasing the lease can need space to rewrite the
            // metadata row. Restore capacity before trying to shut down.
            store.0.with_unfolded(|connection| {
                assert!(connection.is_autocommit());
                connection
                    .execute_batch("PRAGMA max_page_count=1000000")
                    .unwrap();
            });
            run(store.release_writer(&lease)).unwrap();
            drop(store);
            let reopened = SqliteMetadataStore::open_with_pool(&path, &pool).unwrap();
            let loaded = run(reopened.load()).unwrap();
            assert_eq!(loaded.revision, 2);
            assert_eq!(loaded.namespace.unwrap().nodes, prior.nodes);
            drop(reopened);
            remove_test_database(&path).unwrap();
            assert!(error.is(ErrorCode::Enospc), "{error}");
        }
    }

    #[test]
    fn pooled_publication_rechecks_revision_and_lease_after_losing_a_lock() {
        let pool = SqliteWorkerPool::new(1).unwrap();
        let other_path = super::super::tests::unique_database_path();
        let other = SqliteBlockStore::open_with_pool(&other_path, &pool).unwrap();
        for action in ["resume", "conflict", "takeover", "cancel"] {
            let path = super::super::tests::unique_database_path();
            let store = SqliteMetadataStore::open_with_pool(&path, &pool).unwrap();
            let lease = run(store.acquire_writer("writer", Duration::from_secs(60))).unwrap();
            let original = wide_namespace(64);
            let mut changed = original.clone();
            changed
                .nodes
                .get_mut(&(changed.root + 1))
                .unwrap()
                .stats
                .size = 23;
            run(store.publish(0, &lease, original.clone())).unwrap();
            let holder = Connection::open(&path).unwrap();
            let sql = if action == "conflict" {
                "BEGIN IMMEDIATE"
            } else {
                // Allow the change-row INSERT, but refuse COMMIT.
                "BEGIN; SELECT * FROM mount_rs_metadata"
            };
            holder.execute_batch(sql).unwrap();
            let mut publish = Box::pin(store.publish(1, &lease, changed.clone()));
            assert!(!poll_once(&mut publish));
            let start = Instant::now();
            run(other.put(b"independent")).unwrap();
            assert!(start.elapsed() < Duration::from_secs(3));
            assert!(!poll_once(&mut publish));
            assert_eq!(change_rows(&store), 0);
            holder.execute_batch("ROLLBACK").unwrap();
            let mut expected = original;
            let revision = match action {
                "resume" => {
                    assert_eq!(run(publish).unwrap(), 2);
                    expected = changed;
                    2
                }
                "conflict" => {
                    run(store.publish(1, &lease, expected.clone())).unwrap();
                    assert!(run(publish).unwrap_err().is(ErrorCode::Eagain));
                    2
                }
                "takeover" => {
                    run(store.release_writer(&lease)).unwrap();
                    run(store.acquire_writer("next", Duration::from_secs(60))).unwrap();
                    assert!(run(publish).unwrap_err().is(ErrorCode::Estale));
                    1
                }
                _ => {
                    drop(publish);
                    1
                }
            };
            drop((holder, store));
            let reopened = SqliteMetadataStore::open(&path).unwrap();
            let loaded = run(reopened.load()).unwrap();
            assert_eq!(loaded.revision, revision);
            assert_eq!(loaded.namespace.unwrap().nodes, expected.nodes);
            drop(reopened);
            remove_test_database(&path).unwrap();
        }
        drop(other);
        remove_test_database(&other_path).unwrap();
    }

    #[test]
    fn a_publication_stores_what_changed_and_every_reader_sees_the_whole() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        let lease = run(store.acquire_writer("writer", Duration::from_secs(60))).unwrap();
        let first = wide_namespace(64);
        assert_eq!(run(store.publish(0, &lease, first.clone())).unwrap(), 1);
        assert_eq!((change_rows(&store), versioning_schema(&store)), (0, 1));

        // Change one inode, remove one, add one, and move a scalar field.
        let mut second = first.clone();
        let (touched, removed, added) = (first.root + 3, first.root + 5, first.root + 100);
        second.nodes.get_mut(&touched).unwrap().stats.size = 77;
        second.nodes.remove(&removed);
        second
            .nodes
            .insert(added, first.nodes[&(first.root + 1)].clone());
        second.next_inode = added + 1;
        assert_eq!(run(store.publish(1, &lease, second.clone())).unwrap(), 2);
        assert_eq!(change_rows(&store), 1);
        // The document is the first publication still; the rows carry the rest.
        assert_eq!(stored_document(&store).nodes, first.nodes);
        // A build that reads the document alone must refuse this database.
        assert!(versioning_schema(&store) > VERSION_SCHEMA_VERSION);

        let mut third = second.clone();
        third.nodes.get_mut(&added).unwrap().stats.size = 9;
        assert_eq!(run(store.publish(2, &lease, third.clone())).unwrap(), 3);
        // The new row carries the other two inodes of the first forward, so
        // the first holds nothing current. It is deleted with others later.
        assert_eq!(change_rows(&store), 2);

        // This store, another connection and a conditional load all see it.
        let same = |loaded: LoadedMetadata| {
            let namespace = loaded.namespace.unwrap();
            assert_eq!(loaded.revision, 3);
            assert_eq!(namespace.nodes, third.nodes);
            assert_eq!(namespace.next_inode, third.next_inode);
        };
        same(run(store.load()).unwrap());
        let reader = SqliteMetadataStore::open(&path).unwrap();
        // Opening leaves the rows to the lease holder, and reads through
        // them.
        assert_eq!(change_rows(&reader), 2);
        assert!(versioning_schema(&reader) > VERSION_SCHEMA_VERSION);
        assert_eq!(stored_document(&reader).nodes, first.nodes);
        same(run(reader.load()).unwrap());
        assert!(run(reader.load_if_changed(3)).unwrap().is_none());
        same(run(reader.load_if_changed(2)).unwrap().unwrap());
        // An operation that reads the namespace column folds them away:
        // plain document, old schema version.
        assert!(run(reader.version_head()).unwrap().is_none());
        assert_eq!((change_rows(&reader), versioning_schema(&reader)), (0, 1));
        assert_eq!(stored_document(&reader).nodes, third.nodes);
        same(run(reader.load()).unwrap());

        // The writer's rows were folded away underneath it, so what it knows
        // of them no longer holds: it stores a whole document, then rows.
        let mut fourth = third.clone();
        fourth.nodes.get_mut(&touched).unwrap().stats.size = 78;
        assert_eq!(run(store.publish(3, &lease, fourth.clone())).unwrap(), 4);
        assert_eq!(change_rows(&store), 0);
        assert_eq!(stored_document(&store).nodes, fourth.nodes);
        let mut fifth = fourth.clone();
        fifth.nodes.get_mut(&touched).unwrap().stats.size = 79;
        assert_eq!(run(store.publish(4, &lease, fifth.clone())).unwrap(), 5);
        assert_eq!(change_rows(&store), 1);
        // A reader that only loads applies the rows and writes nothing.
        let loaded = run(reader.load_if_changed(4)).unwrap().unwrap();
        assert_eq!(loaded.revision, 5);
        assert_eq!(loaded.namespace.unwrap().nodes, fifth.nodes);
        assert_eq!(change_rows(&store), 1);

        // Any operation that reads the namespace column folds first.
        assert!(run(store.version_head()).unwrap().is_none());
        assert_eq!((change_rows(&store), versioning_schema(&store)), (0, 1));
        assert_eq!(stored_document(&store).nodes, fifth.nodes);
        // After which the next publication is a whole document, then rows.
        assert_eq!(run(store.publish(5, &lease, fifth.clone())).unwrap(), 6);
        assert_eq!(change_rows(&store), 0);
        let mut sixth = fifth.clone();
        sixth.nodes.remove(&touched);
        assert_eq!(run(store.publish(6, &lease, sixth.clone())).unwrap(), 7);
        assert_eq!(change_rows(&store), 1);
        drop(store);
        drop(reader);
        let reopened = SqliteMetadataStore::open(&path).unwrap();
        let loaded = run(reopened.load()).unwrap();
        assert_eq!(loaded.revision, 7);
        assert_eq!(loaded.namespace.unwrap().nodes, sixth.nodes);
        drop(reopened);
        std::fs::remove_file(path).unwrap();
    }

    /// What another connection can see of the namespace as stored: the
    /// document, the rows, the schema version and the lease.
    fn stored_state(store: &SqliteMetadataStore) -> (String, Vec<(i64, String)>, i64, String) {
        store.0.with_unfolded(|connection| {
            let (document, lease): (String, String) = connection
                .query_row(
                    "SELECT namespace, owner || '/' || fence || '/' || expires
                     FROM mount_rs_metadata WHERE id=1",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .unwrap();
            let rows = connection
                .prepare("SELECT revision, changes FROM mount_rs_namespace_changes ORDER BY 1")
                .unwrap()
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            let version = connection
                .query_row(
                    "SELECT schema_version FROM mount_rs_schema_versions WHERE schema_name=?1",
                    params![VERSION_SCHEMA_NAME],
                    |row| row.get(0),
                )
                .unwrap();
            (document, rows, version, lease)
        })
    }

    /// SQLite's count of commits by other connections that changed the
    /// database file, as this store's connection sees it.
    fn data_version(store: &SqliteMetadataStore) -> i64 {
        store
            .0
            .with_unfolded(|connection| {
                connection.query_row("PRAGMA data_version", [], |row| row.get(0))
            })
            .unwrap()
    }

    /// A standby opens the store and tries the lease while the owner holds
    /// it. Only the holder writes the namespace, so the attempt must not
    /// fold the owner's change rows into the document, or write at all.
    #[test]
    fn an_open_that_finds_the_lease_held_leaves_the_change_rows_untouched() {
        let path = super::super::tests::unique_database_path();
        let owner = SqliteMetadataStore::open(&path).unwrap();
        let lease = run(owner.acquire_writer("owner", Duration::from_secs(60))).unwrap();
        let first = wide_namespace(64);
        run(owner.publish(0, &lease, first.clone())).unwrap();
        let mut second = first.clone();
        second.nodes.get_mut(&(first.root + 3)).unwrap().stats.size = 77;
        run(owner.publish(1, &lease, second.clone())).unwrap();
        let mut third = second.clone();
        third.nodes.get_mut(&(first.root + 4)).unwrap().stats.size = 9;
        run(owner.publish(2, &lease, third.clone())).unwrap();
        let before = stored_state(&owner);
        assert_eq!(before.1.len(), 2);
        assert!(before.2 > VERSION_SCHEMA_VERSION);
        let commits = data_version(&owner);

        for _ in 0..3 {
            let standby = SqliteMetadataStore::open(&path).unwrap();
            assert_eq!(standby.volume_id(), owner.volume_id());
            assert!(
                run(standby.acquire_writer("standby", Duration::from_secs(60)))
                    .unwrap_err()
                    .is(ErrorCode::Eagain)
            );
            // It reads the current namespace through the rows.
            let loaded = run(standby.load()).unwrap();
            assert_eq!(loaded.revision, 3);
            assert_eq!(loaded.namespace.unwrap().nodes, third.nodes);
        }
        assert_eq!(stored_state(&owner), before);
        assert_eq!(
            data_version(&owner),
            commits,
            "a refused open committed a change to the metadata file"
        );

        // The owner's next publication is one more row, not the whole
        // document again, which it would be had the rows been folded away.
        let mut fourth = third.clone();
        fourth.nodes.get_mut(&(first.root + 5)).unwrap().stats.size = 5;
        assert_eq!(run(owner.publish(3, &lease, fourth.clone())).unwrap(), 4);
        assert_eq!(change_rows(&owner), 3);
        assert_eq!(stored_document(&owner).nodes, first.nodes);

        // Taking the lease is what folds: the successor starts from a plain
        // document at the owner's last revision and adds rows of its own.
        run(owner.release_writer(&lease)).unwrap();
        let successor = SqliteMetadataStore::open(&path).unwrap();
        assert_eq!(change_rows(&successor), 3);
        let taken = run(successor.acquire_writer("standby", Duration::from_secs(60))).unwrap();
        assert_eq!(taken.fence, lease.fence + 1);
        assert_eq!(
            (change_rows(&successor), versioning_schema(&successor)),
            (0, 1)
        );
        assert_eq!(stored_document(&successor).nodes, fourth.nodes);
        let loaded = run(successor.load()).unwrap();
        assert_eq!(loaded.revision, 4);
        assert_eq!(loaded.namespace.unwrap().nodes, fourth.nodes);
        let mut fifth = fourth.clone();
        fifth.nodes.get_mut(&(first.root + 6)).unwrap().stats.size = 6;
        assert_eq!(run(successor.publish(4, &taken, fifth.clone())).unwrap(), 5);
        // The old owner's lease is fenced off as before.
        assert!(
            run(owner.publish(4, &lease, fifth.clone()))
                .unwrap_err()
                .is(ErrorCode::Estale)
        );
        drop((owner, successor));
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn change_rows_keep_the_publication_fences_and_fail_closed() {
        let store = SqliteMetadataStore::in_memory().unwrap();
        let lease = run(store.acquire_writer("writer", Duration::from_secs(60))).unwrap();
        let first = wide_namespace(64);
        run(store.publish(0, &lease, first.clone())).unwrap();
        let mut second = first.clone();
        second.nodes.get_mut(&(first.root + 1)).unwrap().stats.size = 1;
        run(store.publish(1, &lease, second.clone())).unwrap();
        assert_eq!(change_rows(&store), 1);

        // A wrong revision and a lost lease are told apart as before, and
        // neither leaves a row behind.
        let mut third = second.clone();
        third.nodes.get_mut(&(first.root + 2)).unwrap().stats.size = 2;
        assert!(
            run(store.publish(1, &lease, third.clone()))
                .unwrap_err()
                .is(ErrorCode::Eagain)
        );
        let stale_lease = WriterLease {
            fence: lease.fence + 1,
            ..lease.clone()
        };
        run(store.load()).unwrap();
        assert!(
            run(store.publish(2, &stale_lease, third.clone()))
                .unwrap_err()
                .is(ErrorCode::Estale)
        );
        assert_eq!(change_rows(&store), 1);
        assert_eq!(run(store.load()).unwrap().revision, 2);

        // Nothing may replace the document underneath the rows.
        let replaced = store.0.with_unfolded(|connection| {
            connection.execute(
                "UPDATE mount_rs_metadata SET revision=3, namespace='{}' WHERE id=1",
                [],
            )
        });
        assert!(replaced.unwrap_err().to_string().contains("not folded"));
        assert_eq!(run(store.load()).unwrap().revision, 2);

        // A whole-document publication by this writer replaces the rows.
        let small = namespace();
        run(store.publish(2, &lease, small.clone())).unwrap();
        assert_eq!((change_rows(&store), versioning_schema(&store)), (0, 1));
        assert_eq!(stored_document(&store).nodes, small.nodes);

        // A row that does not come after the stored document is refused,
        // not applied.
        run(store.publish(3, &lease, first.clone())).unwrap();
        run(store.publish(4, &lease, second.clone())).unwrap();
        assert_eq!(change_rows(&store), 1);
        store
            .0
            .with_unfolded(|connection| {
                connection.execute(
                    "INSERT INTO mount_rs_namespace_changes(revision, changes)
                 SELECT 1, changes FROM mount_rs_namespace_changes",
                    [],
                )
            })
            .unwrap();
        assert!(run(store.load()).unwrap_err().is(ErrorCode::Enotsup));
        assert!(
            run(store.version_head())
                .unwrap_err()
                .is(ErrorCode::Enotsup)
        );
    }

    #[test]
    fn the_rows_stay_bounded_and_the_document_is_never_written_again() {
        let store = SqliteMetadataStore::in_memory().unwrap();
        let lease = run(store.acquire_writer("writer", Duration::from_secs(60))).unwrap();
        let first = wide_namespace(512);
        let mut current = first.clone();
        run(store.publish(0, &lease, current.clone())).unwrap();
        // Every file rewritten many times over: a row for each file's newest
        // state, and the superseded ones waiting to be deleted together.
        let mut revision = 1;
        let mut most = 0;
        while revision < 6000_u64 {
            let inode = current.root + 1 + (revision * 7) % 512;
            current.nodes.get_mut(&inode).unwrap().stats.size = revision;
            run(store.publish(revision, &lease, current.clone())).unwrap();
            revision += 1;
            most = most.max(change_rows(&store));
        }
        assert!((512..=530).contains(&most), "most={most}");
        assert_eq!(stored_document(&store).nodes, first.nodes);
        let loaded = run(store.load()).unwrap();
        assert_eq!(loaded.revision, revision);
        assert_eq!(loaded.namespace.unwrap().nodes, current.nodes);

        // Files created and removed. A removed file the document never had
        // needs no row once nothing older mentions it, so these leave
        // nothing behind either.
        let template = current.nodes[&(current.root + 1)].clone();
        let mut most = 0;
        for _ in 0..6000 {
            let inode = current.next_inode;
            current.nodes.insert(inode, template.clone());
            current.nodes.remove(&(inode - 1));
            current.next_inode = inode + 1;
            run(store.publish(revision, &lease, current.clone())).unwrap();
            revision += 1;
            most = most.max(change_rows(&store));
        }
        assert!((512..=540).contains(&most), "most={most}");
        assert_eq!(stored_document(&store).nodes, first.nodes);
        let loaded = run(store.load()).unwrap();
        assert_eq!(loaded.revision, revision);
        assert_eq!(loaded.namespace.unwrap().nodes, current.nodes);
        // The rows left are the ones accounted for here: after a load, which
        // counts them afresh, publications carry on the same.
        for _ in 0..600 {
            let inode = current.root + 1 + revision % 500;
            current.nodes.get_mut(&inode).unwrap().stats.size = revision;
            run(store.publish(revision, &lease, current.clone())).unwrap();
            revision += 1;
        }
        assert!(change_rows(&store) <= 540);
        let loaded = run(store.load()).unwrap();
        assert_eq!(loaded.namespace.unwrap().nodes, current.nodes);

        // A small volume stays in the plain single-document form.
        let small = SqliteMetadataStore::in_memory().unwrap();
        let lease = run(small.acquire_writer("writer", Duration::from_secs(60))).unwrap();
        let mut current = wide_namespace(2);
        for revision in 0..8_u64 {
            current
                .nodes
                .get_mut(&(current.root + 1))
                .unwrap()
                .stats
                .size = revision;
            run(small.publish(revision, &lease, current.clone())).unwrap();
            assert_eq!(change_rows(&small), 0);
            assert_eq!(stored_document(&small).nodes, current.nodes);
        }
    }

    #[test]
    fn concurrent_puts_each_get_their_own_block() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteBlockStore::open(&path).unwrap();
        let (writers, each) = (8_u8, 40_u8);
        let stored: Vec<(BlockId, Vec<u8>)> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..writers)
                .map(|writer| {
                    let store = store.clone();
                    scope.spawn(move || {
                        (0..each)
                            .map(|block| {
                                let bytes = vec![writer, block, 7];
                                // A put that waits for a commit is pending meanwhile.
                                let id = futures_lite::future::block_on(store.put(&bytes));
                                (id.unwrap(), bytes)
                            })
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            handles
                .into_iter()
                .flat_map(|handle| handle.join().unwrap())
                .collect()
        });
        let total = usize::from(writers) * usize::from(each);
        assert_eq!(stored.len(), total);
        let ids: BTreeSet<&String> = stored.iter().map(|(id, _)| &id.0).collect();
        assert_eq!(ids.len(), total);
        for (id, bytes) in &stored {
            assert_eq!(&run(store.get(id)).unwrap(), bytes);
        }
        assert!(store.1.queued.is_empty());
        let rows: i64 = store.0.with(|connection| {
            connection
                .query_row("SELECT count(*) FROM mount_rs_blocks", [], |row| row.get(0))
                .unwrap()
        });
        assert_eq!(rows, total as i64);
        drop(store);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_read_runs_ahead_of_queued_puts_and_sees_acknowledged_ones() {
        use std::sync::atomic::AtomicU8;
        // 0: no commit yet. 1: the read was answered before the commit.
        // 2: the commit gave up waiting for the read.
        static READ_ANSWERED: AtomicBool = AtomicBool::new(false);
        static COMMIT_SAW: AtomicU8 = AtomicU8::new(0);
        unsafe extern "C" fn before_commit(_: *mut std::ffi::c_void) -> i32 {
            let started = Instant::now();
            while !READ_ANSWERED.load(Ordering::SeqCst) {
                if started.elapsed() > Duration::from_secs(10) {
                    COMMIT_SAW.store(2, Ordering::SeqCst);
                    return 0;
                }
                thread::yield_now();
            }
            COMMIT_SAW.store(1, Ordering::SeqCst);
            0
        }
        let path = super::super::tests::unique_database_path();
        let store = SqliteBlockStore::open(&path).unwrap();
        let known = run(store.put(b"known")).unwrap();
        store.0.with(|connection| unsafe {
            rusqlite::ffi::sqlite3_commit_hook(
                connection.handle(),
                Some(before_commit),
                std::ptr::null_mut(),
            );
        });

        // A put is queued behind a job that is running, and then a read
        // arrives. The read is answered before the put's commit starts.
        let release = hold_connection(&store.0);
        let writer = {
            let store = store.clone();
            thread::spawn(move || futures_lite::future::block_on(store.put(b"queued")))
        };
        while store.1.queued.is_empty() {
            thread::yield_now();
        }
        thread::sleep(Duration::from_millis(20));
        let readers: Vec<_> = [known.clone(), BlockId("missing".into())]
            .into_iter()
            .map(|id| {
                let store = store.clone();
                thread::spawn(move || futures_lite::future::block_on(store.get(&id)))
            })
            .collect();
        thread::sleep(Duration::from_millis(20));
        release.send(()).unwrap();
        let mut answers: Vec<_> = readers
            .into_iter()
            .map(|reader| reader.join().unwrap())
            .collect();
        READ_ANSWERED.store(true, Ordering::SeqCst);
        assert_eq!(answers.remove(0).unwrap(), b"known");
        assert_eq!(answers.remove(0).unwrap_err().code, ErrorCode::Enoent);
        let queued = writer.join().unwrap().unwrap();
        assert_eq!(COMMIT_SAW.load(Ordering::SeqCst), 1);
        store.0.with(|connection| unsafe {
            rusqlite::ffi::sqlite3_commit_hook(connection.handle(), None, std::ptr::null_mut());
        });
        // A read sent after a put was acknowledged sees the block.
        assert_eq!(run(store.get(&queued)).unwrap(), b"queued");

        // Readers and writers together: every read sees a whole block, and
        // every put is readable as soon as it is acknowledged.
        let stored: Vec<(BlockId, Vec<u8>)> = (0..32_u8)
            .map(|block| {
                let bytes = vec![block; 64];
                (run(store.put(&bytes)).unwrap(), bytes)
            })
            .collect();
        std::thread::scope(|scope| {
            for writer in 0..4_u8 {
                let store = store.clone();
                scope.spawn(move || {
                    for block in 0..40_u8 {
                        let bytes = [writer, block, 3];
                        let id = futures_lite::future::block_on(store.put(&bytes)).unwrap();
                        let read = futures_lite::future::block_on(store.get(&id)).unwrap();
                        assert_eq!(read, bytes);
                    }
                });
            }
            for reader in 0..4_usize {
                let (store, stored) = (store.clone(), &stored);
                scope.spawn(move || {
                    for step in 0..200_usize {
                        let (id, bytes) = &stored[(reader * 7 + step) % stored.len()];
                        let read = futures_lite::future::block_on(store.get(id)).unwrap();
                        assert_eq!(&read, bytes);
                    }
                });
            }
        });
        assert!(store.1.queued.is_empty());
        drop(store);
        std::fs::remove_file(path).unwrap();
    }

    fn block_rows(store: &SqliteBlockStore) -> Vec<Vec<u8>> {
        store.0.with(|connection| {
            let mut statement = connection
                .prepare("SELECT bytes FROM mount_rs_blocks ORDER BY bytes")
                .unwrap();
            statement
                .query_map([], |row| row.get(0))
                .unwrap()
                .map(|row| row.unwrap())
                .collect()
        })
    }

    /// Starts one put per payload while the connection is held, so that
    /// all of them are queued for the same transaction, and returns once
    /// they are.
    fn queue_puts(
        store: &SqliteBlockStore,
        payloads: &[Vec<u8>],
    ) -> Vec<thread::JoinHandle<Result<BlockId>>> {
        let puts = payloads
            .iter()
            .map(|bytes| {
                let (store, bytes) = (store.clone(), bytes.clone());
                thread::spawn(move || futures_lite::future::block_on(store.put(&bytes)))
            })
            .collect();
        while store.1.queued.len() < payloads.len() {
            thread::yield_now();
        }
        puts
    }

    #[test]
    fn read_turns_follow_demand_and_stay_bounded_after_a_slow_commit() {
        let commit = Duration::from_micros(400);
        let hints = PutHints::after_commit(commit, 2, 2, false);
        assert_eq!(hints.gather_reads, Duration::from_micros(100));
        assert_eq!(hints.gather_puts, Duration::from_micros(100));
        let hints = PutHints::after_commit(commit, 32, 16, false);
        assert_eq!(hints.gather_reads, Duration::from_micros(800));
        let full = PutHints::after_commit(commit, 32, 16, true);
        assert_eq!(full.gather_reads, Duration::from_micros(300));
        let slow = PutHints::after_commit(Duration::MAX, 64, 32, false);
        assert_eq!(slow.gather_puts, Duration::from_micros(250));
        assert_eq!(slow.gather_reads, Duration::from_micros(1250));
        let full = PutHints::after_commit(Duration::MAX, 64, 32, true);
        assert_eq!(full.gather_reads, Duration::from_micros(875));
        let single = PutHints::after_commit(Duration::MAX, 32, 1, true);
        assert!(single.gather_reads.is_zero());
    }

    #[test]
    fn read_pressure_bounds_a_commit_and_leaves_the_rest_for_their_jobs() {
        for (read, retry, bytes, count, expected) in [
            (false, false, 1, MIXED_PUT_BLOCKS + 1, MIXED_PUT_BLOCKS + 1),
            (true, false, 1, MIXED_PUT_BLOCKS + 1, MIXED_PUT_BLOCKS),
            (true, false, MIXED_PUT_BYTES / 2, 4, 2),
            (true, false, MIXED_PUT_BYTES + 1, 2, 1),
            (false, true, 1, 4, 1),
        ] {
            let store = SqliteBlockStore::in_memory().unwrap();
            // A read that finished before the puts must not split them.
            let missing = BlockId("missing".into());
            assert_eq!(
                run(store.get(&missing)).unwrap_err().code,
                ErrorCode::Enoent
            );
            let release = hold_connection(&store.0);
            let payloads: Vec<_> = (0..count).map(|i| vec![i as u8; bytes]).collect();
            let mut puts = payloads.iter().map(|data| {
                let mut put = Box::pin(store.put_queued(data.clone(), retry));
                assert!(!poll_once(&mut put));
                put
            });
            // Inspect the rows between the first and second jobs. All
            // puts are in the shared queue before the first job starts.
            let first = puts.next().unwrap();
            let committed = store.0.owner.run(|state| {
                state
                    .connection
                    .query_row("SELECT count(*) FROM mount_rs_blocks", [], |r| {
                        r.get::<_, usize>(0)
                    })
                    .unwrap()
            });
            let rest: Vec<_> = puts.collect();
            // The first commit has no previous timing sample. A priority
            // read should still count even with a zero gathering interval.
            let mut priority = Box::pin(store.get(&missing));
            if read {
                assert!(!poll_once(&mut priority));
            }
            release.send(()).unwrap();
            if read {
                assert_eq!(run(priority).unwrap_err().code, ErrorCode::Enoent);
            }
            assert_eq!(run(committed).unwrap(), expected);
            for put in std::iter::once(first).chain(rest) {
                assert!(matches!(run(put).unwrap(), PutOutcome::Stored(_)));
            }
            assert_eq!(block_rows(&store), payloads);
        }
    }

    #[test]
    fn grouped_puts_keep_distinct_ids_and_are_visible_without_a_flush_job() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteBlockStore::open(&path).unwrap();
        assert!(store.put_includes_flush_barrier());
        let reader = SqliteBlockStore::open(&path).unwrap();
        let payloads: Vec<_> = (0..16).map(|byte| vec![byte; 16384]).collect();
        let release = hold_connection(&store.0);
        let puts = queue_puts(&store, &payloads);
        release.send(()).unwrap();
        let ids: Vec<_> = puts
            .into_iter()
            .map(|put| put.join().unwrap().unwrap())
            .collect();
        assert_eq!(ids.iter().collect::<BTreeSet<_>>().len(), payloads.len());
        for (id, bytes) in ids.iter().zip(&payloads) {
            assert_eq!(id.0.len(), 64);
            assert!(
                id.0.bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
            );
            assert_eq!(&id.0[..4], &ids[0].0[..4]);
            assert_eq!(&run(reader.get(id)).unwrap(), bytes);
        }
        // Explicit sync must still reach the connection and detect errors.
        store
            .0
            .with(|connection| connection.execute_batch("BEGIN").unwrap());
        assert_eq!(run(store.flush()).unwrap_err().code, ErrorCode::Eio);
        store
            .0
            .with(|connection| connection.execute_batch("ROLLBACK").unwrap());
        run(store.flush()).unwrap();
        drop(reader);
        drop(store);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn capacity_exhaustion_fails_the_entire_batch_and_leaves_the_worker_usable() {
        for wal in [false, true] {
            let pool = SqliteWorkerPool::for_databases(1, 2, wal).unwrap();
            let path = super::super::tests::unique_database_path();
            let other_path = path.with_extension("other.db");
            let store = SqliteBlockStore::open_with_pool(&path, &pool).unwrap();
            let other = SqliteBlockStore::open_with_pool(&other_path, &pool).unwrap();
            let old = run(store.put(b"saved")).unwrap();
            store
                .0
                .with(|db| db.execute_batch("PRAGMA max_page_count=1"))
                .unwrap();
            let release = hold_connection(&store.0);
            // Queue the large write last so the transaction must undo
            // earlier inserts if it runs out of space.
            let large = vec![7; 128 * 1024];
            let mut puts: Vec<_> = (0..31).map(|_| Box::pin(store.put(b"tiny"))).collect();
            puts.push(Box::pin(store.put(&large)));
            for put in &mut puts {
                assert!(!poll_once(put));
            }
            release.send(()).unwrap();
            let errors: Vec<_> = puts.into_iter().map(|put| run(put).unwrap_err()).collect();
            assert_eq!(block_rows(&store), [b"saved".to_vec()]);
            assert_eq!(run(store.get(&old)).unwrap(), b"saved");
            let independent = run(other.put(&large)).unwrap();
            assert_eq!(run(other.get(&independent)).unwrap(), large);
            store.0.with(|db| {
                assert!(db.is_autocommit());
                db.execute_batch("PRAGMA max_page_count=1000000").unwrap();
            });
            let new = run(store.put(&large)).unwrap();
            drop((store, other));
            let reopened = SqliteBlockStore::open_with_pool(&path, &pool).unwrap();
            assert_eq!(run(reopened.get(&old)).unwrap(), b"saved");
            assert_eq!(run(reopened.get(&new)).unwrap(), large);
            assert_eq!(block_rows(&reopened).len(), 2);
            drop(reopened);
            remove_test_database(&path).unwrap();
            remove_test_database(&other_path).unwrap();
            for error in errors {
                assert!(error.is(ErrorCode::Enospc), "{error}");
            }
        }
    }

    #[test]
    fn a_shared_commit_that_fails_acknowledges_no_put_and_stores_nothing() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteBlockStore::open(&path).unwrap();
        // A trigger can use SQLite's wording. It is still a constraint
        // failure, not an exhausted disk or a reason to retry.
        store.0.with(|connection| {
            connection
                .execute_batch(
                    "CREATE TRIGGER refuse_bad BEFORE INSERT ON mount_rs_blocks
                     WHEN NEW.bytes = x'626164'
                     BEGIN SELECT RAISE(ABORT, 'database or disk is full'); END",
                )
                .unwrap()
        });
        for round in 0..20_u8 {
            // The refused block is somewhere in the middle of the group.
            let mut payloads: Vec<Vec<u8>> = (0..8_u8).map(|put| vec![round, put, 1]).collect();
            payloads.insert(usize::from(round % 9), b"bad".to_vec());
            let release = hold_connection(&store.0);
            let puts = queue_puts(&store, &payloads);
            release.send(()).unwrap();
            for put in puts {
                let error = put.join().unwrap().unwrap_err();
                assert!(
                    error.to_string().contains("database or disk is full"),
                    "{error}"
                );
                assert_eq!(error.code, ErrorCode::Eio);
            }
            assert!(block_rows(&store).is_empty());
            assert!(store.0.with(|connection| connection.is_autocommit()));
        }
        // The connection is not left unusable.
        let id = run(store.put(b"good")).unwrap();
        assert_eq!(run(store.get(&id)).unwrap(), b"good");
        drop(store);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn puts_refused_as_busy_are_retried_alone_and_each_is_stored_once() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteBlockStore::open(&path).unwrap();
        store
            .0
            .with(|connection| connection.busy_timeout(Duration::from_millis(5)))
            .unwrap();
        let other = Connection::open(&path).unwrap();
        let payloads: Vec<Vec<u8>> = (0..8_u8).map(|put| vec![put, 2]).collect();

        // Another writer keeps the shared transaction from starting. None
        // of its puts is acknowledged while that lasts.
        other.execute_batch("BEGIN IMMEDIATE").unwrap();
        let release = hold_connection(&store.0);
        let puts = queue_puts(&store, &payloads);
        release.send(()).unwrap();
        thread::sleep(Duration::from_millis(60));
        assert!(puts.iter().all(|put| !put.is_finished()));
        // The connection is not held between attempts: a read is answered.
        assert_eq!(
            run(store.get(&BlockId("missing".into()))).unwrap_err().code,
            ErrorCode::Enoent
        );
        other.execute_batch("COMMIT").unwrap();
        let ids: BTreeSet<String> = puts
            .into_iter()
            .map(|put| put.join().unwrap().unwrap().0)
            .collect();
        assert_eq!(ids.len(), payloads.len());
        assert_eq!(block_rows(&store), payloads);

        // A writer that never lets go: the put fails with the bounded-retry
        // error and nothing is stored.
        other.execute_batch("BEGIN IMMEDIATE").unwrap();
        let error = run(store.put(b"never")).unwrap_err();
        assert_eq!(error.code, ErrorCode::Eagain);
        assert!(
            error
                .to_string()
                .contains("SQLite block writer remained busy after bounded retries"),
            "{error}"
        );
        other.execute_batch("ROLLBACK").unwrap();
        assert_eq!(block_rows(&store), payloads);
        assert!(store.1.queued.is_empty());
        drop((store, other));
        std::fs::remove_file(path).unwrap();
    }

    /// Keeps the connection's thread busy until the returned sender is
    /// used, so that jobs sent meanwhile stay queued.
    fn hold_connection(database: &Database) -> std::sync::mpsc::Sender<()> {
        let (release, held) = std::sync::mpsc::channel::<()>();
        let (started, wait_started) = std::sync::mpsc::channel();
        drop(database.owner.run(move |_| {
            started.send(()).unwrap();
            let _ = held.recv();
        }));
        wait_started.recv().unwrap();
        release
    }

    fn poll_once<T>(future: &mut std::pin::Pin<Box<impl Future<Output = T>>>) -> bool {
        use std::task::{Context, Waker};
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_ready()
    }

    #[test]
    fn a_publication_whose_caller_gave_up_is_still_stored_whole() {
        let store = SqliteMetadataStore::in_memory().unwrap();
        let lease = run(store.acquire_writer("writer", Duration::from_secs(60))).unwrap();
        let release = hold_connection(&store.0);
        let mut publication = Box::pin(store.publish(0, &lease, namespace()));
        assert!(!poll_once(&mut publication));
        // Cancelled while its job is queued.
        drop(publication);
        release.send(()).unwrap();
        let loaded = run(store.load()).unwrap();
        assert_eq!(loaded.revision, 1);
        assert!(loaded.namespace.is_some());
        // The copy kept for comparison follows what was stored: the next
        // publication is accepted at the revision the abandoned one made.
        assert!(
            run(store.publish(0, &lease, namespace()))
                .unwrap_err()
                .is(ErrorCode::Eagain)
        );
        assert_eq!(run(store.publish(1, &lease, namespace())).unwrap(), 2);
        assert_eq!(run(store.load()).unwrap().revision, 2);
    }

    #[test]
    fn a_put_whose_caller_gave_up_is_stored_once_with_the_puts_queued_beside_it() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteBlockStore::open(&path).unwrap();
        // The first put is queued behind a held connection, and a second
        // joins it.
        let release = hold_connection(&store.0);
        let mut first = Box::pin(store.put(b"first"));
        assert!(!poll_once(&mut first));
        let second = {
            let store = store.clone();
            thread::spawn(move || futures_lite::future::block_on(store.put(b"second")))
        };
        while store.1.queued.len() < 2 {
            thread::yield_now();
        }
        // The first gives up. Its block is still queued, and the job it
        // sent stores both blocks; the second put's job finds nothing left.
        drop(first);
        release.send(()).unwrap();
        let second = second.join().unwrap().unwrap();
        assert_eq!(run(store.get(&second)).unwrap(), b"second");
        assert_eq!(block_rows(&store), [b"first".to_vec(), b"second".to_vec()]);
        drop(store);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn puts_queued_when_the_connection_is_poisoned_fail_instead_of_hanging() {
        let store = SqliteBlockStore::in_memory().unwrap();
        let release = hold_connection(&store.0);
        // A job that panics is queued first, and puts behind it: their jobs
        // are never run.
        drop(store.0.owner.run(|_| panic!("injected job panic")));
        let puts = queue_puts(&store, &[vec![1], vec![2], vec![3]]);
        release.send(()).unwrap();
        let poisoned = backend_error("SQLite storage lock poisoned").to_string();
        for put in puts {
            assert_eq!(put.join().unwrap().unwrap_err().to_string(), poisoned);
        }
        // Nor is a put that arrives afterwards left waiting.
        assert_eq!(run(store.put(&[4])).unwrap_err().to_string(), poisoned);
        assert!(store.1.queued.is_empty());
    }

    #[test]
    fn a_panic_on_the_connection_fails_later_operations_instead_of_hanging_them() {
        let metadata = SqliteMetadataStore::in_memory().unwrap();
        let blocks = SqliteBlockStore::in_memory().unwrap();
        for database in [&metadata.0, &blocks.0] {
            assert!(
                database
                    .owner
                    .run_blocking(|_| panic!("injected job panic"))
                    .is_err()
            );
        }
        let poisoned = backend_error("SQLite storage lock poisoned").to_string();
        assert_eq!(run(metadata.load()).unwrap_err().to_string(), poisoned);
        assert_eq!(
            run(metadata.acquire_writer("writer", Duration::from_secs(60)))
                .unwrap_err()
                .to_string(),
            poisoned
        );
        assert_eq!(
            run(MetadataStore::flush(&metadata))
                .unwrap_err()
                .to_string(),
            poisoned
        );
        assert_eq!(run(blocks.put(b"block")).unwrap_err().to_string(), poisoned);
        assert_eq!(
            run(blocks.get(&BlockId("missing".into())))
                .unwrap_err()
                .to_string(),
            poisoned
        );
        // Dropping a poisoned store still ends its thread.
        drop((metadata, blocks));
    }

    #[test]
    fn dropping_the_last_store_handle_closes_the_database_file() {
        let path = super::super::tests::unique_database_path();
        let store = SqliteMetadataStore::open(&path).unwrap();
        store.0.with(|connection| {
            let journal: String = connection
                .query_row("PRAGMA journal_mode=WAL", [], |row| row.get(0))
                .unwrap();
            assert_eq!(journal, "wal");
        });
        let lease = run(store.acquire_writer("writer", Duration::from_secs(60))).unwrap();
        let clone = store.clone();
        // An operation nobody waits for is still finished before the close.
        let mut abandoned = Box::pin(clone.publish(0, &lease, namespace()));
        assert!(!poll_once(&mut abandoned));
        drop(abandoned);
        drop(clone);
        let mut wal = path.clone().into_os_string();
        wal.push("-wal");
        assert!(Path::new(&wal).exists());
        drop(store);
        // The last connection to a WAL database removes the WAL as it
        // closes, so the close has finished by now.
        assert!(!Path::new(&wal).exists());
        let reopened = SqliteMetadataStore::open(&path).unwrap();
        assert_eq!(run(reopened.load()).unwrap().revision, 1);
        drop(reopened);
        std::fs::remove_file(path).unwrap();
    }
}
