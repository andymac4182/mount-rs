//! Rooted host-filesystem driver.
//!
//! This is the Rust counterpart of mountx's `node:fs` driver. Every virtual
//! path is walked component by component below the configured root. Symlinks
//! are followed only after their target has been rewritten back into that
//! virtual root, so an absolute or relative host symlink cannot escape it.
//!
//! Resolution and the final host syscall intentionally remain separate, just
//! like the upstream implementation: a component can still be renamed between
//! the walk and the syscall. Closing that race portably would require
//! descriptor-relative walking and platform-specific handling (`openat2` is
//! Linux-only). This implementation is not a sandbox against concurrent host
//! namespace changes.

mod blocks;
pub use blocks::{LOCAL_MAX_BLOCK_BYTES, LocalBlockStore, LocalWriteBudget};
pub use mount_rs_block_cache::{
    DiskCacheBudget, DiskCacheLayout, DiskCacheStats, DiskCachedBlockStore,
};

use arc_swap::ArcSwapOption;
use mount_rs_core::drain_gate::{DrainGate, OwnedDrainExclusive, OwnedDrainShared};
use std::collections::{HashMap, VecDeque};
#[cfg(not(windows))]
use std::fs::Metadata;
use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};

use async_trait::async_trait;
use mount_rs_core::path::{normalize_path, split_path};
use mount_rs_core::{
    Capabilities, DirEntry, ErrorCode, FileHandle, FileType as CoreFileType, FsDriver, FsError,
    MkdirOptions, OpenFlags, Result, Stats, StatsFs,
};

#[cfg(unix)]
use std::ffi::CString;
#[cfg(unix)]
use std::os::unix::ffi::OsStrExt;
#[cfg(unix)]
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
#[cfg(unix)]
use std::os::unix::io::{AsRawFd, FromRawFd};

const MAX_SYMLINK_DEPTH: usize = 40;

#[cfg(windows)]
mod windows;

/// Windows requires a file/directory bit even for a dangling symbolic link.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostSymlinkType {
    File,
    Directory,
}

/// Options for [`HostFs`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HostFsOptions {
    /// Report the filesystem as read-only without enforcing it locally.
    pub read_only: bool,
}

/// A host filesystem rooted at one directory.
#[derive(Clone)]
pub struct HostFs {
    root: Arc<PathBuf>,
    options: HostFsOptions,
}

/// Alias useful to callers that name drivers by their role.
pub type HostFsDriver = HostFs;

impl HostFs {
    /// Create a driver rooted at `root` with default options.
    ///
    /// The root is made absolute lexically, matching Node's `resolve()`
    /// behavior. Construction does not require the directory to exist; the
    /// first host operation then returns the corresponding filesystem error.
    pub fn new(root: impl AsRef<Path>) -> Self {
        Self::with_options(root, HostFsOptions::default())
    }

    /// Create a driver with explicit reporting options.
    pub fn with_options(root: impl AsRef<Path>, options: HostFsOptions) -> Self {
        let root = lexical_absolute(root.as_ref());
        Self {
            root: Arc::new(root),
            options,
        }
    }

    /// The host directory used as the virtual `/`.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// The options with which this driver was created.
    pub const fn options(&self) -> HostFsOptions {
        self.options
    }

    /// Create a symlink with an optional Windows type hint. With no hint,
    /// infer the host target's type like Node; a missing target means file.
    /// The portable FsDriver method has no type parameter and uses inference.
    pub async fn symlink_with_type(
        &self,
        target: &str,
        path: &str,
        kind: Option<HostSymlinkType>,
    ) -> Result<()> {
        let real = self.secure(path, false, "symlink").await?;
        let error_path = real.clone();
        let target = target.to_owned();
        let target_error = target.clone();
        #[cfg(windows)]
        let root = self.root.as_ref().clone();
        run_blocking(move || {
            #[cfg(unix)]
            let result = {
                let _ = kind;
                std::os::unix::fs::symlink(&target, &real)
            };
            #[cfg(windows)]
            let result = {
                let directory = kind
                    .map(|kind| kind == HostSymlinkType::Directory)
                    .unwrap_or_else(|| windows_symlink_target_is_directory(&root, &real, &target));
                windows::symlink(&target, &real, directory)
            };
            #[cfg(not(any(unix, windows)))]
            let result = {
                let _ = kind;
                Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "host symlink unavailable",
                ))
            };
            result.map_err(|error| {
                fs_error_from_io_with_dest(error, "symlink", target_error, path_string(&error_path))
            })
        })
        .await
    }

    async fn secure(&self, path: &str, follow: bool, syscall: &'static str) -> Result<PathBuf> {
        let mut seen = HashMap::new();
        self.secure_with_memo(path, follow, syscall, &mut seen)
            .await
    }

    async fn secure_with_memo(
        &self,
        path: &str,
        follow: bool,
        syscall: &'static str,
        seen: &mut HashMap<PathBuf, ComponentKind>,
    ) -> Result<PathBuf> {
        let virtual_path = normalize_path(path);
        let mut pending = VecDeque::from(split_path(&virtual_path));
        let mut current = self.root.as_ref().clone();
        let mut depth = 0_usize;
        let mut links = 0_usize;

        while let Some(name) = pending.pop_front() {
            if name == "." {
                continue;
            }
            if name == ".." {
                if depth > 0 {
                    let _ = current.pop();
                    depth -= 1;
                }
                continue;
            }

            // A virtual POSIX component must not become a drive, ADS, device
            // name or a backslash-separated host path on Windows.
            #[cfg(windows)]
            if !windows_component_is_safe(&name) {
                return Err(FsError::new(ErrorCode::Einval)
                    .with_syscall(syscall)
                    .with_path(virtual_path));
            }
            let candidate = current.join(&name);
            let last = pending.is_empty();
            if last && !follow {
                return Ok(candidate);
            }

            let component = if let Some(component) = seen.get(&candidate).cloned() {
                component
            } else {
                let component = look_at(candidate.clone())
                    .await
                    .map_err(|error| resolution_error(error, syscall, &virtual_path))?;
                seen.insert(candidate.clone(), component.clone());
                component
            };
            match component {
                ComponentKind::Missing | ComponentKind::Other => {
                    current = candidate;
                    depth += 1;
                }
                ComponentKind::Symlink(target) => {
                    links += 1;
                    if links > MAX_SYMLINK_DEPTH {
                        return Err(FsError::new(ErrorCode::Eloop)
                            .with_syscall(syscall)
                            .with_path(virtual_path));
                    }
                    let (absolute, target_segments) = symlink_segments(&target);
                    if absolute {
                        current = self.root.as_ref().clone();
                        depth = 0;
                    }
                    for segment in target_segments.into_iter().rev() {
                        pending.push_front(segment);
                    }
                }
            }
        }
        Ok(current)
    }

    async fn secure_pair(
        &self,
        first: &str,
        second: &str,
        syscall: &'static str,
    ) -> Result<(PathBuf, PathBuf)> {
        // The upstream driver shares one per-call memo for both walks and
        // reports the first path's failure. Resolving in this order preserves
        // that observable rule while retaining the shared component answers.
        let mut seen = HashMap::new();
        let first = self
            .secure_with_memo(first, false, syscall, &mut seen)
            .await?;
        let second = self
            .secure_with_memo(second, false, syscall, &mut seen)
            .await?;
        Ok((first, second))
    }

    fn virtual_path(&self, path: &Path) -> Option<String> {
        virtual_path_for_root(&self.root, path)
    }
}

#[derive(Debug, Clone)]
enum ComponentKind {
    Missing,
    Symlink(PathBuf),
    Other,
}

fn symlink_segments(target: &Path) -> (bool, Vec<String>) {
    #[cfg(windows)]
    {
        // Windows readlink uses backslashes and may carry a drive/UNC prefix.
        // Strip the prefix and replay components inside the virtual root;
        // never hand a rooted/prefixed segment to PathBuf::join.
        let absolute =
            target.has_root() || matches!(target.components().next(), Some(Component::Prefix(_)));
        let segments = target
            .components()
            .filter_map(|component| match component {
                Component::Normal(name) => Some(name.to_string_lossy().into_owned()),
                Component::ParentDir => Some("..".to_owned()),
                Component::CurDir => Some(".".to_owned()),
                _ => None,
            })
            .collect();
        (absolute, segments)
    }
    #[cfg(not(windows))]
    {
        (
            target.is_absolute(),
            target
                .to_string_lossy()
                .split('/')
                .filter(|part| !part.is_empty())
                .map(ToOwned::to_owned)
                .collect(),
        )
    }
}

#[cfg(windows)]
fn windows_symlink_target_is_directory(root: &Path, link: &Path, target: &str) -> bool {
    let target_path = Path::new(target);
    let (absolute, segments) = symlink_segments(target_path);
    let probe = if absolute {
        let mut probe = root.to_owned();
        let mut depth = 0_usize;
        for segment in segments {
            match segment.as_str() {
                "." => {}
                ".." if depth > 0 => {
                    let _ = probe.pop();
                    depth -= 1;
                }
                ".." => return false,
                segment => {
                    probe.push(segment);
                    depth += 1;
                }
            }
        }
        probe
    } else {
        link.parent().unwrap_or(root).join(target_path)
    };
    probe.is_dir()
}

#[cfg(windows)]
fn windows_component_is_safe(name: &str) -> bool {
    if name.contains(['\\', ':', '\0']) || name.ends_with(['.', ' ']) {
        return false;
    }
    let base = name.split('.').next().unwrap_or("").to_ascii_uppercase();
    !matches!(
        base.as_str(),
        "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
    ) && !(base.len() == 4
        && (base.starts_with("COM") || base.starts_with("LPT"))
        && matches!(base.as_bytes()[3], b'1'..=b'9'))
}

async fn look_at(candidate: PathBuf) -> io::Result<ComponentKind> {
    run_blocking_io(move || match fs::symlink_metadata(&candidate) {
        Ok(metadata) if metadata.file_type().is_symlink() => {
            Ok(ComponentKind::Symlink(fs::read_link(candidate)?))
        }
        Ok(_) => Ok(ComponentKind::Other),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(ComponentKind::Missing),
        Err(error) => Err(error),
    })
    .await
}

async fn run_blocking<T, F>(operation: F) -> Result<T>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T> + Send + 'static,
{
    tokio::task::spawn_blocking(operation)
        .await
        .map_err(|error| FsError::backend(format!("host filesystem worker failed: {error}")))?
}

fn read_dir_host(
    real: &Path,
    parent_path: &str,
    max_entries: Option<usize>,
) -> Result<Vec<DirEntry>> {
    if max_entries == Some(0) {
        return Err(FsError::new(ErrorCode::Einval)
            .with_syscall("scandir")
            .with_path(parent_path)
            .with_message("directory entry limit must be positive"));
    }
    let entries = fs::read_dir(real)
        .map_err(|error| fs_error_from_io(error, "scandir", real.display().to_string()))?;
    let mut result = Vec::new();
    for entry in entries {
        if max_entries.is_some_and(|limit| result.len() == limit) {
            return Err(FsError::new(ErrorCode::Eoverflow)
                .with_syscall("scandir")
                .with_path(parent_path)
                .with_message("directory exceeds the configured entry limit"));
        }
        let entry = entry
            .map_err(|error| fs_error_from_io(error, "scandir", real.display().to_string()))?;
        let entry_type = entry
            .file_type()
            .map_err(|error| fs_error_from_io(error, "scandir", real.display().to_string()))?;
        result.push(DirEntry {
            name: entry.file_name().to_string_lossy().into_owned(),
            parent_path: parent_path.to_owned(),
            file_type: file_type(entry_type),
        });
    }
    Ok(result)
}

async fn run_blocking_io<T, F>(operation: F) -> io::Result<T>
where
    T: Send + 'static,
    F: FnOnce() -> io::Result<T> + Send + 'static,
{
    tokio::task::spawn_blocking(operation)
        .await
        .map_err(|error| io::Error::other(format!("host filesystem worker failed: {error}")))?
}

fn lexical_absolute(path: &Path) -> PathBuf {
    let raw = if path.is_absolute() {
        path.to_owned()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("/"))
            .join(path)
    };
    let mut result = PathBuf::new();
    for component in raw.components() {
        match component {
            Component::Prefix(prefix) => result.push(prefix.as_os_str()),
            Component::RootDir => result.push(Path::new("/")),
            Component::CurDir => {}
            Component::ParentDir => {
                if result != Path::new("/") {
                    let _ = result.pop();
                }
            }
            Component::Normal(name) => result.push(name),
        }
    }
    if result.as_os_str().is_empty() {
        PathBuf::from("/")
    } else {
        result
    }
}

fn virtual_path_for_root(root: &Path, path: &Path) -> Option<String> {
    let relative = path.strip_prefix(root).ok()?;
    if relative.as_os_str().is_empty() {
        return Some("/".to_owned());
    }
    let mut result = String::new();
    for component in relative.components() {
        let Component::Normal(name) = component else {
            return None;
        };
        result.push('/');
        result.push_str(&name.to_string_lossy());
    }
    Some(if result.is_empty() {
        "/".to_owned()
    } else {
        result
    })
}

fn resolution_error(error: io::Error, syscall: &'static str, path: &str) -> FsError {
    fs_error_from_io(error, syscall, path.to_owned())
}

fn fs_error_from_io(error: io::Error, syscall: &'static str, path: String) -> FsError {
    FsError::new(error_code(&error))
        .with_syscall(syscall)
        .with_path(path)
}

fn fs_error_from_io_with_dest(
    error: io::Error,
    syscall: &'static str,
    path: String,
    dest: String,
) -> FsError {
    FsError::new(error_code(&error))
        .with_syscall(syscall)
        .with_path(path)
        .with_dest(dest)
}

#[cfg(unix)]
fn raw_error_code(errno: i32) -> Option<ErrorCode> {
    Some(match errno {
        libc::EPERM => ErrorCode::Eperm,
        libc::ENOENT => ErrorCode::Enoent,
        libc::EINTR => ErrorCode::Eintr,
        libc::EIO => ErrorCode::Eio,
        libc::ENXIO => ErrorCode::Enxio,
        libc::EBADF => ErrorCode::Ebadf,
        libc::EAGAIN => ErrorCode::Eagain,
        libc::ENOMEM => ErrorCode::Enomem,
        libc::EACCES => ErrorCode::Eacces,
        libc::EBUSY => ErrorCode::Ebusy,
        libc::EEXIST => ErrorCode::Eexist,
        libc::EXDEV => ErrorCode::Exdev,
        libc::ENODEV => ErrorCode::Enodev,
        libc::ENOTDIR => ErrorCode::Enotdir,
        libc::EISDIR => ErrorCode::Eisdir,
        libc::EINVAL => ErrorCode::Einval,
        libc::ENFILE => ErrorCode::Enfile,
        libc::EMFILE => ErrorCode::Emfile,
        libc::EFBIG => ErrorCode::Efbig,
        libc::ENOSPC => ErrorCode::Enospc,
        libc::ESPIPE => ErrorCode::Espipe,
        libc::EROFS => ErrorCode::Erofs,
        libc::EMLINK => ErrorCode::Emlink,
        libc::ERANGE => ErrorCode::Erange,
        libc::ENAMETOOLONG => ErrorCode::Enametoolong,
        libc::ENOSYS => ErrorCode::Enosys,
        libc::ENOTEMPTY => ErrorCode::Enotempty,
        libc::ELOOP => ErrorCode::Eloop,
        libc::ENOTSUP => ErrorCode::Enotsup,
        libc::ENODATA => ErrorCode::Enodata,
        libc::EDQUOT => ErrorCode::Edquot,
        libc::EPROTO => ErrorCode::Eproto,
        libc::EOVERFLOW => ErrorCode::Eoverflow,
        libc::ESTALE => ErrorCode::Estale,
        _ => return None,
    })
}

// Win32 errors are not POSIX errno values. Match libuv's win/error.c for
// filesystem errors, falling back to ErrorKind for codes not listed here.
#[cfg(windows)]
fn raw_error_code(code: i32) -> Option<ErrorCode> {
    Some(match code {
        1 => ErrorCode::Eisdir, // ERROR_INVALID_FUNCTION
        2 | 3 | 15 | 123 | 161 | 203 | 267 | 4392 => ErrorCode::Enoent,
        4 => ErrorCode::Emfile,
        5 | 1314 => ErrorCode::Eperm, // ACCESS_DENIED / PRIVILEGE_NOT_HELD
        6 | 1004 => ErrorCode::Ebadf, // INVALID_HANDLE / INVALID_FLAGS
        8 | 14 => ErrorCode::Enomem,
        13 | 87 | 122 => ErrorCode::Einval,
        17 => ErrorCode::Exdev,
        19 => ErrorCode::Erofs,
        32 | 33 | 231 => ErrorCode::Ebusy,
        39 | 82 | 112 => ErrorCode::Enospc,
        50 => ErrorCode::Enotsup,
        80 | 183 => ErrorCode::Eexist,
        111 | 206 => ErrorCode::Enametoolong,
        145 => ErrorCode::Enotempty,
        232 => ErrorCode::Eagain,
        740 | 1920 => ErrorCode::Eacces,
        1921 => ErrorCode::Eloop,
        _ => return None,
    })
}

#[cfg(not(any(unix, windows)))]
fn raw_error_code(_code: i32) -> Option<ErrorCode> {
    None
}

fn error_code(error: &io::Error) -> ErrorCode {
    use io::ErrorKind;

    if let Some(errno) = error.raw_os_error().and_then(raw_error_code) {
        return errno;
    }
    match error.kind() {
        ErrorKind::NotFound => ErrorCode::Enoent,
        ErrorKind::IsADirectory => ErrorCode::Eisdir,
        ErrorKind::NotADirectory => ErrorCode::Enotdir,
        ErrorKind::DirectoryNotEmpty => ErrorCode::Enotempty,
        ErrorKind::PermissionDenied => ErrorCode::Eacces,
        ErrorKind::ConnectionRefused | ErrorKind::ConnectionReset => ErrorCode::Eio,
        ErrorKind::AlreadyExists => ErrorCode::Eexist,
        ErrorKind::WouldBlock => ErrorCode::Eagain,
        ErrorKind::InvalidInput | ErrorKind::InvalidData => ErrorCode::Einval,
        ErrorKind::TimedOut => ErrorCode::Eio,
        ErrorKind::Interrupted => ErrorCode::Eintr,
        ErrorKind::Unsupported => ErrorCode::Enotsup,
        ErrorKind::UnexpectedEof | ErrorKind::WriteZero => ErrorCode::Eio,
        ErrorKind::OutOfMemory => ErrorCode::Enomem,
        ErrorKind::Other => ErrorCode::Eio,
        _ => ErrorCode::Eio,
    }
}

fn file_type(file_type: std::fs::FileType) -> CoreFileType {
    if file_type.is_file() {
        CoreFileType::File
    } else if file_type.is_dir() {
        CoreFileType::Directory
    } else if file_type.is_symlink() {
        CoreFileType::Symlink
    } else {
        #[cfg(unix)]
        {
            if file_type.is_block_device() {
                return CoreFileType::BlockDevice;
            }
            if file_type.is_char_device() {
                return CoreFileType::CharacterDevice;
            }
            if file_type.is_fifo() {
                return CoreFileType::Fifo;
            }
            if file_type.is_socket() {
                return CoreFileType::Socket;
            }
        }
        CoreFileType::File
    }
}

#[cfg(unix)]
fn timestamp_ms(seconds: i64, nanoseconds: i64) -> i64 {
    let milliseconds = i128::from(seconds) * 1_000 + i128::from(nanoseconds) / 1_000_000;
    milliseconds.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
}

#[cfg(unix)]
fn read_file_at(file: &File, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
    use std::os::unix::fs::FileExt;
    file.read_at(buffer, offset)
}

#[cfg(windows)]
fn read_file_at(file: &File, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
    use std::os::windows::fs::FileExt;
    file.seek_read(buffer, offset)
}

#[cfg(not(any(unix, windows)))]
fn read_file_at(_file: &File, _buffer: &mut [u8], _offset: u64) -> io::Result<usize> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "positional host reads are unavailable on this platform",
    ))
}

#[cfg(unix)]
fn write_file_at(file: &File, buffer: &[u8], offset: u64) -> io::Result<usize> {
    use std::os::unix::fs::FileExt;
    file.write_at(buffer, offset)
}

#[cfg(windows)]
fn write_file_at(file: &File, buffer: &[u8], offset: u64) -> io::Result<usize> {
    use std::os::windows::fs::FileExt;
    file.seek_write(buffer, offset)
}

#[cfg(not(any(unix, windows)))]
fn write_file_at(_file: &File, _buffer: &[u8], _offset: u64) -> io::Result<usize> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "positional host writes are unavailable on this platform",
    ))
}

#[cfg(unix)]
fn stats_from_metadata(metadata: &Metadata) -> Stats {
    #[cfg(target_os = "macos")]
    use std::os::darwin::fs::MetadataExt as DarwinMetadataExt;

    Stats {
        dev: metadata.dev(),
        ino: metadata.ino(),
        mode: metadata.mode(),
        nlink: metadata.nlink(),
        uid: metadata.uid(),
        gid: metadata.gid(),
        rdev: metadata.rdev(),
        size: metadata.size(),
        blksize: metadata.blksize(),
        blocks: metadata.blocks(),
        atime_ms: timestamp_ms(metadata.atime(), metadata.atime_nsec()),
        mtime_ms: timestamp_ms(metadata.mtime(), metadata.mtime_nsec()),
        ctime_ms: timestamp_ms(metadata.ctime(), metadata.ctime_nsec()),
        #[cfg(target_os = "macos")]
        birthtime_ms: timestamp_ms(metadata.st_birthtime(), metadata.st_birthtime_nsec()),
        #[cfg(not(target_os = "macos"))]
        birthtime_ms: 0,
    }
}

#[cfg(not(any(unix, windows)))]
fn stats_from_metadata(metadata: &Metadata) -> Stats {
    let kind = file_type(metadata.file_type());
    Stats {
        dev: 0,
        ino: 0,
        mode: kind.mode_bits()
            | if kind == CoreFileType::Directory {
                0o755
            } else {
                0o666
            },
        nlink: 1,
        uid: 0,
        gid: 0,
        rdev: 0,
        size: metadata.len(),
        blksize: 4096,
        blocks: metadata.len().div_ceil(512),
        atime_ms: 0,
        mtime_ms: 0,
        ctime_ms: 0,
        birthtime_ms: 0,
    }
}

#[cfg(unix)]
fn path_to_cstring(path: &Path) -> io::Result<CString> {
    CString::new(path.as_os_str().as_bytes()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "host filesystem path contains an embedded NUL",
        )
    })
}

#[cfg(unix)]
fn open_host(path: &Path, flags: OpenFlags, mode: u32) -> io::Result<File> {
    let path = path_to_cstring(path)?;
    let access = match (flags.read, flags.write) {
        (true, false) => libc::O_RDONLY,
        (false, true) => libc::O_WRONLY,
        (true, true) => libc::O_RDWR,
        (false, false) => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "open requires read or write access",
            ));
        }
    };
    let mut host_flags = access | libc::O_CLOEXEC;
    if flags.create {
        host_flags |= libc::O_CREAT;
    }
    if flags.truncate {
        host_flags |= libc::O_TRUNC;
    }
    if flags.append {
        host_flags |= libc::O_APPEND;
    }
    if flags.exclusive {
        host_flags |= libc::O_EXCL;
    }
    // SAFETY: `path` is a valid NUL-terminated pathname and `mode` is only
    // read when O_CREAT is present by the host syscall.
    let fd = unsafe { libc::open(path.as_ptr(), host_flags, mode as libc::c_uint) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `fd` is a fresh descriptor owned by this `File` after success.
    Ok(unsafe { File::from_raw_fd(fd) })
}

#[cfg(windows)]
fn open_host(path: &Path, flags: OpenFlags, mode: u32) -> io::Result<File> {
    windows::open(path, flags, mode)
}

#[cfg(windows)]
fn hard_link_host(existing: &Path, new_path: &Path) -> io::Result<()> {
    windows::hard_link(existing, new_path)
}

#[cfg(not(windows))]
fn hard_link_host(existing: &Path, new_path: &Path) -> io::Result<()> {
    fs::hard_link(existing, new_path)
}

#[cfg(windows)]
fn unlink_host(path: &Path) -> io::Result<()> {
    windows::unlink(path)
}

#[cfg(not(windows))]
fn unlink_host(path: &Path) -> io::Result<()> {
    fs::remove_file(path)
}

#[cfg(not(any(unix, windows)))]
fn open_host(path: &Path, flags: OpenFlags, mode: u32) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options
        .read(flags.read)
        .write(flags.write)
        .create(flags.create)
        .truncate(flags.truncate)
        .append(flags.append)
        .create_new(flags.create && flags.exclusive);
    let _ = mode;
    options.open(path)
}

#[cfg(unix)]
fn statfs_host(path: &Path) -> io::Result<StatsFs> {
    let path = path_to_cstring(path)?;
    // SAFETY: `info` is an output buffer and `path` is a valid NUL-terminated
    // pathname owned for the duration of the call.
    let mut info: libc::statfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statfs(path.as_ptr(), &mut info) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(StatsFs {
        filesystem_type: info.f_type as u64,
        block_size: info.f_bsize as u64,
        blocks: info.f_blocks as u64,
        blocks_free: info.f_bfree as u64,
        blocks_available: info.f_bavail as u64,
        files: info.f_files as u64,
        files_free: info.f_ffree as u64,
    })
}

#[cfg(windows)]
fn statfs_host(path: &Path) -> io::Result<StatsFs> {
    windows::statfs(path)
}

#[cfg(not(any(unix, windows)))]
fn statfs_host(_path: &Path) -> io::Result<StatsFs> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "host statfs is unavailable on this platform",
    ))
}

fn stat_host(path: &Path, follow: bool) -> io::Result<Stats> {
    #[cfg(windows)]
    {
        windows::stat(path, follow)
    }
    #[cfg(not(windows))]
    {
        (if follow {
            fs::metadata(path)
        } else {
            fs::symlink_metadata(path)
        })
        .map(|metadata| stats_from_metadata(&metadata))
    }
}

fn fstat_host(file: &File) -> io::Result<Stats> {
    #[cfg(windows)]
    {
        windows::fstat(file)
    }
    #[cfg(not(windows))]
    {
        file.metadata()
            .map(|metadata| stats_from_metadata(&metadata))
    }
}

fn mkdir_host(real: &Path, root: &Path, options: MkdirOptions) -> io::Result<Option<PathBuf>> {
    let mode = options.mode.unwrap_or(0o777);
    if !options.recursive {
        create_dir_host(real, mode)?;
        return Ok(None);
    }
    let mut missing = Vec::new();
    let mut probe = real.to_owned();
    loop {
        match fs::symlink_metadata(&probe) {
            Ok(_) => break,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                missing.push(probe.clone());
                if probe == root || !probe.pop() {
                    break;
                }
            }
            Err(error) => return Err(error),
        }
    }
    if missing.is_empty() {
        match fs::metadata(real) {
            Ok(metadata) if metadata.is_dir() => return Ok(None),
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "path exists and is not a directory",
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "path exists and is not a directory",
                ));
            }
            Err(error) => return Err(error),
        }
    }
    for directory in missing.iter().rev() {
        match create_dir_host(directory, mode) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                if !fs::metadata(directory)?.is_dir() {
                    return Err(error);
                }
            }
            Err(error) => return Err(error),
        }
    }
    Ok(missing.pop())
}

#[cfg(unix)]
fn create_dir_host(path: &Path, mode: u32) -> io::Result<()> {
    let path = path_to_cstring(path)?;
    // `mkdir(2)` applies the process umask, matching Node's host-filesystem
    // behavior while still honoring a caller-provided mode.
    let result = unsafe { libc::mkdir(path.as_ptr(), mode as libc::mode_t) };
    if result < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

#[cfg(not(unix))]
fn create_dir_host(path: &Path, _mode: u32) -> io::Result<()> {
    fs::create_dir(path)
}

#[cfg(unix)]
fn chmod_host(path: &Path, mode: u32) -> io::Result<()> {
    fs::set_permissions(path, fs::Permissions::from_mode(mode & 0o7777))
}

#[cfg(windows)]
fn chmod_host(path: &Path, mode: u32) -> io::Result<()> {
    let mut permissions = fs::metadata(path)?.permissions();
    permissions.set_readonly(mode & 0o200 == 0);
    fs::set_permissions(path, permissions)
}

#[cfg(not(any(unix, windows)))]
fn chmod_host(_path: &Path, _mode: u32) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "host chmod is unavailable on this platform",
    ))
}

#[cfg(unix)]
fn chown_host(path: &Path, uid: u32, gid: u32, follow: bool) -> io::Result<()> {
    let path = path_to_cstring(path)?;
    let result = unsafe {
        if follow {
            libc::chown(path.as_ptr(), uid as libc::uid_t, gid as libc::gid_t)
        } else {
            libc::lchown(path.as_ptr(), uid as libc::uid_t, gid as libc::gid_t)
        }
    };
    if result < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

#[cfg(windows)]
fn chown_host(_path: &Path, _uid: u32, _gid: u32, _follow: bool) -> io::Result<()> {
    // libuv fs__chown/fs__lchown deliberately succeed without a syscall on
    // Windows, even for missing paths. This is not emulated POSIX ownership.
    Ok(())
}

#[cfg(not(any(unix, windows)))]
fn chown_host(_path: &Path, _uid: u32, _gid: u32, _follow: bool) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "host chown is unavailable on this platform",
    ))
}

#[cfg(unix)]
fn timespec_from_millis(milliseconds: i64) -> libc::timespec {
    libc::timespec {
        tv_sec: milliseconds.div_euclid(1_000) as libc::time_t,
        tv_nsec: (milliseconds.rem_euclid(1_000) * 1_000_000) as libc::c_long,
    }
}

#[cfg(unix)]
fn utimes_host(path: &Path, atime_ms: i64, mtime_ms: i64, follow: bool) -> io::Result<()> {
    let path = path_to_cstring(path)?;
    let times = [
        timespec_from_millis(atime_ms),
        timespec_from_millis(mtime_ms),
    ];
    let flags = if follow { 0 } else { libc::AT_SYMLINK_NOFOLLOW };
    let result = unsafe { libc::utimensat(libc::AT_FDCWD, path.as_ptr(), times.as_ptr(), flags) };
    if result < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

#[cfg(windows)]
fn utimes_host(path: &Path, atime_ms: i64, mtime_ms: i64, follow: bool) -> io::Result<()> {
    windows::utimes(path, atime_ms, mtime_ms, follow)
}

#[cfg(not(any(unix, windows)))]
fn utimes_host(_path: &Path, _atime_ms: i64, _mtime_ms: i64, _follow: bool) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "host utimes is unavailable on this platform",
    ))
}

// Cap concurrent blocking jobs and their temporary read buffers per
// descriptor. Excess and larger requests use the original exclusive path.
const MAX_SHARED_JOBS: u8 = 8;
const MAX_SHARED_READ_BYTES: usize = 1024 * 1024;

struct HandleState {
    shared_jobs: AtomicU8,
    file: File,
    flags: OpenFlags,
    // Only cursor operations access this, always under exclusive admission.
    position: AtomicU64,
}

enum Admission {
    Shared { _guard: OwnedDrainShared },
    Exclusive { _guard: OwnedDrainExclusive },
}

// Keep both in the blocking job even when its async caller is cancelled.
// Fields drop in declaration order: the descriptor reference must be gone
// before close is admitted, including on a panic or a discarded job.
struct HandleJob {
    state: Arc<HandleState>,
    admission: Admission,
}

impl Drop for HandleJob {
    fn drop(&mut self) {
        if matches!(self.admission, Admission::Shared { .. }) {
            self.state.shared_jobs.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

struct HostHandle {
    state: ArcSwapOption<HandleState>,
    gate: Arc<DrainGate>,
    path: String,
    fd: Option<u64>,
}

fn host_handle(file: File, path: String, flags: OpenFlags) -> Arc<dyn FileHandle> {
    #[cfg(unix)]
    let fd = u64::try_from(file.as_raw_fd()).ok();
    #[cfg(not(unix))]
    let fd = None;
    Arc::new(HostHandle {
        state: ArcSwapOption::from_pointee(HandleState {
            file,
            shared_jobs: AtomicU8::new(0),
            flags,
            position: AtomicU64::new(0),
        }),
        gate: Arc::new(DrainGate::new()),
        path,
        fd,
    })
}

impl HostHandle {
    fn bad_fd(&self, syscall: &'static str) -> FsError {
        FsError::new(ErrorCode::Ebadf)
            .with_syscall(syscall)
            .with_path(&self.path)
    }

    async fn admit(&self, syscall: &'static str, shared: bool) -> Result<HandleJob> {
        if shared {
            let guard = Arc::clone(&self.gate).read_owned().await;
            let state = self.state.load_full().ok_or_else(|| self.bad_fd(syscall))?;
            if state
                .shared_jobs
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |active| {
                    (active < MAX_SHARED_JOBS).then_some(active + 1)
                })
                .is_ok()
            {
                return Ok(HandleJob {
                    state,
                    admission: Admission::Shared { _guard: guard },
                });
            }
            // Fully release shared admission before requesting a drain. Once
            // queued, this job has priority over newly arriving shared jobs.
        }
        let guard = Arc::clone(&self.gate).write_owned().await;
        let state = self.state.load_full().ok_or_else(|| self.bad_fd(syscall))?;
        Ok(HandleJob {
            state,
            admission: Admission::Exclusive { _guard: guard },
        })
    }

    async fn run<T, F>(&self, job: HandleJob, syscall: &'static str, operation: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&HandleState) -> io::Result<T> + Send + 'static,
    {
        run_blocking(move || {
            // Move the whole job, not just the state that the operation borrows.
            let admitted = job;
            Ok(operation(&admitted.state))
        })
        .await?
        .map_err(|error| fs_error_from_io(error, syscall, self.path.clone()))
    }
}

#[async_trait]
impl FileHandle for HostHandle {
    fn fd(&self) -> Option<u64> {
        self.fd
    }

    async fn read(&self, buffer: &mut [u8], position: Option<u64>) -> Result<usize> {
        // Unix pread does not change the descriptor's cursor. Keep seek_read
        // exclusive on Windows, and keep all cursor changes ordered with writes.
        let job = self
            .admit(
                "read",
                cfg!(unix) && position.is_some() && buffer.len() <= MAX_SHARED_READ_BYTES,
            )
            .await?;
        if !job.state.flags.read {
            return Err(self.bad_fd("read"));
        }
        #[cfg(test)]
        let path = self.path.clone();
        let length = buffer.len();
        let (bytes, count) = self
            .run(job, "read", move |state| {
                if state.file.metadata()?.is_dir() {
                    return Ok(None);
                }
                #[cfg(test)]
                tests::hold_read(&path, position);
                let start = position.unwrap_or_else(|| state.position.load(Ordering::Relaxed));
                let mut bytes = vec![0_u8; length];
                let count = read_file_at(&state.file, &mut bytes, start)?;
                if position.is_none() {
                    state
                        .position
                        .store(start.saturating_add(count as u64), Ordering::Relaxed);
                }
                Ok(Some((bytes, count)))
            })
            .await?
            // Node's directory read error omits the path.
            .ok_or_else(|| FsError::new(ErrorCode::Eisdir).with_syscall("read"))?;
        buffer[..count].copy_from_slice(&bytes[..count]);
        Ok(count)
    }

    async fn write(&self, buffer: &[u8], position: Option<u64>) -> Result<usize> {
        let job = self.admit("write", false).await?;
        if !job.state.flags.write {
            // Node's write on a read-only descriptor omits the path.
            return Err(FsError::new(ErrorCode::Ebadf).with_syscall("write"));
        }
        let bytes = buffer.to_vec();
        self.run(job, "write", move |state| {
            let mut file = &state.file;
            if file.metadata()?.is_dir() {
                return Err(io::ErrorKind::IsADirectory.into());
            }
            if state.flags.append && position.is_none() {
                // pwrite does not consistently honor O_APPEND on Unix. Use
                // an ordinary write to append atomically on macOS and Linux.
                use std::io::Write as _;
                let count = file.write(&bytes)?;
                state
                    .position
                    .store(file.metadata()?.len(), Ordering::Relaxed);
                return Ok(count);
            }
            let start = position.unwrap_or_else(|| state.position.load(Ordering::Relaxed));
            let count = write_file_at(file, &bytes, start)?;
            if position.is_none() {
                state
                    .position
                    .store(start.saturating_add(count as u64), Ordering::Relaxed);
            }
            Ok(count)
        })
        .await
    }

    async fn stat(&self) -> Result<Stats> {
        let job = self.admit("fstat", true).await?;
        self.run(job, "fstat", |state| fstat_host(&state.file))
            .await
    }

    async fn truncate(&self, length: u64) -> Result<()> {
        let job = self.admit("ftruncate", false).await?;
        if !job.state.flags.write {
            return Err(self.bad_fd("ftruncate"));
        }
        self.run(job, "ftruncate", move |state| state.file.set_len(length))
            .await
    }

    async fn sync(&self) -> Result<()> {
        let job = self.admit("fsync", false).await?;
        self.run(job, "fsync", |state| state.file.sync_all()).await
    }

    async fn datasync(&self) -> Result<()> {
        let job = self.admit("fdatasync", false).await?;
        self.run(job, "fdatasync", |state| state.file.sync_data())
            .await
    }

    async fn close(&self) -> Result<()> {
        let admission = Arc::clone(&self.gate).write_owned().await;
        let Some(state) = self.state.swap(None) else {
            return Ok(());
        };
        run_blocking(move || {
            drop(state);
            drop(admission);
            Ok(())
        })
        .await
    }
}

#[async_trait]
impl FsDriver for HostFs {
    fn supports_detached_handle_attributes(&self) -> bool {
        true
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            handles: true,
            hardlinks: true,
            symlinks: true,
            permissions: true,
            times: true,
            truncate: true,
            atomic_rename: true,
            case_sensitive: cfg!(target_os = "linux"),
            statfs: true,
            read_only: self.options.read_only,
            durable_writes: false,
            mknod: false,
        }
    }

    async fn stat(&self, path: &str) -> Result<Stats> {
        let real = self.secure(path, true, "stat").await?;
        let error_path = real.clone();
        run_blocking(move || {
            stat_host(&real, true)
                .map_err(|error| fs_error_from_io(error, "stat", path_string(&error_path)))
        })
        .await
    }

    async fn lstat(&self, path: &str) -> Result<Stats> {
        let real = self.secure(path, false, "lstat").await?;
        let error_path = real.clone();
        run_blocking(move || {
            stat_host(&real, false)
                .map_err(|error| fs_error_from_io(error, "lstat", path_string(&error_path)))
        })
        .await
    }

    async fn statfs(&self, path: &str) -> Result<StatsFs> {
        let real = self.secure(path, true, "statfs").await?;
        let error_path = real.clone();
        run_blocking(move || {
            statfs_host(&real)
                .map_err(|error| fs_error_from_io(error, "statfs", path_string(&error_path)))
        })
        .await
    }

    async fn readdir(&self, path: &str) -> Result<Vec<DirEntry>> {
        let parent_path = normalize_path(path);
        let real = self.secure(path, true, "scandir").await?;
        run_blocking(move || read_dir_host(&real, &parent_path, None)).await
    }

    async fn readdir_bounded(&self, path: &str, max_entries: usize) -> Result<Vec<DirEntry>> {
        let parent_path = normalize_path(path);
        let real = self.secure(path, true, "scandir").await?;
        run_blocking(move || read_dir_host(&real, &parent_path, Some(max_entries))).await
    }

    #[cfg(unix)]
    async fn open_lookup_read(
        &self,
        path: &str,
        expected: mount_rs_core::PathIdentity,
    ) -> Result<Option<Arc<dyn FileHandle>>> {
        use mount_rs_core::PathIdentity;
        use std::os::unix::fs::OpenOptionsExt;
        if expected.ino == 0 {
            return Ok(None);
        }
        let path = normalize_path(path);
        let real = self.secure(&path, false, "open").await?;
        run_blocking(move || {
            let on_error = |err| fs_error_from_io(err, "open", path.clone());
            let entry = fs::symlink_metadata(&real).map_err(on_error)?;
            if !entry.is_file()
                || PathIdentity::from_stats(&stats_from_metadata(&entry)) != Some(expected)
            {
                return Ok(None);
            }
            // The entry could change between the two syscalls. Avoid
            // following a link or waiting on a FIFO, and check the opened
            // descriptor before handing it to the session. Holding that
            // descriptor keeps its inode alive through a later rename.
            let file = OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_NOCTTY)
                .open(&real)
                .map_err(on_error)?;
            let actual = fstat_host(&file).map_err(on_error)?;
            if !actual.is_file() || PathIdentity::from_stats(&actual) != Some(expected) {
                return Ok(None);
            }
            Ok(Some(host_handle(file, path, OpenFlags::READ_ONLY)))
        })
        .await
    }

    async fn open(&self, path: &str, flags: &str, mode: u32) -> Result<Arc<dyn FileHandle>> {
        let normalized = normalize_path(path);
        let flags = OpenFlags::parse(flags, &normalized)?;
        self.open_flags(&normalized, flags, mode).await
    }

    async fn open_flags(
        &self,
        path: &str,
        flags: OpenFlags,
        mode: u32,
    ) -> Result<Arc<dyn FileHandle>> {
        let normalized = normalize_path(path);
        if !flags.has_valid_truncate_access() {
            return Err(FsError::new(ErrorCode::Einval)
                .with_syscall("open")
                .with_path(&normalized)
                .with_message("truncate requires write access"));
        }
        if !flags.read && !flags.write {
            return Err(FsError::new(ErrorCode::Einval)
                .with_syscall("open")
                .with_path(normalized));
        }
        let real = self.secure(&normalized, !flags.exclusive, "open").await?;
        let error_path = real.clone();
        run_blocking(move || {
            let file = open_host(&real, flags, mode)
                .map_err(|error| fs_error_from_io(error, "open", path_string(&error_path)))?;
            Ok(host_handle(file, normalized, flags))
        })
        .await
    }

    async fn mkdir(&self, path: &str, options: MkdirOptions) -> Result<Option<String>> {
        let normalized = normalize_path(path);
        let real = self.secure(&normalized, false, "mkdir").await?;
        let error_path = real.clone();
        let root = self.root.as_ref().clone();
        let created = run_blocking(move || {
            mkdir_host(&real, &root, options)
                .map_err(|error| fs_error_from_io(error, "mkdir", path_string(&error_path)))
        })
        .await?;
        Ok(created.and_then(|path| self.virtual_path(&path)))
    }

    async fn rmdir(&self, path: &str) -> Result<()> {
        let normalized = normalize_path(path);
        let real = self.secure(&normalized, false, "rmdir").await?;
        if real == *self.root {
            return Err(FsError::new(ErrorCode::Ebusy)
                .with_syscall("rmdir")
                .with_path(normalized));
        }
        let error_path = real.clone();
        run_blocking(move || {
            fs::remove_dir(&real)
                .map_err(|error| fs_error_from_io(error, "rmdir", path_string(&error_path)))
        })
        .await
    }

    async fn unlink(&self, path: &str) -> Result<()> {
        let real = self.secure(path, false, "unlink").await?;
        let error_path = real.clone();
        run_blocking(move || {
            unlink_host(&real)
                .map_err(|error| fs_error_from_io(error, "unlink", path_string(&error_path)))
        })
        .await
    }

    async fn rename(&self, old_path: &str, new_path: &str) -> Result<()> {
        let (from, to) = self.secure_pair(old_path, new_path, "rename").await?;
        let from_error = from.clone();
        let to_error = to.clone();
        run_blocking(move || {
            fs::rename(&from, &to).map_err(|error| {
                fs_error_from_io_with_dest(
                    error,
                    "rename",
                    path_string(&from_error),
                    path_string(&to_error),
                )
            })
        })
        .await
    }

    async fn link(&self, existing_path: &str, new_path: &str) -> Result<()> {
        let (from, to) = self.secure_pair(existing_path, new_path, "link").await?;
        let from_error = from.clone();
        let to_error = to.clone();
        run_blocking(move || {
            hard_link_host(&from, &to).map_err(|error| {
                fs_error_from_io_with_dest(
                    error,
                    "link",
                    path_string(&from_error),
                    path_string(&to_error),
                )
            })
        })
        .await
    }

    async fn symlink(&self, target: &str, path: &str) -> Result<()> {
        self.symlink_with_type(target, path, None).await
    }

    async fn readlink(&self, path: &str) -> Result<String> {
        let real = self.secure(path, false, "readlink").await?;
        let error_path = real.clone();
        run_blocking(move || {
            fs::read_link(&real)
                .map(|target| target.to_string_lossy().into_owned())
                .map_err(|error| fs_error_from_io(error, "readlink", path_string(&error_path)))
        })
        .await
    }

    async fn chmod(&self, path: &str, mode: u32) -> Result<()> {
        let real = self.secure(path, true, "chmod").await?;
        let error_path = real.clone();
        run_blocking(move || {
            chmod_host(&real, mode)
                .map_err(|error| fs_error_from_io(error, "chmod", path_string(&error_path)))
        })
        .await
    }

    async fn chown(&self, path: &str, uid: u32, gid: u32) -> Result<()> {
        let real = self.secure(path, true, "chown").await?;
        let error_path = real.clone();
        run_blocking(move || {
            chown_host(&real, uid, gid, true)
                .map_err(|error| fs_error_from_io(error, "chown", path_string(&error_path)))
        })
        .await
    }

    async fn lchown(&self, path: &str, uid: u32, gid: u32) -> Result<()> {
        let real = self.secure(path, false, "lchown").await?;
        let error_path = real.clone();
        run_blocking(move || {
            chown_host(&real, uid, gid, false)
                .map_err(|error| fs_error_from_io(error, "lchown", path_string(&error_path)))
        })
        .await
    }

    async fn truncate(&self, path: &str, length: u64) -> Result<()> {
        let real = self.secure(path, true, "truncate").await?;
        let error_path = real.clone();
        run_blocking(move || {
            let file = OpenOptions::new()
                .write(true)
                .open(&real)
                .map_err(|error| fs_error_from_io(error, "truncate", path_string(&error_path)))?;
            file.set_len(length)
                .map_err(|error| fs_error_from_io(error, "truncate", path_string(&error_path)))
        })
        .await
    }

    async fn utimes(&self, path: &str, atime_ms: i64, mtime_ms: i64) -> Result<()> {
        let real = self.secure(path, true, "utime").await?;
        let error_path = real.clone();
        run_blocking(move || {
            utimes_host(&real, atime_ms, mtime_ms, true)
                .map_err(|error| fs_error_from_io(error, "utime", path_string(&error_path)))
        })
        .await
    }

    async fn lutimes(&self, path: &str, atime_ms: i64, mtime_ms: i64) -> Result<()> {
        let real = self.secure(path, false, "lutime").await?;
        let error_path = real.clone();
        run_blocking(move || {
            utimes_host(&real, atime_ms, mtime_ms, false)
                .map_err(|error| fs_error_from_io(error, "lutime", path_string(&error_path)))
        })
        .await
    }
}

fn path_string(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use mount_rs_core::Loopback;

    #[test]
    fn lexical_root_clamps_parent_components() {
        let cwd = std::env::current_dir().expect("current directory");
        let root = cwd.ancestors().last().expect("host root");
        assert_eq!(lexical_absolute(Path::new("/tmp/../var")), root.join("var"));
        assert_eq!(
            lexical_absolute(&root.join("tmp/../../../var")),
            root.join("var")
        );
    }

    #[test]
    #[cfg(windows)]
    fn lexical_root_preserves_drive_and_unc_prefixes() {
        for root in [Path::new(r"D:\"), Path::new(r"\\server\share\")] {
            assert_eq!(
                lexical_absolute(&root.join("tmp/../../../var")),
                root.join("var")
            );
        }
    }

    #[test]
    fn portable_directory_error_kinds_keep_their_codes() {
        for (kind, expected) in [
            (io::ErrorKind::IsADirectory, ErrorCode::Eisdir),
            (io::ErrorKind::NotADirectory, ErrorCode::Enotdir),
            (io::ErrorKind::DirectoryNotEmpty, ErrorCode::Enotempty),
        ] {
            assert_eq!(error_code(&io::Error::from(kind)), expected);
        }
    }

    #[test]
    fn virtual_mapping_requires_a_path_boundary() {
        let root = Path::new("/tmp/root");
        assert_eq!(
            virtual_path_for_root(root, Path::new("/tmp/root/a")),
            Some("/a".to_owned())
        );
        assert_eq!(
            virtual_path_for_root(root, Path::new("/tmp/rooted/a")),
            None
        );
    }

    #[test]
    #[cfg(unix)]
    fn error_mapping_covers_common_host_codes() {
        assert_eq!(
            error_code(&io::Error::from_raw_os_error(libc::ENOENT)),
            ErrorCode::Enoent
        );
        assert_eq!(
            error_code(&io::Error::from_raw_os_error(libc::ELOOP)),
            ErrorCode::Eloop
        );
        assert_eq!(
            error_code(&io::Error::from_raw_os_error(libc::ENOTSUP)),
            ErrorCode::Enotsup
        );
    }

    #[test]
    #[cfg(windows)]
    fn error_mapping_covers_common_host_codes() {
        for (raw, expected) in [
            (1, ErrorCode::Eisdir),
            (2, ErrorCode::Enoent),
            (5, ErrorCode::Eperm),
            (6, ErrorCode::Ebadf),
            (32, ErrorCode::Ebusy),
            (50, ErrorCode::Enotsup),
            (80, ErrorCode::Eexist),
            (145, ErrorCode::Enotempty),
            (1921, ErrorCode::Eloop),
        ] {
            assert_eq!(
                error_code(&io::Error::from_raw_os_error(raw)),
                expected,
                "Win32 {raw}"
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn lookup_read_pins_a_regular_descriptor_and_never_follows_a_link() {
        use mount_rs_core::PathIdentity;
        let root = tempfile::tempdir().unwrap();
        fs::write(root.path().join("live"), b"before").unwrap();
        fs::write(root.path().join("tmp"), b"after").unwrap();
        std::os::unix::fs::symlink("live", root.path().join("link")).unwrap();
        let host = HostFs::new(root.path());
        let id = PathIdentity::from_stats(&host.lstat("/live").await.unwrap()).unwrap();
        let dir = PathIdentity::from_stats(&host.lstat("/").await.unwrap()).unwrap();
        assert!(host.open_lookup_read("/link", id).await.unwrap().is_none());
        assert!(host.open_lookup_read("/", dir).await.unwrap().is_none());
        let handle = host.open_lookup_read("/live", id).await.unwrap().unwrap();
        host.rename("/tmp", "/live").await.unwrap();
        assert!(host.open_lookup_read("/live", id).await.unwrap().is_none());
        assert_eq!(
            PathIdentity::from_stats(&handle.stat().await.unwrap()),
            Some(id)
        );
        let mut bytes = [0; 6];
        assert_eq!(handle.read(&mut bytes, Some(0)).await.unwrap(), bytes.len());
        assert_eq!(&bytes, b"before");
        assert!(handle.write(b"no", Some(0)).await.is_err());
        handle.close().await.unwrap();
        assert_eq!(host.read_file("/live").await.unwrap(), b"after");
    }

    #[tokio::test]
    async fn handle_access_errors_match_node_filehandle_shape() {
        let root = std::env::temp_dir().join(format!(
            "mount-rs-host-error-shape-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("system clock is before the Unix epoch")
                .as_nanos()
        ));
        std::fs::create_dir(&root).expect("create host error-shape fixture");

        let result: Result<()> = async {
            let fs = Loopback::new(HostFs::new(&root));
            let creator = fs.open("/file", "w", 0o666).await?;
            creator.write(b"x", Some(0)).await?;
            creator.close().await?;

            let read_only = fs.open("/file", "r", 0).await?;
            let write_error = read_only
                .write(b"y", Some(0))
                .await
                .expect_err("read-only handle write must fail");
            assert_eq!(write_error.code, ErrorCode::Ebadf);
            assert_eq!(write_error.syscall.as_deref(), Some("write"));
            assert_eq!(write_error.path, None);
            read_only.close().await?;

            fs.mkdir(
                "/dir",
                MkdirOptions {
                    recursive: false,
                    mode: Some(0o755),
                },
            )
            .await?;
            let directory = fs.open("/dir", "r", 0).await?;
            let mut buffer = [0_u8; 1];
            let read_error = directory
                .read(&mut buffer, Some(0))
                .await
                .expect_err("directory handle read must fail");
            assert_eq!(read_error.code, ErrorCode::Eisdir);
            assert_eq!(read_error.syscall.as_deref(), Some("read"));
            assert_eq!(read_error.path, None);
            let read_error = directory
                .read(&mut buffer, None)
                .await
                .expect_err("directory cursor read");
            assert_eq!(read_error.code, ErrorCode::Eisdir);
            assert_eq!(read_error.syscall.as_deref(), Some("read"));
            assert_eq!(read_error.path, None);
            directory.close().await?;
            Ok(())
        }
        .await;

        std::fs::remove_dir_all(&root).expect("remove host error-shape fixture");
        result.expect("host error-shape regression");
    }

    /// Exclusive admission: cursor reads on one handle each
    /// load the position, read and store it as one step, so no two return
    /// the same range. The step is one blocking file read with no seam to
    /// park in, so this is a race loop: four tasks read 4-byte records
    /// through one cursor and every record must come back exactly once.
    /// While set, a read of `HELD_PATH` waits inside its worker, holding
    /// the handle's descriptor.
    static HOLDING_READ: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    const HELD_PATH: &str = "/held-read";

    pub(super) fn hold_read(path: &str, _position: Option<u64>) {
        while path == HELD_PATH && HOLDING_READ.load(std::sync::atomic::Ordering::Acquire) {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        #[cfg(unix)]
        if path == HELD_PREAD && _position == Some(1) {
            PREAD_STARTED.fetch_add(1, Ordering::Release);
            while HOLD_PREAD.load(Ordering::Acquire) {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        }
    }

    #[cfg(unix)]
    const HELD_PREAD: &str = "/held-pread";
    #[cfg(unix)]
    static HOLD_PREAD: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    #[cfg(unix)]
    static PREAD_STARTED: AtomicU8 = AtomicU8::new(0);

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn positional_reads_overlap_but_cancelling_one_still_drains_its_worker() {
        use tokio::time::{Duration, timeout};

        // Panics must release the blocking worker before Tokio tears down.
        struct Release;
        impl Drop for Release {
            fn drop(&mut self) {
                HOLD_PREAD.store(false, Ordering::Release);
            }
        }

        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("held-pread"), b"abc").unwrap();
        let fs = Loopback::new(HostFs::new(root.path()));
        let handle = fs.open(HELD_PREAD, "r+", 0).await.unwrap();
        HOLD_PREAD.store(true, Ordering::Release);
        let release = Release;
        let reader = {
            let handle = Arc::clone(&handle);
            tokio::spawn(async move {
                let mut byte = [0];
                handle.read(&mut byte, Some(1)).await
            })
        };
        let deadline = Duration::from_secs(5);
        timeout(deadline, async {
            while PREAD_STARTED.load(Ordering::Acquire) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the first pread must be in the worker");
        let mut byte = [0];
        timeout(deadline, async {
            assert_eq!(handle.read(&mut byte, Some(2)).await.unwrap(), 1);
            assert_eq!(byte, [b'c']);
            handle.stat().await.unwrap();
        })
        .await
        .expect("independent read and stat must not queue behind pread");
        let wait = Duration::from_millis(50);
        reader.abort();
        assert!(reader.await.unwrap_err().is_cancelled());

        // The detached blocking worker still owns the descriptor. Cancel each
        // operation while it is waiting for the drain.
        assert!(timeout(wait, handle.read(&mut byte, None)).await.is_err());
        assert!(timeout(wait, handle.write(b"x", Some(0))).await.is_err());
        assert!(timeout(wait, handle.truncate(0)).await.is_err());
        assert!(timeout(wait, handle.close()).await.is_err());
        // A request larger than the shared limit must drain, even with
        // spare slots. No worker or temporary buffer is queued for it.
        let mut large = vec![0; MAX_SHARED_READ_BYTES + 1];
        assert!(
            timeout(wait, handle.read(&mut large, Some(2)))
                .await
                .is_err()
        );

        // Fill the remaining slots with independent blocking jobs. The
        // next small read normally completes at once, but now must wait.
        let mut readers = tokio::task::JoinSet::new();
        for _ in 1..MAX_SHARED_JOBS {
            let handle = Arc::clone(&handle);
            readers.spawn(async move {
                let mut byte = [0];
                assert_eq!(handle.read(&mut byte, Some(1)).await.unwrap(), 1);
                assert_eq!(byte, [b'b']);
            });
        }
        timeout(deadline, async {
            while PREAD_STARTED.load(Ordering::Acquire) < MAX_SHARED_JOBS {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("all shared slots should overlap");
        assert!(
            timeout(wait, handle.read(&mut byte, Some(2)))
                .await
                .is_err()
        );
        assert_eq!(PREAD_STARTED.load(Ordering::Acquire), MAX_SHARED_JOBS);

        drop(release);
        timeout(deadline, async {
            while let Some(result) = readers.join_next().await {
                result.unwrap();
            }
            assert_eq!(handle.read(&mut byte, None).await.unwrap(), 1);
            assert_eq!(byte, [b'a']);
            handle.close().await.unwrap();
            let error = handle.read(&mut byte, Some(0)).await.unwrap_err();
            assert_eq!(error.code, ErrorCode::Ebadf);
            assert_eq!(error.path.as_deref(), Some(HELD_PREAD));
        })
        .await
        .expect("the worker must release admission on completion");
    }

    /// Close must wait for a read in a worker, not return while the worker
    /// still reads through the descriptor it is meant to have closed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn close_waits_for_a_read_that_holds_the_descriptor() {
        use std::sync::atomic::Ordering;
        let root = tempfile::tempdir().expect("create host close fixture");
        let fs = Loopback::new(HostFs::new(root.path()));
        let writer = fs.open(HELD_PATH, "w", 0o666).await.unwrap();
        assert_eq!(writer.write(b"x", Some(0)).await.unwrap(), 1);
        writer.close().await.unwrap();
        let handle = fs.open(HELD_PATH, "r", 0).await.unwrap();
        HOLDING_READ.store(true, Ordering::Release);
        let reader = {
            let handle = Arc::clone(&handle);
            tokio::spawn(async move {
                let mut byte = [0_u8; 1];
                handle
                    .read(&mut byte, None)
                    .await
                    .map(|count| (count, byte[0]))
            })
        };
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(!reader.is_finished(), "the read must be held in its worker");
        let closer = {
            let handle = Arc::clone(&handle);
            tokio::spawn(async move { handle.close().await })
        };
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let closed_early = closer.is_finished();
        HOLDING_READ.store(false, Ordering::Release);
        assert!(
            !closed_early,
            "close returned while a read still held the descriptor"
        );
        assert_eq!(reader.await.unwrap().unwrap(), (1, b'x'));
        closer.await.unwrap().unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_cursor_reads_on_one_handle_each_get_their_own_range() {
        const RECORDS: u32 = 400;
        const TASKS: u32 = 4;
        let root = tempfile::tempdir().expect("create host cursor fixture");
        let fs = Loopback::new(HostFs::new(root.path()));
        let contents: Vec<u8> = (0..RECORDS).flat_map(u32::to_le_bytes).collect();
        let writer = fs.open("/records", "w", 0o666).await.unwrap();
        assert_eq!(
            writer.write(&contents, Some(0)).await.unwrap(),
            contents.len()
        );
        writer.close().await.unwrap();

        let handle = fs.open("/records", "r", 0).await.unwrap();
        let mut tasks = Vec::new();
        for _ in 0..TASKS {
            let handle = Arc::clone(&handle);
            tasks.push(tokio::spawn(async move {
                let mut seen = Vec::new();
                for _ in 0..RECORDS / TASKS {
                    let mut record = [0_u8; 4];
                    assert_eq!(handle.read(&mut record, None).await.unwrap(), 4);
                    seen.push(u32::from_le_bytes(record));
                }
                seen
            }));
        }
        let mut seen = Vec::new();
        for task in tasks {
            seen.extend(task.await.unwrap());
        }
        seen.sort_unstable();
        assert_eq!(
            seen,
            (0..RECORDS).collect::<Vec<_>>(),
            "two cursor reads on one handle returned the same range"
        );
        let mut record = [0_u8; 4];
        assert_eq!(handle.read(&mut record, None).await.unwrap(), 0);
        handle.close().await.unwrap();
    }
}
