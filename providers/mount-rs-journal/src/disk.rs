//! Keep file operations relative to the open volume directory. The block
//! file is never renamed and holds the exclusive lock across checkpoints.
use crate::{Volume, invalid};
use mount_rs_core::{ErrorCode, FsError, Result};
use rustix::fs::{self, Mode, OFlags};
use std::fs::{File, TryLockError};
use std::io::ErrorKind;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub(crate) const BLOCKS: &str = "blocks.pack";
pub(crate) const METADATA: &str = "metadata.log";

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Access {
    Serve,
    /// A configured identity requires a complete, existing pair.
    Existing,
    /// Fail if even an empty destination directory is already present.
    Create,
    /// A stopped source. Never create it or repair a torn tail.
    Inspect,
}

pub(crate) struct Files {
    pub parent: File,
    pub directory: Arc<Directory>,
    pub blocks: File,
    pub metadata: File,
    pub access: Access,
}

// Relative I/O stays on the original volume even if an operator moves it.
// Remember its configured name too. A valid descriptor alone does not
// guarantee that a fresh server would open the same files.
pub(crate) struct Directory {
    pub file: File,
    path: PathBuf,
    identity: (u64, u64),
}

impl Directory {
    fn check(&self) -> Result<()> {
        let info = std::fs::symlink_metadata(&self.path)
            .map_err(|_| invalid("journal directory is missing or inaccessible"))?;
        if !info.is_dir()
            || self.identity != (info.dev(), info.ino())
            || info.uid() != rustix::process::geteuid().as_raw()
            || info.mode() & 0o077 != 0
        {
            return Err(invalid("journal directory changed or is no longer private"));
        }
        Ok(())
    }
}

pub(crate) fn io(error: impl Into<std::io::Error>) -> FsError {
    let e = error.into();
    let code = match e.kind() {
        // A host file size ceiling applies to the shared pack or log.
        // Even a one-byte PUT or a lease renewal can reach it. EFBIG
        // would incorrectly tell the client to shrink its request.
        ErrorKind::StorageFull | ErrorKind::FileTooLarge => ErrorCode::Enospc,
        ErrorKind::QuotaExceeded => ErrorCode::Edquot,
        ErrorKind::ReadOnlyFilesystem => ErrorCode::Erofs,
        ErrorKind::PermissionDenied => ErrorCode::Eacces,
        ErrorKind::NotFound => ErrorCode::Enoent,
        ErrorKind::AlreadyExists => ErrorCode::Eexist,
        _ => ErrorCode::Eio,
    };
    FsError::new(code)
        .with_syscall("journal I/O")
        .with_message(e.to_string())
}

pub(crate) fn sync(file: &File) -> Result<()> {
    fs::fsync(file).map_err(io)
}

// A renamed file can still have a single link and the right length.
// Detect accidental replacement or truncation before acknowledging more
// changes. This assumes a trusted, stationary volume directory.
pub(crate) fn check_file(
    directory: &Directory,
    name: &str,
    file: &File,
    allowed: impl std::ops::RangeBounds<u64>,
) -> Result<()> {
    directory.check()?;
    let opened = fs::fstat(file).map_err(io)?;
    let path = fs::statat(&directory.file, name, fs::AtFlags::SYMLINK_NOFOLLOW)
        .map_err(|_| invalid("journal component is missing or inaccessible"))?;
    if (opened.st_dev, opened.st_ino) != (path.st_dev, path.st_ino)
        || path.st_nlink != 1
        || path.st_uid != rustix::process::geteuid().as_raw()
        || path.st_mode & 0o077 != 0
        || !u64::try_from(path.st_size).is_ok_and(|len| allowed.contains(&len))
    {
        return Err(invalid(
            "journal file moved, linked, exposed or resized outside the store",
        ));
    }
    Ok(())
}

fn private(file: &File, directory: bool) -> Result<std::fs::Metadata> {
    let meta = file.metadata().map_err(io)?;
    if (directory && !meta.is_dir())
        || (!directory && (!meta.is_file() || meta.nlink() != 1))
        || meta.uid() != rustix::process::geteuid().as_raw()
        || meta.mode() & 0o077 != 0
    {
        return Err(FsError::new(ErrorCode::Eacces).with_message(
            "local journal requires a private directory and private, single-link regular files",
        ));
    }
    Ok(meta)
}

fn component(dir: &File, name: &str, access: Access) -> Result<File> {
    let mode = if access == Access::Inspect {
        OFlags::RDONLY
    } else {
        OFlags::RDWR
    };
    let mut flags = mode | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
    if access == Access::Create {
        flags |= OFlags::CREATE | OFlags::EXCL;
    }
    let file = File::from(fs::openat(dir, name, flags, Mode::RUSR | Mode::WUSR).map_err(io)?);
    private(&file, false)?;
    Ok(file)
}

impl Files {
    pub fn open(path: &Path, access: Access) -> Result<Self> {
        let name = path
            .file_name()
            .ok_or_else(|| FsError::new(ErrorCode::Einval))?;
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let location = std::path::absolute(parent.join(name)).map_err(io)?;
        let parent = File::from(
            fs::open(
                parent,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .map_err(io)?,
        );
        let access = if matches!(access, Access::Inspect | Access::Existing) {
            access
        } else {
            match fs::mkdirat(&parent, name, Mode::RWXU) {
                Ok(()) => Access::Create,
                Err(rustix::io::Errno::EXIST) if access == Access::Serve => Access::Serve,
                Err(e) => return Err(io(e)),
            }
        };
        let directory = File::from(
            fs::openat(
                &parent,
                name,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .map_err(io)?,
        );
        let info = private(&directory, true)?;
        let blocks = component(&directory, BLOCKS, access)?;
        blocks.try_lock().map_err(|err| match err {
            TryLockError::WouldBlock => {
                FsError::new(ErrorCode::Ebusy).with_message("local journal is already open")
            }
            TryLockError::Error(e) => io(e),
        })?;
        let metadata = component(&directory, METADATA, access)?;
        Ok(Self {
            parent,
            directory: Arc::new(Directory {
                file: directory,
                path: location,
                identity: (info.dev(), info.ino()),
            }),
            blocks,
            metadata,
            access,
        })
    }
}

pub(crate) fn identity() -> Result<Volume> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).map_err(|_| invalid("cannot generate a journal identity"))?;
    Ok(bytes)
}

/// The old log stays authoritative until the atomic replacement. Use a
/// fresh private name even after a crash. Never trust a leftover scratch
/// file as a recovery source or truncate a file we did not create.
pub(crate) fn checkpoint(dir: &File, old: &File, record: &[u8]) -> Result<File> {
    use std::os::unix::fs::FileExt;
    let expected = old.metadata().map_err(io)?;
    let present = component(dir, METADATA, Access::Serve)?
        .metadata()
        .map_err(io)?;
    if (present.dev(), present.ino()) != (expected.dev(), expected.ino()) {
        return Err(invalid("journal metadata file changed"));
    }
    let name = format!(".checkpoint-{:032x}", u128::from_be_bytes(identity()?));
    let scratch = component(dir, &name, Access::Create)?;
    let install = || {
        scratch.write_all_at(record, 0).map_err(io)?;
        sync(&scratch)?;
        fs::renameat(dir, name.as_str(), dir, METADATA).map_err(io)?;
        Ok(())
    };
    if let Err(error) = install() {
        let _ = fs::unlinkat(dir, name.as_str(), fs::AtFlags::empty());
        return Err(error);
    }
    sync(dir)?;
    Ok(scratch)
}
