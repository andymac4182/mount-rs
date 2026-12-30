//! LocalFileSystem provides durable immutable Create, but rejects Update.
//! Only the catalog replacement needs a local compare-and-swap implementation.

use super::{PackOptions, PackedBlockStore};
use mount_rs_core::{ErrorCode, FsError, Result};
use object_store::UpdateVersion;
use std::fs::{File, TryLockError};
use std::path::Path;
use std::time::{Duration, Instant};

#[cfg(unix)]
use {
    object_store::local::LocalFileSystem,
    sha2::{Digest, Sha256},
    std::{
        io::{Read, Write},
        sync::Arc,
    },
};

impl PackedBlockStore {
    /// Coordinate pack publication between independently opened stores on
    /// this host. Configure a fresh store before cloning it. Use the same
    /// private directory for all participating writers. It must support file
    /// locks and exist before the first nonempty flush. Do not replace or
    /// remove its lock file. The remote conditional update is still required.
    pub fn with_publication_directory(mut self, directory: impl AsRef<Path>) -> Result<Self> {
        let directory = directory.as_ref();
        if directory.as_os_str().is_empty() {
            return Err(super::invalid("empty packed publication directory"));
        }
        let inner = std::sync::Arc::get_mut(&mut self.inner)
            .filter(|inner| inner.publisher.is_none())
            .ok_or_else(|| super::invalid("configure publication once before sharing the store"))?;
        let directory = std::path::absolute(directory).map_err(publication_error)?;
        inner.publisher = Some(directory.join("pack-publisher.lock"));
        Ok(self)
    }

    /// Keep the OS lock for the lifetime of this publication future. The
    /// shorter catalog.lock protects compare-and-rename, including against
    /// older writers and an uncancellable blocking rename after task abort.
    pub(super) async fn publication_turn(&self) -> Result<Option<File>> {
        let Some(path) = self.inner.publisher.clone() else {
            return Ok(None);
        };
        let open = move || {
            File::options()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(path)
                .map_err(publication_error)
        };
        let file = if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle
                .spawn_blocking(open)
                .await
                .map_err(|_| FsError::backend("packed publication worker stopped"))??
        } else {
            open()?
        };
        // Never fill the blocking pool with lock waiters. Its workers can
        // be needed by the current holder to upload or replace the root.
        let start = Instant::now();
        let mut delay = Duration::from_millis(1);
        loop {
            match file.try_lock() {
                Ok(()) => return Ok(Some(file)),
                Err(TryLockError::WouldBlock) => {
                    if start.elapsed() >= Duration::from_secs(30) {
                        return Err(FsError::new(ErrorCode::Eagain)
                            .with_message("timed out waiting for packed publication"));
                    }
                    async_io::Timer::after(delay).await;
                    delay = (delay * 2).min(Duration::from_millis(16));
                }
                Err(TryLockError::Error(error)) => return Err(publication_error(error)),
            }
        }
    }

    /// Open a dedicated, trusted local directory on a Unix filesystem with
    /// working file locks, file/directory fsync, hard links and atomic rename.
    pub fn open_local(directory: impl AsRef<Path>, options: PackOptions) -> Result<Self> {
        #[cfg(unix)]
        {
            let directory = directory.as_ref();
            if directory.as_os_str().is_empty() {
                return Err(super::invalid("empty packed directory"));
            }
            let existing = directory
                .ancestors()
                .find(|path| path.is_dir())
                .map(Path::to_owned);
            std::fs::create_dir_all(directory).map_err(local_error)?;
            for parent in directory.ancestors() {
                let dir = if parent.as_os_str().is_empty() {
                    Path::new(".")
                } else {
                    parent
                };
                File::open(dir)
                    .and_then(|file| file.sync_all())
                    .map_err(local_error)?;
                if Some(parent) == existing.as_deref() {
                    break;
                }
            }
            let store = Arc::new(
                LocalFileSystem::new_with_prefix(directory)
                    .map_err(super::io)?
                    .with_fsync(true),
            );
            let mut result = Self::new(store.clone(), "blocks", true, options)?
                .with_publication_directory(directory)?;
            let path = store
                .path_to_filesystem(&result.catalog_path())
                .map_err(super::io)?;
            Arc::get_mut(&mut result.inner)
                .expect("new packed store")
                .local_root = Some(path);
            Ok(result)
        }
        #[cfg(not(unix))]
        {
            let _ = (directory, options);
            Err(FsError::enotsup("local packed storage"))
        }
    }
}

fn publication_error(_: std::io::Error) -> FsError {
    FsError::backend("could not open or lock the packed publication file")
}

#[cfg(unix)]
fn local_error(_: std::io::Error) -> FsError {
    FsError::backend("failed to persist the local packed catalog")
}

/// Keep the lock inside the blocking operation, including when the async
/// caller goes away during the final rename or directory fsync.
pub(super) async fn replace(
    path: &Path,
    expected: &UpdateVersion,
    bytes: Vec<u8>,
) -> Result<Option<UpdateVersion>> {
    #[cfg(unix)]
    {
        let path = path.to_owned();
        let expected = expected.clone();
        let operation = move || {
            let directory = path
                .parent()
                .ok_or_else(|| super::invalid("missing catalog directory"))?;
            let lock = File::options()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(directory.join("catalog.lock"))
                .map_err(local_error)?;
            lock.lock().map_err(local_error)?;
            let mut current = Vec::new();
            File::open(&path)
                .map_err(local_error)?
                .take(super::catalog::MAX_ROOT_BYTES as u64 + 1)
                .read_to_end(&mut current)
                .map_err(local_error)?;
            if expected.e_tag != Some(hex::encode(Sha256::digest(&current))) {
                return Ok(None);
            }
            let mut stage = tempfile::NamedTempFile::new_in(directory).map_err(local_error)?;
            stage.write_all(&bytes).map_err(local_error)?;
            stage.as_file().sync_all().map_err(local_error)?;
            stage
                .persist(&path)
                .map_err(|error| local_error(error.error))?;
            File::open(directory)
                .and_then(|dir| dir.sync_all())
                .map_err(local_error)?;
            Ok(Some(UpdateVersion {
                e_tag: Some(hex::encode(Sha256::digest(&bytes))),
                version: None,
            }))
        };
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle
                .spawn_blocking(operation)
                .await
                .map_err(|_| FsError::backend("packed catalog worker stopped"))?
        } else {
            operation()
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (path, expected, bytes);
        Err(FsError::enotsup("local packed storage"))
    }
}
