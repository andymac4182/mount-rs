//! Replacing an existing resource on a driver with atomic rename.
//! A staged COPY owns only its new sibling. A saved destination belongs to
//! the caller until publication succeeds and must be restored on failure.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use mount_rs_core::{
    ErrorCode, FsDriver, FsError, GuardedMutation, MkdirOptions, ObservedEntry, PathGuard,
    PathIdentity, Result, Stats,
};
use tokio::runtime::Handle;
use uuid::Uuid;

use super::{
    Depth, Failure, MAX_DIRECTORY_ENTRIES, MutationFileCloseGuard, WebdavError, WebdavResponse,
    WebdavSession, basename, join, parent, status_for_error, status_of_error,
};

// Creation may have taken effect before the driver returns its handle.
// Finish that same operation on cancellation so its result has an owner.
// Likewise, don't interrupt cleanup or start it twice.
async fn finish_on_cancel<T: Send + 'static>(work: impl Future<Output = T> + Send + 'static) -> T {
    struct Pending<T: Send + 'static>(Option<Pin<Box<dyn Future<Output = T> + Send>>>);
    impl<T: Send + 'static> Drop for Pending<T> {
        fn drop(&mut self) {
            if !std::thread::panicking()
                && let Some(work) = self.0.take()
                && let Ok(runtime) = Handle::try_current()
            {
                runtime.spawn(work);
            }
        }
    }
    let mut pending = Pending::<T>(Some(Box::pin(work)));
    let result = pending.0.as_mut().unwrap().await;
    pending.0 = None;
    result
}

impl MutationFileCloseGuard {
    pub(super) async fn finish_copy(mut self) -> Result<()> {
        finish_on_cancel(async move { self.close().await }).await
    }
}

fn sibling(destination: &str) -> String {
    join(&parent(destination), &format!(".dav-{}", Uuid::new_v4()))
}

enum Cleanup {
    File,
    Tree,
    Restore {
        destination: String,
        incoming: Option<PathIdentity>,
    },
}

pub(super) struct Temporary {
    driver: Arc<dyn FsDriver>,
    path: String,
    cleanup: Option<Cleanup>,
}

impl Temporary {
    async fn file(
        driver: Arc<dyn FsDriver>,
        destination: &str,
    ) -> Result<(Arc<Self>, MutationFileCloseGuard)> {
        let path = sibling(destination);
        finish_on_cancel(async move {
            let file = driver.open(&path, "wx", 0o666).await?;
            let staged = Arc::new(Self {
                driver,
                path,
                cleanup: Some(Cleanup::File),
            });
            let mut writer = MutationFileCloseGuard::new(file);
            writer.stage = Some(Arc::clone(&staged));
            Ok((staged, writer))
        })
        .await
    }

    pub(super) async fn create_child(
        self: &Arc<Self>,
        path: &str,
    ) -> Result<MutationFileCloseGuard> {
        let stage = Arc::clone(self);
        let path = path.to_owned();
        finish_on_cancel(async move {
            let file = stage.driver.open(&path, "wx", 0o666).await?;
            let mut writer = MutationFileCloseGuard::new(file);
            writer.stage = Some(stage);
            Ok(writer)
        })
        .await
    }

    pub(super) async fn create_subdirectory(
        self: &Arc<Self>,
        path: &str,
    ) -> Result<Option<String>> {
        let stage = Arc::clone(self);
        let path = path.to_owned();
        finish_on_cancel(async move { stage.driver.mkdir(&path, MkdirOptions::default()).await })
            .await
    }

    // On a failed close a fallback can still hold the stage. It will do
    // the cleanup itself when it drops the last reference.
    async fn discard(stage: Arc<Self>) -> Result<()> {
        if let Ok(mut owned) = Arc::try_unwrap(stage) {
            owned.cleanup().await?;
        }
        Ok(())
    }

    async fn directory(
        driver: Arc<dyn FsDriver>,
        destination: &str,
        mode: Option<u32>,
    ) -> Result<Self> {
        let path = sibling(destination);
        finish_on_cancel(async move {
            driver
                .mkdir(
                    &path,
                    MkdirOptions {
                        recursive: false,
                        mode,
                    },
                )
                .await?;
            Ok(Self {
                driver,
                path,
                cleanup: Some(Cleanup::Tree),
            })
        })
        .await
    }

    // A rename cannot replace a nonempty directory or change types.
    // Save the entire resource inside a directory we exclusively created.
    async fn save(
        driver: Arc<dyn FsDriver>,
        destination: &str,
        incoming: Option<PathIdentity>,
    ) -> Result<Self> {
        let mut saved = Self::directory(driver, destination, Some(0o700)).await?;
        saved.cleanup = Some(Cleanup::Restore {
            destination: destination.to_owned(),
            incoming,
        });
        let old = join(&saved.path, "old");
        if let Err(error) = saved.driver.rename(destination, &old).await {
            saved.cleanup().await?;
            return Err(error);
        }
        Ok(saved)
    }

    fn take_cleanup(
        &mut self,
    ) -> Option<impl Future<Output = Result<()>> + Send + 'static + use<>> {
        let action = self.cleanup.take()?;
        let driver = Arc::clone(&self.driver);
        let path = std::mem::take(&mut self.path);
        Some(async move {
            match action {
                Cleanup::File => match driver.unlink(&path).await {
                    Err(error) if error.code == ErrorCode::Enoent => return Ok(()),
                    result => return result,
                },
                Cleanup::Tree => {}
                Cleanup::Restore {
                    destination,
                    incoming,
                } => {
                    let saved = join(&path, "old");
                    match lookup(driver.as_ref(), &destination).await? {
                        None => {
                            restore(driver.as_ref(), &saved, &destination).await?;
                            return driver.rmdir(&path).await;
                        }
                        // A driver may have published before its last await.
                        Some(current)
                            if incoming.is_some()
                                && PathIdentity::from_stats(&current) == incoming => {}
                        // Never overwrite a new occupant or discard the backup
                        // without evidence that the incoming name was published.
                        Some(_) => return driver.rmdir(&path).await,
                    }
                }
            }
            // A failed source listing can mean that bounded listing is
            // unavailable even for our own (empty) staging directory.
            match driver.rmdir(&path).await {
                Ok(()) => return Ok(()),
                Err(error) if error.code == ErrorCode::Enoent => return Ok(()),
                Err(error) if matches!(error.code, ErrorCode::Enotempty | ErrorCode::Eexist) => {}
                Err(error) => return Err(error),
            }
            let (failures, _) = WebdavSession::delete_tree(driver.as_ref(), &path).await;
            if failures.is_empty() {
                Ok(())
            } else {
                Err(FsError::new(ErrorCode::Eio).with_syscall("cleanup"))
            }
        })
    }

    async fn cleanup(&mut self) -> Result<()> {
        if let Some(work) = self.take_cleanup() {
            finish_on_cancel(work).await?;
        }
        Ok(())
    }
}

impl Drop for Temporary {
    fn drop(&mut self) {
        if let Some(work) = self.take_cleanup()
            && let Ok(runtime) = Handle::try_current()
        {
            runtime.spawn(work);
        }
    }
}

async fn lookup(driver: &dyn FsDriver, path: &str) -> Result<Option<Stats>> {
    let result = match driver.lstat(path).await {
        Err(error) if error.code == ErrorCode::Enosys => driver.stat(path).await,
        result => result,
    };
    match result {
        Ok(stats) => Ok(Some(stats)),
        Err(error) if error.code == ErrorCode::Enoent => Ok(None),
        Err(error) => Err(error),
    }
}

// A rollback is never an instruction to overwrite a different writer.
// Where available, check absence again inside the driver's rename.
async fn restore(driver: &dyn FsDriver, saved: &str, destination: &str) -> Result<()> {
    if !driver.supports_guarded_mutations() {
        return driver.rename(saved, destination).await;
    }
    async fn guard(driver: &dyn FsDriver, path: String) -> Result<PathGuard> {
        let identity = PathIdentity::from_stats(&driver.lstat(&path).await?)
            .ok_or_else(|| FsError::new(ErrorCode::Estale).with_syscall("rename"))?;
        Ok(PathGuard { path, identity })
    }
    driver
        .guarded_mutation(GuardedMutation::Rename {
            from_parent: guard(driver, parent(saved)).await?,
            from_name: basename(saved),
            source: ObservedEntry::Identity(guard(driver, saved.to_owned()).await?.identity),
            to_parent: guard(driver, parent(destination)).await?,
            to_name: basename(destination),
            destination: ObservedEntry::Absent,
        })
        .await?;
    Ok(())
}

// Check the listing bound on the original tree before displacing it.
// An empty destination collection allows a single directory rename.
fn check_destination<'a>(
    driver: &'a dyn FsDriver,
    path: &'a str,
) -> Pin<Box<dyn Future<Output = std::result::Result<bool, Failure>> + Send + 'a>> {
    Box::pin(async move {
        let entries = driver
            .readdir_bounded(path, MAX_DIRECTORY_ENTRIES)
            .await
            .map_err(|error| Failure {
                path: path.to_owned(),
                collection: true,
                status: status_for_error(error.code),
            })?;
        for entry in &entries {
            if entry.is_directory() {
                check_destination(driver, &join(path, &entry.name)).await?;
            }
        }
        Ok(entries.is_empty())
    })
}

pub(super) struct CopySource {
    pub(super) file: MutationFileCloseGuard,
    pub(super) size: u64,
}

impl CopySource {
    pub(super) async fn open(driver: Arc<dyn FsDriver>, path: &str) -> Result<Self> {
        let path = path.to_owned();
        let file = finish_on_cancel(async move {
            driver
                .open(&path, "r", 0)
                .await
                .map(MutationFileCloseGuard::new)
        })
        .await?;
        // A delayed open can see a newer file. Use that handle's length,
        // pinning the version where supported, just as for a GET.
        let handle = file.handle();
        let stats = match handle.pin_read_version().await {
            Ok(Some(stats)) => Ok(stats),
            Ok(None) => handle.stat().await,
            Err(error) => Err(error),
        };
        let error = match stats {
            Ok(stats) if stats.is_file() => {
                return Ok(Self {
                    file,
                    size: stats.size,
                });
            }
            Ok(_) => FsError::new(ErrorCode::Eperm).with_syscall("read"),
            Err(error) => error,
        };
        let _ = file.finish_copy().await;
        Err(error)
    }
}

impl WebdavSession {
    async fn stage_file(&self, source: &str, destination: &str) -> Result<Arc<Temporary>> {
        let from = CopySource::open(self.driver.clone(), source).await?;
        let (staged, to) = match Temporary::file(self.driver.clone(), destination).await {
            Ok(value) => value,
            Err(error) => {
                let _ = from.file.finish_copy().await;
                return Err(error);
            }
        };
        if let Err(error) = self.copy_handles(from, to).await {
            Temporary::discard(staged).await?;
            return Err(error);
        }
        Ok(staged)
    }

    pub(super) async fn overwrite(
        &self,
        source: &str,
        destination: &str,
        stats: &Stats,
        target: &Stats,
        moving: bool,
        depth: Depth,
    ) -> std::result::Result<WebdavResponse, WebdavError> {
        let save_destination = if target.is_directory() {
            match check_destination(self.driver.as_ref(), destination).await {
                Ok(empty) => !empty || !stats.is_directory(),
                Err(failure) => return Ok(self.multistatus(&[failure])),
            }
        } else {
            stats.is_directory()
        };
        let copy_error = |status| {
            self.multistatus(&[Failure {
                path: source.to_owned(),
                collection: stats.is_directory(),
                status,
            }])
        };
        let staged = if moving {
            None
        } else if stats.is_directory() {
            let tree = match Temporary::directory(self.driver.clone(), destination, None).await {
                Ok(tree) => Arc::new(tree),
                Err(error) => return Ok(copy_error(status_for_error(error.code))),
            };
            let failures = self
                .copy_children(source, &tree.path, depth == Depth::Infinity, Some(&tree))
                .await;
            if !failures.is_empty() {
                Temporary::discard(tree).await?;
                return Ok(self.multistatus(&failures));
            }
            Some(tree)
        } else {
            match self.stage_file(source, destination).await {
                Ok(file) => Some(file),
                Err(error) => return Ok(copy_error(status_for_error(error.code))),
            }
        };

        // Do not publish with a writer still holding the stage.
        let mut staged = staged
            .map(Arc::try_unwrap)
            .transpose()
            .map_err(|_| FsError::new(ErrorCode::Ebusy).with_syscall("rename"))?;
        let incoming = staged.as_ref().map_or(source, |entry| entry.path.as_str());
        let identity = match self.link_stat(incoming).await {
            Ok(entry) => PathIdentity::from_stats(&entry),
            Err(error) => {
                if let Some(staged) = &mut staged {
                    staged.cleanup().await?;
                    return Ok(copy_error(status_of_error(&error)));
                }
                return Err(error);
            }
        };
        let mut backup = if save_destination {
            match Temporary::save(self.driver.clone(), destination, identity).await {
                Ok(saved) => Some(saved),
                Err(error) => {
                    if let Some(staged) = &mut staged {
                        staged.cleanup().await?;
                    }
                    return Ok(self.multistatus(&[Failure {
                        path: destination.to_owned(),
                        collection: target.is_directory(),
                        status: status_for_error(error.code),
                    }]));
                }
            }
        } else {
            None
        };

        let result = self.driver.rename(incoming, destination).await;
        // A provider can apply the rename and then fail to acknowledge it.
        // Preserve that error, but reconcile a confirmed change just like
        // success, including the lock and durable-driver barriers.
        let published = result.is_ok()
            || (identity.is_some()
                && matches!(lookup(self.driver.as_ref(), destination).await,
                Ok(Some(current)) if PathIdentity::from_stats(&current) == identity));
        if published {
            if let Some(staged) = &mut staged {
                staged.cleanup = None;
            }
            if let Some(saved) = &mut backup {
                saved.cleanup = Some(Cleanup::Tree);
            }
        }
        let recovery = match &mut backup {
            Some(saved) => saved.cleanup().await,
            None => Ok(()),
        };
        if let Some(staged) = &mut staged {
            staged.cleanup().await?;
        }
        if published {
            if moving {
                self.discard_unmapped(source).await?;
            }
            self.discard_unmapped(destination).await?;
            self.durability_barrier().await?;
        }
        recovery?;
        match result {
            Ok(()) => Ok(WebdavResponse::empty(204)),
            Err(error) if moving => Err(error.into()),
            Err(error) => Ok(copy_error(status_for_error(error.code))),
        }
    }
}
