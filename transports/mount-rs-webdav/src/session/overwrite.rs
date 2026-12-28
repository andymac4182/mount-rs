//! Replacing an existing resource on a driver with atomic rename.
//! Until publication, a COPY owns its stage and a saved destination still
//! belongs to the caller. Only a confirmed publication transfers ownership.

use std::future::Future;
use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;

use mount_rs_core::turn_cell::TurnCell;
use mount_rs_core::{ErrorCode, FsError, ObservedEntry, PathGuard, PathIdentity, Result, Stats};
use tokio::runtime::Handle;
use uuid::Uuid;

use super::{
    Depth, Failure, MAX_DIRECTORY_ENTRIES, MutationFileCloseGuard, Transfer, WebdavError,
    WebdavResponse, WebdavSession, basename, join, parent, status_for_error,
};

mod owned;
use owned::{Tree, directory, identity, lookup, observe, rename, stale};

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

    // An opted-in writer may already be committing metadata. Keep its
    // buffer, close guard and stage together until that exact write settles.
    pub(super) async fn write_copy(
        &mut self,
        buffer: &mut Vec<u8>,
        range: Range<usize>,
        offset: u64,
    ) -> Result<usize> {
        let handle = self.handle.as_ref().expect("open COPY writer");
        if !handle.write_requires_completion() {
            return handle.write(&buffer[range], Some(offset)).await;
        }
        let writer = std::mem::take(self);
        let bytes = std::mem::take(buffer);
        let (writer, bytes, result) = finish_on_cancel(async move {
            let result = writer.handle().write(&bytes[range], Some(offset)).await;
            (writer, bytes, result)
        })
        .await;
        *self = writer;
        *buffer = bytes;
        result
    }
}

fn sibling(parent: &PathGuard) -> String {
    join(&parent.path, &format!(".dav-{}", Uuid::new_v4()))
}

pub(super) struct Temporary {
    transfer: Arc<Transfer>,
    parent: PathGuard,
    root: PathGuard,
    // The walk creates one child at a time. A cancelled create can own
    // the last reference and must record its result before releasing it.
    tree: Option<TurnCell<Tree>>,
}

impl Temporary {
    fn new(
        transfer: Arc<Transfer>,
        parent: PathGuard,
        path: String,
        id: PathIdentity,
        directory: bool,
    ) -> Self {
        Self {
            transfer,
            parent,
            root: PathGuard { path, identity: id },
            tree: Some(TurnCell::new(Tree::new(id, directory))),
        }
    }

    async fn file(
        transfer: Arc<Transfer>,
        parent: PathGuard,
    ) -> Result<(Arc<Self>, MutationFileCloseGuard)> {
        let path = sibling(&parent);
        finish_on_cancel(async move {
            let (mut writer, id) = owned::create_file(&transfer, &parent, &path).await?;
            let staged = Arc::new(Self::new(transfer, parent, path, id, false));
            writer.stage = Some(staged.clone());
            Ok((staged, writer))
        })
        .await
    }

    async fn directory(
        transfer: Arc<Transfer>,
        parent: PathGuard,
        mode: Option<u32>,
    ) -> Result<Self> {
        let path = sibling(&parent);
        finish_on_cancel(async move {
            let id = owned::mkdir(transfer.driver.as_ref(), &parent, &path, mode).await?;
            Ok(Self::new(transfer, parent, path, id, true))
        })
        .await
    }

    fn with_directory<T>(&self, path: &str, f: impl FnOnce(&mut Tree) -> T) -> Result<T> {
        let mut tree = self
            .tree
            .as_ref()
            .ok_or_else(stale)?
            .lock()
            .map_err(|_| stale())?;
        let mut dir = &mut *tree;
        if path != self.root.path {
            let relative = path
                .strip_prefix(&self.root.path)
                .and_then(|rest| rest.strip_prefix('/'))
                .ok_or_else(stale)?;
            for name in relative.split('/') {
                dir = dir
                    .children
                    .as_mut()
                    .and_then(|c| c.get_mut(name))
                    .ok_or_else(stale)?;
            }
        }
        if dir.children.is_none() {
            return Err(stale());
        }
        Ok(f(dir))
    }

    fn child_parent(&self, path: &str) -> Result<PathGuard> {
        let path = parent(path);
        let identity = self.with_directory(&path, |dir| dir.identity)?;
        Ok(PathGuard { path, identity })
    }

    fn record(&self, parent: &PathGuard, path: &str, child: Tree) -> Result<()> {
        self.with_directory(&parent.path, |dir| {
            dir.children.as_mut().unwrap().insert(basename(path), child);
        })
    }

    pub(super) async fn create_child(
        self: &Arc<Self>,
        path: &str,
    ) -> Result<MutationFileCloseGuard> {
        let stage = self.clone();
        let parent = self.child_parent(path)?;
        let path = path.to_owned();
        finish_on_cancel(async move {
            let (mut writer, id) = owned::create_file(&stage.transfer, &parent, &path).await?;
            writer.stage = Some(stage.clone());
            stage.record(&parent, &path, Tree::new(id, false))?;
            Ok(writer)
        })
        .await
    }

    pub(super) async fn create_subdirectory(
        self: &Arc<Self>,
        path: &str,
    ) -> Result<Option<String>> {
        let stage = self.clone();
        let parent = self.child_parent(path)?;
        let path = path.to_owned();
        finish_on_cancel(async move {
            let id = owned::mkdir(stage.transfer.driver.as_ref(), &parent, &path, None).await?;
            stage.record(&parent, &path, Tree::new(id, true))?;
            Ok(None)
        })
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

    fn take_cleanup(
        &mut self,
    ) -> Option<impl Future<Output = Result<()>> + Send + 'static + use<>> {
        let mut tree = self.tree.take()?;
        let transfer = self.transfer.clone();
        let parent = self.parent.clone();
        let path = self.root.path.clone();
        Some(async move {
            let tree = tree.get_mut();
            let driver = transfer.driver.as_ref();
            // Retry transient cleanup once. Each removal rechecks the
            // original identity, including after a lost acknowledgement.
            match tree.remove(driver, &parent, &path).await {
                Err(error)
                    if matches!(
                        error.code,
                        ErrorCode::Eio | ErrorCode::Ebusy | ErrorCode::Eintr | ErrorCode::Eagain
                    ) =>
                {
                    tree.remove(driver, &parent, &path).await
                }
                result => result,
            }
        })
    }

    async fn cleanup(&mut self) -> Result<()> {
        if let Some(work) = self.take_cleanup() {
            finish_on_cancel(work).await?;
        }
        Ok(())
    }

    async fn retire_backup(
        &mut self,
        original: Tree,
        destination: &str,
        incoming: PathIdentity,
    ) -> Result<()> {
        // A plain rename can queue after the last ownership check. Preserve
        // the backup if a different object won the name during that gap.
        let driver = self.transfer.driver.as_ref();
        if !driver.supports_guarded_mutations()
            && let Err(error) =
                owned::require(driver, destination, ObservedEntry::Identity(incoming)).await
        {
            self.tree = None;
            return Err(FsError::backend(format!(
                "WebDAV publication identity unconfirmed, saved destination retained ({error})"
            )));
        }
        self.record(&self.root, "old", original)?;
        self.cleanup().await.map_err(|error| {
            let message =
                format!("WebDAV destination already published, backup cleanup failed ({error})");
            error.with_message(message)
        })
    }

    // A refused restore must leave the saved data alone. Never include
    // "old" in ordinary scratch cleanup until publication is confirmed.
    async fn restore(&mut self, destination: &str, original: PathIdentity) -> Result<()> {
        let driver = self.transfer.driver.as_ref();
        let saved = PathGuard {
            path: join(&self.root.path, "old"),
            identity: original,
        };
        if observe(driver, &saved.path).await? != ObservedEntry::Absent {
            rename(
                driver,
                &self.root,
                &saved,
                &self.parent,
                destination,
                ObservedEntry::Absent,
                || false,
            )
            .await?;
        }
        self.cleanup().await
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

pub(super) struct CopySource {
    pub(super) file: MutationFileCloseGuard,
    pub(super) size: u64,
}

impl CopySource {
    pub(super) async fn open(transfer: Arc<Transfer>, path: &str) -> Result<Self> {
        let file = transfer.open_copy_file(path, "r", 0).await?;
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

type Reply = std::result::Result<WebdavResponse, WebdavError>;

fn failure(path: &str, collection: bool, error: &FsError) -> WebdavResponse {
    WebdavSession::multistatus(&[Failure {
        path: path.to_owned(),
        collection,
        status: status_for_error(error.code),
    }])
}

impl Transfer {
    pub(super) async fn open_copy_file(
        self: &Arc<Self>,
        path: &str,
        flags: &'static str,
        mode: u32,
    ) -> Result<MutationFileCloseGuard> {
        let path = path.to_owned();
        let transfer = self.clone();
        finish_on_cancel(async move {
            let handle = transfer.driver.open(&path, flags, mode).await?;
            Ok(MutationFileCloseGuard::copying(handle, transfer))
        })
        .await
    }

    // A provider can apply a rename and then lose the acknowledgement.
    // Require evidence at both names before retiring a backup.
    async fn published(&self, from: &str, to: &str, id: PathIdentity) -> bool {
        let driver = self.driver.as_ref();
        matches!(observe(driver, to).await, Ok(ObservedEntry::Identity(current)) if current == id)
            && matches!(observe(driver, from).await, Ok(ObservedEntry::Absent))
    }

    pub(super) async fn move_direct(
        self: Arc<Self>,
        source: &str,
        destination: &str,
        stats: &Stats,
    ) -> std::result::Result<(), WebdavError> {
        let source = source.to_owned();
        let destination = destination.to_owned();
        let identity = PathIdentity::from_stats(stats);
        finish_on_cancel(async move {
            let result = self.driver.rename(&source, &destination).await;
            if result.is_ok()
                || match identity {
                    Some(id) => self.published(&source, &destination, id).await,
                    None => false,
                }
            {
                self.committed(Some(&source), &destination).await?;
            }
            result.map_err(WebdavError::from)
        })
        .await
    }

    async fn stage_file(
        self: &Arc<Self>,
        source: &str,
        parent: &PathGuard,
    ) -> Result<Arc<Temporary>> {
        let from = CopySource::open(self.clone(), source).await?;
        let (staged, to) = match Temporary::file(self.clone(), parent.clone()).await {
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
        self: Arc<Self>,
        source: &str,
        destination: &str,
        stats: &Stats,
        target: &Stats,
        moving: bool,
        depth: Depth,
    ) -> Reply {
        let driver = self.driver.as_ref();
        let target_parent = directory(driver, parent(destination)).await?;
        let entry = lookup(driver, destination).await?.ok_or_else(stale)?;
        if !entry.is_symbolic_link() && identity(&entry)? != identity(target)? {
            return Err(stale().into());
        }
        let original = match Tree::capture(driver, destination, &entry).await {
            Ok(tree) => tree,
            Err(error) => return Ok(WebdavSession::multistatus(&[error])),
        };
        let save_destination = stats.is_directory() != entry.is_directory()
            || original
                .children
                .as_ref()
                .is_some_and(|children| !children.is_empty());

        let staged = if moving {
            None
        } else if stats.is_directory() {
            let tree = match Temporary::directory(self.clone(), target_parent.clone(), None).await {
                Ok(tree) => Arc::new(tree),
                Err(error) => return Ok(failure(source, true, &error)),
            };
            let failures = self
                .copy_children(
                    source,
                    &tree.root.path,
                    depth == Depth::Infinity,
                    Some(&tree),
                )
                .await;
            if !failures.is_empty() {
                Temporary::discard(tree).await?;
                return Ok(WebdavSession::multistatus(&failures));
            }
            Some(tree)
        } else {
            match self.stage_file(source, &target_parent).await {
                Ok(file) => Some(file),
                Err(error) => return Ok(failure(source, false, &error)),
            }
        };

        // Do not publish with a writer still holding the stage.
        let mut staged = staged
            .map(Arc::try_unwrap)
            .transpose()
            .map_err(|_| FsError::new(ErrorCode::Ebusy).with_syscall("rename"))?;
        let (incoming_parent, incoming) = match &staged {
            Some(stage) => (stage.parent.clone(), stage.root.clone()),
            None => {
                let entry = lookup(driver, source).await?.ok_or_else(stale)?;
                let id = identity(&entry)?;
                if !entry.is_symbolic_link() && id != identity(stats)? {
                    return Err(stale().into());
                }
                (
                    directory(driver, parent(source)).await?,
                    PathGuard {
                        path: source.to_owned(),
                        identity: id,
                    },
                )
            }
        };
        let backup = if save_destination {
            // Do not displace the destination for an already detached
            // stage. The publication rename checks its identity again.
            if let Some(stage) = &mut staged
                && let Err(error) = owned::require(
                    driver,
                    &incoming.path,
                    ObservedEntry::Identity(incoming.identity),
                )
                .await
            {
                stage.cleanup().await?;
                return Ok(failure(source, stats.is_directory(), &error));
            }
            match Temporary::directory(self.clone(), target_parent.clone(), Some(0o700)).await {
                Ok(saved) => Some(saved),
                Err(error) => {
                    if let Some(stage) = &mut staged {
                        stage.cleanup().await?;
                    }
                    return Ok(failure(destination, target.is_directory(), &error));
                }
            }
        } else {
            None
        };
        Publication {
            transfer: self,
            source: source.to_owned(),
            destination: destination.to_owned(),
            collection: stats.is_directory(),
            target_parent,
            original,
            incoming_parent,
            incoming,
            staged,
            backup,
        }
        .start()
        .await
    }
}

struct Publication {
    transfer: Arc<Transfer>,
    source: String,
    destination: String,
    collection: bool,
    target_parent: PathGuard,
    original: Tree,
    incoming_parent: PathGuard,
    incoming: PathGuard,
    staged: Option<Temporary>,
    backup: Option<Temporary>,
}

impl Publication {
    // A provider can dispatch a blocking rename before its future yields.
    // Dropping that future doesn't recall the job. Keep both names and all
    // recovery in one owner, even if the reply receiver goes away.
    async fn start(self) -> Reply {
        let Ok(runtime) = Handle::try_current() else {
            return self.run(|| false).await;
        };
        let (reply, receiver) = tokio::sync::oneshot::channel();
        runtime.spawn(async move {
            let result = self.run(|| reply.is_closed()).await;
            let _ = reply.send(result);
        });
        receiver
            .await
            .map_err(|_| FsError::backend("WebDAV publication task stopped"))?
    }

    async fn rollback(&mut self) -> Result<()> {
        let restored = match &mut self.backup {
            Some(saved) => {
                saved
                    .restore(&self.destination, self.original.identity)
                    .await
            }
            None => Ok(()),
        };
        let discarded = match &mut self.staged {
            Some(stage) => stage.cleanup().await,
            None => Ok(()),
        };
        restored.and(discarded)
    }

    async fn publish(&mut self, cancelled: impl Fn() -> bool) -> Result<()> {
        let driver = self.transfer.driver.as_ref();
        if cancelled() {
            return Err(FsError::new(ErrorCode::Eintr));
        }
        if self.collection
            && let Some(stage) = &mut self.staged
        {
            let tree = stage.tree.as_mut().unwrap().get_mut();
            tree.verify(driver, &stage.root.path).await?;
        }
        // After a cancelled save, restore once that rename has settled.
        // Once we submit publication, wait for its actual outcome instead.
        let expected = if self.backup.is_some() {
            ObservedEntry::Absent
        } else {
            ObservedEntry::Identity(self.original.identity)
        };
        rename(
            driver,
            &self.incoming_parent,
            &self.incoming,
            &self.target_parent,
            &self.destination,
            expected,
            cancelled,
        )
        .await
    }

    async fn run(mut self, cancelled: impl Fn() -> bool) -> Reply {
        let moving = self.staged.is_none();
        if cancelled() {
            self.rollback().await?;
            return Err(FsError::new(ErrorCode::Eintr).into());
        }
        if let Some(saved) = &self.backup {
            let from = PathGuard {
                path: self.destination.clone(),
                identity: self.original.identity,
            };
            let old = join(&saved.root.path, "old");
            let result = rename(
                self.transfer.driver.as_ref(),
                &self.target_parent,
                &from,
                &saved.root,
                &old,
                ObservedEntry::Absent,
                &cancelled,
            )
            .await;
            if let Err(error) = result {
                self.rollback().await?;
                return Ok(failure(
                    &self.destination,
                    self.original.children.is_some(),
                    &error,
                ));
            }
        }

        let result = self.publish(cancelled).await;
        let published = result.is_ok()
            || self
                .transfer
                .published(
                    &self.incoming.path,
                    &self.destination,
                    self.incoming.identity,
                )
                .await;
        if published {
            if let Some(stage) = &mut self.staged {
                stage.tree = None;
            }
            let cleanup = match &mut self.backup {
                Some(saved) => {
                    saved
                        .retire_backup(self.original, &self.destination, self.incoming.identity)
                        .await
                }
                None => Ok(()),
            };
            self.transfer
                .committed(moving.then_some(self.source.as_str()), &self.destination)
                .await?;
            cleanup?;
        } else {
            self.rollback().await?;
        }
        match result {
            Ok(()) => Ok(WebdavResponse::empty(204)),
            Err(error) if moving => Err(error.into()),
            Err(error) => Ok(failure(&self.source, self.collection, &error)),
        }
    }
}
