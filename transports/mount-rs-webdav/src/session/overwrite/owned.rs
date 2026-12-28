//! Identities for the entries a transfer may publish or remove. A path
//! becoming occupied again never gives a transfer ownership of its occupant.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use mount_rs_core::{
    ErrorCode, FsDriver, FsError, GuardedMutation, GuardedMutationResult, MkdirOptions,
    ObservedEntry, OpenFlags, PathGuard, PathIdentity, Result, Stats,
};

use super::{
    Failure, MAX_DIRECTORY_ENTRIES, MutationFileCloseGuard, Transfer, basename, join, parent,
    status_for_error,
};

pub(super) fn stale() -> FsError {
    FsError::new(ErrorCode::Estale).with_syscall("rename")
}

pub(super) fn identity(stats: &Stats) -> Result<PathIdentity> {
    PathIdentity::from_stats(stats).ok_or_else(stale)
}

pub(super) async fn lookup(driver: &dyn FsDriver, path: &str) -> Result<Option<Stats>> {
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

pub(super) async fn observe(driver: &dyn FsDriver, path: &str) -> Result<ObservedEntry> {
    match lookup(driver, path).await? {
        Some(stats) => Ok(ObservedEntry::Identity(identity(&stats)?)),
        None => Ok(ObservedEntry::Absent),
    }
}

pub(super) async fn require(
    driver: &dyn FsDriver,
    path: &str,
    expected: ObservedEntry,
) -> Result<()> {
    if observe(driver, path).await? != expected {
        return Err(stale());
    }
    Ok(())
}

pub(super) async fn directory(driver: &dyn FsDriver, mut path: String) -> Result<PathGuard> {
    let stats = driver.stat(&path).await?;
    if !stats.is_directory() {
        return Err(stale());
    }
    let id = identity(&stats)?;
    // A plain file COPY can address its parent through a link. Guards
    // check the final component without following it. Resolve that link
    // and require the directory the original stat actually observed.
    if driver.supports_guarded_mutations() && path != "/" && driver.capabilities().symlinks {
        // MemoryFs and ChunkedFs bound link resolution at 40 hops.
        for _ in 0..=40 {
            let current = lookup(driver, &path).await?.ok_or_else(stale)?;
            if !current.is_symbolic_link() {
                if identity(&current)? != id {
                    return Err(stale());
                }
                return Ok(PathGuard { path, identity: id });
            }
            let link = driver.readlink(&path).await?;
            path = if link.starts_with('/') {
                mount_rs_core::path::normalize_path(&link)
            } else {
                join(&parent(&path), &link)
            };
        }
        return Err(FsError::new(ErrorCode::Eloop).with_syscall("readlink"));
    }
    Ok(PathGuard { path, identity: id })
}

async fn check_parent(driver: &dyn FsDriver, parent: &PathGuard) -> Result<()> {
    if identity(&driver.stat(&parent.path).await?)? != parent.identity {
        return Err(stale());
    }
    Ok(())
}

pub(super) async fn create_file(
    transfer: &Arc<Transfer>,
    parent: &PathGuard,
    path: &str,
) -> Result<(MutationFileCloseGuard, PathIdentity)> {
    let driver = transfer.driver.as_ref();
    if driver.supports_guarded_mutations() {
        let request = GuardedMutation::Open {
            parent: parent.clone(),
            name: basename(path),
            observed: ObservedEntry::Absent,
            flags: OpenFlags::parse("wx", path)?,
            mode: 0o666,
        };
        let GuardedMutationResult::Opened { handle, identity } =
            driver.guarded_mutation(request).await?
        else {
            return Err(stale());
        };
        return Ok((MutationFileCloseGuard::new(handle), identity));
    }
    check_parent(driver, parent).await?;
    let writer =
        MutationFileCloseGuard::copying(driver.open(path, "wx", 0o666).await?, transfer.clone());
    // Even if the path changed while open was completing, fstat describes
    // the file we created, never its replacement.
    let id = identity(&writer.handle().stat().await?)?;
    Ok((writer, id))
}

pub(super) async fn mkdir(
    driver: &dyn FsDriver,
    parent: &PathGuard,
    path: &str,
    mode: Option<u32>,
) -> Result<PathIdentity> {
    if driver.supports_guarded_mutations() {
        let request = GuardedMutation::Mkdir {
            parent: parent.clone(),
            name: basename(path),
            mode: mode.unwrap_or(0o777),
        };
        let GuardedMutationResult::Created(identity) = driver.guarded_mutation(request).await?
        else {
            return Err(stale());
        };
        return Ok(identity);
    }
    check_parent(driver, parent).await?;
    driver
        .mkdir(
            path,
            MkdirOptions {
                recursive: false,
                mode,
            },
        )
        .await?;
    // Plain mkdir has no handle. Bind its identity immediately, before
    // enumerating the source or starting any writes under this name.
    let stats = lookup(driver, path).await?.ok_or_else(stale)?;
    if !stats.is_directory() {
        return Err(stale());
    }
    identity(&stats)
}

pub(super) async fn rename(
    driver: &dyn FsDriver,
    from_parent: &PathGuard,
    from: &PathGuard,
    to_parent: &PathGuard,
    to: &str,
    destination: ObservedEntry,
    cancelled: impl FnOnce() -> bool,
) -> Result<()> {
    let source = ObservedEntry::Identity(from.identity);
    let guarded = driver.supports_guarded_mutations();
    if !guarded {
        check_parent(driver, to_parent).await?;
        require(driver, to, destination).await?;
        check_parent(driver, from_parent).await?;
        require(driver, &from.path, source).await?;
    }
    // No await between this decision and handing off the mutation.
    if cancelled() {
        return Err(FsError::new(ErrorCode::Eintr));
    }
    if guarded {
        driver
            .guarded_mutation(GuardedMutation::Rename {
                from_parent: from_parent.clone(),
                from_name: basename(&from.path),
                source,
                to_parent: to_parent.clone(),
                to_name: basename(to),
                destination,
            })
            .await?;
    } else {
        driver.rename(&from.path, to).await?;
    }
    Ok(())
}

// Record names relative to their owning directory. A bounded listing gives
// us the old entries before the save. For a stage, only successful exclusive
// creates enter this tree. Cleanup never adopts new children from a relist.
pub(super) struct Tree {
    pub(super) identity: PathIdentity,
    pub(super) children: Option<BTreeMap<String, Tree>>,
}

impl Tree {
    pub(super) fn new(identity: PathIdentity, directory: bool) -> Self {
        Self {
            identity,
            children: directory.then(BTreeMap::new),
        }
    }

    pub(super) fn capture<'a>(
        driver: &'a dyn FsDriver,
        path: &'a str,
        stats: &'a Stats,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<Self, Failure>> + Send + 'a>> {
        Box::pin(async move {
            let failure = |error: FsError| Failure {
                path: path.to_owned(),
                collection: stats.is_directory(),
                status: status_for_error(error.code),
            };
            let mut tree = Self::new(identity(stats).map_err(failure)?, stats.is_directory());
            if let Some(children) = &mut tree.children {
                let entries = driver
                    .readdir_bounded(path, MAX_DIRECTORY_ENTRIES)
                    .await
                    .map_err(failure)?;
                for entry in entries {
                    let child = join(path, &entry.name);
                    let child_stats = lookup(driver, &child)
                        .await
                        .map_err(failure)?
                        .ok_or_else(|| failure(stale()))?;
                    if entry.is_directory() != child_stats.is_directory() {
                        return Err(failure(stale()));
                    }
                    children.insert(
                        entry.name,
                        Self::capture(driver, &child, &child_stats).await?,
                    );
                }
            }
            Ok(tree)
        })
    }

    pub(super) fn verify<'a>(
        &'a self,
        driver: &'a dyn FsDriver,
        path: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            require(driver, path, ObservedEntry::Identity(self.identity)).await?;
            if let Some(children) = &self.children {
                let entries = driver.readdir_bounded(path, MAX_DIRECTORY_ENTRIES).await?;
                if entries.len() != children.len() {
                    return Err(stale());
                }
                for entry in entries {
                    let child = children.get(&entry.name).ok_or_else(stale)?;
                    child.verify(driver, &join(path, &entry.name)).await?;
                }
            }
            Ok(())
        })
    }

    pub(super) fn remove<'a>(
        &'a self,
        driver: &'a dyn FsDriver,
        parent: &'a PathGuard,
        path: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            let entry = ObservedEntry::Identity(self.identity);
            if (self.children.is_some() || driver.supports_guarded_mutations())
                && observe(driver, path).await? != entry
            {
                return Ok(());
            }
            if let Some(children) = &self.children {
                let dir = PathGuard {
                    path: path.to_owned(),
                    identity: self.identity,
                };
                for (name, child) in children {
                    child.remove(driver, &dir, &join(path, name)).await?;
                }
            }
            let removed = if driver.supports_guarded_mutations() {
                let parent = parent.clone();
                let name = basename(path);
                let request = if self.children.is_some() {
                    GuardedMutation::Rmdir {
                        parent,
                        name,
                        entry,
                    }
                } else {
                    GuardedMutation::Unlink {
                        parent,
                        name,
                        entry,
                    }
                };
                driver.guarded_mutation(request).await.map(|_| ())
            } else {
                check_parent(driver, parent).await?;
                if observe(driver, path).await? != entry {
                    return Ok(());
                }
                if self.children.is_some() {
                    driver.rmdir(path).await
                } else {
                    driver.unlink(path).await
                }
            };
            match removed {
                Err(error) if error.code == ErrorCode::Enoent => Ok(()),
                result => result,
            }
        })
    }
}
