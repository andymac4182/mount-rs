#![doc = include_str!("../README.md")]

mod catalog;
mod checkpoint;
mod file_history;
mod import;
mod landing;
mod metadata;
mod overwrite;
pub mod pages;
mod preview;
mod view;
mod writeback;

use mount_rs_core::park_cell::ParkCell;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use mount_rs_chunked::{ChunkedFs, ChunkedOptions};
use mount_rs_core::storage::{BlockStore, ConcurrentBackingId, Namespace};
use mount_rs_core::{ErrorCode, FsError, Result, backend_error};
use mount_rs_sqlite::SqliteBlockStore;
use rusqlite::{
    Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior, params,
};
use serde::{Deserialize, Serialize};

use catalog::*;
pub use checkpoint::Checkpoint;
pub use file_history::{PathHistory, PathRevisionDiff, PathState};
pub use landing::{LandMode, LandResult, LandingReview};
pub use metadata::BranchMetadata;
pub use mount_rs_merge::{Change, Conflict, MergeOptions, MergePolicy};
pub use overwrite::{CompactFileResult, FileOverwrite, OverwriteResult};
pub use view::BranchView;
pub use writeback::{BranchWritebackStatus, WritebackCheckout};

pub type BranchFs<B = SqliteBlockStore> = ChunkedFs<BranchMetadata<B>, B>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Head {
    pub id: u64,
    pub name: String,
    pub revision: u64,
    pub snapshot: bool,
}

/// The first parent is the previous target head. Only a true merge adds a
/// second parent. Restoration and replay provenance do not change ancestry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Revision {
    pub id: u64,
    pub parents: Vec<u64>,
    pub root: String,
    pub message: String,
    pub created_ms: u64,
    pub origin: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GcReport {
    pub revisions_removed: usize,
    pub pages_removed: usize,
    pub live_blocks: usize,
    /// External backing stores are never assumed to be exclusively owned.
    pub local_blocks_removed: Option<usize>,
}

struct Catalog {
    dir: PathBuf,
    id: String,
    local: bool,
    db: ParkCell<Connection>,
    queues: landing::Queues,
}

/// A pin prevents collection from racing reads, asynchronous writes or a
/// checkout's open, unlinked files. The kernel releases pins on process exit.
struct Pin {
    _file: File,
}

#[derive(Clone)]
pub struct Repository<B = SqliteBlockStore> {
    catalog: Arc<Catalog>,
    blocks: B,
    authority: ConcurrentBackingId,
}

fn create_file(path: &Path) -> Result<File> {
    File::options()
        .read(true)
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(|e| {
            if e.kind() == std::io::ErrorKind::AlreadyExists {
                FsError::new(ErrorCode::Eexist).with_message("repository file already exists")
            } else {
                backend_error(e)
            }
        })
}

fn connect(path: &Path) -> Result<Connection> {
    let db = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(backend_error)?;
    db.busy_timeout(Duration::from_secs(10))
        .map_err(backend_error)?;
    db.execute_batch("PRAGMA foreign_keys=ON; PRAGMA synchronous=FULL;")
        .map_err(backend_error)?;
    Ok(db)
}

async fn blocking<T: Send + 'static>(f: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(backend_error)?
}

impl Repository<SqliteBlockStore> {
    /// Create a new local repository. Never adopt an existing block database.
    pub async fn init(path: impl AsRef<Path>, options: ChunkedOptions) -> Result<Self> {
        // Check before creating the private payload database. A platform
        // without SQLite's physical-file guard cannot claim its authority.
        if !cfg!(any(
            target_os = "macos",
            all(target_os = "linux", target_env = "gnu")
        )) {
            return Err(FsError::enotsup("initialize private branch repository")
                .with_message("private SQLite branches require macOS or GNU Linux"));
        }
        let ns = mount_rs_chunked::initial_namespace(&options)?;
        let path = path.as_ref().to_owned();
        let (path, blocks) = blocking(move || {
            std::fs::create_dir_all(&path).map_err(backend_error)?;
            let path = path.canonicalize().map_err(backend_error)?;
            if path.join(CATALOG).exists() {
                return Err(FsError::new(ErrorCode::Eexist));
            }
            let file = path.join(BLOCKS);
            Ok((path, SqliteBlockStore::create_private(file)?))
        })
        .await?;
        Self::create(path, blocks, ns, true).await
    }

    pub async fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_owned();
        let (path, blocks) = blocking(move || {
            let file = path.join(BLOCKS);
            if !file.is_file() || !path.join(CATALOG).is_file() {
                return Err(
                    FsError::new(ErrorCode::Enoent).with_message("local repository not found")
                );
            }
            Ok((path, SqliteBlockStore::open_private(file)?))
        })
        .await?;
        Self::reopen(path, blocks, true).await
    }
}

impl<B: BlockStore + Clone + 'static> Repository<B> {
    pub async fn init_with(
        path: impl AsRef<Path>,
        blocks: B,
        options: ChunkedOptions,
    ) -> Result<Self> {
        let ns = mount_rs_chunked::initial_namespace(&options)?;
        Self::create(path.as_ref().to_owned(), blocks, ns, false).await
    }

    async fn create(dir: PathBuf, blocks: B, ns: Namespace, local: bool) -> Result<Self> {
        require_unwrapped(&blocks)?;
        let owner = blocks.repository_id().map(str::to_owned);
        if local != owner.is_some() {
            return Err(FsError::new(ErrorCode::Exdev)
                .with_message("create the repository before attaching a scoped block provider"));
        }
        let authority = blocks.prepare_concurrent_backing().await?;
        blocks.verify_concurrent_backing(authority).await?;
        let catalog = blocking(move || {
            std::fs::create_dir_all(&dir).map_err(backend_error)?;
            let dir = dir.canonicalize().map_err(backend_error)?;
            let file = dir.join(CATALOG);
            drop(create_file(&file)?);
            drop(create_file(&dir.join(PIN))?);
            let mut db = connect(&file)?;
            db.execute_batch("PRAGMA journal_mode=WAL;")
                .map_err(backend_error)?;
            let tx = db.transaction().map_err(backend_error)?;
            let id = initialize(&tx, authority, owner.as_deref(), &ns)?;
            tx.commit().map_err(backend_error)?;
            #[cfg(unix)]
            File::open(&dir)
                .and_then(|f| f.sync_all())
                .map_err(backend_error)?;
            Ok(Arc::new(Catalog {
                dir,
                id,
                local,
                db: ParkCell::new(db),
                queues: ParkCell::default(),
            }))
        })
        .await?;
        Ok(Self {
            catalog,
            blocks,
            authority,
        })
    }

    pub async fn open_with(path: impl AsRef<Path>, blocks: B) -> Result<Self> {
        Self::reopen(path.as_ref().to_owned(), blocks, false).await
    }

    async fn reopen(dir: PathBuf, blocks: B, local: bool) -> Result<Self> {
        require_unwrapped(&blocks)?;
        let (catalog, authority) = blocking(move || {
            if !dir.join(CATALOG).is_file() {
                return Err(FsError::new(ErrorCode::Enoent));
            }
            let dir = dir.canonicalize().map_err(backend_error)?;
            let db = connect(&dir.join(CATALOG))?;
            let (id, authority, is_local, format): (String, String, bool, i64) = db
                .query_row(
                    "SELECT repository,authority,local,format FROM repository WHERE singleton=1",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .map_err(backend_error)?;
            if format != 1 {
                return Err(FsError::new(ErrorCode::Enotsup));
            }
            if is_local != local {
                return Err(FsError::new(ErrorCode::Exdev)
                    .with_message("repository block provider mismatch"));
            }
            Ok((
                Arc::new(Catalog {
                    dir,
                    id,
                    local,
                    db: ParkCell::new(db),
                    queues: ParkCell::default(),
                }),
                ConcurrentBackingId::from_hex(&authority)?,
            ))
        })
        .await?;
        if blocks.repository_id().is_some_and(|id| id != catalog.id)
            || (local && blocks.repository_id().is_none())
        {
            return Err(
                FsError::new(ErrorCode::Exdev).with_message("block provider repository mismatch")
            );
        }
        blocks.verify_concurrent_backing(authority).await?;
        Ok(Self {
            catalog,
            blocks,
            authority,
        })
    }

    pub fn repository_id(&self) -> &str {
        &self.catalog.id
    }
    pub fn authority(&self) -> ConcurrentBackingId {
        self.authority
    }

    async fn db<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let catalog = self.catalog.clone();
        blocking(move || {
            let db = catalog
                .db
                .lock()
                .map_err(|_| backend_error("repository database mutex poisoned"))?;
            f(&db)
        })
        .await
    }

    async fn transaction<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.db(move |db| {
            let tx = Transaction::new_unchecked(db, TransactionBehavior::Immediate)
                .map_err(backend_error)?;
            let result = f(&tx)?;
            tx.commit().map_err(backend_error)?;
            Ok(result)
        })
        .await
    }

    fn pin(&self, exclusive: bool) -> Result<Arc<Pin>> {
        let file = File::options()
            .read(true)
            .write(true)
            .open(self.catalog.dir.join(PIN))
            .map_err(backend_error)?;
        (if exclusive {
            file.try_lock()
        } else {
            file.try_lock_shared()
        })
        .map_err(lock_error)?;
        Ok(Arc::new(Pin { _file: file }))
    }

    pub async fn list(&self) -> Result<Vec<Head>> {
        self.db(|db| {
            let mut stmt = db
                .prepare("SELECT name,revision,snapshot,id FROM heads ORDER BY name")
                .map_err(backend_error)?;
            stmt.query_map([], read_head)
                .map_err(backend_error)?
                .collect::<rusqlite::Result<_>>()
                .map_err(backend_error)
        })
        .await
    }

    pub async fn head(&self, reference: &str) -> Result<Revision> {
        let r = reference.to_owned();
        self.db(move |db| resolve(db, &r)).await
    }

    /// Follow first parents, newest first. Merge records expose both parents.
    pub async fn history(&self, reference: &str, limit: usize) -> Result<Vec<Revision>> {
        let r = reference.to_owned();
        self.db(move |db| {
            let tx = db.unchecked_transaction().map_err(backend_error)?;
            let mut item = resolve(&tx, &r)?;
            let mut out = Vec::new();
            while out.len() < limit {
                let next = item.parents.first().copied();
                out.push(item);
                let Some(id) = next else { break };
                if out.len() == limit {
                    break;
                }
                item = revision(&tx, id)?;
            }
            Ok(out)
        })
        .await
    }

    /// Retain a revision under an immutable name without traversing its tree.
    pub async fn snapshot(&self, source: &str, name: &str) -> Result<Head> {
        self.new_head(source, name, true).await
    }

    /// A writable fork shares the root. Block capabilities never cross repositories.
    pub async fn fork(&self, source: &str, name: &str) -> Result<Head> {
        self.fork_shared(source, name).await
    }

    /// Explicit shared-storage counterpart of the cross-repository copying fork.
    pub async fn fork_shared(&self, source: &str, name: &str) -> Result<Head> {
        self.new_head(source, name, false).await
    }

    async fn new_head(&self, source: &str, name: &str, snapshot: bool) -> Result<Head> {
        validate_name(name)?;
        self.blocks
            .verify_concurrent_backing(self.authority)
            .await?;
        let (source, name) = (source.to_owned(), name.to_owned());
        self.transaction(move |db| {
            let revision = resolve(db, &source)?.id;
            let id = insert_head(db, &name, revision, snapshot)?;
            Ok(Head {
                id,
                name,
                revision,
                snapshot,
            })
        })
        .await
    }

    /// Remove a name only. Collection considers all remaining names and parents.
    pub async fn delete(&self, name: &str) -> Result<()> {
        let name = name.to_owned();
        self.transaction(move |db| {
            let row = branch(db, &name)?;
            if row.head.name == "main" {
                return Err(FsError::new(ErrorCode::Eperm).with_message("main is permanent"));
            }
            row.require_idle()?;
            db.execute("DELETE FROM heads WHERE id=?1", [row.head.id])
                .map_err(backend_error)?;
            Ok(())
        })
        .await
    }

    pub async fn restore(&self, target: &str, source: &str) -> Result<Revision> {
        self.blocks
            .verify_concurrent_backing(self.authority)
            .await?;
        let (target, source) = (target.to_owned(), source.to_owned());
        self.transaction(move |db| {
            let row = branch(db, &target)?;
            row.require_writable()?;
            let from = resolve(db, &source)?;
            if lineage(db, from.id)? != lineage(db, row.head.revision)? {
                return Err(FsError::new(ErrorCode::Exdev)
                    .with_message("restore requires the same inode lineage"));
            }
            let rev = record(
                db,
                &from.root,
                &[row.head.revision],
                "restore",
                Some(from.id),
            )?;
            advance(db, &row, rev.id)?;
            Ok(rev)
        })
        .await
    }

    pub async fn view(&self, reference: &str) -> Result<BranchView<B>> {
        let pin = self.pin(false)?;
        self.blocks
            .verify_concurrent_backing(self.authority)
            .await?;
        let revision = self.head(reference).await?;
        Ok(BranchView::new(self.clone(), revision, pin))
    }

    /// Flush the backing provider. A live checkout owns its own dirty buffer
    /// and must call syncfs itself before handing off a branch.
    pub async fn sync(&self) -> Result<()> {
        self.blocks.flush().await?;
        self.blocks.verify_concurrent_backing(self.authority).await
    }
}

fn lock_error(e: std::fs::TryLockError) -> FsError {
    match e {
        std::fs::TryLockError::WouldBlock => {
            FsError::new(ErrorCode::Ebusy).with_message("repository is in use")
        }
        std::fs::TryLockError::Error(e) => backend_error(e),
    }
}
