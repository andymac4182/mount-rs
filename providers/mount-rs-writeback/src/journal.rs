//! Crash recovery for one writer on a trusted local filesystem. A journal
//! directory belongs to exactly one backing authority and namespace scope.
//! The owner holds the file lock until the last blocking job drops its Arc.
//!
//! Each successful mutation is a FULL-synchronous SQLite commit. A payload
//! precedes any namespace referencing it. Only a remote block barrier permits
//! removing that payload. The namespace stays pending until remote publication
//! is confirmed, including reconciliation of an ambiguous publication.

use super::{content_id, queue::ENTRY_CHARGE};
use mount_rs_core::park_cell::{ParkCell, ParkCellGuard};
use mount_rs_core::storage::{BlockId, ConcurrentBackingId, Namespace, checked_buffer_reservation};
use mount_rs_core::{ErrorCode, FsError, Result, backend_error};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use sha2::{Digest, Sha256};
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::ErrorKind;
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

const DB: &str = "writeback.sqlite3";
const LOCK: &str = "writeback.lock";

pub(super) struct Journal {
    connection: ParkCell<Connection>,
    sealed: AtomicBool,
    // Drop the connection, including its WAL checkpoint, before unlocking.
    _owner: OwnerLock,
}

struct OwnerLock(File);

impl Drop for OwnerLock {
    fn drop(&mut self) {
        // A concurrent fork can keep a duplicate file descriptor until exec.
        // Release the lock even if that descriptor is still open.
        let _ = self.0.unlock();
    }
}

/// An exclusive journal reservation for a repository coordinator. Prepare
/// this on a blocking worker, persist its path and ID on the branch, then
/// pass a clone to `WritebackStore::open_prepared`. Holding the other clone
/// through detach prevents a second process racing the repository update.
#[derive(Clone)]
pub struct JournalGuard(Arc<Reservation>);

struct Reservation {
    journal: Arc<Journal>,
    opened_path: PathBuf,
    path: PathBuf,
    authority: ConcurrentBackingId,
    scope: String,
    id: String,
    claimed: AtomicBool,
}

impl JournalGuard {
    /// An existing reservation requires the original database. Without a
    /// reservation, a dirty directory is never silently adopted.
    pub fn open(
        path: &Path,
        authority: ConcurrentBackingId,
        scope: &str,
        expected: Option<&str>,
    ) -> Result<Self> {
        let journal = Journal::open_inner(path, authority, scope, expected.is_none())?;
        let id: String = journal
            .db()?
            .query_row(
                "SELECT journal_id FROM identity WHERE singleton = 1",
                [],
                |r| r.get(0),
            )
            .map_err(database_error)?;
        if id.len() != 32
            || !id.bytes().all(|b| b.is_ascii_hexdigit())
            || expected.is_some_and(|value| value != id)
        {
            return Err(
                FsError::new(ErrorCode::Estale).with_message("writeback journal identity changed")
            );
        }
        if expected.is_none() {
            journal.require_clean(false)?;
        }
        Ok(Self(Arc::new(Reservation {
            journal: Arc::new(journal),
            opened_path: path.to_owned(),
            path: path.canonicalize().map_err(io_error)?,
            authority,
            scope: scope.to_owned(),
            id,
            claimed: AtomicBool::new(false),
        })))
    }

    pub fn path(&self) -> &Path {
        &self.0.path
    }

    pub fn id(&self) -> &str {
        &self.0.id
    }

    /// Pending payload count, uncompressed bytes and whether a namespace
    /// awaits publication. Inspecting these never materializes the payloads.
    pub fn pending_counts(&self) -> Result<(usize, u64, bool)> {
        self.0
            .journal
            .db()?
            .query_row(
                "SELECT count(*), coalesce(sum(length(payload)), 0),
                    EXISTS(SELECT 1 FROM pending) FROM dirty",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .map_err(database_error)
    }

    /// After shutdown and a remote block barrier, refuse detach if any
    /// journal state remains. This also fences delayed blocking writers.
    pub fn try_seal(&self) -> Result<()> {
        self.0.journal.require_clean(true)
    }

    pub(super) fn into_journal(
        self,
        path: &Path,
        authority: ConcurrentBackingId,
        scope: &str,
    ) -> Result<Arc<Journal>> {
        if (path != self.0.opened_path && path != self.path())
            || authority != self.0.authority
            || scope != self.0.scope
        {
            return Err(
                FsError::new(ErrorCode::Exdev).with_message("prepared journal binding mismatch")
            );
        }
        if self.0.claimed.swap(true, Ordering::AcqRel)
            || self.0.journal.sealed.load(Ordering::Acquire)
        {
            return Err(
                FsError::new(ErrorCode::Ebusy).with_message("prepared journal already consumed")
            );
        }
        Ok(self.0.journal.clone())
    }
}

fn database_error(error: rusqlite::Error) -> FsError {
    use rusqlite::ErrorCode as Sql;
    let code = match error.sqlite_error_code() {
        Some(Sql::DiskFull) => ErrorCode::Enospc,
        Some(Sql::TooBig) => ErrorCode::Efbig,
        Some(Sql::DatabaseBusy | Sql::DatabaseLocked) => ErrorCode::Ebusy,
        Some(Sql::OutOfMemory) => ErrorCode::Enomem,
        _ => ErrorCode::Eio,
    };
    FsError::new(code).with_message(format!("writeback journal: {error}"))
}

fn io_error(error: std::io::Error) -> FsError {
    let code = match error.kind() {
        ErrorKind::StorageFull => ErrorCode::Enospc,
        ErrorKind::PermissionDenied => ErrorCode::Eacces,
        _ => ErrorCode::Eio,
    };
    FsError::new(code).with_message(format!("writeback journal: {error}"))
}

fn private_file_exists(path: &Path) -> Result<bool> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(io_error(error)),
    };
    if !metadata.is_file() {
        return Err(FsError::backend(
            "writeback journal requires a regular file",
        ));
    }
    #[cfg(unix)]
    if metadata.nlink() != 1 || metadata.mode() & 0o077 != 0 {
        return Err(FsError::new(ErrorCode::Eacces)
            .with_message("writeback journal files must be private and have one link"));
    }
    Ok(true)
}

fn open_file(path: &Path, create: bool) -> Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create_new(create);
    #[cfg(unix)]
    options.mode(0o600);
    options.open(path).map_err(io_error)
}

fn claim(path: &Path, allow_create: bool) -> Result<(OwnerLock, Connection, bool)> {
    if allow_create {
        #[cfg(unix)]
        let created = fs::DirBuilder::new().mode(0o700).create(path);
        #[cfg(not(unix))]
        let created = fs::create_dir(path);
        if let Err(error) = created
            && error.kind() != ErrorKind::AlreadyExists
        {
            return Err(io_error(error));
        }
    }
    let metadata = fs::symlink_metadata(path).map_err(io_error)?;
    if !metadata.is_dir() {
        return Err(FsError::new(ErrorCode::Enotdir));
    }
    #[cfg(unix)]
    if metadata.mode() & 0o022 != 0 {
        return Err(FsError::new(ErrorCode::Eacces)
            .with_message("writeback journal directory allows other writers"));
    }
    let dir = path.canonicalize().map_err(io_error)?;
    let lock_path = dir.join(LOCK);
    let db_path = dir.join(DB);
    let fresh = !private_file_exists(&lock_path)?;
    if fresh && (!allow_create || private_file_exists(&db_path)?) {
        return Err(FsError::backend("writeback journal lost its lock file"));
    }
    let lock = open_file(&lock_path, fresh)?;
    lock.try_lock().map_err(|error| match error {
        TryLockError::WouldBlock => {
            FsError::new(ErrorCode::Ebusy).with_message("writeback journal already has an owner")
        }
        TryLockError::Error(error) => io_error(error),
    })?;
    let lock = OwnerLock(lock);
    for suffix in ["-wal", "-shm", "-journal"] {
        if private_file_exists(&dir.join(format!("{DB}{suffix}")))? && fresh {
            return Err(FsError::backend("orphaned writeback journal sidecar"));
        }
    }
    if fresh {
        drop(open_file(&db_path, true)?);
    } else if !private_file_exists(&db_path)? {
        return Err(FsError::backend("writeback journal database is missing"));
    }
    let db = Connection::open_with_flags(
        db_path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )
    .map_err(database_error)?;
    Ok((lock, db, fresh))
}

fn checksum(revision: u64, bytes: &[u8]) -> [u8; 32] {
    Sha256::new()
        .chain_update(revision.to_be_bytes())
        .chain_update(bytes)
        .finalize()
        .into()
}

impl Journal {
    pub(super) fn open(path: &Path, authority: ConcurrentBackingId, scope: &str) -> Result<Self> {
        Self::open_inner(path, authority, scope, true)
    }

    fn open_inner(
        path: &Path,
        authority: ConcurrentBackingId,
        scope: &str,
        allow_create: bool,
    ) -> Result<Self> {
        if scope.is_empty() || scope.contains('\0') {
            return Err(FsError::new(ErrorCode::Einval).with_message("invalid writeback scope"));
        }
        let (owner, mut db, fresh) = claim(path, allow_create)?;
        db.execute_batch("PRAGMA trusted_schema = OFF; PRAGMA synchronous = FULL;")
            .map_err(database_error)?;
        if !fresh {
            let (format, backing, label): (i64, Vec<u8>, String) = db
                .query_row(
                    "SELECT format, backing, scope FROM identity WHERE singleton = 1",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .map_err(database_error)?;
            if format != 1 {
                return Err(FsError::new(ErrorCode::Enotsup)
                    .with_message("unknown writeback journal format"));
            }
            if backing != authority.as_bytes() || label != scope {
                return Err(FsError::new(ErrorCode::Exdev)
                    .with_message("writeback journal backing or scope mismatch"));
            }
        }
        let mode: String = db
            .query_row("PRAGMA journal_mode = WAL", [], |r| r.get(0))
            .map_err(database_error)?;
        if mode != "wal"
            || db
                .pragma_query_one::<i64>(None, "synchronous")
                .map_err(database_error)?
                != 2
        {
            return Err(FsError::backend(
                "writeback journal requires WAL and synchronous FULL",
            ));
        }
        if fresh {
            let tx = db.transaction().map_err(database_error)?;
            tx.execute_batch(
                "CREATE TABLE identity (
                    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
                    format INTEGER NOT NULL,
                    backing BLOB NOT NULL,
                    scope TEXT NOT NULL,
                    journal_id TEXT NOT NULL CHECK (length(journal_id) = 32)
                ) STRICT;
                CREATE TABLE dirty (
                    id TEXT PRIMARY KEY,
                    payload BLOB NOT NULL
                ) STRICT;
                CREATE TABLE pending (
                    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
                    revision BLOB NOT NULL CHECK (length(revision) = 8),
                    manifest BLOB NOT NULL,
                    digest BLOB NOT NULL CHECK (length(digest) = 32)
                ) STRICT;",
            )
            .map_err(database_error)?;
            tx.execute(
                "INSERT INTO identity VALUES (1, 1, ?1, ?2, lower(hex(randomblob(16))))",
                params![&authority.as_bytes()[..], scope],
            )
            .map_err(database_error)?;
            tx.commit().map_err(database_error)?;
        }
        // Reopening after a failed directory sync must retry the barrier too.
        #[cfg(unix)]
        {
            let directory = path.canonicalize().map_err(io_error)?;
            File::open(&directory)
                .and_then(|file| file.sync_all())
                .map_err(io_error)?;
            if let Some(parent) = directory.parent() {
                File::open(parent)
                    .and_then(|file| file.sync_all())
                    .map_err(io_error)?;
            }
        }
        Ok(Self {
            connection: ParkCell::new(db),
            sealed: AtomicBool::new(false),
            _owner: owner,
        })
    }

    fn db(&self) -> Result<ParkCellGuard<'_, Connection>> {
        self.connection
            .lock()
            .map_err(|_| FsError::backend("writeback journal poisoned"))
    }

    fn require_clean(&self, seal: bool) -> Result<()> {
        let db = self.db()?;
        let dirty: bool = db
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM dirty) OR EXISTS(SELECT 1 FROM pending)",
                [],
                |r| r.get(0),
            )
            .map_err(database_error)?;
        if dirty {
            return Err(FsError::new(ErrorCode::Ebusy)
                .with_message("writeback journal has pending changes"));
        }
        if seal {
            self.sealed.store(true, Ordering::Release);
        }
        Ok(())
    }

    fn writable(&self) -> Result<ParkCellGuard<'_, Connection>> {
        let db = self.db()?;
        if self.sealed.load(Ordering::Acquire) {
            return Err(FsError::new(ErrorCode::Estale).with_message("writeback journal is sealed"));
        }
        Ok(db)
    }

    pub(super) fn recover(&self, max_dirty_bytes: usize) -> Result<Vec<(BlockId, Vec<u8>)>> {
        let mut db = self.db()?;
        let tx = db.transaction().map_err(database_error)?;
        // Check *all* charges in the same read snapshot before materializing
        // any payload, including when the operator has reduced the limit.
        let mut used = 0;
        let id_len = content_id(&[]).0.len();
        {
            let mut stmt = tx
                .prepare("SELECT length(CAST(id AS BLOB)), length(payload) FROM dirty")
                .map_err(database_error)?;
            let mut rows = stmt.query([]).map_err(database_error)?;
            while let Some(row) = rows.next().map_err(database_error)? {
                if row.get::<_, usize>(0).map_err(database_error)? != id_len {
                    return Err(FsError::backend("invalid journal block ID length"));
                }
                let len = row.get::<_, usize>(1).map_err(database_error)?;
                used = checked_buffer_reservation(used, len, ENTRY_CHARGE, max_dirty_bytes)
                    .ok_or_else(|| {
                        FsError::new(ErrorCode::Enospc)
                            .with_message("pending writeback exceeds dirty byte budget")
                    })?;
            }
        }
        let mut entries = Vec::new();
        {
            let mut stmt = tx
                .prepare("SELECT id, payload FROM dirty ORDER BY rowid")
                .map_err(database_error)?;
            let mut rows = stmt.query([]).map_err(database_error)?;
            while let Some(row) = rows.next().map_err(database_error)? {
                let id = BlockId(row.get(0).map_err(database_error)?);
                let payload: Vec<u8> = row.get(1).map_err(database_error)?;
                if content_id(&payload) != id {
                    return Err(FsError::backend("writeback payload checksum mismatch"));
                }
                entries.push((id, payload));
            }
        }
        tx.commit().map_err(database_error)?;
        Ok(entries)
    }

    pub(super) fn stage(&self, id: &BlockId, bytes: &[u8]) -> Result<()> {
        if content_id(bytes) != *id {
            return Err(FsError::backend("writeback block ID mismatch"));
        }
        let db = self.writable()?;
        let inserted = db
            .execute(
                "INSERT INTO dirty VALUES (?1, ?2) ON CONFLICT(id) DO NOTHING",
                params![id.0, bytes],
            )
            .map_err(database_error)?;
        if inserted == 0
            && !db
                .query_row(
                    "SELECT payload = ?2 FROM dirty WHERE id = ?1",
                    params![id.0, bytes],
                    |row| row.get::<_, bool>(0),
                )
                .map_err(database_error)?
        {
            return Err(FsError::backend("conflicting payload for journal block ID"));
        }
        Ok(())
    }

    /// All receipts in an upload share one local commit. A failed deletion
    /// leaves the whole batch recoverable and safe to upload again.
    pub(super) fn uploaded_batch(&self, ids: &[BlockId]) -> Result<()> {
        let mut db = self.db()?;
        let tx = db.transaction().map_err(database_error)?;
        {
            let mut delete = tx
                .prepare("DELETE FROM dirty WHERE id = ?1")
                .map_err(database_error)?;
            for id in ids {
                delete.execute([&id.0]).map_err(database_error)?;
            }
        }
        tx.commit().map_err(database_error)
    }

    pub(super) fn stage_namespace(
        &self,
        expected_revision: u64,
        candidate: &Namespace,
    ) -> Result<()> {
        candidate.validate()?;
        let bytes = serde_json::to_vec(candidate).map_err(backend_error)?;
        let digest = checksum(expected_revision, &bytes);
        let updated = self.writable()?.execute(
            "INSERT INTO pending VALUES (1, ?1, ?2, ?3)
             ON CONFLICT(singleton) DO UPDATE SET manifest = excluded.manifest, digest = excluded.digest
             WHERE pending.revision = excluded.revision",
            params![&expected_revision.to_be_bytes()[..], bytes, &digest[..]],
        ).map_err(database_error)?;
        if updated != 1 {
            return Err(FsError::new(ErrorCode::Eagain)
                .with_message("writeback still has an unpublished base revision"));
        }
        Ok(())
    }

    pub(super) fn namespace(&self) -> Result<Option<(u64, Namespace)>> {
        let db = self.db()?;
        let mut statement = db
            .prepare("SELECT revision, manifest, digest FROM pending WHERE singleton = 1")
            .map_err(database_error)?;
        let row = statement
            .query_row([], |row| {
                Ok((
                    row.get::<_, [u8; 8]>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get::<_, [u8; 32]>(2)?,
                ))
            })
            .optional()
            .map_err(database_error)?;
        let Some((revision, manifest, digest)) = row else {
            return Ok(None);
        };
        let revision = u64::from_be_bytes(revision);
        if checksum(revision, &manifest) != digest {
            return Err(FsError::backend("writeback manifest checksum mismatch"));
        }
        let namespace: Namespace = serde_json::from_slice(&manifest).map_err(backend_error)?;
        namespace.validate()?;
        Ok(Some((revision, namespace)))
    }

    pub(super) fn clear_namespace(
        &self,
        expected_revision: u64,
        expected: &Namespace,
    ) -> Result<()> {
        let manifest = serde_json::to_vec(expected).map_err(backend_error)?;
        let digest = checksum(expected_revision, &manifest);
        let deleted = self.db()?.execute(
            "DELETE FROM pending WHERE singleton = 1 AND revision = ?1 AND manifest = ?2 AND digest = ?3",
            params![&expected_revision.to_be_bytes()[..], manifest, &digest[..]],
        ).map_err(database_error)?;
        if deleted != 1 {
            return Err(FsError::new(ErrorCode::Eagain)
                .with_message("writeback candidate changed before acknowledgement"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
