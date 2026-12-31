//! Block databases whose complete retention set belongs to one repository.
//! Marker installation is part of creation, never an upgrade of an existing
//! store. Check it before a generic opener changes the database's journal mode.

use super::*;
use sha2::{Digest, Sha256};
use std::fs;

pub(super) fn content_id(bytes: &[u8]) -> BlockId {
    BlockId(format!("b{}", hex::encode(Sha256::digest(bytes))))
}

/// The surrounding immediate transaction serializes inserts and duplicate
/// checks across connections. A matching key alone never proves equality.
pub(super) fn insert_blocks<'a>(
    tx: &rusqlite::Transaction<'_>,
    blocks: impl Iterator<Item = &'a [u8]>,
    ids: &[BlockId],
) -> Result<()> {
    let mut insert = tx
        .prepare_cached(
            "INSERT INTO mount_rs_blocks(id,bytes) VALUES(?1,?2) ON CONFLICT(id) DO NOTHING",
        )
        .map_err(write_error)?;
    let mut existing = tx.prepare_cached(GET_BLOCK).map_err(backend_error)?;
    for (bytes, id) in blocks.zip(ids) {
        if insert.execute(params![id.0, bytes]).map_err(write_error)? == 1 {
            continue;
        }
        // Compare in place while SQLite owns the row, without another full
        // block allocation. Never overwrite data under an existing identity.
        let same = existing.query_row([&id.0], |row| {
            Ok(matches!(row.get_ref(0)?, rusqlite::types::ValueRef::Blob(data) if data == bytes))
        }).map_err(backend_error)?;
        if !same {
            return Err(FsError::new(ErrorCode::Eio)
                .with_syscall("put block")
                .with_message("stored SQLite block disagrees with its content identity"));
        }
    }
    Ok(())
}

pub(crate) fn check_mode(connection: &Connection, private: bool) -> Result<Option<Arc<str>>> {
    let marked: bool = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM main.sqlite_schema
             WHERE name = 'mount_rs_private_repository' COLLATE NOCASE)",
            [],
            |row| row.get(0),
        )
        .map_err(backend_error)?;
    if marked != private {
        return Err(FsError::new(ErrorCode::Exdev)
            .with_message("SQLite repository ownership does not match requested storage mode"));
    }
    if !private {
        return Ok(None);
    }
    let owner: String = connection
        .query_row(
            "SELECT repository_id FROM main.mount_rs_private_repository
         WHERE singleton=1 AND (SELECT count(*) FROM main.mount_rs_private_repository)=1",
            [],
            |row| row.get(0),
        )
        .map_err(backend_error)?;
    ConcurrentBackingId::from_hex(&owner)
        .map_err(|_| incompatible_schema("invalid private SQLite repository ID"))?;
    Ok(Some(owner.into()))
}

impl SqliteBlockStore {
    /// Claim a new, private database in a trusted local directory. The owner
    /// identifier binds all users of this store to one repository. New
    /// blocks use the same SHA-256 IDs as packed and object storage. Existing
    /// files, including empty files, are never adopted or replaced.
    pub fn create_private(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        if path.file_name().is_none() || path == Path::new(":memory:") {
            return Err(FsError::new(ErrorCode::Einval));
        }
        crate::ensure_parent_directory(path)?;
        let id: String = Connection::open_in_memory()
            .map_err(backend_error)?
            .query_row("SELECT lower(hex(randomblob(16)))", [], |row| row.get(0))
            .map_err(backend_error)?;
        // Install a closed, fully initialized file without replacement. A
        // concurrent ordinary opener never observes an unmarked database.
        let stage = path.with_file_name(format!(".mount-rs-{id}.tmp"));
        drop(fs::File::create_new(&stage).map_err(backend_error)?);
        let publish = (|| {
            let mut db = Connection::open_with_flags(
                &stage,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE
                    | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )
            .map_err(backend_error)?;
            db.execute_batch("PRAGMA synchronous=FULL;")
                .map_err(backend_error)?;
            let tx = db.transaction().map_err(backend_error)?;
            tx.execute_batch(BLOCK_SCHEMA).map_err(write_error)?;
            tx.execute_batch(
                "CREATE TABLE mount_rs_private_repository (
                     singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                     repository_id TEXT NOT NULL CHECK(length(repository_id)=32)
                 );",
            )
            .map_err(write_error)?;
            tx.execute(
                "INSERT INTO mount_rs_private_repository VALUES(1,?1)",
                [&id],
            )
            .map_err(write_error)?;
            tx.commit().map_err(write_error)?;
            db.close().map_err(|(_, e)| backend_error(e))?;
            fs::hard_link(&stage, path).map_err(|error| {
                if error.kind() == std::io::ErrorKind::AlreadyExists {
                    FsError::new(ErrorCode::Eexist).with_message("SQLite block path already exists")
                } else {
                    backend_error(error)
                }
            })
        })();
        let cleanup = fs::remove_file(&stage);
        publish?;
        cleanup.map_err(backend_error)?;
        #[cfg(unix)]
        fs::File::open(
            path.parent()
                .filter(|dir| !dir.as_os_str().is_empty())
                .unwrap_or(Path::new(".")),
        )
        .and_then(|dir| dir.sync_all())
        .map_err(backend_error)?;
        let store = Self::open_private(path)?;
        if store.repository_id() != Some(id.as_str()) {
            return Err(FsError::new(ErrorCode::Estale));
        }
        Ok(store)
    }

    /// Open an existing private store. The caller checks its repository ID
    /// and backing authority against the owning catalog before serving I/O.
    pub fn open_private(path: impl AsRef<Path>) -> Result<Self> {
        let path = std::path::absolute(path).map_err(backend_error)?;
        fs::metadata(&path).map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                FsError::new(ErrorCode::Enoent)
            } else {
                backend_error(e)
            }
        })?;
        Ok(Self::from_database(Database::open(
            Some(&path),
            Schema::PrivateBlocks,
            None,
        )?))
    }

    /// Reclaim private payloads absent from the complete retained block set.
    ///
    /// The caller must exclude **all** writers, readers and maintenance for
    /// this repository from before computing `live` until this call returns.
    /// Include pinned revisions and any unpublished references, and commit
    /// metadata pruning first. Never use a single branch's live set here.
    pub fn collect_private(
        path: impl AsRef<Path>,
        authority: ConcurrentBackingId,
        owner: &str,
        live: &BTreeSet<BlockId>,
    ) -> Result<usize> {
        let store = Self::open_private(path)?;
        store.require_concurrent_local_backing()?;
        store.0.run_blocking_unfolded(|db| {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate).map_err(backend_error)?;
            let matches: bool = tx.query_row(
                "SELECT EXISTS (SELECT 1 FROM mount_rs_block_authority WHERE id=1 AND backing_id=?1)",
                [authority.to_hex()],
                |row| row.get(0),
            ).map_err(backend_error)?;
            if !matches || check_mode(&tx, true)?.as_deref() != Some(owner) {
                return Err(FsError::new(ErrorCode::Estale)
                    .with_message("private SQLite owner or block authority changed"));
            }
            #[cfg(unix)]
            store.0.current_file_stamp()?;
            tx.execute_batch("CREATE TEMP TABLE live_ids(id TEXT PRIMARY KEY) WITHOUT ROWID;").map_err(write_error)?;
            {
                let mut stmt = tx.prepare("INSERT INTO temp.live_ids VALUES(?1)").map_err(backend_error)?;
                for id in live {
                    stmt.execute([&id.0]).map_err(write_error)?;
                }
            }
            let removed = tx.execute(
                "DELETE FROM main.mount_rs_blocks WHERE id NOT IN (SELECT id FROM temp.live_ids)",
                [],
            ).map_err(write_error)?;
            tx.commit().map_err(write_error)?;
            Ok(removed)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SqliteStore;
    use crate::tests::{remove_test_database, unique_database_path};
    use futures_lite::future::block_on as run;

    #[test]
    fn private_claim_never_adopts_an_existing_path() {
        let path = unique_database_path();
        assert!(matches!(SqliteBlockStore::open_private(&path), Err(e) if e.is(ErrorCode::Enoent)));
        assert!(!path.exists());
        fs::File::create_new(&path).unwrap();
        assert!(
            matches!(SqliteBlockStore::create_private(&path), Err(e) if e.is(ErrorCode::Eexist))
        );
        assert_eq!(fs::metadata(&path).unwrap().len(), 0);
        let ordinary = SqliteBlockStore::open(&path).unwrap();
        assert_eq!(ordinary.repository_id(), None);
        assert!(!ordinary.uses_sha256_block_ids());
        let id = run(ordinary.put(b"existing")).unwrap();
        assert_eq!(id.0.len(), 64);
        assert_ne!(run(ordinary.put(b"existing")).unwrap(), id);
        assert!(matches!(SqliteBlockStore::open_private(&path), Err(e) if e.is(ErrorCode::Exdev)));
        assert!(
            matches!(SqliteBlockStore::create_private(&path), Err(e) if e.is(ErrorCode::Eexist))
        );
        assert_eq!(run(ordinary.get(&id)).unwrap(), b"existing");
        drop(ordinary);
        remove_test_database(&path).unwrap();
    }

    #[test]
    fn private_marker_survives_reopen_and_excludes_generic_providers() {
        let path = unique_database_path();
        let private = SqliteBlockStore::create_private(&path).unwrap();
        assert!(private.uses_sha256_block_ids());
        let owner = private.repository_id().unwrap().to_owned();
        ConcurrentBackingId::from_hex(&owner).unwrap();
        let id = run(private.put(b"private")).unwrap();
        drop(private);
        let pool = SqliteWorkerPool::new(1).unwrap();
        assert!(matches!(SqliteBlockStore::open(&path), Err(e) if e.is(ErrorCode::Exdev)));
        assert!(
            matches!(SqliteBlockStore::open_with_pool(&path,&pool), Err(e) if e.is(ErrorCode::Exdev))
        );
        assert!(matches!(SqliteMetadataStore::open(&path), Err(e) if e.is(ErrorCode::Exdev)));
        assert!(matches!(SqliteStore::open(&path), Err(e) if e.is(ErrorCode::Exdev)));
        let reopened = SqliteBlockStore::open_private(&path).unwrap();
        assert!(reopened.uses_sha256_block_ids());
        assert_eq!(reopened.repository_id(), Some(owner.as_str()));
        assert_eq!(run(reopened.put(b"private")).unwrap(), id);
        assert_eq!(run(reopened.get(&id)).unwrap(), b"private");
        drop(reopened);
        remove_test_database(&path).unwrap();
    }

    #[test]
    fn durable_batch_returns_ordered_ids_and_rolls_back_on_a_bad_duplicate() {
        let path = unique_database_path();
        let store = SqliteBlockStore::create_private(&path).unwrap();
        let existing = run(store.put(b"existing")).unwrap();
        // An immutable key that already names different bytes is an I/O
        // error, even if an earlier block in the batch could be inserted.
        let corrupt_id = existing.clone();
        run(store.0.run(move |db| {
            db.execute(
                "UPDATE mount_rs_blocks SET bytes=?1 WHERE id=?2",
                params![b"invalid".as_slice(), corrupt_id.0],
            )
            .map_err(backend_error)?;
            Ok(())
        }))
        .unwrap();
        let fresh = BlockInput::Borrowed(b"fresh");
        assert_eq!(
            run(store.try_put_barrier_batch(None, &[fresh, BlockInput::Borrowed(b"existing")]))
                .unwrap_err()
                .code,
            ErrorCode::Eio
        );
        assert_eq!(
            run(store.get(&content_id(b"fresh"))).unwrap_err().code,
            ErrorCode::Enoent,
        );

        let ids = run(store.try_put_barrier_batch(
            None,
            &[
                BlockInput::Borrowed(b"first"),
                BlockInput::Borrowed(b"second"),
                BlockInput::Borrowed(b"first"),
            ],
        ))
        .unwrap()
        .unwrap();
        assert_eq!(
            ids,
            [
                content_id(b"first"),
                content_id(b"second"),
                content_id(b"first")
            ]
        );
        drop(store);
        let reopened = SqliteBlockStore::open_private(&path).unwrap();
        assert_eq!(run(reopened.get(&ids[0])).unwrap(), b"first");
        assert_eq!(run(reopened.get(&ids[1])).unwrap(), b"second");
        drop(reopened);
        remove_test_database(&path).unwrap();
    }

    #[test]
    fn private_content_ids_deduplicate_across_writers() {
        const CHILD_DB: &str = "MOUNT_RS_PRIVATE_PUT_CHILD_DB";
        const ABC: &str = "bba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
        let put = |store: &SqliteBlockStore| {
            for _ in 0..8 {
                assert_eq!(run(store.put(b"abc")).unwrap().0, ABC);
            }
        };
        if let Some(path) = std::env::var_os(CHILD_DB) {
            let child = SqliteBlockStore::open_private(path).unwrap();
            put(&child);
            run(child.put(b"child completed")).unwrap();
            return;
        }

        let path = unique_database_path();
        let first = SqliteBlockStore::create_private(&path).unwrap();
        let second = SqliteBlockStore::open_private(&path).unwrap();
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "storage::private::tests::private_content_ids_deduplicate_across_writers",
            ])
            .env(CHILD_DB, &path)
            .spawn()
            .unwrap();
        let barrier = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                barrier.wait();
                put(&first);
            });
            barrier.wait();
            put(&second);
        });
        assert!(child.wait().unwrap().success());
        drop((first, second));
        let reopened = SqliteBlockStore::open_private(&path).unwrap();
        assert_eq!(run(reopened.get(&BlockId(ABC.into()))).unwrap(), b"abc");
        assert_eq!(
            run(reopened.get(&content_id(b"child completed"))).unwrap(),
            b"child completed"
        );
        let count: u64 = reopened
            .0
            .with(|db| db.query_row("SELECT count(*) FROM mount_rs_blocks", [], |row| row.get(0)))
            .unwrap();
        assert_eq!(count, 2);
        drop(reopened);
        remove_test_database(&path).unwrap();
    }

    #[test]
    fn private_duplicate_compares_bytes_and_never_repairs_in_place() {
        let path = unique_database_path();
        let store = SqliteBlockStore::create_private(&path).unwrap();
        let id = run(store.put(b"good")).unwrap();
        store
            .0
            .with(|db| {
                db.execute(
                    "UPDATE mount_rs_blocks SET bytes=?1 WHERE id=?2",
                    params![b"evil".as_slice(), id.0],
                )
            })
            .unwrap();
        assert_eq!(run(store.put(b"good")).unwrap_err().code, ErrorCode::Eio);
        let bytes: Vec<u8> = store
            .0
            .with(|db| db.query_row(GET_BLOCK, [&id.0], |row| row.get(0)))
            .unwrap();
        assert_eq!(bytes, b"evil");
        let empty = run(store.put(b"")).unwrap();
        assert_eq!(run(store.put(b"")).unwrap(), empty);
        drop(store);
        remove_test_database(&path).unwrap();
    }

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    fn private_collection_is_fenced_by_owner_and_authority() {
        let path = unique_database_path();
        let private = SqliteBlockStore::create_private(&path).unwrap();
        let owner = private.repository_id().unwrap().to_owned();
        let authority = run(private.prepare_concurrent_backing()).unwrap();
        let live = run(private.put(b"retained")).unwrap();
        let dead = run(private.put(b"removed")).unwrap();
        drop(private);
        let collect = |id, name: &str, retained: &BTreeSet<BlockId>| {
            SqliteBlockStore::collect_private(&path, id, name, retained)
        };
        let mut other = authority.as_bytes();
        other[0] = if other[0] == 1 { 2 } else { 1 };
        let other = ConcurrentBackingId::from_bytes(other).unwrap();
        assert_eq!(
            collect(other, &owner, &BTreeSet::new()).unwrap_err().code,
            ErrorCode::Estale
        );
        assert_eq!(
            collect(authority, "wrong", &BTreeSet::new())
                .unwrap_err()
                .code,
            ErrorCode::Estale
        );
        let keep = BTreeSet::from([live.clone()]);
        assert_eq!(collect(authority, &owner, &keep).unwrap(), 1);
        assert_eq!(collect(authority, &owner, &keep).unwrap(), 0);
        let reopened = SqliteBlockStore::open_private(&path).unwrap();
        assert_eq!(run(reopened.get(&live)).unwrap(), b"retained");
        assert!(run(reopened.get(&dead)).is_err());
        drop(reopened);
        remove_test_database(&path).unwrap();
    }
}
