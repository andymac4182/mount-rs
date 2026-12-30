//! A single database transaction covers new pages, the immutable revision,
//! and movement of the target head. Revision and branch IDs are never reused.
use super::*;
use mount_rs_core::storage::BlockId;
use rusqlite::OptionalExtension;
use std::collections::BTreeSet;
use std::time::{SystemTime, UNIX_EPOCH};

pub(super) const CATALOG: &str = "revisions.sqlite3";
pub(super) const BLOCKS: &str = "blocks.sqlite3";
pub(super) const PIN: &str = "retention.lock";

// Allocate independent ranges so concurrent creates cannot assign the same
// logical inode to two objects. A head moved to another tree (including a
// restore) gets a fresh range. Forking needs no metadata traversal.
const STRIDE: u64 = 1 << 30;

pub(super) fn require_unwrapped(blocks: &impl BlockStore) -> Result<()> {
    if blocks.namespace_writeback().is_some() {
        return Err(FsError::new(ErrorCode::Einval)
            .with_message("open writeback per checkout, never across branches"));
    }
    Ok(())
}

pub(super) fn initialize(
    db: &Connection,
    authority: ConcurrentBackingId,
    owner: Option<&str>,
    ns: &Namespace,
) -> Result<String> {
    db.execute_batch("
    CREATE TABLE repository(
        singleton INTEGER PRIMARY KEY CHECK(singleton=1), format INTEGER NOT NULL,
        repository TEXT NOT NULL, authority TEXT NOT NULL, local INTEGER NOT NULL,
        next_range INTEGER NOT NULL CHECK(typeof(next_range)='integer' AND next_range>0)
    );
    CREATE TABLE revisions(
        id INTEGER PRIMARY KEY AUTOINCREMENT, root TEXT NOT NULL, parent INTEGER REFERENCES revisions(id),
        second INTEGER REFERENCES revisions(id), message TEXT NOT NULL, created_ms INTEGER NOT NULL,
        origin INTEGER, lineage INTEGER, CHECK(parent IS NULL OR parent<id), CHECK(second IS NULL OR second<id)
    );
    CREATE TABLE heads(
        id INTEGER PRIMARY KEY AUTOINCREMENT,name TEXT UNIQUE NOT NULL,
        revision INTEGER NOT NULL REFERENCES revisions(id),snapshot INTEGER NOT NULL,
        floor INTEGER NOT NULL, ceiling INTEGER NOT NULL, owner TEXT,
        fence INTEGER NOT NULL DEFAULT 0, expires INTEGER NOT NULL DEFAULT 0,
        journal TEXT UNIQUE
    );").map_err(backend_error)?;
    db.execute(
        "INSERT INTO repository VALUES (1,1,coalesce(?3,lower(hex(randomblob(16)))),?1,?2,2)",
        params![authority.to_hex(), owner.is_some(), owner],
    )
    .map_err(backend_error)?;
    pages::init(db)?;
    let root = pages::store(db, ns, None)?;
    let first = record(db, &root, &[], "initial", None)?;
    insert_head(db, "main", first.id, false)?;
    db.query_row("SELECT repository FROM repository", [], |r| r.get(0))
        .map_err(backend_error)
}

pub(super) fn now() -> Result<u64> {
    let t = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(backend_error)?;
    u64::try_from(t.as_millis()).map_err(backend_error)
}

pub(super) fn validate_name(name: &str) -> Result<()> {
    if name.len() > 128
        || !name
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        || !name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
    {
        return Err(FsError::new(ErrorCode::Einval).with_message("invalid branch or snapshot name"));
    }
    Ok(())
}

fn number(text: &str) -> Result<u64> {
    text.parse::<u64>()
        .ok()
        .filter(|id| *id > 0 && *id <= i64::MAX as u64 && text == id.to_string())
        .ok_or_else(|| {
            FsError::new(ErrorCode::Einval).with_message("invalid revision or branch ID")
        })
}

pub(super) fn read_head(row: &rusqlite::Row<'_>) -> rusqlite::Result<Head> {
    Ok(Head {
        name: row.get(0)?,
        revision: row.get(1)?,
        snapshot: row.get(2)?,
        id: row.get(3)?,
    })
}

pub(super) struct Branch {
    pub head: Head,
    pub floor: u64,
    pub ceiling: u64,
    pub expires: u64,
    pub journal: Option<String>,
}
impl Branch {
    pub fn require_idle(&self) -> Result<()> {
        if self.expires > now()? || self.journal.is_some() {
            return Err(FsError::new(ErrorCode::Ebusy)
                .with_message("checkout or writeback recovery pending"));
        }
        Ok(())
    }
    pub fn require_writable(&self) -> Result<()> {
        if self.head.snapshot {
            return Err(FsError::new(ErrorCode::Erofs));
        }
        self.require_idle()
    }
}

pub(super) fn branch(db: &Connection, selector: &str) -> Result<Branch> {
    let (name, expected) = match selector.split_once('#') {
        Some((name, id)) => (name, Some(number(id)?)),
        None => (selector, None),
    };
    validate_name(name)?;
    let row = db.query_row(
        "SELECT name,revision,snapshot,id,floor,ceiling,expires,journal FROM heads WHERE name=?1",
        [name],
        |r| Ok(Branch {
            head: read_head(r)?,
            floor: r.get(4)?,
            ceiling: r.get(5)?,
            expires: r.get(6)?,
            journal: r.get(7)?,
        }),
    ).optional().map_err(backend_error)?.ok_or_else(|| {
        FsError::new(ErrorCode::Enoent).with_message("branch or snapshot not found")
    })?;
    if expected.is_some_and(|id| id != row.head.id) {
        return Err(FsError::new(ErrorCode::Estale).with_message("branch incarnation changed"));
    }
    Ok(row)
}

pub(super) fn resolve(db: &Connection, selector: &str) -> Result<Revision> {
    let id = match selector.strip_prefix('@') {
        Some(s) => number(s)?,
        None => branch(db, selector)?.head.revision,
    };
    revision(db, id)
}

pub(super) fn revision(db: &Connection, id: u64) -> Result<Revision> {
    db.query_row(
        "SELECT root,parent,second,message,created_ms,origin FROM revisions WHERE id=?1",
        [id],
        |r| {
            Ok(Revision {
                id,
                root: r.get(0)?,
                parents: [r.get::<_, Option<u64>>(1)?, r.get(2)?]
                    .into_iter()
                    .flatten()
                    .collect(),
                message: r.get(3)?,
                created_ms: r.get(4)?,
                origin: r.get(5)?,
            })
        },
    )
    .optional()
    .map_err(backend_error)?
    .ok_or_else(|| FsError::new(ErrorCode::Enoent).with_message("revision not found"))
}

pub(super) fn lineage(db: &Connection, id: u64) -> Result<u64> {
    db.query_row(
        "SELECT coalesce(lineage,id) FROM revisions WHERE id=?1",
        [id],
        |r| r.get(0),
    )
    .map_err(backend_error)
}

pub(super) fn record(
    db: &Connection,
    root: &str,
    parents: &[u64],
    message: &str,
    origin: Option<u64>,
) -> Result<Revision> {
    let created_ms = now()?;
    let ancestry = parents.first().map(|&id| lineage(db, id)).transpose()?;
    db.execute(
        "INSERT INTO revisions(root,parent,second,message,created_ms,origin,lineage)
         VALUES(?1,?2,?3,?4,?5,?6,?7)",
        params![
            root,
            parents.first(),
            parents.get(1),
            message,
            created_ms,
            origin,
            ancestry
        ],
    )
    .map_err(backend_error)?;
    Ok(Revision {
        id: db.last_insert_rowid() as u64,
        parents: parents.to_vec(),
        message: message.to_owned(),
        root: root.to_owned(),
        created_ms,
        origin,
    })
}

pub(super) fn next_range(db: &Connection) -> Result<(u64, u64)> {
    let lo: u64 = db
        .query_row(
            "SELECT next_range FROM repository WHERE singleton=1",
            [],
            |row| row.get(0),
        )
        .map_err(backend_error)?;
    let hi = lo
        .checked_add(STRIDE)
        .filter(|x| *x <= i64::MAX as u64)
        .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
    Ok((lo, hi))
}

pub(super) fn allocate(db: &Connection) -> Result<(u64, u64)> {
    let (lo, hi) = next_range(db)?;
    db.execute(
        "UPDATE repository SET next_range=?1 WHERE singleton=1",
        [hi],
    )
    .map_err(backend_error)?;
    Ok((lo, hi))
}

pub(super) fn insert_head(
    db: &Connection,
    name: &str,
    revision: u64,
    snapshot: bool,
) -> Result<u64> {
    let (lo, hi) = if snapshot { (0, 0) } else { allocate(db)? };
    let changed = db
        .execute(
            "INSERT INTO heads(name,revision,snapshot,floor,ceiling) VALUES(?1,?2,?3,?4,?5)
            ON CONFLICT(name) DO NOTHING",
            params![name, revision, snapshot, lo, hi],
        )
        .map_err(backend_error)?;
    if changed == 0 {
        return Err(FsError::new(ErrorCode::Eexist).with_message("name already in use"));
    }
    Ok(db.last_insert_rowid() as u64)
}

pub(super) fn advance(db: &Connection, old: &Branch, revision: u64) -> Result<()> {
    old.require_writable()?;
    let (lo, hi) = allocate(db)?;
    let changed = db
        .execute(
            "UPDATE heads SET revision=?3,floor=?4,ceiling=?5,owner=NULL,expires=0
         WHERE id=?1 AND revision=?2 AND snapshot=0 AND journal IS NULL",
            params![old.head.id, old.head.revision, revision, lo, hi],
        )
        .map_err(backend_error)?;
    if changed != 1 {
        return Err(FsError::new(ErrorCode::Eagain));
    }
    Ok(())
}

pub(super) fn maintenance_idle(db: &Connection) -> Result<()> {
    let pending: bool = db
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM heads WHERE journal IS NOT NULL OR expires>?1)",
            [now()?],
            |r| r.get(0),
        )
        .map_err(backend_error)?;
    if pending {
        return Err(FsError::new(ErrorCode::Ebusy).with_message("writer or journal pending"));
    }
    Ok(())
}

fn roots(db: &Connection) -> Result<Vec<String>> {
    let mut query = db
        .prepare("SELECT DISTINCT root FROM revisions")
        .map_err(backend_error)?;
    let roots = query
        .query_map([], |r| r.get::<_, String>(0))
        .map_err(backend_error)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(backend_error)?;
    if roots.is_empty() {
        return Err(backend_error("repository lost all revisions"));
    }
    Ok(roots)
}

const SWEEP_REVISIONS: &str = "
    WITH RECURSIVE live(id) AS (
        SELECT revision FROM heads
        UNION SELECT r.parent FROM revisions r JOIN live l ON r.id=l.id WHERE r.parent IS NOT NULL
        UNION SELECT r.second FROM revisions r JOIN live l ON r.id=l.id WHERE r.second IS NOT NULL
    ) DELETE FROM revisions WHERE id NOT IN (SELECT id FROM live)";

impl<B: BlockStore + Clone + 'static> Repository<B> {
    /// Sweep history unreachable from every surviving branch/snapshot.
    /// Keep the exclusive pin even if the caller drops its future.
    pub async fn gc(&self) -> Result<GcReport> {
        let pin = self.pin(true)?;
        self.blocks
            .verify_concurrent_backing(self.authority)
            .await?;
        let catalog = self.catalog.clone();
        let authority = self.authority;
        self.db(move |db| {
            let _pin = pin;
            let tx = Transaction::new_unchecked(db, TransactionBehavior::Immediate)
                .map_err(backend_error)?;
            maintenance_idle(&tx)?;
            let revisions_removed = tx.execute(SWEEP_REVISIONS, []).map_err(backend_error)?;
            let (pages_removed, live) = pages::sweep_with_blocks(&tx, &roots(&tx)?)?;
            tx.commit().map_err(backend_error)?;
            // Metadata first. A crash between transactions leaks garbage but
            // leaves every reachable block intact.
            let local_blocks_removed = if catalog.local {
                Some(SqliteBlockStore::collect_private(
                    catalog.dir.join(BLOCKS),
                    authority,
                    &catalog.id,
                    &live,
                )?)
            } else {
                None
            };
            Ok(GcReport {
                revisions_removed,
                pages_removed,
                live_blocks: live.len(),
                local_blocks_removed,
            })
        })
        .await
    }

    /// Exclude this repository's readers and writers during maintenance.
    /// The returned live set is repository-local. If other repositories can
    /// reference this backing, the operator must consider their roots too.
    /// A detached caller cannot release the pin mid-operation.
    pub async fn exclusive_maintenance<F, T>(
        &self,
        operation: impl FnOnce(B, BTreeSet<BlockId>) -> F + Send + 'static,
    ) -> Result<T>
    where
        F: std::future::Future<Output = Result<T>> + Send + 'static,
        T: Send + 'static,
    {
        let pin = self.pin(true)?;
        let repo = self.clone();
        tokio::spawn(async move {
            let _pin = pin;
            repo.blocks
                .verify_concurrent_backing(repo.authority)
                .await?;
            let live = repo
                .db(|db| {
                    let tx = db.unchecked_transaction().map_err(backend_error)?;
                    maintenance_idle(&tx)?;
                    pages::live_blocks(&tx, &roots(&tx)?)
                })
                .await?;
            operation(repo.blocks, live).await
        })
        .await
        .map_err(backend_error)?
    }
}
