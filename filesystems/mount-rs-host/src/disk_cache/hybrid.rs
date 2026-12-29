//! One SQLite owner per scope. Only metadata and small records enter the WAL.
//! Jobs arrive under worker admission. Never wait for the index on this thread.
use super::*;
use mount_rs_core::park_cell::ParkCell;
use rusqlite::{Connection, OpenFlags, params};
use std::{io, sync::mpsc};
use tokio::sync::oneshot;

pub(super) const INLINE: usize = 16384;
pub(super) const NAME: &str = "blocks.sqlite";
pub(super) struct Hot {
    pub bytes: Vec<u8>,
    pub _permit: tokio::sync::OwnedSemaphorePermit,
}
type Record = ([u8; HEADER], Vec<u8>);
enum Job {
    Get(
        String,
        oneshot::Sender<io::Result<Record>>,
        Arc<tokio::sync::OwnedSemaphorePermit>,
    ),
    Change(Change, mpsc::Sender<io::Result<()>>),
}
enum Change {
    Barrier,
    Put(String, Vec<u8>, Vec<String>),
    Remove(Vec<String>, bool),
}
pub(super) struct Database {
    sender: mpsc::Sender<Job>,
    batch: ParkCell<(Weak<tokio::sync::OwnedSemaphorePermit>, usize)>,
}

fn sql(e: rusqlite::Error) -> io::Error {
    io::Error::other(e)
}
fn closed<T>(_: T) -> io::Error {
    io::Error::other("disk cache database worker stopped")
}

impl Database {
    pub fn open(disk: &mut Disk, writer: &Writer) -> io::Result<Arc<Self>> {
        let mut db = Connection::open_with_flags(
            disk.root.join(NAME),
            OpenFlags::default() | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )
        .map_err(sql)?;
        db.execute_batch(
            "PRAGMA page_size=8192; PRAGMA locking_mode=EXCLUSIVE; PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;
            PRAGMA trusted_schema=OFF;
            CREATE TABLE IF NOT EXISTS blocks(k TEXT PRIMARY KEY, v BLOB NOT NULL);",
        )
        .map_err(sql)?;
        db.pragma_update(
            None,
            "cache_size",
            -((DiskCacheBudget::HYBRID_PAGER_BYTES / 1024) as i64),
        )
        .map_err(sql)?;
        // Stream metadata only. A pointer is always shorter than a record.
        let tx = db.transaction().map_err(sql)?;
        {
            let mut scan = tx
                .prepare("SELECT rowid,k,length(v),CASE WHEN length(v)=32 THEN v END FROM blocks")
                .map_err(sql)?;
            let mut rows = scan.query([]).map_err(sql)?;
            let mut drop_ids = Vec::new();
            while let Some(row) = rows.next().map_err(sql)? {
                let key: String = row.get(1).map_err(sql)?;
                let len: u64 = row.get(2).map_err(sql)?;
                let loc = if len == 32 {
                    writer.decode(row.get::<_, Vec<u8>>(3).map_err(sql)?.as_slice())
                } else {
                    None
                };
                let size = loc.as_ref().map_or(len, |l| l.len);
                if !valid_key(&key)
                    || size > disk.max_bytes
                    || (loc.is_none() && !(HEADER as u64..=(HEADER + INLINE) as u64).contains(&len))
                    || !disk.make_room(size)
                {
                    drop_ids.push(row.get::<_, i64>(0).map_err(sql)?);
                } else {
                    disk.record(key, size, loc);
                }
            }
            drop(rows);
            for id in drop_ids {
                tx.execute("DELETE FROM blocks WHERE rowid=?", [id])
                    .map_err(sql)?;
            }
            for key in disk.evicted.drain(..) {
                tx.execute("DELETE FROM blocks WHERE k=?", [key])
                    .map_err(sql)?;
            }
        }
        tx.commit().map_err(sql)?;
        let (send, recv) = mpsc::channel();
        std::thread::Builder::new()
            .name("mount-cache-sql".into())
            .spawn(move || run(db, recv))?;
        Ok(Arc::new(Self {
            sender: send,
            batch: Default::default(),
        }))
    }
    fn change(&self, op: Change) -> io::Result<()> {
        let (send, recv) = mpsc::channel();
        self.sender.send(Job::Change(op, send)).map_err(closed)?;
        recv.recv().map_err(closed)?
    }
    pub fn put(&self, key: &str, data: Vec<u8>) -> io::Result<()> {
        self.change(Change::Put(key.into(), data, vec![]))
    }
    // Enqueue before releasing the segment writer so a later refill of an
    // evicted key cannot reach the database ahead of its eviction.
    pub fn enqueue(
        &self,
        key: &str,
        data: Vec<u8>,
        evictions: Vec<String>,
    ) -> impl FnOnce() -> io::Result<()> + use<> {
        let (reply, recv) = mpsc::channel();
        let result = self
            .sender
            .send(Job::Change(Change::Put(key.into(), data, evictions), reply))
            .map_err(closed);
        move || {
            result?;
            recv.recv().map_err(closed)?
        }
    }
    pub fn remove(&self, keys: &[String], clear: bool) -> io::Result<()> {
        self.change(Change::Remove(keys.to_vec(), clear))
    }
    // Even a missing row may have an eviction pending in the WAL. Force
    // the log through a synced checkpoint before the backing delete.
    pub fn invalidate(&self, keys: &[String], clear: bool) -> io::Result<()> {
        self.remove(keys, clear)?;
        self.change(Change::Barrier)
    }
    // The database is serial. Up to 32 reads can share one admission
    // while that permit is still in the queue. Never retain an idle permit
    // or extend a batch indefinitely when another drive is waiting.
    pub async fn admit(
        &self,
        workers: Arc<tokio::sync::Semaphore>,
    ) -> Result<Arc<tokio::sync::OwnedSemaphorePermit>> {
        {
            let mut batch = self.batch.lock_recovered();
            if batch.1 < 32
                && let Some(active) = batch.0.upgrade()
            {
                batch.1 += 1;
                return Ok(active);
            }
        }
        let permit = Arc::new(workers.acquire_owned().await.map_err(error)?);
        *self.batch.lock_recovered() = (Arc::downgrade(&permit), 1);
        Ok(permit)
    }
    pub async fn get(
        &self,
        key: String,
        permit: Arc<tokio::sync::OwnedSemaphorePermit>,
    ) -> io::Result<Record> {
        let (send, recv) = oneshot::channel();
        self.sender
            .send(Job::Get(key, send, permit))
            .map_err(closed)?;
        recv.await.map_err(closed)?
    }
}
fn apply(db: &Connection, changes: &[Change]) -> rusqlite::Result<()> {
    let tx = db.unchecked_transaction()?;
    for op in changes {
        match op {
            Change::Barrier => {}
            Change::Put(key, data, evictions) => {
                for victim in evictions {
                    tx.prepare_cached("DELETE FROM blocks WHERE k=?")?
                        .execute([victim])?;
                }
                tx.prepare_cached("INSERT OR REPLACE INTO blocks VALUES(?,?)")?
                    .execute(params![key, data])?;
            }
            Change::Remove(_, true) => {
                tx.execute("DELETE FROM blocks", [])?;
            }
            Change::Remove(keys, false) => {
                let mut delete = tx.prepare_cached("DELETE FROM blocks WHERE k=?")?;
                for key in keys {
                    delete.execute([key])?;
                }
            }
        }
    }
    tx.commit()?;
    if changes.iter().any(|op| matches!(op, Change::Barrier)) {
        let busy: i32 = db.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))?;
        if busy != 0 {
            return Err(rusqlite::Error::ExecuteReturnedResults);
        }
    }
    Ok(())
}
fn run(db: Connection, recv: mpsc::Receiver<Job>) {
    let Ok(mut read) = db.prepare("SELECT v FROM blocks WHERE k=? AND length(v) BETWEEN ? AND ?")
    else {
        return;
    };
    let mut changes = Vec::new();
    let mut replies = Vec::new();
    while let Ok(first) = recv.recv() {
        // No timer on a lone write. Concurrent reads can see the prior committed
        // generation until publication. Deletion holds the exclusive I/O gate.
        for job in std::iter::once(first).chain(recv.try_iter().take(63)) {
            match job {
                Job::Get(key, reply, _permit) => {
                    let result = read
                        .query_row(params![key, HEADER, HEADER + INLINE], |r| {
                            let blob = r.get_ref(0)?.as_blob()?;
                            let (header, payload) = blob
                                .split_at_checked(HEADER)
                                .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
                            Ok((header.try_into().unwrap(), payload.to_vec()))
                        })
                        .map_err(|e| match e {
                            rusqlite::Error::QueryReturnedNoRows => {
                                io::ErrorKind::InvalidData.into()
                            }
                            e => sql(e),
                        });
                    let _ = reply.send(result);
                }
                Job::Change(change, reply) => {
                    changes.push(change);
                    replies.push(reply);
                }
            }
        }
        if !changes.is_empty() {
            let result = apply(&db, &changes);
            changes.clear();
            for reply in replies.drain(..) {
                let _ = reply.send(
                    result
                        .as_ref()
                        .map(|_| ())
                        .map_err(|e| io::Error::other(e.to_string())),
                );
            }
        }
    }
}
