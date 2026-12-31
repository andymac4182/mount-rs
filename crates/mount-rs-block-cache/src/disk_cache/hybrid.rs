//! One SQLite owner per scope. Only metadata and small records enter the WAL.
//! Inline records and medium appends use the same queue as reads. One
//! transaction publishes the queued rows, locators and evictions together.
use super::*;
use mount_rs_core::turn_cell::TurnCell;
use rusqlite::{Connection, OpenFlags, params};
use std::{io, sync::mpsc};
use tokio::sync::oneshot;

pub(super) const INLINE: usize = 16384;

// Leave several independently reclaimable files even for small caches.
pub(super) fn segment_bytes(budget: u64) -> u64 {
    (budget / 8).clamp(1, 8 << 20)
}

pub(super) const NAME: &str = "blocks.sqlite";
// The last SQLite connection may still be closing on its worker after
// the previous scope owner was dropped. SQLite serializes reconnects, but
// may unlink its own sidecars between readdir and our metadata check.
pub(super) fn database_file(name: &str, path: &Path) -> io::Result<bool> {
    let sidecar = matches!(
        name,
        "blocks.sqlite-wal" | "blocks.sqlite-shm" | "blocks.sqlite-journal"
    );
    if name != NAME && !sidecar {
        return Ok(false);
    }
    match fs::symlink_metadata(path) {
        Ok(metadata) => Ok(metadata.is_file()),
        Err(e) if sidecar && e.kind() == io::ErrorKind::NotFound => Ok(true),
        Err(e) => Err(e),
    }
}

type Record = ([u8; HEADER], Vec<u8>);
type ReadReply = (CacheRead, io::Result<Record>);
type Complete = Box<dyn FnOnce(io::Result<i64>) + Send>;
enum Job {
    Fill(QueuedFill),
    Get(i64, Recipient),
    Change(Change, Complete),
}

// Cancellation must not release admission or directory ownership while a
// SQLite request is queued. The worker drops the leases before signalling.
enum Recipient {
    Drive {
        reply: oneshot::Sender<ReadReply>,
        guard: CacheRead,
        scope: Arc<Shared>,
        permit: Arc<tokio::sync::OwnedSemaphorePermit>,
    },
    #[cfg(feature = "blob")]
    Blob {
        reply: oneshot::Sender<io::Result<Record>>,
        lease: Option<Arc<records::ReadLease>>,
    },
}

impl Recipient {
    fn closed(&self) -> bool {
        match self {
            Self::Drive { reply, .. } => reply.is_closed(),
            #[cfg(feature = "blob")]
            Self::Blob { reply, .. } => reply.is_closed(),
        }
    }

    fn complete(self, result: io::Result<Record>) {
        match self {
            Self::Drive {
                reply,
                guard,
                scope,
                permit,
            } => {
                drop((scope, permit));
                let _ = reply.send((guard, result));
            }
            #[cfg(feature = "blob")]
            Self::Blob { reply, lease } => {
                drop(lease);
                let _ = reply.send(result);
            }
        }
    }
}
enum Change {
    Invalidate { keys: Vec<String>, clear: bool },
    Relocate(Vec<(String, [u8; 32])>),
    Put(String, Vec<u8>, Vec<String>),
    Remove(Vec<String>),
}
pub(super) enum Payload {
    Inline(Vec<u8>),
    Segment {
        bytes: Arc<Vec<u8>>,
        header: [u8; HEADER],
        index: Arc<ReadIndex>,
        root: Arc<PathBuf>,
        after: Box<dyn FnOnce(bool) + Send>,
    },
}
pub(super) fn inline_record(header: &[u8; HEADER], bytes: &[u8]) -> Vec<u8> {
    let mut data = Vec::with_capacity(HEADER + bytes.len());
    data.extend_from_slice(header);
    data.extend_from_slice(bytes);
    data
}
impl Payload {
    pub fn inline(key: &str, bytes: &[u8]) -> Self {
        Self::Inline(inline_record(&encode_header(key, bytes), bytes))
    }
}
struct QueuedFill {
    disk: Arc<Shared>,
    key: String,
    data: Payload,
    finish: Commit,
    reply: oneshot::Sender<Result<()>>,
}
impl QueuedFill {
    // Drain evictions even on admission failure. Shared::finish must never
    // synchronously submit removal work to its own SQL thread.
    fn prepare(self) -> Result<(Change, Complete)> {
        let Self {
            disk,
            key,
            data,
            finish,
            reply,
        } = self;
        let size = match &data {
            Payload::Inline(record) => record.len(),
            Payload::Segment { bytes, .. } => HEADER + bytes.len(),
        } as u64;
        let (reserved, victims) = with_disk(&disk, |state| {
            let reserved = state.reserve(&key, size);
            (reserved, std::mem::take(&mut state.evicted))
        })?;

        // The writer never holds the index while doing file I/O. Only the
        // committed SQLite row makes the new record discoverable on reopen.
        let mut segment = None;
        let mut on_commit = None;
        let mut collect = false;
        let record = match data {
            Payload::Inline(data) => reserved.then_some(data),
            Payload::Segment {
                bytes,
                header,
                index,
                root,
                after,
            } => {
                on_commit = Some(after);
                if reserved {
                    let writer = index.segments.as_ref().unwrap();
                    match writer.stage(&root, &header, &bytes) {
                        Ok((loc, gc)) => {
                            let pointer = loc.encode().to_vec();
                            segment = Some(loc);
                            collect = gc;
                            Some(pointer)
                        }
                        Err(_) => {
                            // A short append can leave the file cursor ahead of
                            // its recorded offset. Stop the rest of this batch
                            // before it can write another locator.
                            with_disk(&disk, Disk::disable)?;
                            None
                        }
                    }
                } else {
                    None
                }
            }
        };
        let op = match record {
            Some(data) => Change::Put(key.clone(), data, victims),
            None => Change::Remove(victims),
        };
        let complete = Box::new(move |written: io::Result<i64>| {
            let result = with_disk(&disk, |state| {
                if reserved {
                    let source = written.map(|row| match segment {
                        Some(loc) => Source::from_file(Some(loc)),
                        None => Source::inline(row),
                    });
                    state.commit_location(key, size, source);
                } else if written.is_err() {
                    state.disable();
                }
                collect &= !state.stats.disabled;
                finish(state);
            });
            drop(disk);
            if let Some(after) = on_commit {
                after(collect && result.is_ok());
            }
            let _ = reply.send(result);
        });
        Ok((op, complete))
    }
}
pub(super) struct Database {
    pub fills: Arc<DrainGate>,
    sender: mpsc::Sender<Job>,
    batch: TurnCell<(Weak<tokio::sync::OwnedSemaphorePermit>, usize)>,
}

fn sql(e: rusqlite::Error) -> io::Error {
    io::Error::other(e)
}
fn closed<T>(_: T) -> io::Error {
    io::Error::other("disk cache database worker stopped")
}

impl Database {
    pub fn open(disk: &mut Disk, writer: &Writer) -> io::Result<Arc<Self>> {
        let root = disk.root.clone();
        Self::open_records(&root, writer, MAX_PAYLOAD, |key, size, source, victims| {
            if !valid_key(&key) || size > disk.max_bytes || !disk.make_room(size) {
                return false;
            }
            victims.append(&mut disk.evicted);
            disk.record(key, size, source);
            true
        })
    }

    // Both cache policies share the record format, segment recovery, SQL
    // worker and transaction boundaries. Each policy owns admission and keys.
    pub(super) fn open_records(
        root: &Path,
        writer: &Writer,
        max_payload: usize,
        mut recover: impl FnMut(String, u64, Source, &mut Vec<String>) -> bool,
    ) -> io::Result<Arc<Self>> {
        let path = root.join(NAME);
        #[cfg(unix)]
        {
            // SQLite derives sidecar permissions from the database. Match
            // the private files used by other layouts, even under umask 022.
            use std::os::unix::fs::OpenOptionsExt;
            match OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&path)
            {
                Ok(_) => {}
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
                Err(e) => return Err(e),
            }
        }
        let mut db = Connection::open_with_flags(
            path,
            OpenFlags::default() | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )
        .map_err(sql)?;
        db.execute_batch(
            "PRAGMA page_size=8192; PRAGMA locking_mode=EXCLUSIVE; PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;
            PRAGMA trusted_schema=OFF;
            CREATE TABLE IF NOT EXISTS blocks(k TEXT PRIMARY KEY, v BLOB NOT NULL);",
        )
        .map_err(sql)?;
        // SQLite may leave the previous journal mode in place when WAL
        // cannot be enabled. The invalidation protocol relies on checkpoints.
        let mode: String = db
            .pragma_query_value(None, "journal_mode", |row| row.get(0))
            .map_err(sql)?;
        if mode != "wal" {
            return Err(io::Error::other("hybrid cache requires SQLite WAL"));
        }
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
            let mut victims = Vec::new();
            while let Some(row) = rows.next().map_err(sql)? {
                let key: String = row.get(1).map_err(sql)?;
                let len: u64 = row.get(2).map_err(sql)?;
                let loc = if len == 32 {
                    writer.decode(
                        row.get::<_, Vec<u8>>(3).map_err(sql)?.as_slice(),
                        max_payload,
                    )
                } else {
                    None
                };
                let (size, source) = match loc {
                    Some(loc) => (loc.len, Source::from_file(Some(loc))),
                    None if (HEADER as u64..=(HEADER + INLINE.min(max_payload)) as u64)
                        .contains(&len) =>
                    {
                        (len, Source::inline(row.get(0).map_err(sql)?))
                    }
                    None => {
                        drop_ids.push(row.get::<_, i64>(0).map_err(sql)?);
                        continue;
                    }
                };
                if !recover(key, size, source, &mut victims) {
                    drop_ids.push(row.get::<_, i64>(0).map_err(sql)?);
                }
            }
            drop(rows);
            for id in drop_ids {
                tx.execute("DELETE FROM blocks WHERE rowid=?", [id])
                    .map_err(sql)?;
            }
            for key in victims {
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
            fills: Arc::default(),
            sender: send,
            batch: Default::default(),
        }))
    }
    fn change(&self, op: Change) -> io::Result<i64> {
        let (send, recv) = mpsc::channel();
        self.sender
            .send(Job::Change(
                op,
                Box::new(move |result| {
                    let _ = send.send(result);
                }),
            ))
            .map_err(closed)?;
        recv.recv().map_err(closed)?
    }
    pub fn relocate(&self, moved: Vec<(String, [u8; 32])>) -> io::Result<()> {
        self.change(Change::Relocate(moved)).map(drop)
    }
    pub fn put(&self, key: &str, data: Vec<u8>, victims: Vec<String>) -> io::Result<i64> {
        self.change(Change::Put(key.into(), data, victims))
    }
    pub async fn fill(
        &self,
        disk: Arc<Shared>,
        key: String,
        data: Payload,
        finish: Commit,
    ) -> Result<()> {
        let (reply, recv) = oneshot::channel();
        self.sender
            .send(Job::Fill(QueuedFill {
                disk,
                key,
                data,
                finish,
                reply,
            }))
            .map_err(|_| error("disk cache database stopped"))?;
        recv.await.map_err(error)?
    }
    pub fn remove(&self, keys: Vec<String>) -> io::Result<()> {
        self.change(Change::Remove(keys)).map(drop)
    }
    // Even a missing row may have an eviction pending in the WAL. Force
    // the log through a synced checkpoint before the backing delete.
    pub fn invalidate(&self, keys: Vec<String>, clear: bool) -> io::Result<()> {
        self.change(Change::Invalidate { keys, clear }).map(drop)
    }
    // The database is serial. Up to 32 requests can share one admission
    // while that permit is still in the queue. Never retain an idle permit
    // or extend a batch indefinitely when another drive is waiting.
    pub async fn admit(
        &self,
        workers: Arc<tokio::sync::Semaphore>,
    ) -> Result<Arc<tokio::sync::OwnedSemaphorePermit>> {
        // Sharing is opportunistic. On contention use normal async
        // worker admission without blocking an executor thread.
        if let Some(Ok(mut batch)) = self.batch.try_lock()
            && batch.1 < 32
            && let Some(active) = batch.0.upgrade()
        {
            batch.1 += 1;
            return Ok(active);
        }
        let permit = Arc::new(workers.acquire_owned().await.map_err(error)?);
        if let Some(Ok(mut batch)) = self.batch.try_lock() {
            *batch = (Arc::downgrade(&permit), 1);
        }
        Ok(permit)
    }
    pub async fn get(
        &self,
        row: i64,
        permit: Arc<tokio::sync::OwnedSemaphorePermit>,
        guard: CacheRead,
        scope: Arc<Shared>,
    ) -> Result<ReadReply> {
        // Transfer the scope lock and I/O lease to the queued read. Even
        // cancellation of the last client cannot permit early invalidation.
        let (reply, recv) = oneshot::channel();
        self.sender
            .send(Job::Get(
                row,
                Recipient::Drive {
                    reply,
                    guard,
                    scope,
                    permit,
                },
            ))
            .map_err(|_| error("cache database stopped"))?;
        recv.await.map_err(error)
    }
    #[cfg(feature = "blob")]
    pub(super) async fn read_blob_record(
        &self,
        row: i64,
        lease: Option<Arc<records::ReadLease>>,
    ) -> io::Result<Record> {
        let (reply, recv) = oneshot::channel();
        self.sender
            .send(Job::Get(row, Recipient::Blob { reply, lease }))
            .map_err(closed)?;
        recv.await.map_err(closed)?
    }

    #[cfg(all(test, unix))]
    pub async fn pause(&self) -> mpsc::Sender<()> {
        let (started, wait) = oneshot::channel();
        let (resume, release) = mpsc::channel();
        self.sender
            .send(Job::Change(
                Change::Remove(vec![]),
                Box::new(move |status| {
                    status.unwrap();
                    started.send(()).unwrap();
                    let _ = release.recv();
                }),
            ))
            .unwrap();
        wait.await.unwrap();
        resume
    }
}
struct Pending {
    change: Change,
    complete: Complete,
    row: i64,
}

fn apply(db: &Connection, changes: &mut [Pending]) -> rusqlite::Result<()> {
    let tx = db.unchecked_transaction()?;
    for op in changes.iter_mut() {
        match &op.change {
            Change::Relocate(moved) => {
                // A concurrent corrupt read may already have removed its row.
                // Update only rows that still exist.
                let mut update = tx.prepare_cached("UPDATE blocks SET v=? WHERE k=?")?;
                for (key, pointer) in moved {
                    update.execute(params![pointer.as_slice(), key])?;
                }
            }
            Change::Put(key, data, evictions) => {
                if !evictions.is_empty() {
                    let mut delete = tx.prepare_cached("DELETE FROM blocks WHERE k=?")?;
                    for victim in evictions {
                        delete.execute([victim])?;
                    }
                }
                tx.prepare_cached("INSERT OR REPLACE INTO blocks VALUES(?,?)")?
                    .execute(params![key, data])?;
                op.row = tx.last_insert_rowid();
            }
            Change::Invalidate { clear: true, .. } => {
                tx.execute("DELETE FROM blocks", [])?;
            }
            Change::Remove(keys) | Change::Invalidate { keys, .. } => {
                let mut delete = tx.prepare_cached("DELETE FROM blocks WHERE k=?")?;
                for key in keys {
                    delete.execute([key])?;
                }
            }
        }
    }
    tx.commit()?;
    if changes
        .iter()
        .any(|op| matches!(op.change, Change::Invalidate { .. }))
    {
        let (busy, log, flushed): (i32, i32, i32) =
            db.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })?;
        if busy != 0 || log < 0 || log != flushed {
            return Err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
                Some("incomplete cache invalidation checkpoint".into()),
            ));
        }
    }
    Ok(())
}
// The one worker owns this read-only cursor. Drop it before any change
// or checkpoint and after failed seeks. No transaction spans a write.
fn read_blob<'a>(
    db: &'a Connection,
    cursor: &mut Option<rusqlite::blob::Blob<'a>>,
    row: i64,
) -> io::Result<Record> {
    let seek = if let Some(blob) = cursor {
        blob.reopen(row)
    } else {
        db.blob_open(c"main", c"blocks", c"v", row, true)
            .map(|b| *cursor = Some(b))
    };
    seek.map_err(|e| match e.sqlite_error_code() {
        // A replacement may already have retired this row.
        Some(rusqlite::ErrorCode::Unknown | rusqlite::ErrorCode::OperationAborted) => {
            io::Error::from(io::ErrorKind::InvalidData)
        }
        _ => sql(e),
    })?;
    let blob = cursor.as_ref().unwrap();
    let len = blob.len();
    if !(HEADER..=HEADER + INLINE).contains(&len) {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let mut header = [0; HEADER];
    let mut payload = vec![0; len - HEADER];
    blob.read_at_exact(&mut header, 0).map_err(sql)?;
    if !payload.is_empty() {
        blob.read_at_exact(&mut payload, HEADER).map_err(sql)?;
    }
    Ok((header, payload))
}
fn read_row(read: &mut rusqlite::Statement<'_>, row: i64) -> io::Result<Record> {
    read.query_row([row], |r| {
        let blob = r.get_ref(0)?.as_blob()?;
        let (header, payload) = blob
            .split_at_checked(HEADER)
            .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
        Ok((header.try_into().unwrap(), payload.to_vec()))
    })
    .map_err(|e| match e {
        rusqlite::Error::QueryReturnedNoRows => io::ErrorKind::InvalidData.into(),
        e => sql(e),
    })
}

fn run(db: Connection, recv: mpsc::Receiver<Job>) {
    // Opening a cursor for a short burst costs more than reusing a prepared
    // statement. Switch only when we finish a full read group without writes.
    const READ_GROUP: u8 = 32;
    let Ok(mut read) = db.prepare(&format!(
        "SELECT v FROM blocks WHERE rowid=? AND length(v) BETWEEN {HEADER} AND {}",
        HEADER + INLINE
    )) else {
        return;
    };
    let mut reads = 0;
    let mut cursor = None;
    let mut changes = Vec::new();
    while let Ok(first) = recv.recv() {
        // No timer on a lone write. Concurrent reads can see the prior committed
        // generation until publication. Deletion holds the exclusive I/O gate.
        for job in std::iter::once(first).chain(recv.try_iter().take(63)) {
            match job {
                Job::Get(row, recipient) => {
                    if recipient.closed() {
                        continue;
                    }
                    let result = if reads < READ_GROUP {
                        reads += 1;
                        read_row(&mut read, row)
                    } else {
                        read_blob(&db, &mut cursor, row)
                    };
                    if result.is_err() {
                        cursor = None;
                    }
                    recipient.complete(result);
                }
                Job::Fill(fill) => {
                    if let Ok((change, reply)) = fill.prepare() {
                        changes.push(Pending {
                            change,
                            complete: reply,
                            row: 0,
                        });
                    }
                }
                Job::Change(change, reply) => {
                    changes.push(Pending {
                        change,
                        complete: reply,
                        row: 0,
                    });
                }
            }
        }
        if !changes.is_empty() {
            reads = 0;
            cursor = None;
            let result = apply(&db, &mut changes);
            for job in changes.drain(..) {
                drop(job.change);
                (job.complete)(
                    result
                        .as_ref()
                        .map(|_| job.row)
                        .map_err(|e| io::Error::other(e.to_string())),
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::{Context, Poll, Waker};

    fn database() -> Database {
        let (sender, _recv) = mpsc::channel();
        Database {
            fills: Arc::default(),
            sender,
            batch: Default::default(),
        }
    }

    #[test]
    fn sharing_is_bounded_and_idle_groups_release_the_worker() {
        let db = database();
        let workers = Arc::new(tokio::sync::Semaphore::new(1));
        let mut cx = Context::from_waker(Waker::noop());
        let mut group = Vec::new();
        for _ in 0..32 {
            let mut request = std::pin::pin!(db.admit(workers.clone()));
            let Poll::Ready(Ok(permit)) = request.as_mut().poll(&mut cx) else {
                panic!("a request in the first group blocked")
            };
            group.push(permit);
        }
        assert!(group.iter().all(|permit| Arc::ptr_eq(permit, &group[0])));
        let mut next = std::pin::pin!(db.admit(workers.clone()));
        assert!(next.as_mut().poll(&mut cx).is_pending());
        group.truncate(1);
        assert!(next.as_mut().poll(&mut cx).is_pending());
        drop(group);
        let Poll::Ready(Ok(only)) = next.as_mut().poll(&mut cx) else {
            panic!("the next group never acquired the released worker")
        };
        assert_eq!(workers.available_permits(), 0);
        drop(only);
        assert_eq!(workers.available_permits(), 1);
    }

    #[test]
    fn contention_skips_both_sharing_and_publishing_a_permit() {
        let db = database();
        let workers = Arc::new(tokio::sync::Semaphore::new(1));
        let mut cx = Context::from_waker(Waker::noop());
        let Poll::Ready(Ok(only)) = std::pin::pin!(db.admit(workers.clone())).poll(&mut cx) else {
            panic!("the initial worker was unavailable")
        };
        std::thread::scope(|scope| {
            let (entered, locked) = mpsc::channel();
            let (release, wait) = mpsc::channel();
            let db = &db;
            let holder = scope.spawn(move || {
                let _held = db.batch.lock_recovered();
                entered.send(()).unwrap();
                wait.recv_timeout(std::time::Duration::from_secs(10))
            });
            locked.recv().unwrap();
            let mut next = std::pin::pin!(db.admit(workers.clone()));
            assert!(next.as_mut().poll(&mut cx).is_pending());
            drop(only);
            let Poll::Ready(Ok(permit)) = next.as_mut().poll(&mut cx) else {
                panic!("a busy batch blocked an available worker")
            };
            release.send(()).unwrap();
            holder.join().unwrap().unwrap();
            // The fresh worker was never advertised for sharing.
            assert!(db.batch.lock_recovered().0.upgrade().is_none());
            drop(permit);
            assert_eq!(workers.available_permits(), 1);
        });
    }
}
