//! At most one ready entry per connection. The worker takes the
//! connection by value and returns it after one turn. Jobs queued on
//! that same connection never tie up a second worker.

use super::{Message, Settle, State, reply, wait};
use async_channel::{Receiver, Sender};
use futures_lite::future;
use mount_rs_core::{ErrorCode, FsError, Result, backend_error, turn_cell::TurnCell};
use rusqlite::Connection;
use std::collections::VecDeque;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;
use std::thread::{self, JoinHandle};

/// A bounded number of blocking SQLite workers. Each database keeps its
/// own connection, transaction boundaries, failure state and read queue.
/// Pools of four or more workers reserve one for block reads.
/// Handles compare equal when they share the workers and block settings.
#[derive(Clone)]
pub struct SqliteWorkerPool {
    workers: Arc<Workers>,
    block_page_bytes: Option<usize>,
    block_max_bytes: Option<u64>,
}

impl PartialEq for SqliteWorkerPool {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.workers, &other.workers)
            && self.block_page_bytes == other.block_page_bytes
            && self.block_max_bytes == other.block_max_bytes
    }
}

impl Eq for SqliteWorkerPool {}

struct Workers {
    ready: Option<Schedule>,
    threads: Vec<JoinHandle<()>>,
    wal: bool,
    databases: usize,
}

#[derive(Clone)]
struct Schedule {
    reads: Sender<Ready>,
    jobs: Sender<Ready>,
}

fn serve(reads: Receiver<Ready>, jobs: Receiver<Ready>, read_only: bool) {
    // With enough workers one can keep serving independent reads even
    // while all writers are stuck in SQLite commit or a busy timeout.
    if read_only {
        while let Ok(read) = reads.recv_blocking() {
            read.run();
        }
        return;
    }
    // Everyone else can take either kind of work. Prefer a read after
    // a normal job and vice versa so that neither queue can starve.
    let mut prefer_read = true;
    loop {
        let (first, second) = if prefer_read {
            (&reads, &jobs)
        } else {
            (&jobs, &reads)
        };
        let Ok(ready) = first
            .try_recv()
            .or_else(|_| second.try_recv())
            .or_else(|_| future::block_on(future::or(first.recv(), second.recv())))
        else {
            return;
        };
        prefer_read = !matches!(ready.work, Work::Run(Message::First));
        ready.run();
    }
}

impl SqliteWorkerPool {
    /// Keep the standard cache size for a small pool. File-backed stores
    /// reuse empty rollback journals unless already in WAL mode.
    pub fn new(count: usize) -> Result<Self> {
        Self::for_databases(count, count, false)
    }

    /// Size the workers and per-connection page caches for a deployment.
    /// With `wal` set, require WAL on local files opened through this pool.
    /// SQLite persists the journal mode even after shutdown. Keep the
    /// database, -wal and -shm files together. With `wal` unset, preserve
    /// WAL and use TRUNCATE for DELETE journals on pooled connections.
    /// This can leave empty -journal files. All stores use synchronous=FULL.
    pub fn for_databases(max_workers: usize, databases: usize, wal: bool) -> Result<Self> {
        let count = max_workers.min(databases);
        if count == 0 {
            return Err(FsError::new(ErrorCode::Einval)
                .with_message("SQLite needs at least one worker and database"));
        }
        let (jobs, receive) = async_channel::unbounded();
        let (reads, priority) = async_channel::unbounded();
        let mut workers = Workers {
            ready: Some(Schedule { reads, jobs }),
            threads: Vec::new(),
            wal,
            databases,
        };
        for i in 0..count {
            let queue = receive.clone();
            let reads = priority.clone();
            let worker = thread::Builder::new()
                .name("mount-rs-sqlite-pool".into())
                .spawn(move || serve(reads, queue, i == 0 && count >= 4))
                .map_err(backend_error)?;
            workers.threads.push(worker);
        }
        Ok(Self {
            workers: Arc::new(workers),
            block_page_bytes: None,
            block_max_bytes: None,
        })
    }

    /// Reuse this WAL pool with an explicit page size for block databases.
    /// Create new databases at this size and refuse a different existing
    /// layout. Other handles, metadata and snapshot databases are unchanged.
    pub fn with_block_page_bytes(&self, bytes: usize) -> Result<Self> {
        if !self.workers.wal {
            return Err(FsError::new(ErrorCode::Einval)
                .with_message("a block page size requires a WAL pool"));
        }
        if !(512..=65536).contains(&bytes) || !bytes.is_power_of_two() {
            return Err(FsError::new(ErrorCode::Einval)
                .with_message("SQLite page size must be a power of two from 512 to 65536"));
        }
        Ok(Self {
            block_page_bytes: Some(bytes),
            ..self.clone()
        })
    }

    /// Limit logical growth of each block database opened with this handle.
    /// The ceiling rounds down to whole SQLite pages, including indexes.
    /// It applies to this connection only. Budget separately for metadata,
    /// sidecars and any other connections to the same file.
    pub fn with_block_max_bytes(&self, bytes: u64) -> Result<Self> {
        if bytes < 512 {
            return Err(FsError::new(ErrorCode::Einval)
                .with_message("SQLite block limit is smaller than one page"));
        }
        Ok(Self {
            block_max_bytes: Some(bytes),
            ..self.clone()
        })
    }

    pub(crate) fn configure(&self, connection: &Connection) -> Result<()> {
        self.configure_database(connection, None, None)
    }

    pub(crate) fn configure_blocks(&self, connection: &Connection) -> Result<()> {
        self.configure_database(connection, self.block_page_bytes, self.block_max_bytes)
    }

    fn configure_database(
        &self,
        connection: &Connection,
        page_bytes: Option<usize>,
        max_bytes: Option<u64>,
    ) -> Result<()> {
        if let Some(bytes) = page_bytes {
            // Force a read of the header before deciding whether the file
            // is empty. A page size must be selected before entering WAL.
            let pages: u64 = connection
                .query_row("PRAGMA main.page_count", [], |row| row.get(0))
                .map_err(backend_error)?;
            if pages == 0 {
                connection
                    .execute_batch(&format!("PRAGMA main.page_size={bytes};"))
                    .map_err(backend_error)?;
            }
            check_page_size(connection, bytes)?;
        }
        if let Some(bytes) = max_bytes {
            set_block_limit(connection, bytes)?;
        }
        // SQLite normally allows about 2,000 KiB per connection. Share a
        // 500 MiB cache target, with a floor for active transactions.
        let databases = self.workers.databases;
        let cache_kib = (databases > 256).then(|| (500 * 1024 / databases).max(256));
        if let Some(kib) = cache_kib {
            connection
                .execute_batch(&format!("PRAGMA cache_size=-{kib};"))
                .map_err(backend_error)?;
        }
        // Bound the automatic checkpoint threshold for larger pages to
        // 4 MiB of page data. The WAL can grow past it during a transaction
        // or while a reader pins a frame. Keep staggered thresholds when
        // workers serve many drives.
        let limit = page_bytes.map(|bytes| 4 * 1024 * 1024 / bytes);
        let checkpoint = if databases > self.workers.threads.len() || cache_kib.is_some() {
            // Avoid blocking the entire pool on simultaneous checkpoints.
            // Stagger by path within 600..1000 pages, reducing that window
            // along with the cache target for larger deployments.
            let mut hash = DefaultHasher::new();
            connection.path().hash(&mut hash);
            let mean = cache_kib.map_or(800, |kib| (kib / 2).min(800));
            let mean = limit.map_or(mean, |cap| mean.min(cap * 4 / 5));
            Some(mean - mean / 4 + hash.finish() as usize % (mean / 2))
        } else {
            limit.filter(|&pages| pages < 1000)
        };
        if let Some(pages) = checkpoint {
            connection
                .execute_batch(&format!("PRAGMA wal_autocheckpoint={pages};"))
                .map_err(backend_error)?;
        }
        if self.workers.wal {
            let mode: String = connection
                .query_row("PRAGMA journal_mode=WAL", [], |row| row.get(0))
                .map_err(backend_error)?;
            if !mode.eq_ignore_ascii_case("wal") {
                return Err(backend_error("SQLite database does not support WAL"));
            }
            if let Some(bytes) = page_bytes {
                // Also verify what actually reached disk if another opener
                // created the database between the check and journal change.
                check_page_size(connection, bytes)?;
            }
        } else {
            // Take a read lock before checking the on-disk mode. SQLite
            // cannot switch into or out of WAL inside this transaction.
            // Only change how this connection finalizes rollback journals.
            let tx = connection.unchecked_transaction().map_err(backend_error)?;
            tx.query_row("PRAGMA main.schema_version", [], |_| Ok(()))
                .map_err(backend_error)?;
            let mode: String = tx
                .query_row("PRAGMA main.journal_mode", [], |row| row.get(0))
                .map_err(backend_error)?;
            if mode.eq_ignore_ascii_case("delete") {
                // With many drives, creating and unlinking a file for
                // each commit contends on the same directory. At FULL,
                // SQLite syncs the journal after truncating it to zero.
                let mode: String = tx
                    .query_row("PRAGMA main.journal_mode=TRUNCATE", [], |row| row.get(0))
                    .map_err(backend_error)?;
                if !mode.eq_ignore_ascii_case("truncate") {
                    return Err(backend_error("SQLite database does not support TRUNCATE"));
                }
            }
            tx.commit().map_err(backend_error)?;
        }
        Ok(())
    }
}

fn set_block_limit(connection: &Connection, bytes: u64) -> Result<()> {
    let read = |sql| {
        connection
            .query_row(sql, [], |r| r.get::<_, u64>(0))
            .map_err(backend_error)
    };
    // Read the file header first. An existing store can have a different
    // page size even when this open didn't request a specific layout.
    let used = read("PRAGMA main.page_count")?;
    let size = read("PRAGMA main.page_size")?;
    let pages = (bytes / size).min(read("PRAGMA main.max_page_count")?);
    // SQLite treats zero as a query and silently raises a request below
    // the current database size. Refuse both before switching journals.
    if pages == 0 || pages < used {
        return Err(FsError::new(ErrorCode::Einval).with_message(format!(
            "SQLite block limit of {bytes} bytes cannot fit {} pages of {size} bytes",
            used.max(1)
        )));
    }
    if read(&format!("PRAGMA main.max_page_count={pages}"))? != pages {
        return Err(backend_error(
            "SQLite could not apply the block database limit",
        ));
    }
    Ok(())
}

fn check_page_size(connection: &Connection, expected: usize) -> Result<()> {
    let actual: usize = connection
        .query_row("PRAGMA main.page_size", [], |row| row.get(0))
        .map_err(backend_error)?;
    if actual != expected {
        return Err(FsError::new(ErrorCode::Einval).with_message(format!(
            "SQLite block database has {actual}-byte pages, expected {expected}"
        )));
    }
    Ok(())
}

impl Workers {
    fn is_worker(&self) -> bool {
        let current = thread::current().id();
        self.threads
            .iter()
            .any(|worker| worker.thread().id() == current)
    }
}

impl Drop for Workers {
    fn drop(&mut self) {
        // A job can drop the last owner. In that case the running Ready
        // still holds a sender, and must be allowed to finish its queue.
        // Disconnect after the last Ready finishes, including jobs whose
        // owners were dropped by another worker before this drop.
        self.ready.take();
        if !self.is_worker() {
            for worker in self.threads.drain(..) {
                let _ = worker.join();
            }
        }
    }
}

enum Work {
    Run(Message),
    Close(Settle<()>),
}

struct Queue {
    idle: Option<Box<State>>,
    waiting: VecDeque<Work>,
}

pub(super) struct Lane {
    pool: SqliteWorkerPool,
    queue: Arc<TurnCell<Queue>>,
}

impl Lane {
    pub(super) fn new(pool: SqliteWorkerPool, state: State) -> Self {
        Self {
            pool,
            queue: Arc::new(TurnCell::new(Queue {
                idle: Some(Box::new(state)),
                waiting: VecDeque::new(),
            })),
        }
    }

    pub(super) fn is_worker(&self) -> bool {
        self.pool.workers.is_worker()
    }

    pub(super) fn send(&self, message: Message) {
        self.enqueue(Work::Run(message));
    }

    fn enqueue(&self, work: Work) {
        let mut queue = self.queue.lock_recovered();
        let Some(state) = queue.idle.take() else {
            queue.waiting.push_back(work);
            return;
        };
        drop(queue);
        Ready {
            queue: self.queue.clone(),
            sender: self.pool.workers.ready.as_ref().expect("live pool").clone(),
            work,
            state,
        }
        .schedule();
    }
}

impl Drop for Lane {
    fn drop(&mut self) {
        // A cancelled caller's job can still own in-flight writes. Close
        // after those jobs, and never block a worker waiting for itself.
        let (closed, done) = reply();
        self.enqueue(Work::Close(closed));
        if !self.is_worker() {
            let _ = wait(done);
        }
    }
}

struct Ready {
    queue: Arc<TurnCell<Queue>>,
    sender: Schedule,
    work: Work,
    state: Box<State>,
}

impl Ready {
    fn schedule(self) {
        // One slot per active connection across both channels. No SQLite
        // work or wake-up happens under the per-connection queue guard.
        let queue = if matches!(self.work, Work::Run(Message::First)) {
            &self.sender.reads
        } else {
            &self.sender.jobs
        };
        let _ = queue.clone().try_send(self);
    }

    fn run(mut self) {
        match self.work {
            Work::Close(closed) => {
                drop(self.state);
                closed.send(());
                return;
            }
            // A busy read can use the entire short SQLite wait. A second
            // read already has a ticket and can wait for the next turn.
            Work::Run(message) => self.state.dispatch(message, 1),
        }
        let mut queue = self.queue.lock_recovered();
        if let Some(next) = queue.waiting.pop_front() {
            self.work = next;
            drop(queue);
            self.schedule();
        } else {
            queue.idle = Some(self.state);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::owner::Owner;
    use std::sync::mpsc::channel;
    use std::time::Duration;

    const LIMIT: Duration = Duration::from_secs(10);

    fn open(pool: &SqliteWorkerPool) -> Arc<Owner> {
        Owner::start_on(Connection::open_in_memory().unwrap(), Some(pool)).unwrap()
    }

    #[test]
    fn wal_checkpoints_stagger_when_multiple_databases_share_a_worker() {
        for (databases, range) in [
            (2, 1234..1235),
            (64, 600..1000),
            (256, 600..1000),
            (257, 600..1000),
            (2000, 96..160),
        ] {
            let pool = SqliteWorkerPool::for_databases(2, databases, false).unwrap();
            let db = Connection::open_in_memory().unwrap();
            db.execute_batch("PRAGMA wal_autocheckpoint=1234;").unwrap();
            pool.configure(&db).unwrap();
            let pages: usize = db
                .query_row("PRAGMA wal_autocheckpoint", [], |row| row.get(0))
                .unwrap();
            assert!(
                range.contains(&pages),
                "{databases} databases, {pages} pages"
            );
        }
    }

    #[test]
    fn no_worker_is_reserved_for_an_idle_or_already_running_connection() {
        assert!(SqliteWorkerPool::new(0).is_err());
        let pool = SqliteWorkerPool::new(2).unwrap();
        let busy = open(&pool);
        let (start, started) = channel();
        let (finish, blocked) = channel();
        busy.submit(move |_| {
            start.send(()).unwrap();
            blocked.recv_timeout(LIMIT).unwrap();
        });
        started.recv_timeout(LIMIT).unwrap();
        let waiting = busy.run(|_| 17);
        let others: Vec<_> = (0..64).map(|_| open(&pool)).collect();
        let (send, seen) = channel();
        for owner in &others {
            let send = send.clone();
            owner.submit(move |_| send.send(thread::current().id()).unwrap());
        }
        let active = seen
            .recv_timeout(LIMIT)
            .expect("a second worker stays available");
        for _ in 1..others.len() {
            assert_eq!(seen.recv_timeout(LIMIT).unwrap(), active);
        }
        finish.send(()).unwrap();
        assert_eq!(wait(waiting).unwrap(), 17);
    }

    #[test]
    fn unrelated_block_reads_make_progress_while_all_writers_are_busy() {
        let pool = SqliteWorkerPool::new(4).unwrap();
        let owners: Vec<_> = (0..5).map(|_| open(&pool)).collect();
        let (entered, started) = channel();
        let mut releases = Vec::new();
        for owner in &owners[..3] {
            let (release, wait) = channel();
            releases.push(release);
            let entered = entered.clone();
            owner.submit(move |_| {
                entered.send(()).unwrap();
                wait.recv_timeout(LIMIT).unwrap();
            });
        }
        for _ in 0..3 {
            started.recv_timeout(LIMIT).unwrap();
        }
        let (send, seen) = channel();
        let write = owners[3].run({
            let send = send.clone();
            move |_| send.send("write").unwrap()
        });
        let same = owners[0].run_first({
            let send = send.clone();
            move |_| send.send("same").unwrap()
        });
        let read = owners[4].run_first(move |_| send.send("read").unwrap());
        assert_eq!(seen.recv_timeout(LIMIT).unwrap(), "read");
        assert!(seen.try_recv().is_err());
        for release in releases {
            release.send(()).unwrap();
        }
        for reply in [write, read, same] {
            wait(reply).unwrap();
        }
    }

    #[test]
    fn one_read_can_pass_an_unrelated_write_but_more_reads_cannot_starve_it() {
        let pool = SqliteWorkerPool::new(1).unwrap();
        let busy = open(&pool);
        let first = open(&pool);
        let second = open(&pool);
        let third = open(&pool);
        let (start, started) = channel();
        let (finish, blocked) = channel();
        busy.submit(move |_| {
            start.send(()).unwrap();
            blocked.recv_timeout(LIMIT).unwrap();
        });
        started.recv_timeout(LIMIT).unwrap();
        let (send, seen) = channel();
        let record = |name| {
            let send = send.clone();
            move |_: &mut State| send.send(name).unwrap()
        };
        let write = first.run(record("write"));
        let read = second.run_first(record("read"));
        let again = second.run_first(record("again"));
        let another = third.run_first(record("another"));
        finish.send(()).unwrap();
        for expected in ["read", "write", "another", "again"] {
            assert_eq!(seen.recv_timeout(LIMIT).unwrap(), expected);
        }
        for reply in [write, read, another, again] {
            wait(reply).unwrap();
        }
    }

    #[test]
    fn a_panic_poisons_only_its_connection_and_queued_callers_finish() {
        let pool = SqliteWorkerPool::new(1).unwrap();
        let broken = open(&pool);
        let other = open(&pool);
        let failed = broken.run(|_| -> u32 { panic!("injected failure") });
        let queued = broken.run(|_| 1);
        assert!(wait(failed).is_err());
        assert!(wait(queued).is_err());
        assert!(wait(broken.run_first(|_| 2)).is_err());
        assert_eq!(other.run_blocking(|_| 3).unwrap(), 3);
        assert_eq!(wait(other.run_first(|_| 4)).unwrap(), 4);
    }

    #[test]
    fn dropping_callers_and_the_last_handle_still_drains_in_order() {
        let pool = SqliteWorkerPool::new(4).unwrap();
        let owner = open(&pool);
        let (send, seen) = channel();
        for n in 0..1000 {
            let send = send.clone();
            drop(owner.run(move |_| send.send(n).unwrap()));
        }
        drop(owner);
        assert!(seen.try_iter().eq(0..1000));
        // The pool itself is still usable.
        let other = open(&pool);
        let local = String::from("borrowed");
        assert_eq!(other.run_blocking(|_| &local).unwrap(), "borrowed");
    }

    #[test]
    fn last_handle_can_drop_inside_a_worker_with_more_jobs_waiting() {
        let owner = open(&SqliteWorkerPool::new(1).unwrap());
        let held = owner.clone();
        let (go, wait_for_drop) = channel();
        let (send, seen) = channel();
        owner.submit(move |_| {
            wait_for_drop.recv_timeout(LIMIT).unwrap();
            drop(held);
        });
        for i in 0..16 {
            let send = send.clone();
            owner.submit(move |_| send.send(i).unwrap());
        }
        drop(owner);
        go.send(()).unwrap();
        for i in 0..16 {
            assert_eq!(seen.recv_timeout(LIMIT).unwrap(), i);
        }
    }
}
