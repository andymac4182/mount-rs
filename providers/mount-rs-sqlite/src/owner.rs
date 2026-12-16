//! Exclusive, ordered access to a SQLite connection.
//!
//! A connection lives on its own thread or moves between workers in a
//! shared pool. Jobs run one at a time, and a caller on an async runtime waits for
//! its reply without holding a runtime thread through a disk sync or
//! SQLite's busy wait.
//!
//! What must happen as one unit goes in one job: nothing else runs on the
//! connection between a job's first statement and its last.
//!
//! A job that panics poisons the owner. That job's caller and every later
//! caller get `SQLite storage lock poisoned`, the error a poisoned lock gave,
//! and no job runs on the connection again.
//!
//! A caller that stops waiting (its future is dropped) does not stop its
//! job: a queued job still runs, a running one finishes, and the result is
//! discarded.
//!
//! A job sent with `run_first` gets priority over ordinary queued work.
//! A shared worker takes one such read before the next queued job. A
//! dedicated worker takes a bounded burst. A block writer can also
//! let reads run while it is still gathering puts, before starting a
//! transaction. Only reads that change nothing may run early.
//!
//! Dropping the last handle from outside its worker waits for the
//! jobs already sent and for the connection to close, so the database file
//! can be reopened or removed as soon as the drop returns.
use mount_rs_core::{FsError, Result, backend_error};
mod pool;
pub use pool::SqliteWorkerPool;
use rusqlite::Connection;
use std::{
    future::Future,
    marker::PhantomData,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    ptr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicPtr, Ordering},
        mpsc::{Receiver, Sender, channel},
    },
    task::{Context, Poll, Wake, Waker},
    thread::{self, JoinHandle, Thread},
    time::{Duration, Instant},
};

/// What the thread owns. Only jobs see it.
pub(crate) struct State {
    // Declared first so that it closes first: the trace callback installed
    // on it points at `counts`, which must outlive the connection.
    pub connection: Connection,
    /// The namespace last stored or loaded through this connection.
    pub published: Option<super::changes::Published>,
    /// Statement counters, when profiling installed a trace callback.
    pub counts: Option<Arc<super::io_diagnostics::Counts>>,
    /// Recent block commit cost and demand. Only the owner of this
    /// connection uses these hints, even when the next turn moves threads.
    pub puts: super::storage::PutHints,
    /// Only this thread receives jobs. A channel lets it sleep until a
    /// priority read arrives or the current batch is ready to commit.
    first: Receiver<Job>,
    last_read: Option<Instant>,
    poisoned: bool,
}

impl State {
    /// Only a read that overlaps queued puts should limit their batch.
    pub fn note_competing_read(&mut self) {
        self.last_read = Some(Instant::now());
    }

    /// Called only before the block writer touches the connection. Serve
    /// follow-up reads during one bounded interval from the last read.
    /// Running another read does not restart the clock. Return whether a
    /// competing read ran since the previous batch, even if there is no
    /// time left to gather more. That still affects the next commit size.
    pub fn gather_reads(&mut self, budget: Duration) -> bool {
        let Some(last) = self.last_read.take() else {
            return false;
        };
        if last.elapsed() >= budget {
            return true;
        }
        while let Some(remaining) = budget.checked_sub(last.elapsed()) {
            let Ok(job) = self.first.recv_timeout(remaining) else {
                break;
            };
            job(self);
        }
        // Follow-up reads belong to this turn too.
        self.last_read = None;
        true
    }
}

type Job = Box<dyn FnOnce(&mut State) + Send>;

/// What the thread is sent.
enum Message {
    /// A job to run in its turn.
    Job(Job),
    /// A job was added to `Owner::first`.
    First,
}

enum Executor {
    Dedicated {
        jobs: Option<Sender<Message>>,
        thread: Option<JoinHandle<()>>,
    },
    Shared(pool::Lane),
}

impl Executor {
    fn is_worker(&self) -> bool {
        match self {
            Self::Dedicated { thread, .. } => thread
                .as_ref()
                .is_some_and(|t| t.thread().id() == thread::current().id()),
            Self::Shared(lane) => lane.is_worker(),
        }
    }

    fn send(&self, message: Message) {
        match self {
            Self::Dedicated { jobs, .. } => {
                if let Some(jobs) = jobs {
                    let _ = jobs.send(message);
                }
            }
            Self::Shared(lane) => lane.send(message),
        }
    }
}

/// A handle to a single connection, including its private priority queue.
pub(crate) struct Owner {
    executor: Executor,
    /// Jobs to run before the next queued one. Each is followed by a
    /// `Message::First`, so the thread looks here at least once after every
    /// send.
    first: Sender<Job>,
}

fn poisoned() -> FsError {
    backend_error("SQLite storage lock poisoned")
}

impl Owner {
    #[cfg(test)]
    pub fn start(connection: Connection) -> Result<Arc<Self>> {
        Self::start_on(connection, None)
    }

    /// Move a connection to a pool, or give it a dedicated worker.
    pub fn start_on(connection: Connection, pool: Option<&SqliteWorkerPool>) -> Result<Arc<Self>> {
        let (first, reads) = channel();
        let state = State {
            connection,
            published: None,
            counts: None,
            puts: Default::default(),
            first: reads,
            last_read: None,
            poisoned: false,
        };
        let executor = if let Some(pool) = pool {
            Executor::Shared(pool::Lane::new(pool.clone(), state))
        } else {
            let (jobs, queue) = channel::<Message>();
            let thread = thread::Builder::new()
                .name("mount-rs-sqlite".into())
                .spawn(move || serve(state, queue))
                .map_err(backend_error)?;
            Executor::Dedicated {
                jobs: Some(jobs),
                thread: Some(thread),
            }
        };
        Ok(Arc::new(Self { executor, first }))
    }

    pub fn is_pooled(&self) -> bool {
        matches!(self.executor, Executor::Shared(_))
    }

    /// Whether the caller may send a job. A job that waited for another
    /// job would wait for itself: the thread runs one at a time.
    fn may_send(&self) -> bool {
        let outside = !self.executor.is_worker();
        debug_assert!(outside, "a SQLite job submitted another job");
        outside
    }

    fn send(&self, job: Job) {
        if self.may_send() {
            self.executor.send(Message::Job(job));
        }
    }

    /// Sends `job` and does not wait for it. A job that is not run (the
    /// owner is poisoned, or the job could not be sent) is dropped, which
    /// is how whatever it owns finds out.
    pub fn submit(&self, job: impl FnOnce(&mut State) + Send + 'static) {
        self.send(Box::new(job));
    }

    /// Give read-only work priority over queued jobs. It must be safe
    /// to run early, as if it had been sent earlier.
    pub fn run_first<T, F>(&self, work: F) -> Reply<T>
    where
        T: Send + 'static,
        F: FnOnce(&mut State) -> T + Send + 'static,
    {
        let (task, reply) = task(work);
        if !self.may_send() {
            return reply;
        }
        // The receiver belongs to the connection thread. If it exits,
        // dropping the receiver drops any unread tasks and settles replies.
        if self
            .first
            .send(Box::new(move |state| task.run(state)))
            .is_ok()
        {
            self.executor.send(Message::First);
        }
        reply
    }

    /// Runs `work` on the connection's thread and waits for it without
    /// blocking: the calling task is woken when the job has finished.
    pub fn run<T, F>(&self, work: F) -> Reply<T>
    where
        T: Send + 'static,
        F: FnOnce(&mut State) -> T + Send + 'static,
    {
        let (task, reply) = task(work);
        // A job that was not sent is dropped here, which settles the reply
        // without a value.
        self.send(Box::new(move |state| task.run(state)));
        reply
    }

    /// Runs `work` on the connection's thread and blocks the calling thread
    /// until it has finished. For callers that are not async. `work` may
    /// borrow from the caller, which stays blocked for as long as the job
    /// exists.
    pub fn run_blocking<'a, T, F>(&self, work: F) -> Result<T>
    where
        T: Send + 'a,
        F: FnOnce(&mut State) -> T + Send + 'a,
    {
        let (task, reply) = task(work);
        let job: Box<dyn FnOnce(&mut State) + Send + 'a> = Box::new(move |state| task.run(state));
        // SAFETY: the job borrows for `'a`, and this function does not
        // return before the job is gone. `wait` returns only when the reply
        // is settled, and a reply is settled by `Task::run` after `work`
        // has returned or unwound, or by dropping a `Task` that never ran,
        // which drops `work` first (`Task` declares it before the reply).
        // A job that could not be sent is dropped inside `send`. So nothing
        // borrowed for `'a` is used after this function returns.
        let job: Job = unsafe { std::mem::transmute(job) };
        self.send(job);
        wait(reply)
    }
}

impl Drop for Executor {
    fn drop(&mut self) {
        let Self::Dedicated { jobs, thread } = self else {
            return;
        };
        // With no sender left the thread finishes the jobs it was sent and
        // then closes the connection.
        *jobs = None;
        if let Some(thread) = thread.take() {
            // The last handle can be dropped by a job, when the job owned
            // one and its caller had gone. The thread cannot wait for
            // itself; it ends when that job returns.
            if thread::current().id() != thread.thread().id() {
                let _ = thread.join();
            }
        }
    }
}

// A steady stream of reads can replenish the priority channel faster
// than one connection can drain it. Give ordinary jobs a turn even then.
// Each remaining read has its own Message::First to wake the worker.
const DEDICATED_READ_BURST: usize = 16;

fn serve(mut state: State, queue: Receiver<Message>) {
    for message in queue {
        state.dispatch(message, DEDICATED_READ_BURST);
    }
}

impl State {
    fn dispatch(&mut self, message: Message, read_limit: usize) {
        let poisoned = self.poisoned;
        // A job that is dropped without running settles its reply without
        // a value, which its caller reports as poisoned. That includes the
        // job in `message` when one from `first` panics ahead of it.
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            let run = |job: Job, state: &mut State| {
                if poisoned {
                    drop(job);
                } else {
                    job(state);
                }
            };
            for _ in 0..read_limit {
                let Ok(job) = self.first.try_recv() else {
                    break;
                };
                run(job, self);
            }
            if let Message::Job(job) = message {
                run(job, self);
            }
        }));
        self.poisoned |= outcome.is_err();
    }
}

/// A job's work and where its result goes.
struct Task<F, T> {
    // Dropped before `reply` (declaration order): when a task is dropped
    // without running, its caller is told only after the work is gone.
    work: Option<F>,
    reply: Settle<T>,
}

fn task<T, F: FnOnce(&mut State) -> T>(work: F) -> (Task<F, T>, Reply<T>) {
    let (settle, reply) = reply();
    (
        Task {
            work: Some(work),
            reply: settle,
        },
        reply,
    )
}

/// A reply and the means to answer it, for an answer that is not one
/// job's result: several callers answered by the same job. A `Settle`
/// dropped without `send` settles its reply as a job that did not run
/// does, with the poisoned error.
pub(crate) fn reply<T>() -> (Settle<T>, Reply<T>) {
    let slot = Arc::new(Slot {
        value: AtomicPtr::new(ptr::null_mut()),
        waker: AtomicPtr::new(ptr::null_mut()),
        settled: AtomicBool::new(false),
        owns: PhantomData,
    });
    (Settle(Arc::clone(&slot)), Reply(slot))
}

impl<F: FnOnce(&mut State) -> T, T> Task<F, T> {
    fn run(mut self, state: &mut State) {
        let work = self.work.take().expect("a task runs once");
        // If this unwinds, `work` is gone with the frame that was running
        // it, and dropping `self` then settles the reply without a value.
        let value = work(state);
        self.reply.send(value);
    }
}

/// One job's result on its way back: set once, taken once.
struct Slot<T> {
    value: AtomicPtr<T>,
    waker: AtomicPtr<Waker>,
    /// Set after `value`, by the job's side, when there is nothing more to
    /// wait for: the value is there, or it never will be.
    settled: AtomicBool,
    owns: PhantomData<T>,
}

// SAFETY: the slot hands a `T` from one thread to another and never lends
// it, and the waker is `Send + Sync`; the pointers are owned boxes moved by
// atomic swaps.
unsafe impl<T: Send> Send for Slot<T> {}
unsafe impl<T: Send> Sync for Slot<T> {}

impl<T> Slot<T> {
    fn take_waker(&self) -> Option<Waker> {
        let waker = self.waker.swap(ptr::null_mut(), Ordering::AcqRel);
        // SAFETY: a non-null pointer came from `Box::into_raw` in `poll`,
        // and the swap made this call its only owner.
        (!waker.is_null()).then(|| *unsafe { Box::from_raw(waker) })
    }

    fn take_value(&self) -> Option<T> {
        let value = self.value.swap(ptr::null_mut(), Ordering::AcqRel);
        // SAFETY: as in `take_waker`, for the box made in `Task::run`.
        (!value.is_null()).then(|| *unsafe { Box::from_raw(value) })
    }
}

impl<T> Drop for Slot<T> {
    fn drop(&mut self) {
        // A result nobody waited for is discarded here.
        self.take_value();
        self.take_waker();
    }
}

/// The job's side of a slot. Dropping it settles the slot, with the value
/// if the job stored one.
pub(crate) struct Settle<T>(Arc<Slot<T>>);

impl<T> Settle<T> {
    /// Answers the reply with `value` and wakes whoever waits for it.
    pub fn send(self, value: T) {
        self.0
            .value
            .store(Box::into_raw(Box::new(value)), Ordering::Release);
        // Dropping `self` settles the slot.
    }
}

impl<T> Drop for Settle<T> {
    fn drop(&mut self) {
        self.0.settled.store(true, Ordering::SeqCst);
        if let Some(waker) = self.0.take_waker() {
            waker.wake();
        }
    }
}

/// The caller's side: resolves when the job has finished. Dropping it does
/// not stop the job.
pub(crate) struct Reply<T>(Arc<Slot<T>>);

impl<T> Future for Reply<T> {
    type Output = Result<T>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let slot = &self.0;
        let finished = || Poll::Ready(slot.take_value().ok_or_else(poisoned));
        if slot.settled.load(Ordering::SeqCst) {
            return finished();
        }
        let waker = Box::into_raw(Box::new(context.waker().clone()));
        let previous = slot.waker.swap(waker, Ordering::AcqRel);
        if !previous.is_null() {
            // SAFETY: as in `take_waker`.
            drop(unsafe { Box::from_raw(previous) });
        }
        // The job's side sets `settled` and then takes the waker. If it
        // took the one before this, it had already set `settled`.
        if slot.settled.load(Ordering::SeqCst) {
            return finished();
        }
        Poll::Pending
    }
}

/// Blocks the calling thread until `reply` is settled.
fn wait<T>(mut reply: Reply<T>) -> Result<T> {
    struct Unpark(Thread);
    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = Waker::from(Arc::new(Unpark(thread::current())));
    let mut context = Context::from_waker(&waker);
    loop {
        if let Poll::Ready(result) = Pin::new(&mut reply).poll(&mut context) {
            return result;
        }
        // A wake that came before this is remembered by `park`.
        thread::park();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    fn owner() -> Arc<Owner> {
        Owner::start(Connection::open_in_memory().unwrap()).unwrap()
    }

    #[test]
    fn jobs_from_many_threads_run_one_at_a_time_in_arrival_order() {
        let owner = owner();
        owner
            .run_blocking(|state| {
                state
                    .connection
                    .execute_batch(
                        "CREATE TABLE arrivals(position INTEGER PRIMARY KEY AUTOINCREMENT, sender INTEGER, sequence INTEGER)",
                    )
                    .unwrap()
            })
            .unwrap();
        let running = Arc::new(AtomicUsize::new(0));
        let overlapped = Arc::new(AtomicBool::new(false));
        let senders: Vec<_> = (0..8_i64)
            .map(|sender| {
                let (owner, running, overlapped) = (
                    Arc::clone(&owner),
                    Arc::clone(&running),
                    Arc::clone(&overlapped),
                );
                thread::spawn(move || {
                    // Sent without waiting in between, so each thread has
                    // several jobs queued at once.
                    let replies: Vec<_> = (0..50_i64)
                        .map(|sequence| {
                            let (running, overlapped) =
                                (Arc::clone(&running), Arc::clone(&overlapped));
                            owner.run(move |state| {
                                if running.fetch_add(1, Ordering::SeqCst) != 0 {
                                    overlapped.store(true, Ordering::SeqCst);
                                }
                                state
                                    .connection
                                    .execute(
                                        "INSERT INTO arrivals(sender, sequence) VALUES(?1, ?2)",
                                        [sender, sequence],
                                    )
                                    .unwrap();
                                thread::yield_now();
                                running.fetch_sub(1, Ordering::SeqCst);
                                sequence
                            })
                        })
                        .collect();
                    for (sequence, reply) in replies.into_iter().enumerate() {
                        assert_eq!(wait(reply).unwrap(), sequence as i64);
                    }
                })
            })
            .collect();
        for sender in senders {
            sender.join().unwrap();
        }
        assert!(!overlapped.load(Ordering::SeqCst));
        // Each thread's jobs ran in the order that thread sent them.
        let stored: Vec<(i64, i64)> = owner
            .run_blocking(|state| {
                let mut statement = state
                    .connection
                    .prepare("SELECT sender, sequence FROM arrivals ORDER BY position")
                    .unwrap();
                statement
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                    .unwrap()
                    .map(|row| row.unwrap())
                    .collect()
            })
            .unwrap();
        assert_eq!(stored.len(), 400);
        let mut next = [0_i64; 8];
        for (sender, sequence) in stored {
            assert_eq!(sequence, next[sender as usize]);
            next[sender as usize] += 1;
        }
    }

    #[test]
    fn a_job_sent_first_runs_ahead_of_queued_jobs_and_after_the_running_one() {
        let owner = owner();
        let order = Arc::new(std::sync::Mutex::new(Vec::new()));
        let record = |name: &'static str| {
            let order = Arc::clone(&order);
            move |_: &mut State| order.lock().unwrap().push(name)
        };
        let (started, wait_started) = channel();
        let (release, held) = channel::<()>();
        let running = {
            let order = Arc::clone(&order);
            owner.run(move |_| {
                started.send(()).unwrap();
                held.recv().unwrap();
                order.lock().unwrap().push("running");
            })
        };
        wait_started.recv().unwrap();
        let queued = [owner.run(record("queued 1")), owner.run(record("queued 2"))];
        let first = [
            owner.run_first(record("first 1")),
            owner.run_first(record("first 2")),
        ];
        release.send(()).unwrap();
        wait(running).unwrap();
        for reply in first.into_iter().chain(queued) {
            wait(reply).unwrap();
        }
        assert_eq!(
            *order.lock().unwrap(),
            ["running", "first 1", "first 2", "queued 1", "queued 2"]
        );
        // With nothing queued it simply runs.
        assert_eq!(wait(owner.run_first(|_| 5)).unwrap(), 5);
    }

    #[test]
    fn priority_reads_cannot_keep_a_queued_job_waiting_indefinitely() {
        let owner = owner();
        let (started, ready) = channel();
        let (release, held) = channel();
        let blocker = owner.run(move |_| {
            started.send(()).unwrap();
            held.recv().unwrap();
        });
        ready.recv().unwrap();
        let completed = Arc::new(AtomicUsize::new(0));
        let count = completed.clone();
        let ordinary = owner.run(move |_| count.load(Ordering::Relaxed));
        let reads: Vec<_> = (0..2 * DEDICATED_READ_BURST + 1)
            .map(|_| {
                let count = completed.clone();
                owner.run_first(move |_| count.fetch_add(1, Ordering::Relaxed))
            })
            .collect();
        release.send(()).unwrap();
        wait(blocker).unwrap();
        assert_eq!(wait(ordinary).unwrap(), DEDICATED_READ_BURST);
        for (n, read) in reads.into_iter().enumerate() {
            assert_eq!(wait(read).unwrap(), n);
        }
    }

    #[test]
    fn gathering_serves_follow_up_reads_before_sql_and_only_once() {
        let owner = owner();
        owner
            .run_blocking(|state| {
                assert!(!state.gather_reads(Duration::from_secs(1)));
                state
                    .connection
                    .execute_batch("CREATE TABLE data(n)")
                    .unwrap();
            })
            .unwrap();
        wait(owner.run_first(State::note_competing_read)).unwrap();
        let (started, ready) = channel();
        let (release, held) = channel();
        let writer = owner.run(move |state| {
            assert!(state.last_read.is_some());
            started.send(()).unwrap();
            held.recv().unwrap();
            // Keep test coordination outside the interval being exercised.
            state.last_read = Some(Instant::now());
            assert!(state.gather_reads(Duration::from_millis(50)));
            assert!(!state.gather_reads(Duration::from_secs(1)));
            state
                .connection
                .execute_batch("INSERT INTO data VALUES(1)")
                .unwrap();
        });
        ready.recv().unwrap();
        let count = |state: &mut State| {
            assert!(state.connection.is_autocommit());
            state.note_competing_read();
            state
                .connection
                .query_row("SELECT COUNT(*) FROM data", [], |row| row.get::<_, i64>(0))
                .unwrap()
        };
        let after = owner.run(count);
        let during = owner.run_first(count);
        release.send(()).unwrap();
        assert_eq!(wait(during).unwrap(), 0);
        wait(writer).unwrap();
        assert_eq!(wait(after).unwrap(), 1);
    }

    #[test]
    fn a_read_panic_during_gathering_drops_the_writer_and_poisons_the_owner() {
        let owner = owner();
        let (started, ready) = channel();
        let (release, held) = channel();
        let writer = owner.run(move |state| {
            started.send(()).unwrap();
            held.recv().unwrap();
            state.last_read = Some(Instant::now());
            state.gather_reads(Duration::from_secs(1));
        });
        ready.recv().unwrap();
        let read: Reply<()> = owner.run_first(|_| panic!("read failure"));
        release.send(()).unwrap();
        for reply in [read, writer, owner.run(|_| ()), owner.run_first(|_| ())] {
            assert_eq!(wait(reply).unwrap_err().to_string(), poisoned().to_string());
        }
    }

    #[test]
    fn jobs_sent_first_from_many_threads_all_run_once_among_ordinary_jobs() {
        let owner = owner();
        let ran = Arc::new(AtomicUsize::new(0));
        let running = Arc::new(AtomicUsize::new(0));
        let senders: Vec<_> = (0..8_usize)
            .map(|sender| {
                let (owner, ran, running) =
                    (Arc::clone(&owner), Arc::clone(&ran), Arc::clone(&running));
                thread::spawn(move || {
                    for sequence in 0..200_usize {
                        let (ran, running) = (Arc::clone(&ran), Arc::clone(&running));
                        let work = move |_: &mut State| {
                            assert_eq!(running.fetch_add(1, Ordering::SeqCst), 0);
                            ran.fetch_add(1, Ordering::SeqCst);
                            running.fetch_sub(1, Ordering::SeqCst);
                            sequence
                        };
                        let reply = if (sender + sequence) % 2 == 0 {
                            owner.run_first(work)
                        } else {
                            owner.run(work)
                        };
                        assert_eq!(wait(reply).unwrap(), sequence);
                    }
                })
            })
            .collect();
        for sender in senders {
            sender.join().unwrap();
        }
        assert_eq!(ran.load(Ordering::SeqCst), 1600);
    }

    #[test]
    fn a_poisoned_owner_drops_first_and_submitted_jobs_without_running_them() {
        struct Dropped(Arc<AtomicUsize>);
        impl Drop for Dropped {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let owner = owner();
        let (started, wait_started) = channel();
        let (release, held) = channel::<()>();
        drop(owner.run(move |_| {
            started.send(()).unwrap();
            held.recv().unwrap();
        }));
        wait_started.recv().unwrap();
        // A job sent first panics; the ordinary job it ran ahead of, and
        // everything after, is dropped without running.
        let panicking = owner.run_first(|_| -> u8 { panic!("job failed") });
        let behind = owner.run(|_| 1_u8);
        let dropped = Arc::new(AtomicUsize::new(0));
        let ran = Arc::new(AtomicBool::new(false));
        let (owned, flag) = (Dropped(Arc::clone(&dropped)), Arc::clone(&ran));
        owner.submit(move |_| {
            let _owned = &owned;
            flag.store(true, Ordering::SeqCst);
        });
        let (answer, answered) = reply::<u8>();
        owner.submit(move |_| answer.send(9));
        release.send(()).unwrap();
        for reply in [panicking, behind, owner.run_first(|_| 2_u8), answered] {
            assert_eq!(wait(reply).unwrap_err().to_string(), poisoned().to_string());
        }
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
        assert!(!ran.load(Ordering::SeqCst));
    }

    #[test]
    fn a_reply_is_answered_by_whichever_job_holds_its_other_end() {
        let owner = owner();
        let (answers, replies): (Vec<_>, Vec<_>) = (0..4_u8).map(|_| reply::<u8>()).unzip();
        // One job answers them all.
        owner.submit(move |_| {
            for (value, answer) in answers.into_iter().enumerate() {
                answer.send(value as u8);
            }
        });
        for (value, reply) in replies.into_iter().enumerate() {
            assert_eq!(wait(reply).unwrap(), value as u8);
        }
        // An end dropped unanswered is reported as a job that did not run.
        let (answer, unanswered) = reply::<u8>();
        drop(answer);
        assert!(wait(unanswered).is_err());
    }

    #[test]
    fn a_blocking_job_may_borrow_from_its_caller() {
        let owner = owner();
        let mut seen = Vec::new();
        let text = String::from("borrowed");
        owner
            .run_blocking(|state| {
                let length: i64 = state
                    .connection
                    .query_row("SELECT length(?1)", [&text], |row| row.get(0))
                    .unwrap();
                seen.push(length);
            })
            .unwrap();
        assert_eq!(seen, [8]);
    }

    #[test]
    fn a_panicking_job_poisons_the_owner_and_later_calls_fail() {
        let owner = owner();
        let first = owner.run_blocking(|_| -> u8 { panic!("job failed") });
        assert_eq!(
            first.unwrap_err().to_string(),
            poisoned().to_string(),
            "the panicking job's caller is told"
        );
        // Queued behind nothing and behind each other: none hangs, none runs.
        let ran = Arc::new(AtomicBool::new(false));
        let later: Vec<_> = (0..4)
            .map(|_| {
                let ran = Arc::clone(&ran);
                owner.run(move |_| ran.store(true, Ordering::SeqCst))
            })
            .collect();
        for reply in later {
            assert_eq!(wait(reply).unwrap_err().to_string(), poisoned().to_string());
        }
        assert!(owner.run_blocking(|_| ()).is_err());
        assert!(!ran.load(Ordering::SeqCst));
        // The thread is still there to be shut down.
        drop(owner);
    }

    #[test]
    fn dropping_the_last_handle_closes_the_connection() {
        let path = std::env::temp_dir().join(format!(
            "mount-rs-sqlite-owner-{}-{:?}.sqlite",
            std::process::id(),
            thread::current().id()
        ));
        let _ = std::fs::remove_file(&path);
        let connection = Connection::open(&path).unwrap();
        connection
            .execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE kept(value INTEGER);")
            .unwrap();
        let owner = Owner::start(connection).unwrap();
        let second = Arc::clone(&owner);
        // Jobs nobody waits for are still run before the connection closes.
        for value in 0..20_i64 {
            drop(owner.run(move |state| {
                thread::sleep(Duration::from_millis(1));
                state
                    .connection
                    .execute("INSERT INTO kept(value) VALUES(?1)", [value])
                    .unwrap();
            }));
        }
        drop(owner);
        drop(second);
        // Closing the last connection to a WAL database removes its WAL.
        assert!(!path.with_extension("sqlite-wal").exists());
        let reopened = Connection::open(&path).unwrap();
        let rows: i64 = reopened
            .query_row("SELECT count(*) FROM kept", [], |row| row.get(0))
            .unwrap();
        assert_eq!(rows, 20);
        drop(reopened);
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn the_last_handle_can_be_dropped_by_a_job() {
        let owner = owner();
        let (finished, wait_finished) = channel();
        let held = Arc::clone(&owner);
        drop(owner.run(move |_| {
            // Let the caller's handle go first, so this one is the last.
            thread::sleep(Duration::from_millis(50));
            drop(held);
            finished.send(()).unwrap();
        }));
        drop(owner);
        wait_finished
            .recv_timeout(Duration::from_secs(10))
            .expect("the job finished without waiting for its own thread");
    }

    #[test]
    fn a_cancelled_async_caller_does_not_lose_or_tear_its_job() {
        let owner = owner();
        owner
            .run_blocking(|state| {
                state
                    .connection
                    .execute_batch("CREATE TABLE pairs(left INTEGER, right INTEGER)")
                    .unwrap()
            })
            .unwrap();
        let (started, wait_started) = channel();
        let mut running = owner.run(move |state| {
            let transaction = state.connection.transaction().unwrap();
            transaction
                .execute("INSERT INTO pairs VALUES(1, NULL)", [])
                .unwrap();
            started.send(()).unwrap();
            thread::sleep(Duration::from_millis(100));
            transaction
                .execute("UPDATE pairs SET right=2 WHERE left=1", [])
                .unwrap();
            transaction.commit().unwrap();
        });
        let mut queued = owner.run(|state| {
            state
                .connection
                .execute("INSERT INTO pairs VALUES(3, 4)", [])
                .unwrap();
        });
        // Poll both once, as a runtime would, then cancel them: one while
        // its job is running and one while its job is still queued.
        let mut context = Context::from_waker(Waker::noop());
        assert!(Pin::new(&mut running).poll(&mut context).is_pending());
        assert!(Pin::new(&mut queued).poll(&mut context).is_pending());
        wait_started.recv().unwrap();
        drop(running);
        drop(queued);
        let pairs: Vec<(i64, Option<i64>)> = owner
            .run_blocking(|state| {
                assert!(state.connection.is_autocommit());
                let mut statement = state
                    .connection
                    .prepare("SELECT left, right FROM pairs ORDER BY left")
                    .unwrap();
                statement
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                    .unwrap()
                    .map(|row| row.unwrap())
                    .collect()
            })
            .unwrap();
        assert_eq!(pairs, [(1, Some(2)), (3, Some(4))]);
    }

    #[test]
    fn an_async_caller_leaves_its_thread_free_while_a_slow_job_runs() {
        let owner = owner();
        let finished = Arc::new(AtomicBool::new(false));
        let job_finished = Arc::clone(&finished);
        let job = owner.run(move |_| {
            thread::sleep(Duration::from_millis(200));
            job_finished.store(true, Ordering::SeqCst);
            7
        });
        // One thread runs both: the caller waiting for the job, and another
        // task that counts how often it ran before the job had finished.
        let other = async {
            let mut turns = 0_u64;
            while !finished.load(Ordering::SeqCst) {
                turns += 1;
                async_io::Timer::after(Duration::from_millis(5)).await;
            }
            turns
        };
        let (value, turns) = futures_lite::future::block_on(futures_lite::future::zip(job, other));
        assert_eq!(value.unwrap(), 7);
        assert!(
            turns >= 5,
            "the other task ran {turns} times while the job slept"
        );
    }
}
