//! Shared blocking workers. Never tie up a worker waiting on a different
//! operation on the same drive. Reads can run even when all writers are in
//! fsync. Dropping the last sender lets each thread drain and stop.
use crate::invalid;
use mount_rs_core::Result;
use mount_rs_core::park_cell::ParkCell;
use std::sync::{Arc, LazyLock, OnceLock, Weak};
use tokio::sync::{Semaphore, oneshot};

type Job = Box<dyn FnOnce() + Send>;

// A turn can hold up dozens of callers on a busy drive. Only use a
// separate worker while unrelated drives have a substantial backlog.
const BACKLOG: usize = 16;

pub(crate) struct Workers {
    pub reads: Queue,
    pub writes: Queue,
    pub metadata: Queue,
    pub pages: Arc<Semaphore>,
}

pub(crate) struct Queue {
    jobs: async_channel::Sender<Job>,
    batches: OnceLock<Option<async_channel::Sender<Job>>>,
    slots: Arc<Semaphore>,
}

impl Workers {
    pub fn shared() -> Result<Arc<Self>> {
        static SHARED: LazyLock<ParkCell<Weak<Workers>>> =
            LazyLock::new(|| ParkCell::new(Weak::new()));
        let mut active = SHARED
            .lock()
            .map_err(|_| invalid("journal pool unavailable"))?;
        if let Some(workers) = active.upgrade() {
            return Ok(workers);
        }
        // Linux benefits from overlapping more syncs across drives. On
        // macOS the same change delays reads, even on cache hits.
        let (writes, metadata) = if cfg!(target_os = "linux") {
            (16, 28)
        } else if cfg!(target_os = "macos") {
            (4, 4)
        } else {
            (4, 5)
        };
        let workers = Arc::new(Self::new(4, writes, metadata)?);
        *active = Arc::downgrade(&workers);
        Ok(workers)
    }

    pub fn new(reads: usize, writes: usize, metadata: usize) -> Result<Self> {
        Ok(Self {
            reads: Queue::new("journal-read", reads)?,
            writes: Queue::with_limit("journal-pack", 4, writes)?,
            metadata: Queue::with_limit("journal-meta", 5, metadata)?,
            // Count 4 KiB pages, including a page for every empty put.
            pages: Arc::new(Semaphore::new(128 * 256)),
        })
    }
}

impl Queue {
    #[cfg(test)]
    pub fn pause_with_backlog(&self) -> std::sync::mpsc::Sender<()> {
        let release = self.pause();
        for _ in 0..BACKLOG {
            self.post(false, || {}).unwrap();
        }
        release
    }

    #[cfg(test)]
    pub fn pause(&self) -> std::sync::mpsc::Sender<()> {
        let (tx, rx) = std::sync::mpsc::channel();
        self.post(false, move || {
            let _ = rx.recv_timeout(std::time::Duration::from_secs(10));
        })
        .unwrap();
        tx
    }

    fn start(
        name: &'static str,
        inbox: async_channel::Receiver<Job>,
        mut reserve: usize,
    ) -> Result<()> {
        std::thread::Builder::new()
            .name(name.to_owned())
            .spawn(move || {
                while let Ok(job) = inbox.recv_blocking() {
                    // Dropping the reply wakes its caller with EIO. Other
                    // drives keep their workers if one job panics.
                    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(job));
                    // Only the first worker grows the pool. Spend an
                    // attempt even on spawn failure, so existing workers
                    // keep draining and submissions never wait for growth.
                    if reserve > 0 && inbox.len() >= BACKLOG && !inbox.is_closed() {
                        reserve -= 1;
                        let _ = Self::start(name, inbox.clone(), 0);
                    }
                }
            })
            .map_err(crate::disk::io)?;
        Ok(())
    }

    fn new(name: &'static str, workers: usize) -> Result<Self> {
        Self::with_limit(name, workers, workers)
    }

    fn with_limit(name: &'static str, initial: usize, limit: usize) -> Result<Self> {
        let (jobs, receiver) = async_channel::unbounded::<Job>();
        let workers = initial.min(limit);
        for i in 0..workers {
            let reserve = if i == 0 { limit - workers } else { 0 };
            Self::start(name, receiver.clone(), reserve)?;
        }
        Ok(Self {
            jobs,
            batches: OnceLock::new(),
            slots: Arc::new(Semaphore::new(1024)),
        })
    }

    // Each queued job holds admission until it runs, even if its caller
    // cancels. Block turns carry the byte permits of all of their puts.
    pub fn post(&self, grouped: bool, job: impl FnOnce() + Send + 'static) -> Result<()> {
        let mut job: Job = Box::new(job);
        // At most one extra worker and one queued job per write pool.
        // A full queue or a failed spawn falls back to ordinary scheduling
        // with the very same job, including all permits and the drive turn.
        if grouped
            && self.jobs.len() >= BACKLOG
            && let Some(sender) = self.batches.get_or_init(|| {
                let (tx, rx) = async_channel::bounded(1);
                Self::start("journal-batch", rx, 0).ok().map(|()| tx)
            })
        {
            match sender.try_send(job) {
                Ok(()) => return Ok(()),
                Err(error) => job = error.into_inner(),
            }
        }
        self.jobs
            .try_send(job)
            .map_err(|_| invalid("journal workers stopped"))
    }

    pub async fn run<T: Send + 'static>(
        &self,
        op: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.run_grouped(false, op).await
    }

    pub async fn run_grouped<T: Send + 'static>(
        &self,
        grouped: bool,
        op: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let permit = self
            .slots
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| invalid("journal queue closed"))?;
        let (tx, rx) = oneshot::channel();
        self.post(grouped, move || {
            let _permit = permit;
            let _ = tx.send(op());
        })?;
        rx.await.map_err(|_| invalid("journal worker failed"))?
    }
}

#[cfg(test)]
#[tokio::test]
async fn ordinary_workers_grow_only_with_a_backlog_and_never_above_the_limit() {
    use std::time::Duration;
    let queue = Queue::with_limit("journal-test", 1, 2).unwrap();
    let pause = || {
        let (started, ready) = oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        queue
            .post(false, move || {
                started.send(()).unwrap();
                let _ = wait.recv_timeout(Duration::from_secs(10));
            })
            .unwrap();
        (ready, release)
    };
    queue.run(|| Ok(())).await.unwrap();
    let (ready, first) = pause();
    tokio::time::timeout(Duration::from_secs(5), ready)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(queue.jobs.receiver_count(), 1);

    let mut running = [pause(), pause()];
    for _ in 0..BACKLOG {
        queue.post(false, || {}).unwrap();
    }
    assert_eq!(queue.jobs.receiver_count(), 1);
    first.send(()).unwrap();
    for (ready, _) in &mut running {
        tokio::time::timeout(Duration::from_secs(5), ready)
            .await
            .unwrap()
            .unwrap();
    }
    assert_eq!(queue.jobs.len(), BACKLOG);
    assert_eq!(queue.jobs.receiver_count(), 2);
    for (_, release) in running {
        release.send(()).unwrap();
    }
    queue.run(|| Ok(())).await.unwrap();
    assert_eq!(queue.jobs.receiver_count(), 2);
    assert!(queue.batches.get().is_none());
}

#[cfg(test)]
#[tokio::test]
async fn panic_only_loses_its_own_reply() {
    let queue = Queue::new("journal-test", 1).unwrap();
    let err = queue
        .run::<()>(|| panic!("injected worker failure"))
        .await
        .unwrap_err();
    assert_eq!(err.code, mount_rs_core::ErrorCode::Eio);
    assert_eq!(queue.run(|| Ok(5)).await.unwrap(), 5);
}

#[cfg(test)]
#[test]
fn grouped_work_is_bounded_and_falls_back_without_losing_or_repeating_jobs() {
    use std::{sync::mpsc, time::Duration};

    let wait = Duration::from_secs(10);
    let queue = Queue::new("journal-test", 1).unwrap();
    let (results, observed) = mpsc::channel();
    let notice = results.clone();
    queue.post(true, move || notice.send(0).unwrap()).unwrap();
    assert_eq!(observed.recv_timeout(wait).unwrap(), 0);
    assert!(queue.batches.get().is_none());
    let release = queue.pause_with_backlog();
    assert!(queue.batches.get().is_none());

    let (unblock, paused) = mpsc::channel();
    let notice = results.clone();
    queue
        .post(true, move || {
            notice.send(1).unwrap();
            paused.recv_timeout(wait).unwrap();
        })
        .unwrap();
    assert_eq!(observed.recv_timeout(wait).unwrap(), 1);
    let notice = results.clone();
    queue.post(true, move || notice.send(2).unwrap()).unwrap();
    // The extra worker is blocked with its one spare slot occupied.
    // The third submission must take the normal queue.
    queue.post(true, move || results.send(3).unwrap()).unwrap();
    release.send(()).unwrap();
    assert_eq!(observed.recv_timeout(wait).unwrap(), 3);
    drop(queue);
    unblock.send(()).unwrap();
    assert_eq!(observed.recv_timeout(wait).unwrap(), 2);
    assert_eq!(
        observed.recv_timeout(wait),
        Err(mpsc::RecvTimeoutError::Disconnected)
    );
}

#[cfg(test)]
#[tokio::test]
async fn unavailable_batch_worker_preserves_the_job_and_its_result() {
    let (closed, inbox) = async_channel::bounded(1);
    drop(inbox);
    for failed in [None, Some(closed)] {
        let queue = Queue::new("journal-test", 1).unwrap();
        let release = queue.pause_with_backlog();
        // A failed spawn caches None. A closed receiver hands the
        // unexecuted job back to the caller of try_send.
        assert!(queue.batches.set(failed).is_ok());
        let (tx, rx) = oneshot::channel();
        queue.post(true, move || tx.send(7).unwrap()).unwrap();
        assert!(queue.jobs.len() > BACKLOG);
        release.send(()).unwrap();
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(5), rx)
                .await
                .unwrap()
                .unwrap(),
            7
        );
    }
}

#[cfg(test)]
#[tokio::test]
async fn a_cancelled_batch_keeps_admission_until_its_worker_finishes() {
    use std::{sync::mpsc, time::Duration};
    let wait = Duration::from_secs(10);
    let queue = Arc::new(Queue::new("journal-test", 1).unwrap());
    let release = queue.pause_with_backlog();
    let (unblock, paused) = mpsc::channel();
    let (tx, rx) = oneshot::channel();
    let submit = queue.clone();
    let task = tokio::spawn(async move {
        submit
            .run_grouped(true, move || {
                tx.send(()).unwrap();
                paused.recv_timeout(wait).unwrap();
                Ok(())
            })
            .await
    });
    tokio::time::timeout(wait, rx).await.unwrap().unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(queue.slots.available_permits(), 1023);
    unblock.send(()).unwrap();
    // A second job on the same extra worker fences completion of the
    // first one, including the permit drop after its caller went away.
    let (tx, rx) = oneshot::channel();
    queue.post(true, move || tx.send(()).unwrap()).unwrap();
    tokio::time::timeout(wait, rx).await.unwrap().unwrap();
    assert_eq!(queue.slots.available_permits(), 1024);
    release.send(()).unwrap();
}
