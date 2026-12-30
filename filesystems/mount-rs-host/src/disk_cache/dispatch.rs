//! A permit covers one blocking worker. An admitted worker can service a
//! bounded burst of small reads before rejoining the shared admission FIFO.
//! There is no batching timer and no idle worker holds a permit.
use super::*;
use mount_rs_core::park_cell::ParkCell;
use std::{collections::VecDeque, time::Instant};
use tokio::sync::{Semaphore, oneshot};

type Job = Box<dyn FnOnce() + Send>;
// 64 KiB still benefits from sharing a dispatch at the default queue
// depth. Give larger reads their own permit to bound time spent in a burst.
pub(super) const MAX_BATCH_PAYLOAD: usize = 64 << 10;
const FOLLOWERS: usize = 7;
#[derive(Default)]
struct Pending {
    // Total unconsumed follower slots across outstanding workers.
    slots: usize,
    jobs: VecDeque<Job>,
}
#[derive(Default)]
pub(super) struct Reads {
    pending: ParkCell<Pending>,
    // Only one small reader waits on the worker semaphore. The rest can
    // join its burst once it has acquired a permit and advertised slots.
    admission: mount_rs_core::turn_gate::TurnGate,
}
struct Batch {
    reads: Arc<Reads>,
    remaining: usize,
}
impl Batch {
    fn next(&mut self) -> Option<Job> {
        if self.remaining == 0 {
            return None;
        }
        let mut pending = self.reads.pending.lock_recovered();
        if let Some(job) = pending.jobs.pop_front() {
            pending.slots -= 1;
            self.remaining -= 1;
            return Some(job);
        }
        // Retire atomically with observing the empty queue.
        pending.slots -= self.remaining;
        self.remaining = 0;
        None
    }
}
impl Drop for Batch {
    fn drop(&mut self) {
        if self.remaining == 0 {
            return;
        }
        // If Tokio drops a queued worker or it panics, fail only the work
        // other workers cannot take. Drop guards and replies outside the lock.
        let mut pending = self.reads.pending.lock_recovered();
        pending.slots -= self.remaining;
        let slots = pending.slots;
        if slots < pending.jobs.len() {
            let abandoned = pending.jobs.split_off(slots);
            drop(pending);
            drop(abandoned);
        }
    }
}
impl Reads {
    fn enqueue(
        &self,
        job: impl FnOnce(Instant) + Send + 'static,
    ) -> std::result::Result<(), impl FnOnce(Instant) + Send + 'static> {
        // A busy follower queue sends this reader back to the async
        // worker FIFO. The runtime thread stays free to run other tasks.
        let Some(Ok(mut pending)) = self.pending.try_lock() else {
            return Err(job);
        };
        if pending.jobs.len() >= pending.slots {
            return Err(job);
        }
        let admitted = Instant::now();
        pending.jobs.push_back(Box::new(move || job(admitted)));
        Ok(())
    }

    pub async fn run<T: Send + 'static>(
        self: &Arc<Self>,
        workers: Arc<Semaphore>,
        small: bool,
        operation: impl FnOnce(Instant) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        if !small {
            let permit = workers.acquire_owned().await.map_err(error)?;
            let admitted = Instant::now();
            return tokio::task::spawn_blocking(move || {
                let _permit = permit;
                operation(admitted)
            })
            .await
            .map_err(error)?;
        }
        let (reply, result) = oneshot::channel();
        let job = move |admitted| {
            if !reply.is_closed() {
                let _ = reply.send(operation(admitted));
            }
        };
        // Start another worker while the budget permits parallel reads.
        match workers.clone().try_acquire_owned() {
            Ok(permit) => self.start(permit, job),
            Err(_) => {
                if let Err(job) = self.enqueue(job) {
                    // A slot may have appeared while we were queued. A
                    // separate permit wait for every reader would leave
                    // earlier callers behind several full bursts.
                    let _turn = self.admission.lock().await;
                    if let Err(job) = self.enqueue(job) {
                        self.start(workers.acquire_owned().await.map_err(error)?, job);
                    }
                }
            }
        }
        result.await.map_err(error)?
    }
    fn start(
        self: &Arc<Self>,
        permit: tokio::sync::OwnedSemaphorePermit,
        first: impl FnOnce(Instant) + Send + 'static,
    ) {
        let admitted = Instant::now();
        // A contended queue is optional. This worker can still service
        // the request it admitted without taking on a batch.
        let remaining = if let Some(Ok(mut pending)) = self.pending.try_lock() {
            pending.slots += FOLLOWERS;
            FOLLOWERS
        } else {
            0
        };
        let mut batch = Batch {
            reads: self.clone(),
            remaining,
        };
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            first(admitted);
            while let Some(job) = batch.next() {
                job();
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::{Context, Waker};

    #[tokio::test]
    async fn a_busy_worker_has_bounded_followers_and_skips_cancelled_reads() {
        let reads = Arc::new(Reads::default());
        let workers = Arc::new(Semaphore::new(1));
        let (entered, started) = oneshot::channel();
        let (resume, wait) = std::sync::mpsc::channel();
        let driver = {
            let reads = reads.clone();
            let workers = workers.clone();
            tokio::spawn(async move {
                reads
                    .run(workers, true, move |_| {
                        entered.send(()).unwrap();
                        wait.recv().unwrap();
                        Ok(())
                    })
                    .await
            })
        };
        started.await.unwrap();
        let mut followers = Vec::new();
        let hits = Arc::new(AtomicU64::new(0));
        for _ in 0..=FOLLOWERS {
            let hits = hits.clone();
            let mut job = Box::pin(reads.run(workers.clone(), true, move |_| {
                hits.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }));
            assert!(
                job.as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            followers.push(job);
        }
        assert_eq!(reads.pending.lock_recovered().jobs.len(), FOLLOWERS);
        drop(followers.remove(0));
        resume.send(()).unwrap();
        driver.await.unwrap().unwrap();
        for f in followers {
            f.await.unwrap();
        }
        let permit = workers.acquire().await.unwrap();
        assert_eq!(hits.load(Ordering::Relaxed), FOLLOWERS as u64);
        assert_eq!(reads.pending.lock_recovered().slots, 0);
        drop(permit);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn continuous_reads_drain_all_bursts_within_the_worker_budget() {
        const CLIENTS: usize = 64;
        const WORKERS: usize = 4;
        let reads = Arc::new(Reads::default());
        let workers = Arc::new(Semaphore::new(WORKERS));
        let start = Arc::new(tokio::sync::Barrier::new(CLIENTS));
        let active = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut clients = tokio::task::JoinSet::new();
        for client in 0..CLIENTS {
            let (reads, workers, start, active) = (
                reads.clone(),
                workers.clone(),
                start.clone(),
                active.clone(),
            );
            clients.spawn(async move {
                start.wait().await;
                for n in 0..32 {
                    let running = active.clone();
                    let queued = Instant::now();
                    let result = reads
                        .run(workers.clone(), n % 8 != 7, move |admitted| {
                            assert!((queued..=Instant::now()).contains(&admitted));
                            assert!(running.fetch_add(1, Ordering::SeqCst) < WORKERS);
                            std::thread::yield_now();
                            running.fetch_sub(1, Ordering::SeqCst);
                            Ok((client, n))
                        })
                        .await
                        .unwrap();
                    assert_eq!(result, (client, n));
                }
            });
        }
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            while let Some(result) = clients.join_next().await {
                result.unwrap();
            }
            // A reply can arrive before its worker retires the last slot.
            let _all = workers.acquire_many(WORKERS as u32).await.unwrap();
            let pending = reads.pending.lock_recovered();
            assert_eq!(pending.slots, 0);
            assert!(pending.jobs.is_empty());
            assert_eq!(active.load(Ordering::SeqCst), 0);
        })
        .await
        .expect("a read or a worker permit was stranded");
    }

    #[tokio::test]
    async fn queued_readers_recheck_the_batch_after_a_cancelled_waiter() {
        fn pending(read: std::pin::Pin<&mut impl Future>) {
            assert!(
                read.poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
        }

        let reads = Arc::new(Reads::default());
        let workers = Arc::new(Semaphore::new(1));
        let only = workers.clone().acquire_owned().await.unwrap();
        let (entered, started) = oneshot::channel();
        let (resume, wait) = std::sync::mpsc::channel();
        let mut cancelled = Box::pin(reads.run(workers.clone(), true, |_| -> Result<()> {
            panic!("cancelled read ran");
        }));
        let mut leader = Box::pin(reads.run(workers.clone(), true, move |_| {
            entered.send(()).unwrap();
            wait.recv().unwrap();
            Ok(1)
        }));
        let mut follower = Box::pin(reads.run(workers.clone(), true, |_| Ok(2)));

        // All three readers arrive before a worker can offer any slots.
        pending(cancelled.as_mut());
        pending(leader.as_mut());
        pending(follower.as_mut());
        drop(cancelled);
        pending(leader.as_mut());
        drop(only);
        pending(leader.as_mut());
        started.await.unwrap();
        // The waiting follower should now use a slot on the live worker.
        // With independent permit waits this queue was still empty.
        pending(follower.as_mut());
        let queued = reads.pending.lock_recovered().jobs.len();
        resume.send(()).unwrap();
        assert_eq!(leader.await.unwrap(), 1);
        assert_eq!(follower.await.unwrap(), 2);
        assert_eq!(queued, 1);
        let _idle = workers.acquire().await.unwrap();
        assert_eq!(reads.pending.lock_recovered().slots, 0);
    }

    #[tokio::test]
    async fn a_busy_queue_cannot_park_an_async_reader() {
        let reads = Arc::new(Reads::default());
        let workers = Arc::new(Semaphore::new(1));
        let only = workers.clone().acquire_owned().await.unwrap();
        let (entered, locked) = oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let holder = {
            let reads = reads.clone();
            std::thread::spawn(move || {
                let _pending = reads.pending.lock_recovered();
                entered.send(()).unwrap();
                // Release even if a regression blocks the runtime thread.
                wait.recv_timeout(std::time::Duration::from_secs(10))
            })
        };
        locked.await.unwrap();
        let mut read = std::pin::pin!(reads.run(workers.clone(), true, |_| Ok(42)));
        // With no free worker, try to join the busy queue.
        assert!(
            read.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        // Starting a new worker must also succeed while the queue is busy.
        drop(only);
        assert_eq!(read.await.unwrap(), 42);
        release.send(()).unwrap();
        holder.join().unwrap().unwrap();
        let _idle = workers.acquire().await.unwrap();
        assert_eq!(reads.pending.lock_recovered().slots, 0);
    }

    #[test]
    fn abandoned_worker_releases_only_unserviceable_jobs() {
        let reads = Arc::new(Reads::default());
        let mut receivers = Vec::new();
        reads.pending.lock_recovered().slots = 4;
        for _ in 0..4 {
            let (send, recv) = oneshot::channel();
            assert!(
                reads
                    .enqueue(move |_| {
                        let _ = send.send(());
                    })
                    .is_ok()
            );
            receivers.push(recv);
        }
        drop(Batch {
            reads: reads.clone(),
            remaining: 2,
        });
        let mut survivor = Batch {
            reads: reads.clone(),
            remaining: 2,
        };
        while let Some(job) = survivor.next() {
            job();
        }
        for (i, mut r) in receivers.into_iter().enumerate() {
            assert_eq!(r.try_recv().is_ok(), i < 2);
        }
        assert_eq!(reads.pending.lock_recovered().slots, 0);
    }
}
