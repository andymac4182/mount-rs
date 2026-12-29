//! A permit covers one blocking worker. An admitted worker can service a
//! bounded burst of small reads before rejoining the shared admission FIFO.
//! There is no batching timer and no idle worker holds a permit.
use super::*;
use mount_rs_core::park_cell::ParkCell;
use std::{collections::VecDeque, time::Instant};
use tokio::sync::{Semaphore, oneshot};

type Job = Box<dyn FnOnce() + Send>;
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
        let mut pending = self.pending.lock_recovered();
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
                    self.start(workers.acquire_owned().await.map_err(error)?, job);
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
        let mut batch = Batch {
            reads: self.clone(),
            remaining: FOLLOWERS,
        };
        self.pending.lock_recovered().slots += FOLLOWERS;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            first(admitted);
            while let Some(job) = batch.next() {
                job();
            }
        });
    }
}
