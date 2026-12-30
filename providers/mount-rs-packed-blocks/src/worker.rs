//! Optional physical compaction. It never chooses which logical IDs are live.

use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};
use std::time::Duration;

use mount_rs_core::{ErrorCode, FsError, Result};
use tokio::runtime::Handle;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time;

use super::{CompactionReport, Inner, PackedBlockStore, invalid};

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct CompactionStatus {
    /// Completed passes, including failed ones.
    pub attempts: u64,
    pub failures: u64,
    /// The latest pass's result, absent if that pass failed.
    pub last_report: Option<CompactionReport>,
    /// The latest failure remains visible even after a successful retry.
    pub last_error: Option<String>,
}

/// Owns a single periodic task. Dropping the handle requests immediate
/// cancellation. Use shutdown to join an active compaction normally.
#[must_use = "dropping the worker cancels automatic compaction"]
pub struct CompactionWorker {
    stop: Option<oneshot::Sender<()>>,
    task: JoinHandle<()>,
    status: watch::Receiver<CompactionStatus>,
}

// Pass registration into the async function, so aborting before its first
// poll also releases the reservation. Never keep a dropped store alive
// while the timer is idle.
struct Registration(Weak<Inner>);

impl Drop for Registration {
    fn drop(&mut self) {
        if let Some(inner) = self.0.upgrade() {
            inner.compacting.store(false, Ordering::Release);
        }
    }
}

impl PackedBlockStore {
    /// Start at most one periodic worker per store and its clones. Requires
    /// a Tokio runtime with time enabled. Wait one interval before each pass.
    /// Skip newly written packs for an interval to avoid moving active data.
    /// Logical deletion and branch retention remain coordinator operations.
    pub fn start_compactor(&self, interval: Duration) -> Result<CompactionWorker> {
        if interval.is_zero() || time::Instant::now().checked_add(interval).is_none() {
            return Err(invalid("invalid packed compaction interval"));
        }
        let handle = Handle::try_current()
            .map_err(|_| FsError::enotsup("packed compaction requires a Tokio runtime"))?;
        self.inner
            .compacting
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| {
                FsError::new(ErrorCode::Ebusy).with_message("packed compactor is already running")
            })?;
        let registration = Registration(Arc::downgrade(&self.inner));
        let (signal, stop) = oneshot::channel();
        let (updates, status) = watch::channel(CompactionStatus::default());
        let task = handle.spawn(run(registration, interval, stop, updates));
        Ok(CompactionWorker {
            stop: Some(signal),
            task,
            status,
        })
    }
}

async fn run(
    owner: Registration,
    interval: Duration,
    mut stop: oneshot::Receiver<()>,
    updates: watch::Sender<CompactionStatus>,
) {
    while time::timeout(interval, &mut stop).await.is_err() {
        let Some(inner) = owner.0.upgrade() else {
            break;
        };
        // The same conditional root publication as manual compaction protects
        // foreground writers. Never flush or lock the foreground write buffer.
        let result = PackedBlockStore { inner }.compact_published(interval).await;
        updates.send_modify(|status| {
            status.attempts = status.attempts.saturating_add(1);
            match result {
                Ok(report) => status.last_report = Some(report),
                Err(error) => {
                    status.failures = status.failures.saturating_add(1);
                    status.last_report = None;
                    status.last_error = Some(format!("{} {}", error.code.as_str(), error));
                }
            }
        });
    }
}

impl CompactionWorker {
    pub fn status(&self) -> CompactionStatus {
        self.status.borrow().clone()
    }

    /// Wait for a new report. Multiple completed intervals can coalesce.
    pub async fn changed(&mut self) -> Result<CompactionStatus> {
        self.status.changed().await.map_err(|_| stopped())?;
        Ok(self.status.borrow_and_update().clone())
    }

    pub fn is_finished(&self) -> bool {
        self.task.is_finished()
    }

    /// Stop scheduling passes and join the current pass, including any
    /// pending physical retirements. Inspect the returned status for errors.
    pub async fn shutdown(mut self) -> Result<CompactionStatus> {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        (&mut self.task).await.map_err(|_| stopped())?;
        Ok(self.status())
    }

    /// Cancel a stalled pass and join the task. An already-issued operation
    /// may still complete at the backend. The next pass can collect orphans.
    pub async fn cancel(mut self) -> Result<CompactionStatus> {
        self.task.abort();
        match (&mut self.task).await {
            Ok(()) => Ok(self.status()),
            Err(error) if error.is_cancelled() => Ok(self.status()),
            Err(_) => Err(stopped()),
        }
    }
}

impl Drop for CompactionWorker {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn stopped() -> FsError {
    FsError::backend("packed compaction worker stopped")
}
