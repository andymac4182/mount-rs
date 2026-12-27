//! Caller-owned advisory registration workers. Readiness never grants I/O authority.
use crate::{OwnedVolumeRegistration, RegistrationRecovery, RegistrationStatus};
use mount_rs_core::{ErrorCode, FsError, Result};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use tokio::{sync::watch, task::JoinSet};
use tokio_util::sync::CancellationToken;

fn failure() -> FsError {
    FsError::new(ErrorCode::Eio).with_syscall("registration-supervisor")
}
struct ExitGuard {
    cancel: CancellationToken,
    failed: Arc<AtomicBool>,
    completed: bool,
}
impl Drop for ExitGuard {
    fn drop(&mut self) {
        if !self.completed {
            self.failed.store(true, Ordering::Release);
            self.cancel.cancel();
        }
    }
}

// Keep the original single request per shutdown caller. Across all concurrent
// retries, at most 15 additional requests can be active. Never park a caller
// waiting for the extra capacity. Cancelling the group returns its budget.
const EXTRA_REQUESTS: usize = 15;
struct ExtraRequests<'a>(&'a AtomicUsize, usize);

impl Drop for ExtraRequests<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(self.1, Ordering::Relaxed);
    }
}

async fn withdraw_all<'a, T, F, E>(
    extra: &AtomicUsize,
    failed: &AtomicBool,
    registrations: &'a [T],
    withdraw: impl Fn(&'a T) -> F,
) -> bool
where
    F: Future<Output = std::result::Result<bool, E>>,
{
    let failed_here = AtomicBool::new(false);
    let attempt = async |registration: &'a T| {
        // Ok(false) includes an already absent or superseded record.
        if withdraw(registration).await.is_err() {
            failed.store(true, Ordering::Release);
            failed_here.store(true, Ordering::Relaxed);
        }
    };
    let needed = registrations.len().saturating_sub(1).min(EXTRA_REQUESTS);
    if needed == 0
        || extra
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |in_use| {
                (in_use + needed <= EXTRA_REQUESTS).then_some(in_use + needed)
            })
            .is_err()
    {
        for registration in registrations {
            attempt(registration).await;
        }
    } else {
        let _budget = ExtraRequests(extra, needed);
        let next = AtomicUsize::new(0);
        let lane = async || {
            while let Some(registration) = registrations.get(next.fetch_add(1, Ordering::Relaxed)) {
                attempt(registration).await;
            }
        };
        // Up to 16 borrowed requests. Each lane takes the next volume as
        // soon as it finishes. Box the group once to keep the caller small.
        let four = async || {
            tokio::join!(lane(), lane(), lane(), lane());
        };
        if registrations.len() <= 4 {
            Box::pin(four()).await;
        } else {
            Box::pin(async {
                tokio::join!(four(), four(), four(), four());
            })
            .await;
        }
    }
    !failed_here.into_inner()
}

/// Supervises one server's registrations. A terminal worker failure cancels
/// siblings and withdraws their advisory routes; it does not release TiDB leases.
/// Drain listeners and sessions before releasing the caller-owned filesystems.
pub struct RegistrationSupervisor {
    registrations: Arc<Vec<Arc<OwnedVolumeRegistration>>>,
    statuses: Vec<watch::Receiver<RegistrationStatus>>,
    cancel: CancellationToken,
    failed: Arc<AtomicBool>,
    task: crate::join_slot::JoinSlot<Result<()>>,
    extra_requests: AtomicUsize,
}
impl RegistrationSupervisor {
    pub fn start(
        registrations: Vec<Arc<OwnedVolumeRegistration>>,
        recovery: RegistrationRecovery,
    ) -> Result<Self> {
        let invalid = || FsError::new(ErrorCode::Einval).with_syscall("registration-supervisor");
        recovery.validate().map_err(|_| invalid())?;
        if registrations.is_empty() || registrations.len() > 4096 {
            return Err(invalid());
        }
        let mut volumes = std::collections::BTreeSet::new();
        if registrations
            .iter()
            .any(|r| !volumes.insert(r.route().volume.clone()))
        {
            return Err(invalid());
        }
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| failure())?;
        let registrations = Arc::new(registrations);
        let cancel = CancellationToken::new();
        let failed = Arc::new(AtomicBool::new(false));
        let mut statuses = Vec::new();
        let mut pending = Vec::new();
        for registration in registrations.iter() {
            let (sender, receiver) = watch::channel(RegistrationStatus::Starting);
            statuses.push(receiver);
            pending.push((registration.clone(), sender));
        }
        let guard = ExitGuard {
            cancel: cancel.clone(),
            failed: failed.clone(),
            completed: false,
        };
        let stop = cancel.clone();
        let task = runtime.spawn(async move {
            let mut guard = guard;
            let mut workers = JoinSet::new();
            for (registration, sender) in pending {
                let stop = stop.clone();
                workers.spawn(async move {
                    registration.run_with_recovery(stop, sender, recovery).await
                });
            }
            let mut first = None;
            while let Some(outcome) = workers.join_next().await {
                if !matches!(outcome, Ok(Ok(()))) || !stop.is_cancelled() {
                    guard.failed.store(true, Ordering::Release);
                    stop.cancel();
                    first.get_or_insert_with(failure);
                }
            }
            guard.completed = true;
            first.map_or(Ok(()), Err)
        });
        Ok(Self {
            registrations,
            statuses,
            cancel,
            failed,
            task: crate::join_slot::JoinSlot::new(task),
            extra_requests: AtomicUsize::new(0),
        })
    }
    /// Wait for every exact registration before reporting server readiness.
    /// A startup failure withdraws any partial registrations before returning.
    pub async fn start_ready(
        registrations: Vec<Arc<OwnedVolumeRegistration>>,
        recovery: RegistrationRecovery,
        wait: std::time::Duration,
    ) -> Result<Self> {
        let deadline = tokio::time::Instant::now()
            .checked_add(wait)
            .filter(|_| !wait.is_zero())
            .ok_or_else(|| FsError::new(ErrorCode::Einval).with_syscall("registration-startup"))?;
        let supervisor = Self::start(registrations, recovery)?;
        let startup = async {
            loop {
                if supervisor.cancel.is_cancelled() || supervisor.failed() {
                    return Err(failure());
                }
                if supervisor.ready() {
                    return Ok(());
                }
                for status in &supervisor.statuses {
                    let mut rx = status.clone();
                    if *rx.borrow_and_update() != RegistrationStatus::Ready {
                        tokio::select! {
                            result = rx.changed() => result.map_err(|_| failure())?,
                            _ = supervisor.cancel.cancelled() => return Err(failure()),
                        }
                        break;
                    }
                }
            }
        };
        let result = tokio::time::timeout_at(deadline, startup)
            .await
            .unwrap_or_else(|_| {
                Err(FsError::new(ErrorCode::Eagain).with_syscall("registration-startup"))
            });
        if let Err(mut error) = result {
            if let Err(cleanup) = supervisor.shutdown().await {
                error = error.with_message(format!(
                    "registration startup failed; cleanup returned {}",
                    cleanup.code.as_str()
                ));
            }
            return Err(error);
        }
        Ok(supervisor)
    }

    /// Observation only. Closed status channels cannot retain a stale Ready.
    pub fn ready(&self) -> bool {
        !self.cancel.is_cancelled()
            && !self.failed()
            && self
                .statuses
                .iter()
                .all(|s| s.has_changed().is_ok() && *s.borrow() == RegistrationStatus::Ready)
    }
    pub fn failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }
    pub fn statuses(&self) -> Vec<RegistrationStatus> {
        self.statuses
            .iter()
            .map(|s| {
                if s.has_changed().is_err() && *s.borrow() == RegistrationStatus::Ready {
                    RegistrationStatus::Stopped
                } else {
                    *s.borrow()
                }
            })
            .collect()
    }
    /// Each worker withdraws its own exact record before returning success.
    /// A failed, missing or already joined task requires a fresh attempt on
    /// every registry. A cancelled join leaves the handle available for retry.
    pub async fn shutdown(&self) -> Result<()> {
        self.cancel.cancel();
        let mut first = match self.task.join().await {
            Some(Ok(Ok(()))) => return Ok(()),
            Some(Ok(Err(error))) => Some(error),
            Some(Err(_)) => Some(failure()),
            None => None,
        };
        if !withdraw_all(
            &self.extra_requests,
            &self.failed,
            self.registrations.as_slice(),
            |registration| registration.withdraw(),
        )
        .await
        {
            first.get_or_insert_with(failure);
        }
        first.map_or(Ok(()), Err)
    }
}
impl Drop for RegistrationSupervisor {
    fn drop(&mut self) {
        self.cancel.cancel();
        self.task.abort();
        // Interrupted withdrawal leaves a TTL-bounded hint, never authority.
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{RedisRouteRegistry, VolumeRoute};
    use mount_rs_sdk::{Filesystem, SplitOptions};
    use std::time::Duration;

    struct Active<'a>(&'a AtomicUsize);
    impl Drop for Active<'_> {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::Relaxed);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn final_withdrawals_roll_past_slow_records_and_keep_trying_after_errors() {
        let extra = AtomicUsize::new(0);
        let failed = AtomicBool::new(false);
        let records = std::array::from_fn::<_, 49, _>(|i| i);
        let attempts = records.map(|_| AtomicUsize::new(0));
        let active = AtomicUsize::new(0);
        let peak = AtomicUsize::new(0);
        let start = tokio::time::Instant::now();
        let ok = withdraw_all(&extra, &failed, &records, |&i| {
            let guard = Active(&active);
            let num = active.fetch_add(1, Ordering::Relaxed) + 1;
            peak.fetch_max(num, Ordering::Relaxed);
            assert_eq!(attempts[i].fetch_add(1, Ordering::Relaxed), 0);
            if i == 48 {
                // A barrier between groups would leave this record waiting.
                assert!(start.elapsed() < Duration::from_millis(32));
                assert!(failed.load(Ordering::Acquire));
            }
            async move {
                let _guard = guard;
                tokio::time::sleep(Duration::from_millis(if i == 0 { 32 } else { 4 })).await;
                match i {
                    1 | 37 => Err(()),
                    _ => Ok(i % 2 == 0),
                }
            }
        })
        .await;
        assert!(!ok && failed.load(Ordering::Acquire));
        assert_eq!(peak.into_inner(), 16);
        assert_eq!(active.into_inner(), 0);
        assert!(attempts.into_iter().all(|n| n.into_inner() == 1));
        assert!(start.elapsed() >= Duration::from_millis(32));

        // Stale exact records are not failures. The supervisor retains the
        // earlier failure but this retry reports its own result.
        assert!(
            withdraw_all(&extra, &failed, &records, |_| std::future::ready(
                Ok::<_, ()>(false)
            ))
            .await
        );
        assert!(failed.into_inner());
    }

    #[tokio::test]
    async fn final_withdrawals_share_extra_capacity_and_release_it_on_cancellation() {
        use std::pin::pin;
        use std::task::{Context, Waker};
        let extra = AtomicUsize::new(0);
        let failed = AtomicBool::new(false);
        let records = std::array::from_fn::<_, 33, _>(|i| i);
        let active = AtomicUsize::new(0);
        let retries = AtomicUsize::new(0);
        let mut cx = Context::from_waker(Waker::noop());
        {
            let mut initial = pin!(withdraw_all(&extra, &failed, &records, |&i| {
                active.fetch_add(1, Ordering::Relaxed);
                let guard = Active(&active);
                async move {
                    let _guard = guard;
                    if i == 0 {
                        return Err(());
                    }
                    std::future::pending::<std::result::Result<bool, ()>>().await
                }
            }));
            assert!(initial.as_mut().poll(&mut cx).is_pending());
            assert!(failed.load(Ordering::Acquire));
            assert_eq!(active.load(Ordering::Relaxed), 16);
            // No waiting or detached work. This retry advances one at a time.
            let mut concurrent = pin!(withdraw_all(&extra, &failed, &records, |_| {
                active.fetch_add(1, Ordering::Relaxed);
                let guard = Active(&active);
                async move {
                    let _guard = guard;
                    std::future::pending::<std::result::Result<bool, ()>>().await
                }
            }));
            assert!(concurrent.as_mut().poll(&mut cx).is_pending());
            assert_eq!(active.load(Ordering::Relaxed), 17);
            assert_eq!(extra.load(Ordering::Relaxed), 15);
        }
        assert_eq!(active.load(Ordering::Relaxed), 0);
        assert_eq!(extra.load(Ordering::Relaxed), 0);
        assert!(
            withdraw_all(&extra, &failed, &records, |&i| {
                assert_eq!(retries.fetch_add(1, Ordering::Relaxed), i);
                std::future::ready(Ok::<_, ()>(false))
            })
            .await
        );
        assert_eq!(retries.load(Ordering::Relaxed), records.len());
        assert!(failed.load(Ordering::Acquire));
        assert_eq!(extra.into_inner(), 0);
    }

    #[tokio::test]
    async fn final_withdrawals_keep_single_record_results_and_retry_after_a_worker_failure() {
        let extra = AtomicUsize::new(0);
        let failed = AtomicBool::new(false);
        let single = [7_u8];
        assert!(
            withdraw_all(&extra, &failed, &single, |&n| {
                assert_eq!(n, 7);
                std::future::ready(Ok::<_, ()>(false))
            })
            .await
        );
        assert!(!failed.load(Ordering::Acquire));
        assert!(!withdraw_all(&extra, &failed, &single, |_| std::future::ready(Err(()))).await);
        assert!(failed.load(Ordering::Acquire));

        let supervisor = RegistrationSupervisor {
            registrations: Arc::new(Vec::new()),
            extra_requests: AtomicUsize::new(0),
            statuses: Vec::new(),
            cancel: CancellationToken::new(),
            failed: Arc::new(failed),
            task: crate::join_slot::JoinSlot::new(tokio::spawn(async { Err(failure()) })),
        };
        assert!(supervisor.shutdown().await.is_err());
        assert!(supervisor.shutdown().await.is_ok());
        assert!(supervisor.failed());
    }

    async fn wait_ready(supervisor: &RegistrationSupervisor) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !supervisor.ready() {
                assert!(!supervisor.failed());
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
    #[tokio::test]
    #[ignore = "requires isolated MOUNT_RS_REDIS_TEST_URL"]
    async fn registration_supervisor_recovers_drains_and_handles_abort() {
        let client =
            redis::Client::open(std::env::var("MOUNT_RS_REDIS_TEST_URL").unwrap()).unwrap();
        let registry = RedisRouteRegistry::with_manager(
            redis::aio::ConnectionManager::new(client).await.unwrap(),
            format!("supervisor-{}", std::process::id()),
            Duration::from_secs(1),
        )
        .unwrap();
        let recovery = RegistrationRecovery {
            initial_delay: Duration::from_millis(20),
            max_delay: Duration::from_millis(100),
            max_attempts: 10,
        };
        assert!(RegistrationSupervisor::start(Vec::new(), recovery).is_err());
        let mut filesystems = Vec::new();
        let mut registrations = Vec::new();
        for i in 0..2 {
            let fs = Arc::new(
                Filesystem::split(SplitOptions::memory(format!("supervisor-{i}"), 4096))
                    .await
                    .unwrap(),
            );
            let route = VolumeRoute {
                volume: format!("volume-{i}"),
                node: "node".into(),
                boot: "boot".into(),
                registration: format!("registration-{i}"),
                fence: fs.checked_owner_fence().await.unwrap(),
                address: "127.0.0.1:4443".parse().unwrap(),
                tls_server_name: "node.example".into(),
                protocols: crate::PeerProtocolRange::SUPPORTED,
            };
            registrations.push(Arc::new(
                OwnedVolumeRegistration::new(
                    fs.clone(),
                    registry.clone(),
                    route,
                    Duration::from_secs(3),
                )
                .await
                .unwrap(),
            ));
            filesystems.push(fs);
        }
        assert!(
            RegistrationSupervisor::start(
                vec![registrations[0].clone(), registrations[0].clone()],
                recovery
            )
            .is_err()
        );
        let supervisor = RegistrationSupervisor::start_ready(
            registrations.clone(),
            recovery,
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        registry.remove(registrations[0].route()).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while registry.lookup("volume-0").await.unwrap().is_none() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        wait_ready(&supervisor).await;
        supervisor.shutdown().await.unwrap();
        assert!(!supervisor.ready());
        for registration in &registrations {
            assert!(
                registry
                    .lookup(&registration.route().volume)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        // Registration data may return after a failover. Only a successful
        // first join can rely on its workers' exact removals.
        registrations[0].advertise().await.unwrap();
        assert!(registry.lookup("volume-0").await.unwrap().is_some());
        supervisor.shutdown().await.unwrap();
        assert!(registry.lookup("volume-0").await.unwrap().is_none());
        let conflicted = RegistrationSupervisor::start(registrations.clone(), recovery).unwrap();
        wait_ready(&conflicted).await;
        // Inject a different advisory registration. This is not a TiDB takeover:
        // the test proves old-worker cleanup cannot delete a successor hint.
        let mut successor = registrations[0].route().clone();
        successor.fence += 1;
        successor.boot = "successor-boot".into();
        successor.registration = "successor-registration".into();
        assert!(
            registry
                .advertise(&successor, Duration::from_secs(30))
                .await
                .unwrap()
        );
        tokio::time::timeout(Duration::from_secs(5), async {
            while !conflicted.failed() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert!(!conflicted.ready());
        assert!(conflicted.shutdown().await.is_err());
        assert!(
            conflicted
                .statuses()
                .iter()
                .all(|status| *status != RegistrationStatus::Ready)
        );
        assert_eq!(
            registry.lookup("volume-0").await.unwrap(),
            Some(successor.clone())
        );
        assert!(registry.lookup("volume-1").await.unwrap().is_none());
        conflicted.shutdown().await.unwrap();
        assert_eq!(
            registry.lookup("volume-0").await.unwrap(),
            Some(successor.clone())
        );
        assert!(
            RegistrationSupervisor::start_ready(
                registrations.clone(),
                recovery,
                Duration::from_secs(3),
            )
            .await
            .is_err()
        );
        assert_eq!(
            registry.lookup("volume-0").await.unwrap(),
            Some(successor.clone())
        );
        assert!(registry.lookup("volume-1").await.unwrap().is_none());
        registry.remove(&successor).await.unwrap();
        let aborted = RegistrationSupervisor::start(registrations.clone(), recovery).unwrap();
        wait_ready(&aborted).await;
        aborted.task.abort();
        tokio::time::timeout(Duration::from_secs(1), async {
            while !aborted.failed() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!aborted.ready());
        assert!(aborted.shutdown().await.is_err());
        aborted.shutdown().await.unwrap();
        for (fs, registration) in filesystems.iter().zip(&registrations) {
            assert!(
                registry
                    .lookup(&registration.route().volume)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert_eq!(
                fs.checked_owner_fence().await.unwrap(),
                registration.route().fence
            );
            fs.shutdown().await.unwrap();
        }
    }
}
