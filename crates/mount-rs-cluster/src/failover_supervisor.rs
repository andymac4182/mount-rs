//! Runs the failover machine for every candidate volume of one server: opens
//! a volume when the machine says so, serves and publishes it while its
//! writer lease is held, and releases it when the lease is lost, handed back
//! or the server stops. See `docs/serve-http-failover.md`.
//!
//! Rules kept here, whatever the registry says:
//! * a route is published only for a volume that is open, and so whose
//!   writer lease this process holds, under that lease's fence;
//! * a volume is opened only after the registry was read and showed no
//!   other node's route;
//! * a registry that cannot be reached never makes an owner let go.
use crate::{
    FailoverMachine, FailoverTimings, OpenOutcome, OwnedVolumeRegistration, OwnerAction,
    OwnerHttpHandler, OwnerHttpRouter, OwnerView, RedisRouteRegistry, RegistrationError,
    RegistryError, ReleaseReason, RouteView, SessionBudget, SessionCredentials, SessionSupervisor,
    StandbyAction, VolumeRoute,
};
use arc_swap::ArcSwapOption;
use mount_rs_core::ErrorCode;
use mount_rs_http::HttpServerOptions;
use mount_rs_sdk::Filesystem;
use std::{
    future::Future,
    net::SocketAddr,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{sync::watch, task::JoinSet, time::Instant};
use tokio_util::sync::CancellationToken;

pub type OpenFuture<'a> =
    Pin<Box<dyn Future<Output = mount_rs_core::Result<Arc<Filesystem>>> + Send + 'a>>;

/// Opens one volume for exclusive writing, which takes its writer lease.
///
/// `EAGAIN` must mean that the lease is held by someone else; any other
/// error is treated as this node being unable to serve the volume for now.
/// The future is always polled to completion, so an open that acquired the
/// lease is never abandoned.
pub trait DriveFactory: Send + Sync + 'static {
    fn open(&self) -> OpenFuture<'_>;
}
impl<F, Fut> DriveFactory for F
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = mount_rs_core::Result<Arc<Filesystem>>> + Send + 'static,
{
    fn open(&self) -> OpenFuture<'_> {
        Box::pin(self())
    }
}

/// One volume this server is a candidate owner of.
pub struct FailoverDrive {
    pub volume: String,
    /// The bearer tokens the volume accepts while it is owned here. The
    /// set may be replaced while the supervisor runs: each time the volume
    /// is taken it is served with whatever the set holds then.
    pub tokens: mount_rs_http::DriveTokens,
    /// Enables remote sessions on the volume while it is owned here.
    pub sessions: Option<SessionCredentials>,
    pub factory: Arc<dyn DriveFactory>,
}

#[derive(Clone)]
pub struct FailoverOptions {
    pub timings: FailoverTimings,
    /// Lifetime of a published route and of a candidate announcement.
    pub route_ttl: Duration,
    /// This server's own membership record, published in its routes.
    pub node: String,
    pub boot: String,
    pub address: SocketAddr,
    pub tls_server_name: String,
    pub http: HttpServerOptions,
    pub max_sessions_per_drive: usize,
    pub max_handles_per_session: usize,
    pub session_idle_timeout: Duration,
    pub session_budget: SessionBudget,
    /// Whether a node id read from the candidate set is a trusted member.
    /// Asked on every use, so a membership reload takes effect at once.
    pub trusted: Arc<dyn Fn(&str) -> bool + Send + Sync>,
    /// Called on every state change, from the volume's own task.
    pub events: Arc<dyn Fn(&FailoverEvent) + Send + Sync>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DriveStatus {
    Standby,
    Opening,
    /// The lease is held under `fence`. `published` is whether the route is
    /// currently confirmed in the registry.
    Owner {
        fence: u64,
        published: bool,
    },
    Releasing,
    Stopped,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FailoverEvent {
    /// The volume is open here: this server holds its writer lease under
    /// this fence and serves it on its own listener.
    Acquired { volume: String, fence: u64 },
    /// The volume's route is published, at first or again after an outage.
    Published { volume: String, fence: u64 },
    /// The volume was released and this node is a standby again.
    Released {
        volume: String,
        fence: u64,
        reason: ReleaseReason,
    },
    /// No route is published but the lease is still held by someone else.
    /// Reported once per absence, not on every retry.
    LeaseHeld { volume: String },
    /// The volume could not be opened or served; the node backs off.
    OpenFailed { volume: String, error: String },
    /// The lease is held but the route cannot be published or refreshed.
    /// Reported once per outage.
    RouteUnpublished { volume: String, error: String },
    /// Releasing the volume did not finish cleanly. The lease may stay held
    /// until it expires.
    ReleaseFailed { volume: String, error: String },
}

struct Shared {
    volume: String,
    status: watch::Sender<DriveStatus>,
    /// True once the volume has made its first decision since startup.
    settled: watch::Sender<bool>,
    filesystem: ArcSwapOption<Filesystem>,
}

impl Shared {
    fn new(volume: String) -> Self {
        Self {
            volume,
            status: watch::channel(DriveStatus::Standby).0,
            settled: watch::channel(false).0,
            filesystem: ArcSwapOption::empty(),
        }
    }

    // A failed read makes the worker wait too, but is not a decision.
    // Another node's published route suffices on its own. On a miss the
    // worker also needs a candidate list to decide whether to open.
    fn settle_standby(&self, route: RouteView<'_>, live: Option<&[String]>) {
        if matches!(
            (route, live),
            (RouteView::Published(_), _) | (RouteView::Absent, Some(_))
        ) {
            self.settle();
        }
    }

    // Only the drive's worker calls this, after its first registry decision
    // or a change of ownership. Advertising may have timed out even
    // while the lease and local listener are healthy. Let the worker
    // retry before reporting that a new owner has published its route.
    fn settle(&self) {
        if *self.settled.borrow() {
            return;
        }
        if matches!(
            *self.status.borrow(),
            DriveStatus::Standby
                | DriveStatus::Stopped
                | DriveStatus::Owner {
                    published: true,
                    ..
                }
        ) {
            self.settled.send_replace(true);
        }
    }
}

/// Owns the failover task of every candidate volume of one server.
///
/// Call [`Self::shutdown`] before the process exits: it releases every
/// volume this server owns, so a standby can take over at once. Dropping the
/// supervisor instead aborts the tasks and leaves the leases to expire.
pub struct FailoverSupervisor {
    cancel: CancellationToken,
    drives: Vec<Arc<Shared>>,
    failed: Arc<AtomicBool>,
    task: crate::join_slot::JoinSlot<()>,
}

#[derive(Clone)]
struct ExitGuard {
    failed: Arc<AtomicBool>,
    cancel: CancellationToken,
}
impl Drop for ExitGuard {
    fn drop(&mut self) {
        // A task that ends without being asked to has stopped failing over.
        if !self.cancel.is_cancelled() {
            self.failed.store(true, Ordering::Release);
        }
    }
}

impl FailoverSupervisor {
    /// Start one task per drive. Every drive starts as a standby; none is
    /// opened before the registry has been read.
    pub fn start(
        registry: RedisRouteRegistry,
        router: OwnerHttpRouter,
        drives: Vec<FailoverDrive>,
        options: FailoverOptions,
    ) -> Result<Self, RegistryError> {
        options.timings.validate()?;
        if drives.is_empty()
            || drives.len() > 4096
            || options.route_ttl < Duration::from_millis(60)
            || options.route_ttl > Duration::from_secs(30)
        {
            return Err(RegistryError::InvalidInput);
        }
        let mut volumes = std::collections::BTreeSet::new();
        if drives.iter().any(|d| !volumes.insert(d.volume.clone())) {
            return Err(RegistryError::InvalidInput);
        }
        let runtime =
            tokio::runtime::Handle::try_current().map_err(|_| RegistryError::InvalidInput)?;
        let cancel = CancellationToken::new();
        let failed = Arc::new(AtomicBool::new(false));
        let options = Arc::new(options);
        let mut shared = Vec::new();
        let mut workers = Vec::new();
        for drive in drives {
            let machine =
                FailoverMachine::new(drive.volume.clone(), options.node.clone(), options.timings)?;
            let state = Arc::new(Shared::new(drive.volume.clone()));
            shared.push(state.clone());
            workers.push(Worker {
                drive,
                registry: registry.clone(),
                router: router.clone(),
                options: options.clone(),
                machine,
                shared: state,
                cancel: cancel.clone(),
                live: None,
                announced_at: None,
                announced: false,
                lease_held_reported: false,
            });
        }
        // Cover the interval before the supervisor first polls, when none
        // of the per-drive guards has been installed yet.
        let guard = ExitGuard {
            failed: failed.clone(),
            cancel: cancel.clone(),
        };
        let task = runtime.spawn(async move {
            let mut tasks = JoinSet::new();
            for worker in workers {
                let guard = guard.clone();
                tasks.spawn(async move {
                    let _guard = guard;
                    worker.run().await;
                });
            }
            while tasks.join_next().await.is_some() {}
        });
        Ok(Self {
            cancel,
            drives: shared,
            failed,
            task: crate::join_slot::JoinSlot::new(task),
        })
    }

    /// Wait until every drive has made its first decision: it is published
    /// here, or it is a standby that has seen another owner or ranked
    /// candidates for a missing route. A failed read retries. Returns false
    /// if that took longer than `wait`. This is a startup barrier. A later
    /// route outage changes the owner's status without resetting it.
    pub async fn settled(&self, wait: Duration) -> bool {
        let all = async {
            for drive in &self.drives {
                let mut settled = drive.settled.subscribe();
                if settled.wait_for(|settled| *settled).await.is_err() {
                    return false;
                }
            }
            true
        };
        tokio::time::timeout(wait, all).await.unwrap_or(false)
    }

    pub fn statuses(&self) -> Vec<(String, DriveStatus)> {
        self.drives
            .iter()
            .map(|drive| (drive.volume.clone(), *drive.status.borrow()))
            .collect()
    }

    /// The volumes open here now, for observation only (cache statistics).
    pub fn filesystems(&self) -> Vec<(String, Arc<Filesystem>)> {
        self.drives
            .iter()
            .filter_map(|drive| Some((drive.volume.clone(), drive.filesystem.load_full()?)))
            .collect()
    }

    /// A failover task ended without being asked to.
    pub fn failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    /// Release every volume owned here (route withdrawn, requests drained,
    /// lease released) and stop. Safe to call again.
    pub async fn shutdown(&self) {
        self.cancel.cancel();
        if let Some(Err(_)) = self.task.join().await {
            self.failed.store(true, Ordering::Release);
        }
    }
}
impl Drop for FailoverSupervisor {
    fn drop(&mut self) {
        self.cancel.cancel();
        self.task.abort();
    }
}

struct Worker {
    drive: FailoverDrive,
    registry: RedisRouteRegistry,
    router: OwnerHttpRouter,
    options: Arc<FailoverOptions>,
    machine: FailoverMachine,
    shared: Arc<Shared>,
    cancel: CancellationToken,
    /// Trusted live candidates as last read, absent on failure and while
    /// renewing an owner's announcement without requesting the list.
    live: Option<Vec<String>>,
    announced_at: Option<Instant>,
    announced: bool,
    lease_held_reported: bool,
}

/// A volume open here: the lease is held for as long as this exists.
struct Owned {
    filesystem: Arc<Filesystem>,
    registration: OwnedVolumeRegistration,
    sessions: Option<SessionSupervisor>,
    fence: u64,
}

/// A failed refresh clears its timestamp. With neither timestamp left,
/// wait one renewal interval before trying again. Sleeping for the entire
/// standby poll can let a transient outage hide a live candidate for longer
/// than the lifetime of the record.
fn renewal_delay(
    now: Instant,
    poll: Duration,
    cadence: Duration,
    refreshed: [Option<Instant>; 2],
) -> Duration {
    let oldest = refreshed.into_iter().flatten().min().unwrap_or(now);
    poll.min(cadence.saturating_sub(now.saturating_duration_since(oldest)))
}

impl Worker {
    fn event(&self, event: FailoverEvent) {
        (self.options.events)(&event);
    }
    fn status(&self, status: DriveStatus) {
        self.shared.status.send_replace(status);
    }
    fn volume(&self) -> String {
        self.drive.volume.clone()
    }
    fn cadence(&self) -> Duration {
        self.options.route_ttl / 3
    }

    /// Leave enough time to renew both the route and the candidate
    /// announcement when a slow poll interval or a registry call would
    /// otherwise delay the next refresh. Failed calls clear their time,
    /// so an outage does not turn into an immediate retry loop.
    fn poll_delay(&self, published_at: Option<Instant>) -> Duration {
        renewal_delay(
            Instant::now(),
            self.options.timings.poll,
            self.cadence(),
            [published_at, self.announced_at],
        )
    }

    fn candidates_due(&self, now: Instant) -> bool {
        self.announced_at
            .is_none_or(|at| now.saturating_duration_since(at) >= self.cadence())
    }

    /// Keep this node's announcement alive while it is a viable candidate
    /// and read who else is.
    async fn refresh_candidates(&mut self, now: Instant) {
        let trusted = |members: Vec<String>| -> Vec<String> {
            members
                .into_iter()
                .filter(|node| (self.options.trusted)(node))
                .collect()
        };
        let volume = &self.drive.volume;
        let read = if self.machine.is_candidate(now) {
            let result = self
                .registry
                .announce_candidate(volume, &self.options.node, self.options.route_ttl)
                .await;
            self.announced |= result.is_ok();
            result
        } else {
            if self.announced
                && self
                    .registry
                    .withdraw_candidate(volume, &self.options.node)
                    .await
                    .is_ok()
            {
                self.announced = false;
            }
            self.registry.candidates(volume).await
        };
        match read {
            Ok(members) => {
                self.live = Some(trusted(members));
                self.announced_at = Some(now);
            }
            Err(_) => {
                self.live = None;
                self.announced_at = None;
            }
        }
    }

    async fn refresh_owner_candidates(&mut self, now: Instant) {
        if self.options.timings.fail_back_after.is_some() || !self.machine.is_candidate(now) {
            self.refresh_candidates(now).await;
            return;
        }

        // Keep this node visible to standbys. With hand-back off, no owner
        // decision uses the ranking, even if the route is unpublished.
        self.live = None;
        let renewed = self
            .registry
            .renew_candidate(
                &self.drive.volume,
                &self.options.node,
                self.options.route_ttl,
            )
            .await
            .is_ok();
        self.announced |= renewed;
        self.announced_at = renewed.then_some(now);
    }

    async fn run(mut self) {
        loop {
            if !self.standby().await {
                break;
            }
            self.status(DriveStatus::Opening);
            // Never cancelled: an open that took the lease must be kept or
            // released, not dropped half-way.
            let opened = self.drive.factory.open().await;
            let now = Instant::now();
            let owned = match opened {
                Ok(filesystem) => self.install(filesystem).await,
                Err(error) => Err(error),
            };
            match owned {
                Ok(owned) => {
                    self.machine.opened(now, OpenOutcome::Acquired);
                    self.lease_held_reported = false;
                    self.event(FailoverEvent::Acquired {
                        volume: self.volume(),
                        fence: owned.fence,
                    });
                    let reason = self.own(&owned).await;
                    self.release(owned, reason).await;
                    if reason == ReleaseReason::Shutdown {
                        break;
                    }
                }
                Err(error) if error.code == ErrorCode::Eagain => {
                    self.machine.opened(now, OpenOutcome::LeaseHeld);
                    if !self.lease_held_reported {
                        self.lease_held_reported = true;
                        self.event(FailoverEvent::LeaseHeld {
                            volume: self.volume(),
                        });
                    }
                }
                Err(error) => {
                    self.machine.opened(now, OpenOutcome::Failed);
                    self.event(FailoverEvent::OpenFailed {
                        volume: self.volume(),
                        error: error.to_string(),
                    });
                }
            }
            self.status(DriveStatus::Standby);
            self.shared.settle();
        }
        if self.announced {
            let _ = self
                .registry
                .withdraw_candidate(&self.drive.volume, &self.options.node)
                .await;
        }
        self.status(DriveStatus::Stopped);
        self.shared.settle();
    }

    /// A standby cannot own a current route. A record naming this node
    /// belongs to an earlier process and does not prevent a new open.
    async fn other_owner(&self) -> Result<Option<String>, RegistryError> {
        Ok(self
            .registry
            .lookup(&self.drive.volume)
            .await?
            .map(|route| route.node)
            .filter(|node| *node != self.options.node))
    }

    /// A candidate refresh can take a whole registry round trip. If a
    /// different node publishes in that time, avoid opening its volume
    /// based on an earlier miss. The storage lease still decides ownership.
    async fn standby_route(&mut self) -> Result<Option<String>, RegistryError> {
        if !self.candidates_due(Instant::now()) {
            // With a published route the ordinary poll needs one lookup.
            if let Some(owner) = self.other_owner().await? {
                return Ok(Some(owner));
            }
        }
        self.refresh_candidates(Instant::now()).await;
        self.other_owner().await
    }

    /// Poll as a standby until the machine asks for an open (true) or the
    /// server is stopping (false).
    async fn standby(&mut self) -> bool {
        loop {
            if self.cancel.is_cancelled() {
                return false;
            }
            let found = self.standby_route().await;
            let route = match &found {
                Err(_) => RouteView::Unknown,
                Ok(None) => RouteView::Absent,
                Ok(Some(owner)) => {
                    self.lease_held_reported = false;
                    RouteView::Published(owner)
                }
            };
            // Decide on what was just read, at the time it was read.
            let action = self
                .machine
                .standby(Instant::now(), route, self.live.as_deref());
            if action == StandbyAction::Open && !self.cancel.is_cancelled() {
                return true;
            }
            self.shared.settle_standby(route, self.live.as_deref());
            tokio::select! {
                biased;
                _ = self.cancel.cancelled() => return false,
                _ = tokio::time::sleep(self.poll_delay(None)) => {}
            }
        }
    }

    /// Bind the open volume to a route and serve it on the peer router and,
    /// through it, the public listener. Nothing is published yet. On an
    /// error the volume is shut down, which releases the lease.
    async fn install(&self, filesystem: Arc<Filesystem>) -> mount_rs_core::Result<Owned> {
        match self.try_install(&filesystem).await {
            Ok(owned) => Ok(owned),
            Err(error) => {
                if let Err(release) = filesystem.shutdown().await {
                    self.event(FailoverEvent::ReleaseFailed {
                        volume: self.volume(),
                        error: release.to_string(),
                    });
                }
                Err(error)
            }
        }
    }

    async fn try_install(&self, filesystem: &Arc<Filesystem>) -> mount_rs_core::Result<Owned> {
        let failed = |what: &str| {
            mount_rs_core::FsError::new(ErrorCode::Eio)
                .with_syscall("failover-install")
                .with_message(what.to_owned())
        };
        // Fails for a volume without exclusive ownership: it has no fence.
        let fence = filesystem.checked_owner_fence().await?;
        let mut nonce = [0u8; 16];
        getrandom::fill(&mut nonce).map_err(|_| failed("cannot generate a registration id"))?;
        let route = VolumeRoute {
            volume: self.volume(),
            node: self.options.node.clone(),
            boot: self.options.boot.clone(),
            registration: format!("{:032x}", u128::from_be_bytes(nonce)),
            fence,
            address: self.options.address,
            tls_server_name: self.options.tls_server_name.clone(),
            protocols: crate::PeerProtocolRange::SUPPORTED,
        };
        let registration = OwnedVolumeRegistration::new(
            filesystem.clone(),
            self.registry.clone(),
            route.clone(),
            self.options.route_ttl,
        )
        .await
        .map_err(|error| failed(&format!("route registration: {error:?}")))?;
        let mut handler = OwnerHttpHandler::with_tokens(
            filesystem.clone(),
            route,
            self.drive.tokens.clone(),
            self.options.http.clone(),
        )
        .await
        .map_err(|error| failed(&format!("owner handler: {error}")))?;
        if let Some(credentials) = &self.drive.sessions {
            handler = handler
                .with_sessions(
                    credentials.clone(),
                    self.options.max_sessions_per_drive,
                    self.options.max_handles_per_session,
                    self.options.session_idle_timeout,
                    self.options.session_budget.clone(),
                )
                .map_err(|error| failed(&format!("owner sessions: {error}")))?;
        }
        let sessions = handler
            .session_registry()
            .map(|registry| SessionSupervisor::start(vec![registry]))
            .transpose()?;
        if self.router.insert(handler).is_err() {
            if let Some(sessions) = sessions {
                let _ = sessions.shutdown().await;
            }
            return Err(failed("the volume is already served by this server"));
        }
        self.shared.filesystem.store(Some(filesystem.clone()));
        Ok(Owned {
            filesystem: filesystem.clone(),
            registration,
            sessions,
            fence,
        })
    }

    /// Hold the volume: keep its route published and its candidacy alive,
    /// and watch the lease. Returns why the volume must be released.
    async fn own(&mut self, owned: &Owned) -> ReleaseReason {
        let cadence = self.cadence();
        let mut published_at: Option<Instant> = None;
        let mut outage_reported = false;
        loop {
            if self.cancel.is_cancelled() {
                return ReleaseReason::Shutdown;
            }
            // The lease, not the registry, is what makes this node the owner.
            let lease = tokio::time::timeout(cadence, owned.filesystem.checked_owner_fence()).await;
            let mut view = match lease {
                Ok(Ok(fence)) if fence == owned.fence => OwnerView::Held,
                Ok(_) => OwnerView::Lost,
                // Storage did not answer. The volume fails itself closed if
                // a renewal is lost; until then nothing is known.
                Err(_) => OwnerView::Held,
            };
            // Start the clock before the registry call. Redis sets the
            // actual expiry later, when the advertisement reaches it.
            let now = Instant::now();
            if view == OwnerView::Held && published_at.is_none_or(|at| now >= at + cadence) {
                // Advertising validates the lease before and after the
                // write, sets a missing record, extends this exact record,
                // and is refused only by a live record with a fence at
                // least as high: a successor.
                let result = tokio::time::timeout(cadence, owned.registration.advertise())
                    .await
                    .unwrap_or(Err(RegistrationError::Deadline));
                match result {
                    Ok(()) => {
                        if published_at.replace(now).is_none() {
                            outage_reported = false;
                            self.event(FailoverEvent::Published {
                                volume: self.volume(),
                                fence: owned.fence,
                            });
                        }
                    }
                    Err(
                        RegistrationError::OwnershipLost
                        | RegistrationError::Conflict
                        | RegistrationError::Registry(
                            RegistryError::InvalidInput | RegistryError::InvalidRecord,
                        ),
                    ) => view = OwnerView::Lost,
                    Err(error) => {
                        // The registry is unreachable. Keep the lease and
                        // keep serving this server's own listener.
                        published_at = None;
                        if !outage_reported {
                            outage_reported = true;
                            self.event(FailoverEvent::RouteUnpublished {
                                volume: self.volume(),
                                error: format!("{error:?}"),
                            });
                        }
                    }
                }
            }
            self.status(DriveStatus::Owner {
                fence: owned.fence,
                published: published_at.is_some_and(|at| at.elapsed() < self.options.route_ttl),
            });
            // A preferred candidate can withdraw before the next
            // announcement. Use the same clock sample for the deadline
            // check and the decision unless we just refreshed the list.
            let mut decide_at = Instant::now();
            if view == OwnerView::Held
                && (self.candidates_due(decide_at) || self.machine.fail_back_due(decide_at))
            {
                self.refresh_owner_candidates(decide_at).await;
                decide_at = Instant::now();
            }
            if let OwnerAction::Release(reason) =
                self.machine.owner(decide_at, view, self.live.as_deref())
            {
                return reason;
            }
            // A slow callback or candidate poll can outlive the route
            // even while the storage lease is renewing. Refresh before
            // announcing startup. The next publish is already due.
            if published_at.is_some_and(|at| at.elapsed() >= self.options.route_ttl) {
                self.status(DriveStatus::Owner {
                    fence: owned.fence,
                    published: false,
                });
                continue;
            }
            self.shared.settle();
            tokio::select! {
                biased;
                _ = self.cancel.cancelled() => return ReleaseReason::Shutdown,
                _ = tokio::time::sleep(self.poll_delay(published_at)) => {}
            }
        }
    }

    /// Withdraw the route, stop serving, drain, and release the lease, in
    /// that order. Runs to completion even when the server is stopping.
    async fn release(&mut self, owned: Owned, reason: ReleaseReason) {
        self.status(DriveStatus::Releasing);
        let volume = self.volume();
        let events = self.options.events.clone();
        let report = |error: String| {
            events(&FailoverEvent::ReleaseFailed {
                volume: volume.clone(),
                error,
            })
        };
        // Exact-record removal: it cannot touch a successor's route. If the
        // registry is unreachable the record expires by itself.
        let _ = owned.registration.withdraw().await;
        if reason == ReleaseReason::Shutdown
            && self.announced
            && self
                .registry
                .withdraw_candidate(&volume, &self.options.node)
                .await
                .is_ok()
        {
            // Gone before the lease is released, so that the standbys rank
            // themselves without this node when they see the route go.
            self.announced = false;
        }
        if let Some(handler) = self.router.remove(&volume)
            && let Err(error) = handler.close().await
        {
            report(format!("request drain: {error}"));
        }
        if let Some(sessions) = &owned.sessions
            && let Err(error) = sessions
                .shutdown_with_timeout(self.options.http.drain_timeout)
                .await
        {
            report(format!("session drain: {error}"));
        }
        self.shared.filesystem.store(None);
        if let Err(error) = owned.filesystem.shutdown().await {
            // A lost lease cannot be released; that is expected.
            if reason != ReleaseReason::LeaseLost {
                report(format!("volume shutdown: {error}"));
            }
        }
        self.machine.released(Instant::now(), reason);
        // Read the candidate set again before the next standby decision.
        self.live = None;
        self.announced_at = None;
        self.event(FailoverEvent::Released {
            volume,
            fence: owned.fence,
            reason,
        });
    }
}

#[test]
fn a_failed_refresh_still_schedules_renewal_before_a_long_poll() {
    let start = Instant::now();
    let now = start + Duration::from_millis(400);
    let cadence = Duration::from_millis(500);
    let slow = Duration::from_secs(10);
    let fast = Duration::from_millis(50);
    assert_eq!(renewal_delay(now, slow, cadence, [None, None]), cadence);
    assert_eq!(renewal_delay(now, fast, cadence, [None, None]), fast);
    for times in [
        [Some(start), None],
        [None, Some(start)],
        [Some(now), Some(start)],
    ] {
        assert_eq!(
            renewal_delay(now, slow, cadence, times),
            Duration::from_millis(100)
        );
        assert_eq!(
            renewal_delay(now + cadence, slow, cadence, times),
            Duration::ZERO
        );
    }
}

#[test]
fn unpolled_failover_supervisor_reports_runtime_shutdown() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let supervisor = {
        // Enter but never drive the runtime. No worker or socket can start.
        let _entered = runtime.enter();
        let registry = RedisRouteRegistry::with_client(
            redis::Client::open("redis://127.0.0.1:1/").unwrap(),
            redis::aio::ConnectionManagerConfig::new(),
            "test".into(),
            Duration::from_secs(1),
        )
        .unwrap();
        let drive = FailoverDrive {
            volume: "volume".into(),
            tokens: mount_rs_http::DriveTokens::new(vec!["fixture".into()]).unwrap(),
            sessions: None,
            factory: Arc::new(std::future::pending::<mount_rs_core::Result<Arc<Filesystem>>>),
        };
        let options = FailoverOptions {
            timings: FailoverTimings::default(),
            route_ttl: Duration::from_secs(3),
            node: "node".into(),
            boot: "boot".into(),
            address: "127.0.0.1:4443".parse().unwrap(),
            tls_server_name: "localhost".into(),
            http: HttpServerOptions::default(),
            max_sessions_per_drive: 1,
            max_handles_per_session: 1,
            session_idle_timeout: Duration::from_secs(60),
            session_budget: SessionBudget::new(1).unwrap(),
            trusted: Arc::new(|_| false),
            events: Arc::new(|_| panic!("a worker ran before its first poll")),
        };
        FailoverSupervisor::start(
            registry,
            OwnerHttpRouter::new(Vec::new()).unwrap(),
            vec![drive],
            options,
        )
        .unwrap()
    };
    assert!(!supervisor.failed());
    drop(runtime);
    assert!(supervisor.failed());
}

#[test]
fn first_publication_must_be_confirmed_before_an_owner_settles() {
    let drive = Shared::new("drive".into());
    let report = |published| {
        drive.status.send_replace(DriveStatus::Owner {
            fence: 1,
            published,
        });
        drive.settle();
    };
    let mut settled = drive.settled.subscribe();
    report(false);
    assert!(!*settled.borrow());
    report(true);
    assert!(*settled.borrow_and_update());
    report(false);
    report(true);
    assert!(!settled.has_changed().unwrap());
    assert!(*settled.borrow());
}

#[test]
fn standby_startup_needs_a_route_or_a_confirmed_miss_with_candidates() {
    for (route, live) in [
        (RouteView::Published("peer"), None),
        (RouteView::Absent, Some([].as_slice())),
    ] {
        let standby = Shared::new("other".into());
        standby.settle_standby(RouteView::Unknown, Some(&[]));
        assert!(!*standby.settled.borrow());
        standby.settle_standby(RouteView::Absent, None);
        assert!(!*standby.settled.borrow());
        standby.settle_standby(route, live);
        assert!(*standby.settled.borrow());
    }
}
