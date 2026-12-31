mod repository_io;

use crate::blob::*;
use arc_swap::ArcSwapOption;
use async_trait::async_trait;
use mesh_cache_distributed::maintenance;
use mount_rs_core::storage::{BlockReconcileReport, BlockStore, copy_block_range};
use std::{
    borrow::Cow,
    collections::BTreeSet,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{Semaphore, mpsc},
    time::timeout,
};

#[derive(Default)]
pub struct CacheMetrics {
    pub local_hits: AtomicU64,
    pub peer_hits: AtomicU64,
    pub backing_fetches: AtomicU64,
    pub hit_bytes: AtomicU64,
    pub cache_errors: AtomicU64,
    pub maintenance_dropped: AtomicU64,
}
#[derive(Clone, Debug, Default)]
pub struct CacheMetricsSnapshot {
    pub local_hits: u64,
    pub peer_hits: u64,
    pub backing_fetches: u64,
    pub hit_bytes: u64,
    pub cache_errors: u64,
    pub maintenance_dropped: u64,
}
impl CacheMetrics {
    pub fn snapshot(&self) -> CacheMetricsSnapshot {
        CacheMetricsSnapshot {
            local_hits: self.local_hits.load(Ordering::Relaxed),
            peer_hits: self.peer_hits.load(Ordering::Relaxed),
            backing_fetches: self.backing_fetches.load(Ordering::Relaxed),
            hit_bytes: self.hit_bytes.load(Ordering::Relaxed),
            cache_errors: self.cache_errors.load(Ordering::Relaxed),
            maintenance_dropped: self.maintenance_dropped.load(Ordering::Relaxed),
        }
    }
    fn local_hit(&self, len: usize) {
        self.local_hits.fetch_add(1, Ordering::Relaxed);
        self.hit_bytes.fetch_add(len as u64, Ordering::Relaxed);
    }
}
// Keep a verified fetch borrowed until a cache tier accepts it. Once a
// tier needs ownership, later tiers reuse the same immutable allocation.
enum FillBytes<'a> {
    Borrowed(&'a [u8]),
    Shared(Arc<[u8]>),
}
impl FillBytes<'_> {
    fn len(&self) -> usize {
        match self {
            Self::Borrowed(bytes) => bytes.len(),
            Self::Shared(bytes) => bytes.len(),
        }
    }
    fn share(&mut self) -> Arc<[u8]> {
        match self {
            Self::Borrowed(bytes) => {
                let shared = Arc::<[u8]>::from(*bytes);
                *self = Self::Shared(shared.clone());
                shared
            }
            Self::Shared(bytes) => bytes.clone(),
        }
    }
}

struct Maintenance {
    scope: Arc<CacheScope>,
    id: BlockId,
    bytes: Arc<[u8]>,
    _reservation: Arc<PendingReservation>,
}
// All in-flight placements share this immutable context. Each task owns
// its Maintenance until both PUTs and the local advertisement finish.
struct Placer {
    discovery: Arc<dyn Discovery>,
    transport: Arc<dyn PeerTransport>,
    local: PeerId,
    policy: Arc<PeerPlacement>,
}

/// Operator-selected preferences for trusted peers. A peer can only be
/// preferred in partitions it is authorized to serve.
#[derive(Default)]
pub struct PeerPlacement {
    pub reads: Vec<(PeerId, std::collections::BTreeSet<String>)>,
    pub writes: Vec<(PeerId, std::collections::BTreeSet<String>)>,
    /// Limit optional remote copies to zero, one, or two. The local cache
    /// is still populated at zero.
    pub remote_copies: Option<usize>,
}

impl PeerPlacement {
    fn candidates<'a>(
        rules: &'a [(PeerId, std::collections::BTreeSet<String>)],
        scope: &'a CacheScope,
    ) -> impl Iterator<Item = PeerId> + 'a {
        rules
            .iter()
            .filter(move |(_, partitions)| partitions.contains(&scope.identity.partition))
            .map(|(peer, _)| peer.clone())
    }
}

impl Placer {
    fn targets(
        candidates: impl IntoIterator<Item = PeerId>,
        local: &PeerId,
    ) -> [Option<PeerId>; 2] {
        // Preserve the first two distinct non-local peers even when a
        // custom discovery returns duplicates or more than two choices.
        let mut peers = candidates.into_iter().filter(|peer| peer != local);
        let first = peers.next();
        let second = peers.find(|peer| Some(peer) != first.as_ref());
        [first, second]
    }

    async fn put(&self, item: &Maintenance, target: Option<PeerId>) {
        if let Some(peer) = target
            && self
                .transport
                .put_shared(&peer, &item.scope, &item.id, item.bytes.clone())
                .await
                .is_ok()
        {
            let _ = self
                .discovery
                .advertise_placement(&item.scope, &item.id, &peer)
                .await;
        }
    }

    async fn place(&self, item: &Maintenance) {
        let preferred = PeerPlacement::candidates(&self.policy.writes, &item.scope);
        let fallback = self.discovery.placement(&item.scope, &item.id);
        let [first, second] = Self::targets(preferred.chain(fallback), &self.local);
        let copies = self.policy.remote_copies.unwrap_or(2);
        let first = first.filter(|_| copies > 0);
        let second = second.filter(|_| copies > 1);
        let _ = tokio::join!(
            self.put(item, first),
            self.put(item, second),
            self.discovery
                .advertise_placement(&item.scope, &item.id, &self.local)
        );
    }
}
type Advertisement = (Arc<CacheScope>, BlockId);

impl maintenance::Handler for Placer {
    type Work = Maintenance;
    type Hint = Advertisement;

    async fn place(&self, item: Maintenance) {
        Placer::place(self, &item).await;
    }

    async fn advertise(&self, hints: &[Advertisement]) {
        let _ = self.discovery.advertise_batch(hints, &self.local).await;
    }

    async fn heartbeat(&self) {
        let _ = self.discovery.heartbeat(&self.local).await;
    }
}

/// Bounded placement workers and miss budget shared by all server drives.
pub struct DistributedRuntime {
    discovery: Arc<dyn Discovery>,
    read_source: Option<ReadSource>,
    transport: Arc<dyn PeerTransport>,
    local: PeerId,
    config: DistributedConfig,
    policy: Arc<PeerPlacement>,
    queue: mpsc::Sender<Maintenance>,
    advertisements: mpsc::Sender<Advertisement>,
    advertisement_period: Option<Duration>,
    // Active I/O budget. Same-key followers wait in their own flight.
    misses: Semaphore,
    flights: crate::blob::flights::Flights,
    stopping: AtomicBool,
    stop: tokio::sync::watch::Sender<bool>,
    worker: tokio::task::JoinHandle<()>,
}
impl DistributedRuntime {
    pub fn new(
        discovery: Arc<dyn Discovery>,
        transport: Arc<dyn PeerTransport>,
        local: PeerId,
        config: DistributedConfig,
    ) -> Result<Arc<Self>> {
        Self::new_with_placement(
            discovery,
            transport,
            local,
            config,
            PeerPlacement::default(),
        )
    }

    pub fn new_with_placement(
        discovery: Arc<dyn Discovery>,
        transport: Arc<dyn PeerTransport>,
        local: PeerId,
        config: DistributedConfig,
        policy: PeerPlacement,
    ) -> Result<Arc<Self>> {
        if config.maintenance_capacity == 0
            || config.maintenance_capacity > 4096
            || config.placement_concurrency == 0
            || config.placement_concurrency > 32
            || config.hedge_delay > Duration::from_secs(30)
            || config.max_inflight_misses == 0
            || config.max_inflight_misses > 1024
            || config.max_peer_queries == 0
            || config.max_peer_queries > 256
            || config.deadline.is_zero()
            || policy.remote_copies.is_some_and(|copies| copies > 2)
        {
            return Err(error());
        }
        let (queue, receiver) = mpsc::channel::<Maintenance>(config.maintenance_capacity);
        let (advertisements, hints) = mpsc::channel::<Advertisement>(config.maintenance_capacity);
        let advertisement_period = discovery.advertisement_refresh_interval();
        let (stop, stopped) = tokio::sync::watch::channel(false);
        let policy = Arc::new(policy);
        let placer = Arc::new(Placer {
            discovery: discovery.clone(),
            transport: transport.clone(),
            local: local.clone(),
            policy: policy.clone(),
        });
        let schedule = maintenance::Schedule {
            concurrency: config.placement_concurrency,
            batch_size: discovery.advertisement_batch_size(),
            heartbeat_period: discovery
                .heartbeat_interval()
                .max(Duration::from_millis(100)),
            deadline: config.deadline,
        };
        let read_source = discovery.clone().read_source();
        // Keep a receiver until maintenance has released its queues. Every
        // shutdown caller can wait on closed(), even if a previous wait was
        // cancelled or maintenance drops its own stop receiver early.
        let running = stopped.clone();
        let worker = tokio::spawn(async move {
            maintenance::run(placer, receiver, hints, stopped, schedule).await;
            drop(running);
        });
        Ok(Arc::new(Self {
            read_source,
            discovery,
            transport,
            local,
            misses: Semaphore::new(config.max_inflight_misses),
            flights: crate::blob::flights::Flights::new(config.max_inflight_misses),
            config,
            policy,
            queue,
            advertisements,
            advertisement_period,
            stopping: AtomicBool::new(false),
            stop,
            worker,
        }))
    }
    fn touch(&self, cache: &LocalCache, scope: &Arc<CacheScope>, id: &BlockId, key: &CacheKey) {
        if self.stopping.load(Ordering::Acquire) || id.0.len() > 1024 {
            return;
        }
        if let Some(period) = self.advertisement_period
            && cache.should_advertise_key(key, period)
        {
            let _ = self.advertisements.try_send((scope.clone(), id.clone()));
        }
    }
    fn enqueue(
        &self,
        cache: &LocalCache,
        scope: &Arc<CacheScope>,
        id: &BlockId,
        bytes: &mut FillBytes<'_>,
        metrics: &CacheMetrics,
    ) {
        if self.stopping.load(Ordering::Acquire) {
            return;
        }
        let Some(reservation) = cache.reserve_pending(bytes.len()) else {
            metrics.maintenance_dropped.fetch_add(1, Ordering::Relaxed);
            return;
        };
        let Ok(slot) = self.queue.try_reserve() else {
            metrics.maintenance_dropped.fetch_add(1, Ordering::Relaxed);
            return;
        };
        if !self.stopping.load(Ordering::Acquire) {
            slot.send(Maintenance {
                scope: scope.clone(),
                id: id.clone(),
                bytes: bytes.share(),
                _reservation: Arc::new(reservation),
            });
        }
    }
    fn enqueue_reserved(
        &self,
        scope: Arc<CacheScope>,
        id: BlockId,
        bytes: Arc<[u8]>,
        reservation: Arc<PendingReservation>,
        metrics: &CacheMetrics,
    ) {
        if self.stopping.load(Ordering::Acquire) {
            return;
        }
        if self
            .queue
            .try_send(Maintenance {
                scope,
                id,
                bytes,
                _reservation: reservation,
            })
            .is_err()
        {
            metrics.maintenance_dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
    pub async fn shutdown(&self) {
        self.stopping.store(true, Ordering::Release);
        let _ = self.stop.send(true);
        let wait = self.config.deadline.saturating_add(Duration::from_secs(1));
        if timeout(wait, self.stop.closed()).await.is_err() {
            self.worker.abort();
            self.stop.closed().await;
        }
    }
}
impl Drop for DistributedRuntime {
    fn drop(&mut self) {
        let _ = self.stop.send(true);
        self.worker.abort();
    }
}
#[derive(Clone)]
struct PendingBlob {
    scope: Arc<CacheScope>,
    id: BlockId,
    bytes: Arc<[u8]>,
    _reservation: Arc<PendingReservation>,
}
pub struct CachedBlockStore {
    backing: Arc<dyn BlockStore>,
    cache: Arc<LocalCache>,
    identity: ScopeIdentity,
    policy: IntegrityPolicy,
    /// Read on every get and put; replaced whole on activate and deactivate.
    scope: ArcSwapOption<(Arc<CacheScope>, CacheKey)>,
    distributed: Option<Arc<DistributedRuntime>>,
    metrics: Arc<CacheMetrics>,
    pending: crate::blob::pending::PendingList<PendingBlob>,
    /// Drain puts, cold fetches and flushes before reclaiming backing
    /// blocks. RAM and local disk hits stay outside this gate.
    publication: mount_rs_core::drain_gate::DrainGate,
    /// A verified repository can publish successful immutable PUTs immediately
    /// if its backing acknowledges them only after the persistence barrier.
    barrier_on_put: bool,
    /// Puts between entry and return, cancelled ones excluded.
    inflight: AtomicUsize,
    /// Counts puts as they enter, after `inflight` has counted them.
    put_gen: AtomicU64,
    /// The highest contiguous generation covered by successful barriers.
    flushed_gen: AtomicU64,
}
/// Counts one put in `inflight` until it returns or is cancelled.
struct InflightPut<'a> {
    inflight: &'a AtomicUsize,
    generation: u64,
    _publication: mount_rs_core::drain_gate::DrainShared<'a>,
}
impl Drop for InflightPut<'_> {
    fn drop(&mut self) {
        self.inflight.fetch_sub(1, Ordering::SeqCst);
    }
}
// The three read callbacks share this borrowed context. A spawned
// attempt takes ownership of just its transport, scope, block and peer.
struct PeerRead<'a> {
    store: &'a CachedBlockStore,
    d: &'a DistributedRuntime,
    scope: &'a Arc<CacheScope>,
    id: &'a BlockId,
}
impl<'a> PeerRead<'a> {
    fn keys(&self) -> (&CacheScope, &BlockId, &PeerId) {
        (self.scope, self.id, &self.d.local)
    }
    fn launch<P: std::borrow::Borrow<PeerId> + Send + 'static>(
        &self,
        peer: P,
    ) -> impl Future<Output = Result<Option<bytes::Bytes>>> + Send + use<P> {
        let transport = self.d.transport.clone();
        let scope = self.scope.clone();
        let id = self.id.clone();
        async move { transport.get_shared(peer.borrow(), &scope, &id).await }
    }
    fn valid(&self, bytes: &bytes::Bytes) -> bool {
        bytes.len() <= self.store.cache.max_blob_bytes()
            && self.store.policy.verify(self.id, bytes).is_ok()
    }
    fn fault(&self) {
        self.store
            .metrics
            .cache_errors
            .fetch_add(1, Ordering::Relaxed);
    }
    fn try_peers<P: std::borrow::Borrow<PeerId> + Send + 'static>(
        &self,
        deadline: tokio::time::Instant,
        peers: impl IntoIterator<Item = P>,
    ) -> impl std::future::Future<
        Output = std::result::Result<
            Option<bytes::Bytes>,
            mesh_cache_distributed::read::ReadTimeout,
        >,
    > {
        use mesh_cache_distributed::read::get_from_peers;
        let d = self.d;
        let limits = mesh_cache_distributed::read::ReadLimits {
            deadline,
            hedge_after: d.config.hedge_delay.min(d.config.deadline / 4),
            max_attempts: d.config.max_peer_queries,
        };
        get_from_peers(
            peers,
            limits,
            move |peer| self.launch(peer),
            move |bytes| self.valid(bytes),
            move |_| self.fault(),
        )
    }
    async fn run(self) -> Option<bytes::Bytes> {
        use mesh_cache_distributed::read::unique;
        use tokio::time::{Instant, timeout_at};

        let d = self.d;
        let deadline = Instant::now().checked_add(d.config.deadline)?;
        if Instant::now() >= deadline {
            return None;
        }
        if !d.policy.reads.is_empty() {
            let peers = unique(
                PeerPlacement::candidates(&d.policy.reads, self.scope).collect(),
                &d.local,
                d.config.max_peer_queries,
            );
            if !peers.is_empty() {
                let remaining = d.config.max_peer_queries - peers.len();
                let preferred_until = if remaining == 0 {
                    deadline
                } else {
                    deadline.min(Instant::now() + d.config.deadline / 2)
                };
                if let Ok(Some(bytes)) =
                    self.try_peers(preferred_until, peers.iter().cloned()).await
                {
                    return Some(bytes);
                }
                if remaining == 0 {
                    return None;
                }
                let discovered = timeout_at(deadline, d.discovery.locate(self.scope, self.id))
                    .await
                    .ok()?
                    .ok()?;
                let fallback = discovered
                    .into_iter()
                    .filter(|peer| !peers.contains(peer))
                    .collect();
                return self
                    .try_peers(deadline, unique(fallback, &d.local, remaining))
                    .await
                    .ok()
                    .flatten();
            }
        }
        if let Some(source) = &d.read_source {
            if let Some(peer) = source.only_remote(&d.local) {
                return self
                    .try_peers(deadline, std::iter::once(peer))
                    .await
                    .ok()
                    .flatten();
            }
            let mut peers = timeout_at(deadline, source.for_read(|| self.keys()))
                .await
                .ok()?;
            return self.try_peers(deadline, &mut peers).await.ok().flatten();
        }
        let peers = timeout_at(deadline, d.discovery.locate(self.scope, self.id))
            .await
            .ok()?
            .ok()?;
        self.try_peers(deadline, unique(peers, &d.local, d.config.max_peer_queries))
            .await
            .ok()
            .flatten()
    }
}

impl CachedBlockStore {
    pub fn new(
        backing: Arc<dyn BlockStore>,
        cache: Arc<LocalCache>,
        identity: ScopeIdentity,
        policy: IntegrityPolicy,
    ) -> Self {
        Self {
            backing,
            cache,
            identity,
            policy,
            scope: ArcSwapOption::empty(),
            distributed: None,
            metrics: Arc::new(CacheMetrics::default()),
            pending: crate::blob::pending::PendingList::new(),
            publication: Default::default(),
            barrier_on_put: false,
            inflight: AtomicUsize::new(0),
            put_gen: AtomicU64::new(0),
            flushed_gen: AtomicU64::new(0),
        }
    }
    pub fn with_runtime(mut self, runtime: Arc<DistributedRuntime>) -> Self {
        self.distributed = Some(runtime);
        self
    }
    pub fn with_distributed(
        self,
        discovery: Arc<dyn Discovery>,
        transport: Arc<dyn PeerTransport>,
        local: PeerId,
        config: DistributedConfig,
    ) -> Result<Self> {
        Ok(self.with_runtime(DistributedRuntime::new(
            discovery, transport, local, config,
        )?))
    }
    pub fn metrics(&self) -> Arc<CacheMetrics> {
        self.metrics.clone()
    }
    /// Whether some put may not be covered by a completed flush. While it
    /// is, a read must not fill the local or peer cache: the bytes it read
    /// may belong to a block no barrier has covered.
    ///
    /// `flushed_gen` is read first. It never exceeds `put_gen`, and both
    /// only grow, so finding them equal in this order means they were equal
    /// at the moment `put_gen` was read; the other order could pair a newer
    /// `flushed_gen` with a `put_gen` that has since moved on.
    fn dirty(&self) -> bool {
        let flushed = self.flushed_gen.load(Ordering::SeqCst);
        self.put_gen.load(Ordering::SeqCst) != flushed
    }
    async fn begin_put(&self) -> InflightPut<'_> {
        // The provider may make a put visible before acknowledging it.
        // A delete in that gap must also cover the late cache publication.
        let publication = self.publication.read().await;
        // In flight first, then counted: a flush that reads a `put_gen`
        // including this put and then sees nothing in flight knows this put
        // has returned. The guard also leaves on cancellation, after which
        // the count it added keeps the store dirty until a later flush.
        self.inflight.fetch_add(1, Ordering::SeqCst);
        InflightPut {
            inflight: &self.inflight,
            generation: self.put_gen.fetch_add(1, Ordering::SeqCst),
            _publication: publication,
        }
    }
    fn complete_put(&self, put: InflightPut<'_>) {
        if self.barrier_on_put {
            // Never skip an earlier cancelled, failed or still running PUT.
            // An out-of-order completion leaves the miss path conservative
            // until a normal explicit flush covers the gap.
            let _ = self.flushed_gen.compare_exchange(
                put.generation,
                put.generation.wrapping_add(1),
                Ordering::SeqCst,
                Ordering::SeqCst,
            );
        }
    }
    fn stage_pending(&self, id: &BlockId, bytes: &[u8]) {
        if let Some(scope) = self.current()
            && let Some(reservation) = self.cache.reserve_pending(bytes.len())
            && self.policy.verify(id, bytes).is_ok()
        {
            let blob = PendingBlob {
                scope,
                id: id.clone(),
                bytes: Arc::from(bytes),
                _reservation: Arc::new(reservation),
            };
            if self.barrier_on_put {
                self.publish_blob(blob);
            } else {
                self.pending.push(blob);
            }
        }
    }
    fn publish_blob(&self, blob: PendingBlob) {
        if self
            .current()
            .is_some_and(|s| s.backing == blob.scope.backing)
        {
            self.fill(
                &blob.scope,
                &blob.id,
                &mut FillBytes::Shared(blob.bytes.clone()),
                Some(blob._reservation.clone()),
            );
            if let Some(d) = &self.distributed {
                d.enqueue_reserved(
                    blob.scope,
                    blob.id,
                    blob.bytes,
                    blob._reservation,
                    &self.metrics,
                );
            }
        }
    }
    fn current(&self) -> Option<Arc<CacheScope>> {
        self.current_hashed().map(|(scope, _)| scope)
    }
    fn current_hashed(&self) -> Option<(Arc<CacheScope>, CacheKey)> {
        self.scope.load().as_deref().cloned()
    }
    fn activate(&self, backing: ConcurrentBackingId) -> Result<()> {
        if self.identity.drive.starts_with(repository::TAG) {
            return Err(error());
        }
        self.activate_verified(backing)
    }
    fn activate_verified(&self, backing: ConcurrentBackingId) -> Result<()> {
        if [
            &self.identity.cluster,
            &self.identity.partition,
            &self.identity.drive,
        ]
        .iter()
        .any(|v| v.is_empty() || v.len() > 256)
        {
            return Err(error());
        }
        if self
            .scope
            .load()
            .as_ref()
            .is_some_and(|active| active.0.backing == backing)
        {
            return Ok(());
        }
        let scope = Arc::new(CacheScope {
            identity: self.identity.clone(),
            backing,
        });
        // Registrations are counted, and every scope stored here carries one
        // that is released when it is swapped out, whoever swaps it.
        self.cache
            .register_verified_scope((*scope).clone(), self.policy)?;
        let fingerprint = LocalCache::scope_hash(&scope);
        if let Some(previous) = self.scope.swap(Some(Arc::new((scope, fingerprint)))) {
            self.cache.unregister_scope(&previous.0);
        }
        Ok(())
    }
    fn deactivate(&self) {
        if let Some(previous) = self.scope.swap(None) {
            self.cache.unregister_scope(&previous.0);
        }
        self.pending.clear();
    }
    async fn flush_covering<T>(
        &self,
        barrier: impl std::future::Future<Output = Result<T>>,
    ) -> Result<T> {
        // A flush does not wait for puts and puts do not wait for it. The
        // count is read before the in-flight number: every put counted in
        // `covered` entered `inflight` first, so if none is in flight now,
        // each of them has returned and the barrier below covers it. If one
        // is, this flush proves nothing about the count and leaves the store
        // dirty for a later flush to clear.
        let covered = self.put_gen.load(Ordering::SeqCst);
        let quiet = self.inflight.load(Ordering::SeqCst) == 0;
        // Take the batch before the barrier: a block is queued only after
        // its backing put returned, so everything taken here is covered, and
        // puts that finish later wait for a later flush. Flushes may overlap
        // each other, here and in the cache fills below: a block's id is
        // checked against its bytes before it is queued, so the same id
        // always carries the same bytes.
        let _publication = self.publication.read().await;
        let pending = self.pending.take();
        let completed = barrier.await?;
        if quiet {
            self.flushed_gen.fetch_max(covered, Ordering::SeqCst);
        }
        for blob in pending {
            self.publish_blob(blob);
        }
        Ok(completed)
    }
    async fn disk_get(&self, key: &CacheKey, id: &BlockId) -> Option<Vec<u8>> {
        let read = self.cache.disk_read(*key)?;
        let deadline = self
            .distributed
            .as_ref()
            .map(|d| d.config.deadline)
            .unwrap_or(Duration::from_millis(500));
        timeout(deadline, self.cache.read_async(read, id, self.policy, None))
            .await
            .ok()?
            .ok()
            .flatten()
    }
    fn fill(
        &self,
        scope: &Arc<CacheScope>,
        id: &BlockId,
        bytes: &mut FillBytes<'_>,
        reservation: Option<Arc<PendingReservation>>,
    ) {
        if bytes.len() > self.cache.max_blob_bytes() {
            return;
        }
        if self.cache.fits_in_memory(bytes.len())
            && self
                .cache
                .insert_memory_shared(scope, id, bytes.share(), self.policy)
                .is_err()
        {
            self.metrics.cache_errors.fetch_add(1, Ordering::Relaxed);
            return;
        }
        if !self.cache.fits_on_disk(bytes.len()) {
            return;
        }
        // Optional disk copies never delay backing acknowledgement. Both payload and
        // non-cancellable worker remain charged until the blocking closure finishes.
        let Ok(permit) = self.cache.io_permits.clone().try_acquire_owned() else {
            self.metrics
                .maintenance_dropped
                .fetch_add(1, Ordering::Relaxed);
            return;
        };
        let reservation =
            reservation.or_else(|| self.cache.reserve_pending(bytes.len()).map(Arc::new));
        let Some(reservation) = reservation else {
            self.metrics
                .maintenance_dropped
                .fetch_add(1, Ordering::Relaxed);
            return;
        };
        let epoch = self.cache.fill_epoch();
        let bytes = bytes.share();
        let cache = self.cache.clone();
        let scope = scope.clone();
        let id = id.clone();
        let policy = self.policy;
        let metrics = self.metrics.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let _reservation = reservation;
            if cache
                .insert_if_current(&scope, &id, bytes, policy, Some(epoch))
                .is_err()
            {
                metrics.cache_errors.fetch_add(1, Ordering::Relaxed);
            }
        });
    }
    fn memory_hit(
        &self,
        scope: &Arc<CacheScope>,
        id: &BlockId,
        key: &CacheKey,
    ) -> Option<Arc<[u8]>> {
        let bytes = self.cache.get_memory_shared_hashed(key)?;
        // Count the full immutable block even when the caller only wants a range.
        self.metrics.local_hit(bytes.len());
        if let Some(d) = &self.distributed {
            d.touch(&self.cache, scope, id, key);
        }
        Some(bytes)
    }

    async fn read_miss<T>(
        &self,
        scope: Arc<CacheScope>,
        key: CacheKey,
        id: &BlockId,
        read: impl FnOnce(Cow<'_, [u8]>) -> Result<T>,
    ) -> Result<T> {
        if let Some(d) = &self.distributed {
            loop {
                // An unpolled follower must never reserve a future I/O slot
                // ahead of an unrelated reader, even if every slot is busy.
                let flight = d.flights.join(key);
                let turn = match &flight {
                    Some(flight) => match flight.turn().try_lock() {
                        Some(turn) => Some(turn),
                        None => match flight.turn().lock().await {
                            Some(turn) => Some(turn),
                            None => {
                                // A completed flight woke all followers. The
                                // block may already have been evicted again.
                                if let Some(bytes) = self.memory_hit(&scope, id, &key) {
                                    return read(Cow::Borrowed(&bytes));
                                }
                                continue;
                            }
                        },
                    },
                    None => None,
                };
                let finish = |known_resident: bool| {
                    if let (Some(flight), Some(turn)) = (&flight, turn) {
                        turn.finish(
                            || {
                                known_resident
                                    || self.cache.get_memory_shared_hashed(&key).is_some()
                            },
                            || flight.retire(),
                        );
                    }
                };
                // A delayed first poll or previous reader can fill RAM
                // before we need any I/O credit.
                if let Some(bytes) = self.memory_hit(&scope, id, &key) {
                    finish(true);
                    return read(Cow::Borrowed(&bytes));
                }
                // Include table overflow and retries after a failed,
                // cancelled or deliberately uncached fetch.
                let permit = match d.misses.try_acquire() {
                    Ok(permit) => permit,
                    Err(_) => {
                        let permit = d.misses.acquire().await.map_err(|_| error())?;
                        if let Some(bytes) = self.memory_hit(&scope, id, &key) {
                            drop(permit);
                            finish(true);
                            return read(Cow::Borrowed(&bytes));
                        }
                        permit
                    }
                };
                let result = self.fetch(&scope, id, &key, read).await;
                drop(permit);
                finish(false);
                return result;
            }
        } else {
            // get() probes RAM when the future is created. It may not be
            // polled until another caller has populated the cache.
            if let Some(bytes) = self.memory_hit(&scope, id, &key) {
                return read(Cow::Borrowed(&bytes));
            }
            self.fetch(&scope, id, &key, read).await
        }
    }

    fn peer_read<'a>(
        &'a self,
        d: &'a DistributedRuntime,
        scope: &'a Arc<CacheScope>,
        id: &'a BlockId,
    ) -> impl Future<Output = Option<bytes::Bytes>> + 'a {
        PeerRead {
            store: self,
            d,
            scope,
            id,
        }
        .run()
    }

    async fn fetch<T>(
        &self,
        scope: &Arc<CacheScope>,
        id: &BlockId,
        key: &CacheKey,
        read: impl FnOnce(Cow<'_, [u8]>) -> Result<T>,
    ) -> Result<T> {
        if let Some(bytes) = self.disk_get(key, id).await {
            self.metrics.local_hit(bytes.len());
            if let Some(d) = &self.distributed {
                d.touch(&self.cache, scope, id, key);
            }
            return read(Cow::Owned(bytes));
        }
        if self.dirty() {
            self.metrics.backing_fetches.fetch_add(1, Ordering::Relaxed);
            return read(Cow::Owned(self.backing.get(id).await?));
        }
        let _publication = self.publication.read().await;
        if let Some(d) = &self.distributed
            && let Some(bytes) = self.peer_read(d, scope, id).await
        {
            self.metrics.peer_hits.fetch_add(1, Ordering::Relaxed);
            self.metrics
                .hit_bytes
                .fetch_add(bytes.len() as u64, Ordering::Relaxed);
            self.fill(scope, id, &mut FillBytes::Borrowed(&bytes), None);
            d.touch(&self.cache, scope, id, key);
            // Keep the verified transfer charged until the synchronous
            // read finishes. A range only copies the requested slice.
            return read(Cow::Borrowed(&bytes));
        }
        self.metrics.backing_fetches.fetch_add(1, Ordering::Relaxed);
        let bytes = self.backing.get(id).await?;
        self.policy.verify(id, &bytes)?;
        if !self.dirty() && bytes.len() <= self.cache.max_blob_bytes() {
            let mut fill = FillBytes::Borrowed(&bytes);
            self.fill(scope, id, &mut fill, None);
            if let Some(d) = &self.distributed {
                d.enqueue(&self.cache, scope, id, &mut fill, &self.metrics);
            }
        }
        read(Cow::Owned(bytes))
    }
}
impl Drop for CachedBlockStore {
    fn drop(&mut self) {
        self.deactivate();
    }
}
#[async_trait]
impl BlockStore for CachedBlockStore {
    fn repository_id(&self) -> Option<&str> {
        self.backing.repository_id()
    }

    fn uses_sha256_block_ids(&self) -> bool {
        self.backing.uses_sha256_block_ids()
    }
    fn namespace_writeback(&self) -> Option<&dyn mount_rs_core::storage::NamespaceWriteback> {
        self.backing.namespace_writeback()
    }
    fn durable(&self) -> bool {
        self.backing.durable()
    }
    async fn prepare_concurrent_backing(&self) -> Result<ConcurrentBackingId> {
        match self.backing.prepare_concurrent_backing().await {
            Ok(id) => {
                if self.activate(id).is_err() {
                    self.metrics.cache_errors.fetch_add(1, Ordering::Relaxed);
                    self.deactivate();
                }
                Ok(id)
            }
            Err(e) => {
                self.deactivate();
                Err(e)
            }
        }
    }
    async fn verify_concurrent_backing(&self, expected: ConcurrentBackingId) -> Result<()> {
        match self.backing.verify_concurrent_backing(expected).await {
            Ok(()) => {
                if self.activate(expected).is_err() {
                    self.metrics.cache_errors.fetch_add(1, Ordering::Relaxed);
                    self.deactivate();
                }
                Ok(())
            }
            Err(e) => {
                self.deactivate();
                Err(e)
            }
        }
    }
    async fn get_for_migration(&self, id: &BlockId) -> Result<Vec<u8>> {
        self.backing.get_for_migration(id).await
    }
    async fn put(&self, bytes: &[u8]) -> Result<BlockId> {
        let inflight = self.begin_put().await;
        let id = self.backing.put(bytes).await?;
        self.stage_pending(&id, bytes);
        self.complete_put(inflight);
        Ok(id)
    }
    fn get<'life0, 'life1, 'async_trait>(
        &'life0 self,
        id: &'life1 BlockId,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        let Some((scope, fingerprint)) = self.current_hashed() else {
            return self.backing.get(id);
        };
        let key = LocalCache::key_hashed(&fingerprint, id);
        if let Some(bytes) = self.memory_hit(&scope, id, &key) {
            return Box::pin(std::future::ready(Ok(bytes.to_vec())));
        }
        Box::pin(self.read_miss(scope, key, id, |bytes| Ok(bytes.into_owned())))
    }

    async fn read_into(&self, id: &BlockId, offset: usize, buffer: &mut [u8]) -> Result<()> {
        let Some((scope, fingerprint)) = self.current_hashed() else {
            let bytes = self.backing.get(id).await?;
            return copy_block_range(&bytes, offset, buffer);
        };
        let key = LocalCache::key_hashed(&fingerprint, id);
        if let Some(bytes) = self.memory_hit(&scope, id, &key) {
            return copy_block_range(&bytes, offset, buffer);
        }
        // Keep the disk, peer and backing futures out of the RAM-hit allocation.
        Box::pin(self.read_miss(scope, key, id, |bytes| {
            copy_block_range(&bytes, offset, buffer)
        }))
        .await
    }
    async fn flush(&self) -> Result<()> {
        self.flush_covering(self.backing.flush()).await
    }
    async fn delete(&self, id: &BlockId) -> Result<()> {
        // First make local invalidation restart-safe. If the provider fails
        // or this future is cancelled, a cold miss can still fetch its bytes.
        let _publication = self.publication.write().await;
        self.pending.retain(|b| &b.id != id);
        if let Some(scope) = self.current() {
            let permit = self.cache.io_permit().await?;
            let cache = self.cache.clone();
            let id = id.clone();
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                cache.invalidate(&scope, &id)
            })
            .await
            .map_err(|_| error())??;
        }
        self.backing.delete(id).await
    }
    async fn reconcile(
        &self,
        live: &BTreeSet<BlockId>,
        grace: Duration,
    ) -> Result<BlockReconcileReport> {
        let _publication = self.publication.write().await;
        self.pending.retain(|b| live.contains(&b.id));
        if let Some(scope) = self.current() {
            let permit = self.cache.io_permit().await?;
            let cache = self.cache.clone();
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                cache.invalidate_scope(&scope)
            })
            .await
            .map_err(|_| error())??;
        }
        self.backing.reconcile(live, grace).await
    }
}

#[cfg(all(test, unix))]
mod tests {
    mod hybrid;
    mod indexed_reads;

    use super::*;
    use std::collections::BTreeMap;
    use std::sync::Mutex;
    struct Backing {
        bytes: Mutex<BTreeMap<BlockId, Vec<u8>>>,
        gets: AtomicU64,
        flushes: AtomicU64,
        fail_flush: AtomicBool,
        barrier_on_put: bool,
    }
    impl Backing {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                bytes: Mutex::new(BTreeMap::new()),
                gets: AtomicU64::new(0),
                flushes: AtomicU64::new(0),
                fail_flush: AtomicBool::new(false),
                barrier_on_put: false,
            })
        }
    }
    #[async_trait]
    impl BlockStore for Backing {
        fn put_includes_flush_barrier(&self) -> bool {
            self.barrier_on_put
        }
        fn durable(&self) -> bool {
            true
        }
        async fn prepare_concurrent_backing(&self) -> Result<ConcurrentBackingId> {
            ConcurrentBackingId::from_bytes([1; 16])
        }
        async fn verify_concurrent_backing(&self, id: ConcurrentBackingId) -> Result<()> {
            if id.as_bytes() == [1; 16] {
                Ok(())
            } else {
                Err(error())
            }
        }
        async fn put(&self, b: &[u8]) -> Result<BlockId> {
            let id = BlockId(format!("b{}", hex::encode(Sha256::digest(b))));
            self.bytes.lock().unwrap().insert(id.clone(), b.to_vec());
            Ok(id)
        }
        async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
            self.gets.fetch_add(1, Ordering::Relaxed);
            tokio::time::sleep(Duration::from_millis(10)).await;
            self.bytes
                .lock()
                .unwrap()
                .get(id)
                .cloned()
                .ok_or_else(error)
        }
        async fn get_for_migration(&self, id: &BlockId) -> Result<Vec<u8>> {
            self.get(id).await
        }
        async fn flush(&self) -> Result<()> {
            self.flushes.fetch_add(1, Ordering::Relaxed);
            if self.fail_flush.load(Ordering::Relaxed) {
                Err(error())
            } else {
                Ok(())
            }
        }
        async fn delete(&self, id: &BlockId) -> Result<()> {
            self.bytes.lock().unwrap().remove(id);
            Ok(())
        }
    }
    fn fixture(
        backing: Arc<Backing>,
    ) -> (tempfile::TempDir, Arc<LocalCache>, Arc<CachedBlockStore>) {
        fixture_with_memory(backing, 8192)
    }
    fn fixture_with_memory(
        backing: Arc<Backing>,
        memory_bytes: usize,
    ) -> (tempfile::TempDir, Arc<LocalCache>, Arc<CachedBlockStore>) {
        let dir = tempfile::tempdir().unwrap();
        let cache = LocalCache::new(LocalCacheConfig {
            directory: dir.path().join("cache"),
            memory_bytes,
            disk_bytes: 16384,
            max_entries: 128,
            max_blob_bytes: 4096,
        })
        .unwrap();
        let store = Arc::new(CachedBlockStore::new(
            backing,
            cache.clone(),
            ScopeIdentity {
                cluster: "test".into(),
                partition: "p".into(),
                drive: "d".into(),
            },
            IntegrityPolicy::Sha256Prefixed,
        ));
        (dir, cache, store)
    }
    #[test]
    fn admitted_tiers_share_the_first_owned_copy() {
        let mut fill = FillBytes::Borrowed(b"payload");
        let first = fill.share();
        assert_eq!(&first[..], b"payload");
        assert!(Arc::ptr_eq(&first, &fill.share()));
    }

    #[tokio::test]
    async fn repository_cache_respects_the_backings_publication_boundary() {
        for ready in [false, true] {
            let mut backing = Backing::new();
            Arc::get_mut(&mut backing).unwrap().barrier_on_put = ready;
            let (_dir, cache, ordinary) = fixture(backing.clone());
            let repo = crate::blob::RepositoryCache::open(
                backing.clone(),
                cache,
                CacheScope {
                    identity: ordinary.identity.clone(),
                    backing: ConcurrentBackingId::from_bytes([1; 16]).unwrap(),
                },
                IntegrityPolicy::Sha256Prefixed,
                None,
            )
            .await
            .unwrap();
            assert_eq!(repo.put_includes_flush_barrier(), ready);
            assert!(!ordinary.put_includes_flush_barrier());
            let id = repo.put(b"durable payload").await.unwrap();
            assert_eq!(repo.get(&id).await.unwrap(), b"durable payload");
            assert_eq!(backing.gets.load(Ordering::Relaxed), u64::from(!ready));
            assert_eq!(backing.flushes.load(Ordering::Relaxed), 0);
            // A successful PUT must never suppress a later explicit fsync error.
            backing.fail_flush.store(true, Ordering::Relaxed);
            assert!(repo.flush().await.is_err());
            assert_eq!(backing.flushes.load(Ordering::Relaxed), 1);
            let expected = ConcurrentBackingId::from_bytes([1; 16]).unwrap();
            let sibling = repo.clone();
            assert!(repo.flush_for_commit(Some(expected)).await.is_err());
            assert_eq!(backing.flushes.load(Ordering::Relaxed), 2);
            // Either the flush or its identity check may have failed. A
            // sibling with a warm entry must no longer serve that scope.
            assert!(sibling.get(&id).await.is_err());
        }
    }

    #[tokio::test]
    async fn immediate_receipt_does_not_clear_a_cancelled_or_inflight_put() {
        let mut backing = Backing::new();
        Arc::get_mut(&mut backing).unwrap().barrier_on_put = true;
        let (_dir, _, mut store) = fixture(backing);
        let store = Arc::get_mut(&mut store).unwrap();
        store.identity.drive = format!("{}test", repository::TAG);
        store
            .bind_repository(ConcurrentBackingId::from_bytes([1; 16]).unwrap())
            .await
            .unwrap();
        let unfinished = store.begin_put().await;
        store.put(b"later").await.unwrap();
        assert!(store.dirty());
        drop(unfinished);
        store.put(b"after cancel").await.unwrap();
        assert!(store.dirty());
        store.flush().await.unwrap();
        store.put(b"last").await.unwrap();
        assert!(!store.dirty());
    }

    #[tokio::test]
    async fn disk_only_fills_take_ownership_only_after_reserving_space() {
        let backing = Backing::new();
        let (_dir, cache, store) = fixture_with_memory(backing.clone(), 0);
        store.prepare_concurrent_backing().await.unwrap();
        let scope = store.current().unwrap();
        // The largest block fits on disk but cannot fit in the pending
        // budget together with the bookkeeping overhead.
        let payload = [7; 4096];
        let id = backing.put(&payload).await.unwrap();
        let mut fill = FillBytes::Borrowed(&payload);
        store.fill(&scope, &id, &mut fill, None);
        assert!(matches!(fill, FillBytes::Borrowed(_)));
        assert_eq!(store.metrics.snapshot().maintenance_dropped, 1);
        assert_eq!(cache.usage(), (0, 0, 0));

        let short = &payload[..1024];
        let id = backing.put(short).await.unwrap();
        let mut fill = FillBytes::Borrowed(short);
        store.fill(&scope, &id, &mut fill, None);
        assert!(matches!(fill, FillBytes::Shared(_)));
        let _all = cache
            .io_permits
            .clone()
            .acquire_many_owned(8)
            .await
            .unwrap();
        assert_eq!(store.metrics.snapshot().maintenance_dropped, 1);
        assert_eq!(
            cache.usage(),
            (
                0,
                short.len() + crate::disk_cache::records::RECORD_HEADER,
                1
            )
        );
        assert_eq!(cache.get_disk(&scope, &id, store.policy).unwrap(), short);
    }

    #[tokio::test]
    async fn unindexed_miss_reaches_backing_on_first_poll_even_with_no_disk_permits() {
        let backing = Backing::new();
        let id = backing.put(b"payload").await.unwrap();
        let (_dir, cache, store) = fixture(backing.clone());
        store.prepare_concurrent_backing().await.unwrap();
        let all = cache
            .io_permits
            .clone()
            .acquire_many_owned(cache.io_permits.available_permits().try_into().unwrap())
            .await
            .unwrap();
        let mut result = store.get(&id);
        // Backing::get counts a read, then sleeps. No timing threshold is needed.
        let first =
            std::future::poll_fn(|cx| std::task::Poll::Ready(result.as_mut().poll(cx))).await;
        assert_eq!(backing.gets.load(Ordering::Relaxed), 1);
        let bytes = match first {
            std::task::Poll::Pending => result.await,
            std::task::Poll::Ready(bytes) => bytes,
        }
        .unwrap();
        assert_eq!(bytes, b"payload");
        assert_eq!(store.metrics().snapshot().maintenance_dropped, 1);
        drop(all);
        assert_eq!(store.get(&id).await.unwrap(), b"payload");
        assert_eq!(backing.gets.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn a_ram_fill_before_first_poll_satisfies_a_pending_get() {
        let backing = Backing::new();
        let (_dir, cache, store) = fixture(backing.clone());
        store.prepare_concurrent_backing().await.unwrap();
        let id = backing.put(b"ready").await.unwrap();
        let pending = store.get(&id);
        cache
            .insert_memory_shared(
                &store.current().unwrap(),
                &id,
                Arc::from(b"ready".as_slice()),
                store.policy,
            )
            .unwrap();
        assert_eq!(pending.await.unwrap(), b"ready");
        assert_eq!(backing.gets.load(Ordering::Relaxed), 0);
        assert_eq!(store.metrics().snapshot().local_hits, 1);
    }

    #[tokio::test]
    async fn ram_ranges_count_full_blocks_and_respect_deactivation() {
        let backing = Backing::new();
        let (_dir, cache, store) = fixture(backing.clone());
        store.prepare_concurrent_backing().await.unwrap();
        let id = backing.put(b"abcdefgh").await.unwrap();
        cache
            .insert_memory_shared(
                &store.current().unwrap(),
                &id,
                Arc::from(b"abcdefgh".as_slice()),
                store.policy,
            )
            .unwrap();

        let mut bytes = [0; 3];
        store.read_into(&id, 2, &mut bytes).await.unwrap();
        assert_eq!(&bytes, b"cde");
        store.read_into(&id, 8, &mut []).await.unwrap();
        for offset in [6, usize::MAX] {
            let err = store.read_into(&id, offset, &mut bytes).await.unwrap_err();
            assert_eq!(err.code, ErrorCode::Eio);
            assert_eq!(&bytes, b"cde");
        }
        let stats = store.metrics().snapshot();
        assert_eq!((stats.local_hits, stats.hit_bytes), (4, 32));
        assert_eq!(backing.gets.load(Ordering::Relaxed), 0);

        store
            .verify_concurrent_backing(ConcurrentBackingId::from_bytes([2; 16]).unwrap())
            .await
            .unwrap_err();
        backing.delete(&id).await.unwrap();
        store.read_into(&id, 2, &mut bytes).await.unwrap_err();
        assert_eq!(&bytes, b"cde");
        assert_eq!(backing.gets.load(Ordering::Relaxed), 1);
        assert_eq!(store.metrics().snapshot().local_hits, 4);
    }

    #[tokio::test]
    async fn range_misses_verify_the_whole_block_and_skip_oversized_fills() {
        let backing = Backing::new();
        let (_dir, cache, store) = fixture(backing.clone());
        store.prepare_concurrent_backing().await.unwrap();
        let payload = vec![42; cache.max_blob_bytes() + 1];
        let id = backing.put(&payload).await.unwrap();
        let mut bytes = [0; 2];
        store.read_into(&id, 0, &mut bytes).await.unwrap();
        assert_eq!(bytes, [42; 2]);
        assert_eq!(cache.usage().2, 0);

        backing.bytes.lock().unwrap().get_mut(&id).unwrap()[payload.len() - 1] ^= 1;
        bytes.fill(7);
        let err = store.read_into(&id, 0, &mut bytes).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::Eio);
        assert_eq!(bytes, [7; 2]);
        assert_eq!(store.metrics().snapshot().backing_fetches, 2);
    }

    #[tokio::test]
    async fn concurrent_range_misses_share_the_fill_and_count_the_waiters_hit() {
        let backing = Backing::new();
        let id = backing.put(b"abcdefgh").await.unwrap();
        let (_dir, _cache, mut store) = fixture(backing.clone());
        let runtime = runtime(Arc::new(TestPeer {
            bytes: None,
            calls: AtomicU64::new(0),
        }));
        Arc::get_mut(&mut store).unwrap().distributed = Some(runtime.clone());
        store.prepare_concurrent_backing().await.unwrap();
        let (mut start, mut end) = ([0; 2], [0; 3]);
        let (a, b) = tokio::join!(
            store.read_into(&id, 0, &mut start),
            store.read_into(&id, 5, &mut end),
        );
        a.unwrap();
        b.unwrap();
        assert_eq!(&start, b"ab");
        assert_eq!(&end, b"fgh");
        assert_eq!(backing.gets.load(Ordering::Relaxed), 1);
        let stats = store.metrics().snapshot();
        assert_eq!((stats.local_hits, stats.hit_bytes), (1, 8));
        runtime.shutdown().await;
    }

    #[tokio::test]
    async fn write_admission_waits_for_flush_without_forcing_extra_barriers() {
        let backing = Backing::new();
        let (_dir, cache, store) = fixture(backing.clone());
        store.prepare_concurrent_backing().await.unwrap();
        let id = store.put(b"bytes").await.unwrap();
        assert_eq!(
            backing.flushes.load(Ordering::Relaxed),
            0,
            "put must not add barriers"
        );
        assert_eq!(
            cache.usage().2,
            0,
            "unflushed bytes must not be served to peers"
        );
        store.flush().await.unwrap();
        assert_eq!(store.get(&id).await.unwrap(), b"bytes");
        assert_eq!(backing.gets.load(Ordering::Relaxed), 0);
    }
    #[tokio::test]
    async fn failed_flush_never_admits_pending_blob() {
        let backing = Backing::new();
        let (_dir, cache, store) = fixture(backing.clone());
        store.prepare_concurrent_backing().await.unwrap();
        store.put(b"bytes").await.unwrap();
        backing.fail_flush.store(true, Ordering::Relaxed);
        assert!(store.flush().await.is_err());
        assert_eq!(cache.usage().2, 0);
    }
    #[tokio::test]
    async fn read_of_pending_write_cannot_populate_peer_cache() {
        let backing = Backing::new();
        let (_dir, cache, store) = fixture(backing);
        store.prepare_concurrent_backing().await.unwrap();
        let id = store.put(b"unflushed").await.unwrap();
        assert_eq!(store.get(&id).await.unwrap(), b"unflushed");
        assert_eq!(cache.usage().2, 0);
        store.flush().await.unwrap();
        assert_eq!(cache.usage().2, 1);
    }
    /// A backing store whose puts can be held before their bytes land, and
    /// which records what each barrier covered.
    struct ParkingBacking {
        inner: Arc<Backing>,
        park: AtomicBool,
        parked: tokio::sync::Notify,
        release: tokio::sync::Notify,
        /// Yield inside put and flush, to spread the stress test's races.
        yields: bool,
        covered: Mutex<BTreeSet<BlockId>>,
    }
    impl ParkingBacking {
        fn new(yields: bool) -> Arc<Self> {
            Arc::new(Self {
                inner: Backing::new(),
                park: AtomicBool::new(false),
                parked: tokio::sync::Notify::new(),
                release: tokio::sync::Notify::new(),
                yields,
                covered: Mutex::new(BTreeSet::new()),
            })
        }
    }
    #[async_trait]
    impl BlockStore for ParkingBacking {
        fn durable(&self) -> bool {
            true
        }
        async fn prepare_concurrent_backing(&self) -> Result<ConcurrentBackingId> {
            self.inner.prepare_concurrent_backing().await
        }
        async fn verify_concurrent_backing(&self, id: ConcurrentBackingId) -> Result<()> {
            self.inner.verify_concurrent_backing(id).await
        }
        async fn put(&self, b: &[u8]) -> Result<BlockId> {
            if self.park.load(Ordering::SeqCst) {
                self.parked.notify_one();
                self.release.notified().await;
            }
            if self.yields {
                for _ in 0..8 {
                    tokio::task::yield_now().await;
                }
            }
            let id = self.inner.put(b).await?;
            if self.yields {
                // Landed but not yet acknowledged: the window in which a
                // barrier can pass this block by.
                for _ in 0..8 {
                    tokio::task::yield_now().await;
                }
            }
            Ok(id)
        }
        async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
            self.inner
                .bytes
                .lock()
                .unwrap()
                .get(id)
                .cloned()
                .ok_or_else(error)
        }
        async fn get_for_migration(&self, id: &BlockId) -> Result<Vec<u8>> {
            self.get(id).await
        }
        async fn flush(&self) -> Result<()> {
            // The barrier covers what the store held when it was asked for.
            let held: Vec<BlockId> = self.inner.bytes.lock().unwrap().keys().cloned().collect();
            if self.yields {
                tokio::task::yield_now().await;
            }
            self.covered.lock().unwrap().extend(held);
            Ok(())
        }
        async fn delete(&self, id: &BlockId) -> Result<()> {
            self.inner.delete(id).await
        }
    }
    fn parking_fixture(
        backing: Arc<ParkingBacking>,
    ) -> (tempfile::TempDir, Arc<LocalCache>, Arc<CachedBlockStore>) {
        let dir = tempfile::tempdir().unwrap();
        let cache = LocalCache::new(LocalCacheConfig {
            directory: dir.path().join("cache"),
            memory_bytes: 1 << 20,
            disk_bytes: 1 << 20,
            max_entries: 4096,
            max_blob_bytes: 4096,
        })
        .unwrap();
        let store = Arc::new(CachedBlockStore::new(
            backing,
            cache.clone(),
            ScopeIdentity {
                cluster: "test".into(),
                partition: "p".into(),
                drive: "d".into(),
            },
            IntegrityPolicy::Sha256Prefixed,
        ));
        (dir, cache, store)
    }
    #[tokio::test]
    async fn put_parked_in_the_backing_store_across_a_flush_keeps_reads_out_of_the_cache() {
        let backing = ParkingBacking::new(false);
        let (_dir, cache, store) = parking_fixture(backing.clone());
        store.prepare_concurrent_backing().await.unwrap();
        backing.park.store(true, Ordering::SeqCst);
        let put = {
            let store = store.clone();
            tokio::spawn(async move { store.put(b"parked").await.unwrap() })
        };
        backing.parked.notified().await;
        // The flush neither waits for the put nor covers it.
        timeout(Duration::from_secs(5), store.flush())
            .await
            .expect("a flush waited for a put")
            .unwrap();
        backing.park.store(false, Ordering::SeqCst);
        backing.release.notify_one();
        let id = put.await.unwrap();
        assert!(!backing.covered.lock().unwrap().contains(&id));
        // The block landed after the barrier: a read finds it in the backing
        // store, and must not put it in the cache.
        assert_eq!(store.get(&id).await.unwrap(), b"parked");
        assert_eq!(cache.usage().2, 0, "a read cached a block no flush covers");
        // Nor may it cache anything else while that put is uncovered.
        let other = backing.inner.put(b"other").await.unwrap();
        assert_eq!(store.get(&other).await.unwrap(), b"other");
        assert_eq!(cache.usage().2, 0);
        // The next flush covers the put, caches it, and lets reads fill again.
        store.flush().await.unwrap();
        assert!(backing.covered.lock().unwrap().contains(&id));
        assert_eq!(cache.usage().2, 1);
        assert_eq!(store.get(&other).await.unwrap(), b"other");
        assert_eq!(cache.usage().2, 2, "a clean store stopped caching reads");
    }
    #[tokio::test]
    async fn cancelled_put_leaves_the_store_dirty_until_the_next_flush_and_no_longer() {
        let backing = ParkingBacking::new(false);
        let (_dir, cache, store) = parking_fixture(backing.clone());
        store.prepare_concurrent_backing().await.unwrap();
        let other = backing.inner.put(b"other").await.unwrap();
        backing.park.store(true, Ordering::SeqCst);
        let put = {
            let store = store.clone();
            tokio::spawn(async move { store.put(b"cancelled").await })
        };
        backing.parked.notified().await;
        put.abort();
        assert!(put.await.unwrap_err().is_cancelled());
        backing.park.store(false, Ordering::SeqCst);
        assert_eq!(store.inflight.load(Ordering::SeqCst), 0);
        assert_eq!(store.get(&other).await.unwrap(), b"other");
        assert_eq!(cache.usage().2, 0, "a cancelled put may still have written");
        store.flush().await.unwrap();
        assert_eq!(store.get(&other).await.unwrap(), b"other");
        assert_eq!(cache.usage().2, 1, "a cancelled put left the store dirty");
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn racing_puts_flushes_and_reads_never_cache_a_block_no_barrier_covered() {
        let backing = ParkingBacking::new(true);
        let (_dir, cache, store) = parking_fixture(backing.clone());
        store.prepare_concurrent_backing().await.unwrap();
        let scope = store.current().unwrap();
        let block = |writer: u8, n: u16| [writer, n as u8, (n >> 8) as u8, 7];
        let id_of = |bytes: &[u8]| BlockId(format!("b{}", hex::encode(Sha256::digest(bytes))));
        let stop = Arc::new(AtomicBool::new(false));
        let cached = Arc::new(AtomicU64::new(0));
        // The block each writer is putting now, for the readers to chase.
        let putting = Arc::new(Mutex::new(vec![id_of(&block(9, 0)); 2]));
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..2 {
            let (store, stop) = (store.clone(), stop.clone());
            tasks.spawn(async move {
                while !stop.load(Ordering::Relaxed) {
                    store.flush().await.unwrap();
                    tokio::task::yield_now().await;
                }
            });
        }
        for reader in 0..3_u16 {
            let (store, cache, backing, scope, stop, cached, putting) = (
                store.clone(),
                cache.clone(),
                backing.clone(),
                scope.clone(),
                stop.clone(),
                cached.clone(),
                putting.clone(),
            );
            tasks.spawn(async move {
                let mut n = reader;
                while !stop.load(Ordering::Relaxed) {
                    // The block a writer is putting: the read races the put
                    // and the flushes around it. A block not yet in the
                    // backing store is an error, and not cached.
                    n += 1;
                    let id = putting.lock().unwrap()[usize::from(n % 2)].clone();
                    let _ = store.get(&id).await;
                    if cache
                        .get_memory(&scope, &id, IntegrityPolicy::Sha256Prefixed)
                        .is_some()
                    {
                        cached.fetch_add(1, Ordering::Relaxed);
                        assert!(
                            backing.covered.lock().unwrap().contains(&id),
                            "the cache holds a block no barrier covered"
                        );
                    }
                    tokio::task::yield_now().await;
                }
            });
        }
        let mut writers = tokio::task::JoinSet::new();
        for writer in 0..2_u8 {
            let (store, putting) = (store.clone(), putting.clone());
            writers.spawn(async move {
                for n in 0..150_u16 {
                    let bytes = block(writer, n);
                    putting.lock().unwrap()[usize::from(writer)] = id_of(&bytes);
                    store.put(&bytes).await.unwrap();
                    // Gaps between puts, so that a flush can find the store
                    // quiet and a read can find it clean.
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            });
        }
        while let Some(result) = writers.join_next().await {
            result.unwrap();
        }
        stop.store(true, Ordering::Relaxed);
        while let Some(result) = tasks.join_next().await {
            result.unwrap();
        }
        assert!(
            cached.load(Ordering::Relaxed) > 0,
            "nothing was ever cached"
        );
        // Quiet now: one flush covers everything and reads fill again.
        store.flush().await.unwrap();
        assert!(!store.dirty());
        assert_eq!(store.inflight.load(Ordering::SeqCst), 0);
    }
    #[tokio::test]
    async fn migration_bypasses_a_warm_cache_and_authority_failure_deactivates() {
        let backing = Backing::new();
        let (_dir, _cache, store) = fixture(backing.clone());
        store.prepare_concurrent_backing().await.unwrap();
        let id = store.put(b"bytes").await.unwrap();
        store.flush().await.unwrap();
        store.get(&id).await.unwrap();
        store.get_for_migration(&id).await.unwrap();
        assert_eq!(backing.gets.load(Ordering::Relaxed), 1);
        assert!(
            store
                .verify_concurrent_backing(ConcurrentBackingId::from_bytes([2; 16]).unwrap())
                .await
                .is_err()
        );
        store.get(&id).await.unwrap();
        assert_eq!(backing.gets.load(Ordering::Relaxed), 2);
    }
    struct TestPeer {
        bytes: Option<Vec<u8>>,
        calls: AtomicU64,
    }
    #[async_trait]
    impl PeerTransport for TestPeer {
        async fn get(&self, _: &PeerId, _: &CacheScope, _: &BlockId) -> Result<Option<Vec<u8>>> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(self.bytes.clone())
        }
        async fn put(&self, _: &PeerId, _: &CacheScope, _: &BlockId, _: &[u8]) -> Result<()> {
            Ok(())
        }
    }
    fn runtime(peer: Arc<TestPeer>) -> Arc<DistributedRuntime> {
        DistributedRuntime::new(
            FixedDiscovery::new(vec![PeerId("self".into()), PeerId("peer".into())], 2).unwrap(),
            peer,
            PeerId("self".into()),
            DistributedConfig::default(),
        )
        .unwrap()
    }
    #[tokio::test]
    async fn cancelled_shutdown_still_waits_for_both_maintenance_queues_on_retry() {
        let runtime = runtime(Arc::new(TestPeer {
            bytes: None,
            calls: AtomicU64::new(0),
        }));
        // The current-thread executor cannot poll the worker until we yield.
        {
            let mut first = std::pin::pin!(runtime.shutdown());
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            assert!(std::future::Future::poll(first.as_mut(), &mut cx).is_pending());
        }
        assert!(!runtime.queue.is_closed());
        runtime.shutdown().await;
        assert!(runtime.queue.is_closed());
        assert!(runtime.advertisements.is_closed());
    }

    #[tokio::test]
    async fn redis_refreshes_only_ready_hints_in_bounded_fifo_batches() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        fn frame(key: &str) -> String {
            format!(
                "*5\r\n$3\r\nSET\r\n${}\r\n{key}\r\n$4\r\nself\r\n$2\r\nPX\r\n$5\r\n30000\r\n",
                key.len()
            )
        }
        timeout(Duration::from_secs(5), async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let local = PeerId("self".into());
            let d = RedisDiscovery::new(
                RedisConfig {
                    address: listener.local_addr().unwrap().to_string(),
                    username: None,
                    password: None,
                    namespace: "dir".into(),
                    ttl: Duration::from_secs(30),
                    deadline: Duration::from_secs(2),
                    max_reply_bytes: 6,
                    tls: None,
                },
                vec![local.clone()],
                1,
                DiscoveryMode::Directory,
            )
            .unwrap();
            let limit = d.advertisement_batch_size();
            assert_eq!(limit, 16);
            let runtime = DistributedRuntime::new(
                d.clone(),
                Arc::new(TestPeer {
                    bytes: None,
                    calls: AtomicU64::new(0),
                }),
                local.clone(),
                DistributedConfig {
                    deadline: Duration::from_secs(2),
                    ..Default::default()
                },
            )
            .unwrap();
            // Hold the first heartbeat while filling the existing queue.
            let (mut stream, _) = listener.accept().await.unwrap();
            let holder = digest(&[local.0.as_bytes()]);
            let heartbeat = frame(&format!("dir:node:{holder}"));
            let mut seen = vec![0; heartbeat.len()];
            stream.read_exact(&mut seen).await.unwrap();
            assert_eq!(seen, heartbeat.as_bytes());
            let scope = Arc::new(CacheScope {
                identity: ScopeIdentity {
                    cluster: "c".into(),
                    partition: "p".into(),
                    drive: "d".into(),
                },
                backing: ConcurrentBackingId::from_bytes([1; 16]).unwrap(),
            });
            let mut expected = Vec::new();
            for n in 0..=limit {
                let id = BlockId(format!("block-{n}"));
                expected.push(frame(&format!(
                    "dir:blob:{}:{}:{holder}",
                    scope.digest(),
                    digest(&[id.0.as_bytes()])
                )));
                runtime
                    .advertisements
                    .try_send((scope.clone(), id))
                    .unwrap();
            }
            stream.write_all(b"+OK\r\n").await.unwrap();
            for group in expected.chunks(limit) {
                // Withhold every reply until the entire group arrives. The final
                // singleton must go through without waiting to fill another batch.
                let wire = group.concat();
                seen.resize(wire.len(), 0);
                stream.read_exact(&mut seen).await.unwrap();
                assert_eq!(seen, wire.as_bytes());
                let replies = b"+OK\r\n".repeat(group.len());
                stream.write_all(&replies[..2]).await.unwrap();
                tokio::task::yield_now().await;
                stream.write_all(&replies[2..]).await.unwrap();
            }
            let next = tokio::spawn(async move { d.heartbeat(&local).await });
            seen.resize(heartbeat.len(), 0);
            stream.read_exact(&mut seen).await.unwrap();
            assert_eq!(seen, heartbeat.as_bytes());
            stream.write_all(b"+OK\r\n").await.unwrap();
            next.await.unwrap().unwrap();
            runtime.shutdown().await;
        })
        .await
        .unwrap();
    }
    // Keep the replica acknowledgment separate from the local placement.
    // The first block in the burst fails on every remote peer.
    #[derive(Default)]
    struct ReplicaLog(Mutex<BTreeSet<(PeerId, BlockId)>>);

    #[async_trait]
    impl PeerTransport for ReplicaLog {
        async fn get(&self, _: &PeerId, _: &CacheScope, _: &BlockId) -> Result<Option<Vec<u8>>> {
            unreachable!("the fixture only writes blocks")
        }

        async fn put(
            &self,
            peer: &PeerId,
            _: &CacheScope,
            id: &BlockId,
            bytes: &[u8],
        ) -> Result<()> {
            tokio::time::sleep(Duration::from_millis(1)).await;
            if bytes == [0] {
                return Err(error());
            }
            assert!(self.0.lock().unwrap().insert((peer.clone(), id.clone())));
            Ok(())
        }
    }

    #[tokio::test]
    async fn redis_placements_from_flush_only_advertise_completed_replicas() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::time::{Instant, sleep_until, timeout_at};

        fn frame(key: &str, peer: &PeerId) -> Vec<u8> {
            format!(
                "*5\r\n$3\r\nSET\r\n${}\r\n{key}\r\n${}\r\n{}\r\n$2\r\nPX\r\n$5\r\n30000\r\n",
                key.len(),
                peer.0.len(),
                peer.0
            )
            .into_bytes()
        }

        timeout(Duration::from_secs(5), async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let local = PeerId("here".into());
            let d = RedisDiscovery::new(
                RedisConfig {
                    address: listener.local_addr().unwrap().to_string(),
                    username: None,
                    password: None,
                    namespace: "dir".into(),
                    ttl: Duration::from_secs(30),
                    deadline: Duration::from_secs(2),
                    max_reply_bytes: 1024,
                    tls: None,
                },
                vec![local.clone(), PeerId("east".into()), PeerId("west".into())],
                3,
                DiscoveryMode::Directory,
            )
            .unwrap();
            let peers = Arc::new(ReplicaLog::default());
            let runtime = DistributedRuntime::new(
                d.clone(),
                peers.clone(),
                local.clone(),
                DistributedConfig::default(),
            )
            .unwrap();
            let (_dir, cache, mut store) = fixture(Backing::new());
            Arc::get_mut(&mut store).unwrap().distributed = Some(runtime.clone());
            store.prepare_concurrent_backing().await.unwrap();
            let scope = store.current().unwrap();
            let (mut redis, _) = listener.accept().await.unwrap();
            redis.set_nodelay(true).unwrap();
            let heartbeat = frame(
                &format!("dir:node:{}", digest(&[local.0.as_bytes()])),
                &local,
            );
            let mut seen = vec![0; heartbeat.len()];
            redis.read_exact(&mut seen).await.unwrap();
            assert_eq!(seen, heartbeat);
            redis.write_all(b"+OK\r\n").await.unwrap();

            for blocks in [1_u8, 16] {
                let mut expected = BTreeMap::new();
                for index in 0..blocks {
                    let value = if blocks == 1 { 255 } else { index };
                    let id = store.put(&[value]).await.unwrap();
                    let wire = |p: &PeerId| {
                        frame(
                            &format!(
                                "dir:blob:{}:{}:{}",
                                scope.digest(),
                                digest(&[id.0.as_bytes()]),
                                digest(&[p.0.as_bytes()])
                            ),
                            p,
                        )
                    };
                    expected.insert(wire(&local), None);
                    for p in d.placement(&scope, &id) {
                        if p != local && value != 0 {
                            expected.insert(wire(&p), Some((p, id.clone())));
                        }
                    }
                }
                let commands = expected.len();
                let size = expected.first_key_value().unwrap().0.len();
                let mut buffer = vec![0; commands * size];
                let mut received = 0;
                let mut replied = 0;
                let mut groups = Vec::new();
                assert!(peers.0.lock().unwrap().is_empty());
                // Only the normal flush and worker drive the Redis owner.
                let started = Instant::now();
                store.flush().await.unwrap();
                while replied < commands {
                    let end = (replied + 1) * size;
                    redis.read_exact(&mut buffer[received..end]).await.unwrap();
                    received = end;
                    // Simulate one 3 ms reply wait, counting all complete
                    // SETs that arrive without an acknowledgment.
                    let due = Instant::now() + Duration::from_millis(3);
                    while received < buffer.len() {
                        let Ok(n) = timeout_at(due, redis.read(&mut buffer[received..])).await
                        else {
                            break;
                        };
                        let n = n.unwrap();
                        assert!(n > 0);
                        received += n;
                    }
                    let complete = received / size;
                    for wire in buffer[replied * size..complete * size].chunks_exact(size) {
                        if let Some(replica) =
                            expected.remove(wire).expect("unexpected or repeated hint")
                        {
                            assert!(peers.0.lock().unwrap().remove(&replica));
                        }
                    }
                    let n = complete - replied;
                    assert!((1..=12).contains(&n));
                    groups.push(n);
                    sleep_until(due).await;
                    redis.write_all(&b"+OK\r\n".repeat(n)).await.unwrap();
                    replied = complete;
                }
                eprintln!(
                    "flush blocks={blocks} SETs={commands} groups={groups:?} elapsed={:?}",
                    started.elapsed()
                );
                assert!(expected.is_empty());
                assert!(peers.0.lock().unwrap().is_empty());

                // An extra advertisement for a failed PUT would arrive
                // instead of the independently submitted heartbeat.
                let (answer, ()) = tokio::join!(d.heartbeat(&local), async {
                    redis.read_exact(&mut seen).await.unwrap();
                    assert_eq!(seen, heartbeat);
                    redis.write_all(b"+OK\r\n").await.unwrap();
                });
                answer.unwrap();
            }
            runtime.shutdown().await;
            cache.shutdown().await;
        })
        .await
        .unwrap();
    }

    /// The runtime and store share a local-only discovery list. Backing::get
    /// increments its counter synchronously and then awaits a timer, so a
    /// single poll observes exactly how many callers reached active I/O.
    async fn admission_fixture(
        backing: Arc<Backing>,
    ) -> (tempfile::TempDir, CachedBlockStore, Arc<DistributedRuntime>) {
        let (dir, cache, _unused) = fixture(backing.clone());
        let local = PeerId("local".into());
        let runtime = DistributedRuntime::new(
            FixedDiscovery::new(vec![local.clone()], 1).unwrap(),
            Arc::new(TestPeer {
                bytes: None,
                calls: AtomicU64::new(0),
            }),
            local,
            DistributedConfig {
                max_inflight_misses: 2,
                ..Default::default()
            },
        )
        .unwrap();
        let store = CachedBlockStore::new(
            backing,
            cache,
            ScopeIdentity {
                cluster: "test".into(),
                partition: "p".into(),
                drive: "fairness".into(),
            },
            IntegrityPolicy::Sha256Prefixed,
        )
        .with_runtime(runtime.clone());
        store.prepare_concurrent_backing().await.unwrap();
        (dir, store, runtime)
    }

    async fn poll_read<F: Future + Unpin>(read: &mut F) {
        let first = std::future::poll_fn(|cx| {
            std::task::Poll::Ready(std::pin::Pin::new(&mut *read).poll(cx))
        })
        .await;
        assert!(first.is_pending());
    }

    #[tokio::test]
    async fn an_unpolled_follower_cannot_block_a_successful_fill() {
        let backing = Backing::new();
        let id = backing.put(b"warm").await.unwrap();
        let (_dir, store, runtime) = admission_fixture(backing.clone()).await;
        let (_, fingerprint) = store.current_hashed().unwrap();
        let key = LocalCache::key_hashed(&fingerprint, &id);
        let mut first = store.get(&id);
        let mut pinned = store.get(&id);
        let mut later = store.get(&id);
        poll_read(&mut first).await;
        poll_read(&mut pinned).await;
        poll_read(&mut later).await;
        assert_eq!(first.await.unwrap(), b"warm");
        // Leave the first follower unpolled until the end of the test.
        let ready =
            std::future::poll_fn(|cx| std::task::Poll::Ready(later.as_mut().poll(cx))).await;
        let std::task::Poll::Ready(value) = ready else {
            panic!("completed RAM fill still queued behind a pinned follower");
        };
        assert_eq!(value.unwrap(), b"warm");
        assert_eq!(backing.gets.load(Ordering::Relaxed), 1);
        assert_eq!(runtime.misses.available_permits(), 2);

        // A retained old reader owns no slot in the new generation.
        let next = runtime.flights.join(key).unwrap();
        let held = next.turn().try_lock().expect("the new flight is free");
        drop(pinned);
        let joined = runtime.flights.join(key).unwrap();
        assert!(std::ptr::eq(next.turn(), joined.turn()));
        drop((held, joined));
        drop(next);
        runtime.shutdown().await;
        store.cache.shutdown().await;
    }

    #[tokio::test]
    async fn notified_followers_recheck_ram_after_eviction_and_retry_once() {
        let backing = Backing::new();
        let id = backing.put(b"gone").await.unwrap();
        let (_dir, store, runtime) = admission_fixture(backing.clone()).await;
        // Suppress the optional disk write so the retry is observable.
        let disk = store
            .cache
            .io_permits
            .clone()
            .acquire_many_owned(
                store
                    .cache
                    .io_permits
                    .available_permits()
                    .try_into()
                    .unwrap(),
            )
            .await
            .unwrap();
        let mut leader = store.get(&id);
        let mut one = store.get(&id);
        let mut two = store.get(&id);
        poll_read(&mut leader).await;
        poll_read(&mut one).await;
        poll_read(&mut two).await;
        assert_eq!(leader.await.unwrap(), b"gone");
        store
            .cache
            .invalidate(&store.current().unwrap(), &id)
            .unwrap();
        poll_read(&mut two).await;
        assert_eq!(backing.gets.load(Ordering::Relaxed), 2);
        poll_read(&mut one).await;
        assert_eq!(backing.gets.load(Ordering::Relaxed), 2);
        assert_eq!(two.await.unwrap(), b"gone");
        assert_eq!(one.await.unwrap(), b"gone");
        assert_eq!(backing.gets.load(Ordering::Relaxed), 2);
        assert_eq!(runtime.misses.available_permits(), 2);
        drop(disk);
        runtime.shutdown().await;
        store.cache.shutdown().await;
    }

    #[tokio::test]
    async fn pinned_followers_do_not_reserve_io_when_all_slots_are_busy() {
        let backing = Backing::new();
        let hot = backing.put(b"hot").await.unwrap();
        let busy = backing.put(b"busy").await.unwrap();
        let other = backing.put(b"other").await.unwrap();
        let another = backing.put(b"another").await.unwrap();
        let (_dir, store, runtime) = admission_fixture(backing.clone()).await;
        let mut leader = store.get(&hot);
        let mut occupier = store.get(&busy);
        poll_read(&mut leader).await;
        poll_read(&mut occupier).await;
        let mut pinned = store.get(&hot);
        poll_read(&mut pinned).await;
        let mut unrelated = store.get(&other);
        poll_read(&mut unrelated).await;
        assert_eq!(backing.gets.load(Ordering::Relaxed), 2);
        // Leave the duplicate unpolled. The unrelated reader must get the
        // first newly available I/O permit even though the duplicate was
        // admitted to the hot flight before that reader arrived.
        drop(occupier);
        poll_read(&mut unrelated).await;
        assert_eq!(backing.gets.load(Ordering::Relaxed), 3);
        // The duplicate now owns the pending grant for its key. Leaving
        // that grant unpolled must not reserve the global permit either.
        drop(leader);
        let mut last = store.get(&another);
        poll_read(&mut last).await;
        assert_eq!(backing.gets.load(Ordering::Relaxed), 4);
        drop((pinned, unrelated, last));
        assert_eq!(runtime.misses.available_permits(), 2);
        runtime.shutdown().await;
        store.cache.shutdown().await;
    }

    #[tokio::test]
    async fn a_full_flight_table_still_bounds_unshared_reads() {
        let backing = Backing::new();
        let id = backing.put(b"uncached").await.unwrap();
        let (_dir, store, runtime) = admission_fixture(backing.clone()).await;
        let (_, fingerprint) = store.current_hashed().unwrap();
        let key = LocalCache::key_hashed(&fingerprint, &id);
        let pinned = (1..=8)
            .map(|n| {
                let mut collision = key;
                collision[31] ^= n;
                runtime.flights.join(collision).unwrap()
            })
            .collect::<Vec<_>>();
        assert!(runtime.flights.join(key).is_none());
        let mut first = store.get(&id);
        let mut second = store.get(&id);
        let mut third = store.get(&id);
        poll_read(&mut first).await;
        poll_read(&mut second).await;
        poll_read(&mut third).await;
        assert_eq!(backing.gets.load(Ordering::Relaxed), 2);
        assert_eq!(runtime.misses.available_permits(), 0);
        // Only one independent replacement may proceed after cancellation.
        drop(first);
        poll_read(&mut third).await;
        assert_eq!(backing.gets.load(Ordering::Relaxed), 3);
        assert_eq!(runtime.misses.available_permits(), 0);
        drop((second, third, pinned));
        assert_eq!(runtime.misses.available_permits(), 2);
        runtime.shutdown().await;
        store.cache.shutdown().await;
    }

    #[tokio::test]
    async fn same_key_followers_do_not_block_independent_fetches() {
        for cancel_first in [false, true] {
            let backing = Backing::new();
            let hot = backing.put(b"hot").await.unwrap();
            let unrelated = backing.put(b"other").await.unwrap();
            let third = backing.put(b"third").await.unwrap();
            let (_dir, store, runtime) = admission_fixture(backing.clone()).await;
            let mut first = store.get(&hot);
            let mut second = store.get(&hot);
            let mut cancelled = store.get(&hot);
            let mut overflow = store.get(&hot);
            let mut independent = store.get(&unrelated);
            let mut excess = store.get(&third);
            poll_read(&mut first).await;
            poll_read(&mut second).await;
            poll_read(&mut cancelled).await;
            poll_read(&mut overflow).await;
            assert_eq!(backing.gets.load(Ordering::Relaxed), 1);
            poll_read(&mut independent).await;
            assert_eq!(
                backing.gets.load(Ordering::Relaxed),
                2,
                "an unrelated block must be able to use its idle I/O slot"
            );
            poll_read(&mut excess).await;
            assert_eq!(
                backing.gets.load(Ordering::Relaxed),
                2,
                "active disk, peer and backing work still has a hard cap"
            );
            drop(excess);
            drop(cancelled);
            drop(overflow);
            if cancel_first {
                drop(first);
            } else {
                assert_eq!(first.await.unwrap(), b"hot");
            }
            assert_eq!(second.await.unwrap(), b"hot");
            assert_eq!(independent.await.unwrap(), b"other");
            assert_eq!(
                backing.gets.load(Ordering::Relaxed),
                if cancel_first { 3 } else { 2 }
            );
            assert_eq!(runtime.misses.available_permits(), 2);
            runtime.shutdown().await;
            store.cache.shutdown().await;
        }
    }

    #[tokio::test]
    async fn hundred_simultaneous_cold_reads_coalesce_to_one_backing_get() {
        let backing = Backing::new();
        let id = backing.put(b"committed").await.unwrap();
        let (_dir, cache, _unused) = fixture(backing.clone());
        let peer = Arc::new(TestPeer {
            bytes: None,
            calls: AtomicU64::new(0),
        });
        let runtime = runtime(peer);
        let store = Arc::new(
            CachedBlockStore::new(
                backing.clone(),
                cache,
                ScopeIdentity {
                    cluster: "test".into(),
                    partition: "p".into(),
                    drive: "fanout".into(),
                },
                IntegrityPolicy::Sha256Prefixed,
            )
            .with_runtime(runtime.clone()),
        );
        store.prepare_concurrent_backing().await.unwrap();
        let barrier = Arc::new(tokio::sync::Barrier::new(100));
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..100 {
            let store = store.clone();
            let id = id.clone();
            let barrier = barrier.clone();
            tasks.spawn(async move {
                barrier.wait().await;
                assert_eq!(store.get(&id).await.unwrap(), b"committed");
            });
        }
        while let Some(result) = tasks.join_next().await {
            result.unwrap();
        }
        assert_eq!(backing.gets.load(Ordering::Relaxed), 1);
        assert_eq!(store.metrics().snapshot().backing_fetches, 1);
        runtime.shutdown().await;
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_misses_on_several_blocks_fetch_each_once_and_return_its_bytes() {
        let backing = Backing::new();
        let mut blocks = Vec::new();
        for n in 0..6u8 {
            let bytes = vec![n; 16];
            blocks.push((backing.put(&bytes).await.unwrap(), bytes));
        }
        let (_dir, cache, _unused) = fixture(backing.clone());
        let runtime = runtime(Arc::new(TestPeer {
            bytes: None,
            calls: AtomicU64::new(0),
        }));
        let store = Arc::new(
            CachedBlockStore::new(
                backing.clone(),
                cache,
                ScopeIdentity {
                    cluster: "test".into(),
                    partition: "p".into(),
                    drive: "flights".into(),
                },
                IntegrityPolicy::Sha256Prefixed,
            )
            .with_runtime(runtime.clone()),
        );
        store.prepare_concurrent_backing().await.unwrap();
        let barrier = Arc::new(tokio::sync::Barrier::new(240));
        let mut tasks = tokio::task::JoinSet::new();
        for n in 0..240 {
            let store = store.clone();
            let (id, bytes) = blocks[n % blocks.len()].clone();
            let barrier = barrier.clone();
            tasks.spawn(async move {
                barrier.wait().await;
                assert_eq!(store.get(&id).await.unwrap(), bytes);
            });
        }
        while let Some(result) = tasks.join_next().await {
            result.unwrap();
        }
        // Fewer keys than a probe window holds, so every miss was shared; a
        // caller that only just missed sharing finds the block cached.
        assert_eq!(backing.gets.load(Ordering::Relaxed), 6);
        runtime.shutdown().await;
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_puts_and_flushes_cache_every_block_and_deletes_stay_deleted() {
        let backing = Backing::new();
        let (_dir, cache, store) = fixture(backing.clone());
        store.prepare_concurrent_backing().await.unwrap();
        let scope = store.current().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let flusher = {
            let store = store.clone();
            let stop = stop.clone();
            tokio::spawn(async move {
                while !stop.load(Ordering::Relaxed) {
                    store.flush().await.unwrap();
                    tokio::task::yield_now().await;
                }
            })
        };
        let mut writers = tokio::task::JoinSet::new();
        for writer in 0..4u8 {
            let store = store.clone();
            writers.spawn(async move {
                let mut kept = Vec::new();
                for n in 0..10u8 {
                    kept.push(store.put(&[writer, n, 0]).await.unwrap());
                    tokio::task::yield_now().await;
                }
                kept
            });
        }
        let mut kept = Vec::new();
        while let Some(ids) = writers.join_next().await {
            kept.extend(ids.unwrap());
        }
        stop.store(true, Ordering::Relaxed);
        flusher.await.unwrap();
        // Deleted before any flush can take them: no flush may cache these.
        let mut deleted = Vec::new();
        for n in 0..15u8 {
            deleted.push(store.put(&[9, n, 1]).await.unwrap());
        }
        let mut deleters = tokio::task::JoinSet::new();
        for id in deleted.clone() {
            let store = store.clone();
            deleters.spawn(async move { store.delete(&id).await.unwrap() });
        }
        while let Some(result) = deleters.join_next().await {
            result.unwrap();
        }
        store.flush().await.unwrap();
        for id in &deleted {
            assert!(
                cache
                    .get_memory(&scope, id, IntegrityPolicy::Sha256Prefixed)
                    .is_none(),
                "a deleted block was cached by a later flush"
            );
        }
        for id in &kept {
            assert!(
                cache
                    .get_memory(&scope, id, IntegrityPolicy::Sha256Prefixed)
                    .is_some(),
                "a flushed block was not cached"
            );
        }
        assert_eq!(backing.gets.load(Ordering::Relaxed), 0);
    }
    #[tokio::test]
    async fn first_peer_read_borrows_verified_bytes_and_preserves_range_errors() {
        let backing = Backing::new();
        let payload: Vec<_> = (0..4096).map(|i| (i % 251) as u8).collect();
        let id = backing.put(&payload).await.unwrap();
        let (_dir, cache, mut store) = fixture(backing.clone());
        let peer = Arc::new(TestPeer {
            bytes: Some(payload.clone()),
            calls: AtomicU64::new(0),
        });
        let runtime = runtime(peer.clone());
        Arc::get_mut(&mut store).unwrap().distributed = Some(runtime.clone());
        store.prepare_concurrent_backing().await.unwrap();
        let (scope, fingerprint) = store.current_hashed().unwrap();
        let key = LocalCache::key_hashed(&fingerprint, &id);
        // Charging a full block leaves insufficient budget for a second
        // full block, keeping optional disk writes out of this range fixture.
        let _charge = cache.reserve_pending(payload.len()).unwrap();
        assert!(cache.reserve_pending(payload.len()).is_none());
        let mut range = [0; 17];
        store
            .read_miss(scope.clone(), key, &id, |bytes| {
                assert!(matches!(bytes, Cow::Borrowed(_)));
                copy_block_range(&bytes, 177, &mut range)
            })
            .await
            .unwrap();
        assert_eq!(&range[..], &payload[177..194]);
        cache.invalidate(&scope, &id).unwrap();
        range.fill(19);
        let err = store
            .read_into(&id, payload.len() - 16, &mut range)
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::Eio);
        assert_eq!(range, [19; 17]);
        cache.invalidate(&scope, &id).unwrap();
        store.read_into(&id, 4079, &mut range).await.unwrap();
        assert_eq!(&range[..], &payload[4079..]);
        cache.invalidate(&scope, &id).unwrap();
        assert_eq!(store.get(&id).await.unwrap(), payload);
        assert_eq!(peer.calls.load(Ordering::Relaxed), 4);
        assert_eq!(backing.gets.load(Ordering::Relaxed), 0);
        let metrics = store.metrics().snapshot();
        assert_eq!((metrics.peer_hits, metrics.hit_bytes), (4, 4 * 4096));
        runtime.shutdown().await;
    }

    #[tokio::test]
    async fn corrupt_peer_content_falls_back_and_opaque_peer_content_is_usable() {
        for policy in [IntegrityPolicy::Sha256Prefixed, IntegrityPolicy::Opaque] {
            let backing = Backing::new();
            let id = backing.put(b"original").await.unwrap();
            let (_dir, cache, _unused) = fixture(backing.clone());
            let peer = Arc::new(TestPeer {
                bytes: Some(if policy == IntegrityPolicy::Opaque {
                    b"original".to_vec()
                } else {
                    b"corrupt".to_vec()
                }),
                calls: AtomicU64::new(0),
            });
            let runtime = runtime(peer.clone());
            let store = CachedBlockStore::new(
                backing.clone(),
                cache,
                ScopeIdentity {
                    cluster: "test".into(),
                    partition: "p".into(),
                    drive: "peer".into(),
                },
                policy,
            )
            .with_runtime(runtime.clone());
            store.prepare_concurrent_backing().await.unwrap();
            assert_eq!(store.get(&id).await.unwrap(), b"original");
            assert_eq!(peer.calls.load(Ordering::Relaxed), 1);
            assert_eq!(
                backing.gets.load(Ordering::Relaxed),
                u64::from(policy != IntegrityPolicy::Opaque)
            );
            runtime.shutdown().await;
        }
    }
    #[tokio::test]
    async fn durable_flush_does_not_wait_for_saturated_cache_disk_workers() {
        let backing = Backing::new();
        let (_dir, cache, store) = fixture(backing);
        store.prepare_concurrent_backing().await.unwrap();
        store.put(b"bytes").await.unwrap();
        let mut held = Vec::new();
        for _ in 0..8 {
            held.push(cache.io_permit().await.unwrap());
        }
        let result = timeout(Duration::from_millis(100), store.flush()).await;
        assert!(
            matches!(result, Ok(Ok(()))),
            "durable acknowledgement must not wait for optional cache IO"
        );
        assert_eq!(
            store
                .get(&BlockId(format!(
                    "b{}",
                    hex::encode(Sha256::digest(b"bytes"))
                )))
                .await
                .unwrap(),
            b"bytes"
        );
        drop(held);
    }
    #[test]
    fn two_placement_targets_preserve_discovery_order_and_skip_duplicates() {
        let local = PeerId("here".into());
        for length in 0..=5 {
            for mut n in 0..4_usize.pow(length) {
                let candidates = (0..length)
                    .map(|_| {
                        let peer = PeerId(["here", "a", "b", "c"][n % 4].into());
                        n /= 4;
                        peer
                    })
                    .collect::<Vec<_>>();
                let expected = mesh_cache_distributed::read::unique(candidates.clone(), &local, 2);
                let targets = Placer::targets(candidates, &local);
                assert!(targets.into_iter().flatten().eq(expected));
            }
        }
    }

    struct OrderedPeers;
    #[async_trait]
    impl Discovery for OrderedPeers {
        async fn locate(&self, _: &CacheScope, _: &BlockId) -> Result<Vec<PeerId>> {
            Ok(vec![PeerId("slow".into()), PeerId("fast".into())])
        }
        fn placement(&self, _: &CacheScope, _: &BlockId) -> Vec<PeerId> {
            vec![PeerId("slow".into()), PeerId("fast".into())]
        }
        async fn advertise(&self, _: &CacheScope, _: &BlockId, _: &PeerId) -> Result<()> {
            Ok(())
        }
        async fn withdraw(&self, _: &CacheScope, _: &BlockId, _: &PeerId) -> Result<()> {
            Ok(())
        }
        async fn heartbeat(&self, _: &PeerId) -> Result<()> {
            Ok(())
        }
    }
    struct LatencyPeer {
        bytes: Vec<u8>,
        calls: AtomicU64,
        active: AtomicU64,
        peak: AtomicU64,
        release: tokio::sync::Notify,
    }
    struct ActivePlacement<'a>(&'a AtomicU64);
    impl Drop for ActivePlacement<'_> {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::Relaxed);
        }
    }
    #[async_trait]
    impl PeerTransport for LatencyPeer {
        async fn get(&self, peer: &PeerId, _: &CacheScope, _: &BlockId) -> Result<Option<Vec<u8>>> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            if peer.0 == "slow" {
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
            Ok(Some(self.bytes.clone()))
        }
        async fn put(&self, _: &PeerId, _: &CacheScope, _: &BlockId, _: &[u8]) -> Result<()> {
            let active = self.active.fetch_add(1, Ordering::Relaxed) + 1;
            self.peak.fetch_max(active, Ordering::Relaxed);
            let _active = ActivePlacement(&self.active);
            self.release.notified().await;
            Ok(())
        }
    }
    fn latency_peer() -> Arc<LatencyPeer> {
        Arc::new(LatencyPeer {
            bytes: b"original".to_vec(),
            calls: AtomicU64::new(0),
            active: AtomicU64::new(0),
            peak: AtomicU64::new(0),
            release: tokio::sync::Notify::new(),
        })
    }
    #[tokio::test]
    async fn slow_owner_does_not_hide_a_healthy_replica() {
        let backing = Backing::new();
        let id = backing.put(b"original").await.unwrap();
        let (_dir, cache, _) = fixture(backing.clone());
        let peer = latency_peer();
        let runtime = DistributedRuntime::new(
            Arc::new(OrderedPeers),
            peer.clone(),
            PeerId("self".into()),
            DistributedConfig {
                deadline: Duration::from_millis(200),
                ..DistributedConfig::default()
            },
        )
        .unwrap();
        let store = CachedBlockStore::new(
            backing.clone(),
            cache,
            ScopeIdentity {
                cluster: "c".into(),
                partition: "p".into(),
                drive: "d".into(),
            },
            IntegrityPolicy::Sha256Prefixed,
        )
        .with_runtime(runtime.clone());
        store.prepare_concurrent_backing().await.unwrap();
        let started = std::time::Instant::now();
        assert_eq!(store.get(&id).await.unwrap(), b"original");
        assert_eq!(
            backing.gets.load(Ordering::Relaxed),
            0,
            "healthy replica must beat origin fallback"
        );
        assert!(started.elapsed() < Duration::from_millis(150));
        assert_eq!(peer.calls.load(Ordering::Relaxed), 2);
        runtime.shutdown().await;
    }

    #[tokio::test]
    async fn configured_read_preference_precedes_discovery_and_respects_partition() {
        for (authorized_partition, expected_fetches) in [("p", 0), ("elsewhere", 1)] {
            let backing = Backing::new();
            let id = backing.put(b"original").await.unwrap();
            let (_dir, cache, _) = fixture(backing.clone());
            let peer = latency_peer();
            let runtime = DistributedRuntime::new_with_placement(
                Arc::new(OrderedPeers),
                peer.clone(),
                PeerId("self".into()),
                DistributedConfig {
                    deadline: Duration::from_millis(100),
                    max_peer_queries: 1,
                    ..DistributedConfig::default()
                },
                PeerPlacement {
                    reads: vec![(PeerId("fast".into()), [authorized_partition.into()].into())],
                    remote_copies: Some(0),
                    ..PeerPlacement::default()
                },
            )
            .unwrap();
            let store = CachedBlockStore::new(
                backing.clone(),
                cache,
                ScopeIdentity {
                    cluster: "c".into(),
                    partition: "p".into(),
                    drive: "d".into(),
                },
                IntegrityPolicy::Sha256Prefixed,
            )
            .with_runtime(runtime.clone());
            store.prepare_concurrent_backing().await.unwrap();
            assert_eq!(store.get(&id).await.unwrap(), b"original");
            assert_eq!(peer.calls.load(Ordering::Relaxed), 1);
            assert_eq!(backing.gets.load(Ordering::Relaxed), expected_fetches);
            runtime.shutdown().await;
        }
    }

    #[tokio::test]
    async fn placement_tasks_overlap_with_a_fixed_upper_bound() {
        let backing = Backing::new();
        let (_dir, cache, _) = fixture(backing);
        let peer = latency_peer();
        let runtime = DistributedRuntime::new(
            Arc::new(OrderedPeers),
            peer.clone(),
            PeerId("self".into()),
            DistributedConfig::default(),
        )
        .unwrap();
        let scope = Arc::new(CacheScope {
            identity: ScopeIdentity {
                cluster: "c".into(),
                partition: "p".into(),
                drive: "d".into(),
            },
            backing: ConcurrentBackingId::from_bytes([1; 16]).unwrap(),
        });
        let metrics = CacheMetrics::default();
        for n in 0..16 {
            runtime.enqueue(
                &cache,
                &scope,
                &BlockId(n.to_string()),
                &mut FillBytes::Borrowed(b"bytes"),
                &metrics,
            );
        }
        let overlap = timeout(Duration::from_millis(100), async {
            while peer.active.load(Ordering::Relaxed) < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert!(overlap.is_ok(), "placement must overlap blocked transfers");
        assert!(
            peer.peak.load(Ordering::Relaxed) <= 8,
            "four tasks, at most two replicas each"
        );
        peer.release.notify_waiters();
        runtime.shutdown().await;
        assert_eq!(peer.active.load(Ordering::Relaxed), 0);
    }
}
