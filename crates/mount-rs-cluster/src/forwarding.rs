//! Server-side Redis discovery and bounded, single-hop HTTP/3 forwarding.
use crate::forward_trace::{ForwardRequestTrace, Stage};
use crate::membership::{MembershipChange, MembershipError, PeerMembership};
use crate::request_class::RequestClass;
use crate::{
    HOP_HEADER, PEER_PROTOCOL_HEADER, PeerProtocolObserver, PeerProtocolRange, PeerProtocolRefusal,
    ROUTE_HEADER, RedisRouteRegistry, RegistryError, VolumeRoute, identifier, transport::*,
};
use futures_util::FutureExt;
use http::{HeaderMap, Request, Response, Uri};
use http_body_util::{BodyExt, StreamBody};
use hyper::body::Body;
use hyper::body::Frame;
use mount_rs_http::{BoxError, HttpBody};
use std::sync::atomic::{AtomicU64, Ordering};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::{
    task::JoinHandle,
    time::{Instant, timeout_at},
};

/// Operator-authenticated membership. Never construct this from an unverified
/// Redis route; the endpoint and certificate pin must have independent trust.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrustedPeer {
    pub node: String,
    pub boot: String,
    pub address: std::net::SocketAddr,
    pub tls_server_name: String,
    #[serde(rename = "spki_sha256", deserialize_with = "deserialize_peer_pin")]
    pub pin: SpkiSha256,
}

fn deserialize_peer_pin<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> Result<SpkiSha256, D::Error> {
    use serde::de::Error;
    let text = <String as serde::Deserialize>::deserialize(input)?;
    if text.len() != 64 || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(D::Error::custom(
            "spki_sha256 requires 64 hexadecimal digits",
        ));
    }
    let mut pin = [0; 32];
    for (byte, pair) in pin.iter_mut().zip(text.as_bytes().chunks_exact(2)) {
        *byte = u8::from_str_radix(std::str::from_utf8(pair).map_err(D::Error::custom)?, 16)
            .map_err(D::Error::custom)?;
    }
    Ok(SpkiSha256::from_bytes(pin))
}

/// Most servers a membership file may list.
pub const MAX_PEER_DIRECTORY_MEMBERS: usize = 1024;

pub struct PeerDirectory(BTreeMap<String, TrustedPeer>);
impl PeerDirectory {
    /// Load an operator-provided JSON array of trusted peer records before binding listeners.
    pub fn from_reader(reader: impl std::io::Read) -> Result<Self, RegistryError> {
        Self::parse(reader).map_err(|_| RegistryError::InvalidInput)
    }

    pub fn new(peers: Vec<TrustedPeer>) -> Result<Self, RegistryError> {
        Self::validate(peers).map_err(|_| RegistryError::InvalidInput)
    }

    /// As [`Self::from_reader`], saying what is wrong with a refused file.
    pub fn parse(reader: impl std::io::Read) -> Result<Self, MembershipError> {
        let peers = serde_json::from_reader(reader)
            .map_err(|error| MembershipError::Parse(error.to_string()))?;
        Self::validate(peers)
    }

    /// As [`Self::new`], saying which record and field was refused.
    pub fn validate(peers: Vec<TrustedPeer>) -> Result<Self, MembershipError> {
        if peers.is_empty() {
            return Err(MembershipError::Empty);
        }
        if peers.len() > MAX_PEER_DIRECTORY_MEMBERS {
            return Err(MembershipError::TooManyMembers {
                members: peers.len(),
                maximum: MAX_PEER_DIRECTORY_MEMBERS,
            });
        }
        let mut map = BTreeMap::new();
        for (index, peer) in peers.into_iter().enumerate() {
            let field = if !identifier(&peer.node) {
                Some("node")
            } else if !identifier(&peer.boot) {
                Some("boot")
            } else if !identifier(&peer.tls_server_name) {
                Some("tls_server_name")
            } else if peer.address.port() == 0 {
                Some("address")
            } else {
                None
            };
            if let Some(field) = field {
                return Err(MembershipError::InvalidRecord { index, field });
            }
            if map.contains_key(&peer.node) {
                return Err(MembershipError::DuplicateNode {
                    index,
                    node: peer.node,
                });
            }
            map.insert(peer.node.clone(), peer);
        }
        Ok(Self(map))
    }
    /// Every member, by node name.
    pub fn members(&self) -> impl Iterator<Item = (&str, &TrustedPeer)> {
        self.0.iter().map(|(node, peer)| (node.as_str(), peer))
    }
    /// The record for `node`, if it is a member.
    pub fn member(&self, node: &str) -> Option<&TrustedPeer> {
        self.0.get(node)
    }
    /// Number of servers in the membership.
    pub fn len(&self) -> usize {
        self.0.len()
    }
    /// Always false: a directory holds at least one server.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    /// Use the same operator-provided membership for TLS pins and node identity checks.
    pub fn approved_pins(&self) -> Result<ApprovedPeerPins, RegistryError> {
        ApprovedPeerPins::new(self.0.values().map(|peer| peer.pin))
            .map_err(|_| RegistryError::InvalidInput)
    }

    /// Authorize an incoming mTLS peer against its configured node and public key.
    pub fn accepts(&self, identity: &TlsIdentity) -> bool {
        self.authenticated_member(identity).is_some()
    }

    /// Identify the local membership record from the validated peer certificate.
    pub fn authenticated_member(&self, identity: &TlsIdentity) -> Option<&TrustedPeer> {
        let CertificateRole::Peer { id } = identity.role() else {
            return None;
        };
        self.0
            .get(id)
            .filter(|peer| peer.pin == identity.spki_sha256())
    }
    pub(crate) fn resolve(&self, route: &VolumeRoute) -> Option<&TrustedPeer> {
        self.0.get(&route.node).filter(|peer| {
            peer.boot == route.boot
                && peer.address == route.address
                && peer.tls_server_name == route.tls_server_name
        })
    }
}

#[derive(Clone, Copy)]
pub struct ForwardOptions {
    pub max_cached_routes: usize,
    pub route_cache_ttl: Duration,
    /// Experimental sliding advisory-route expiry on successful trusted-peer
    /// headers. Does not refresh ownership leases or authorize write replay.
    pub renew_route_on_success: bool,
    /// Confirm active cached routes with Redis ahead of their hard expiry.
    pub refresh_active_routes: bool,
    /// Stop proactive refresh after this many route TTLs without foreground
    /// use. Hard route expiry and the exact Redis record check are unchanged.
    pub refresh_idle_ttls: u32,
    /// Route lookup and connecting must finish within this of the request
    /// arriving. After that it bounds each step that must make progress: the
    /// next upload chunk, the response headers once the upload stops, and
    /// the next response chunk.
    pub operation_timeout: Duration,
    pub max_request_bytes: usize,
    /// Largest body forwarded for a file upload (`PUT .../fs/...`). Other
    /// requests are bounded by `max_request_bytes`.
    pub max_upload_bytes: u64,
}
impl Default for ForwardOptions {
    fn default() -> Self {
        Self {
            max_cached_routes: 1024,
            route_cache_ttl: Duration::from_secs(1),
            renew_route_on_success: false,
            refresh_active_routes: true,
            refresh_idle_ttls: 5,
            operation_timeout: Duration::from_secs(30),
            max_request_bytes: 8 * 1024 * 1024,
            max_upload_bytes: mount_rs_http::DEFAULT_MAX_UPLOAD_BYTES,
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForwardError {
    InvalidRequest,
    RouteUnavailable,
    UntrustedRoute,
    /// The owner's route record accepts no peer protocol version this
    /// server speaks. Nothing was sent to it.
    IncompatiblePeer,
    /// Headers or body might have reached the owner. Never replay a write based
    /// on this error; reconciliation requires a durable operation protocol.
    OutcomeUnknown,
}
impl std::fmt::Display for ForwardError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "forwarding: {self:?}")
    }
}
impl std::error::Error for ForwardError {}

/// Completed-stage totals, not end-to-end percentiles. Incomplete stages are
/// excluded. Snapshot differences are meaningful while requests are quiescent.
#[derive(Default, Clone, Copy, Debug, serde::Serialize)]
pub struct ForwardStageTiming {
    pub completed: u64,
    pub nanoseconds: u64,
    /// Inclusive cumulative thresholds; subtract snapshots only while quiescent.
    pub at_least_1ms: u64,
    pub at_least_5ms: u64,
    pub at_least_10ms: u64,
}
#[derive(Default, Clone, Copy, Debug, serde::Serialize)]
pub struct ForwardTimings {
    /// All route-cache hits, including hits after lookup coordination.
    /// Includes attempts whose later stages fail or cancel.
    pub route_cache_hits: u64,
    /// Subset of hits found only after acquiring per-volume lookup admission.
    /// Subtract from total hits for immediate snapshot-cache hits.
    pub route_cache_coalesced_hits: u64,
    /// Foreground registry reads attempted. A caller sharing an empty
    /// reply records its admission wait, without starting another read.
    pub route_cache_misses: u64,
    pub route: ForwardStageTiming,
    /// Registry and per-volume admission waiting, excluding this caller's Redis
    /// lookup. A substage of route; cancelled admission attempts are excluded.
    pub route_lookup_wait: ForwardStageTiming,
    /// Lookup-table acquisition plus pruning/entry selection, before per-volume
    /// admission. May complete even when later per-volume admission is cancelled.
    pub route_registry_admission: ForwardStageTiming,
    /// Per-volume discovery gate waiting only; excludes registry work and Redis
    /// I/O performed by this caller. Completed admissions only.
    pub route_volume_wait: ForwardStageTiming,
    /// Substages of `open`; do not add these to the total open duration.
    pub connection: ForwardStageTiming,
    pub stream_open: ForwardStageTiming,
    pub open: ForwardStageTiming,
    pub headers: ForwardStageTiming,
    /// Headers to the first nonempty payload handed to the downstream consumer.
    pub first_payload: ForwardStageTiming,
    /// Headers to the declared final payload, or EOF for unknown-length bodies.
    /// Includes consumer polling delays, not delivery to the remote client.
    pub body: ForwardStageTiming,
}
#[derive(Default)]
pub(crate) struct StageCounter {
    completed: AtomicU64,
    nanoseconds: AtomicU64,
    at_least_1ms: AtomicU64,
    at_least_5ms: AtomicU64,
    at_least_10ms: AtomicU64,
}
impl StageCounter {
    pub(crate) fn record(&self, start: Instant) {
        self.record_duration(start.elapsed());
    }
    pub(crate) fn record_duration(&self, elapsed: Duration) {
        for (threshold, counter) in [
            (1, &self.at_least_1ms),
            (5, &self.at_least_5ms),
            (10, &self.at_least_10ms),
        ] {
            if elapsed >= Duration::from_millis(threshold) {
                counter.fetch_add(1, Ordering::Relaxed);
            }
        }
        self.nanoseconds.fetch_add(
            u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        self.completed.fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn snapshot(&self) -> ForwardStageTiming {
        ForwardStageTiming {
            completed: self.completed.load(Ordering::Relaxed),
            nanoseconds: self.nanoseconds.load(Ordering::Relaxed),
            at_least_1ms: self.at_least_1ms.load(Ordering::Relaxed),
            at_least_5ms: self.at_least_5ms.load(Ordering::Relaxed),
            at_least_10ms: self.at_least_10ms.load(Ordering::Relaxed),
        }
    }
}
#[derive(Default)]
struct TimingCounters {
    route_cache_hits: AtomicU64,
    route_cache_coalesced_hits: AtomicU64,
    route_cache_misses: AtomicU64,
    route: StageCounter,
    route_lookup_wait: StageCounter,
    route_registry_admission: StageCounter,
    route_volume_wait: StageCounter,
    connection: StageCounter,
    stream_open: StageCounter,
    open: StageCounter,
    headers: StageCounter,
    first_payload: StageCounter,
    body: StageCounter,
}
impl TimingCounters {
    fn snapshot(&self) -> ForwardTimings {
        ForwardTimings {
            route_cache_hits: self.route_cache_hits.load(Ordering::Relaxed),
            route_cache_coalesced_hits: self.route_cache_coalesced_hits.load(Ordering::Relaxed),
            route_cache_misses: self.route_cache_misses.load(Ordering::Relaxed),
            route: self.route.snapshot(),
            route_lookup_wait: self.route_lookup_wait.snapshot(),
            route_registry_admission: self.route_registry_admission.snapshot(),
            route_volume_wait: self.route_volume_wait.snapshot(),
            connection: self.connection.snapshot(),
            stream_open: self.stream_open.snapshot(),
            open: self.open.snapshot(),
            headers: self.headers.snapshot(),
            first_payload: self.first_payload.snapshot(),
            body: self.body.snapshot(),
        }
    }
}

/// Cumulative body failures across clones of one forwarder. No request data or
/// transport-provided error messages are retained. These never authorize retry.
#[derive(Default, Clone, Copy, Debug, serde::Serialize)]
pub struct ForwardDiagnostics {
    pub reads: ForwardTimings,
    pub mutations: ForwardTimings,
    /// Session lifecycle and handle RPC, including reads, writes and cleanup.
    pub session_rpc: ForwardTimings,
    pub ingress_route_unavailable: u64,
    pub ingress_route_untrusted: u64,
    pub background_route_lookups: u64,
    pub peer_not_dispatched_503: u64,
    /// Requests not sent, or refused unrun by the owner, because the two
    /// servers share no peer protocol version.
    pub peer_protocol_refused: u64,
    pub response_receive_errors: u64,
    pub response_length_errors: u64,
    pub upload_completion_errors: u64,
}
#[derive(Default)]
struct BodyFailures {
    reads: TimingCounters,
    mutations: TimingCounters,
    session_rpc: TimingCounters,
    ingress_route_unavailable: AtomicU64,
    ingress_route_untrusted: AtomicU64,
    background_route_lookups: AtomicU64,
    peer_not_dispatched_503: AtomicU64,
    peer_protocol_refused: AtomicU64,
    response_receive_errors: AtomicU64,
    response_length_errors: AtomicU64,
    upload_completion_errors: AtomicU64,
}

impl BodyFailures {
    fn timings(&self, class: RequestClass) -> &TimingCounters {
        match class {
            RequestClass::Read => &self.reads,
            RequestClass::Mutation => &self.mutations,
            RequestClass::SessionRpc => &self.session_rpc,
        }
    }
}

#[derive(Clone)]
pub struct IngressForwarder {
    registry: RedisRouteRegistry,
    peers: Arc<PeerMembership>,
    clients: Arc<[Arc<PeerClient>]>,
    next_client: Arc<std::sync::atomic::AtomicUsize>,
    options: ForwardOptions,
    routes: Arc<crate::route_cache::RouteCache>,
    route_lookups: Arc<crate::coalesce::Coalesce>,
    body_failures: Arc<BodyFailures>,
    protocol_observer: Option<PeerProtocolObserver>,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum RouteSource {
    Cached,
    SharedLookup,
    Registry,
}

impl IngressForwarder {
    /// Forward with a membership that stays as given. To change it while
    /// the server runs, build the forwarder with [`Self::with_membership`].
    pub fn new(
        registry: RedisRouteRegistry,
        peers: Arc<PeerDirectory>,
        client: Arc<PeerClient>,
        options: ForwardOptions,
    ) -> Result<Self, RegistryError> {
        let capacity = peers.len();
        let membership =
            PeerMembership::new(peers, capacity).map_err(|_| RegistryError::InvalidInput)?;
        Self::with_membership(registry, Arc::new(membership), client, options)
    }
    /// Forward with a membership that [`Self::reload_membership`] can
    /// replace. Build `client`, and every client added later, with
    /// `peers.pins()` ([`PeerClient::new_with_pin_provider`]): a client with
    /// its own fixed pins would refuse a server added or re-keyed by a
    /// reload.
    pub fn with_membership(
        registry: RedisRouteRegistry,
        peers: Arc<PeerMembership>,
        client: Arc<PeerClient>,
        options: ForwardOptions,
    ) -> Result<Self, RegistryError> {
        if options.max_cached_routes == 0
            || options.max_cached_routes > 65536
            || options.route_cache_ttl.is_zero()
            || options.route_cache_ttl > Duration::from_secs(5)
            || !(1..=60).contains(&options.refresh_idle_ttls)
            || options.operation_timeout.is_zero()
            || options.operation_timeout > Duration::from_secs(300)
            || options.max_request_bytes == 0
            || options.max_request_bytes > 64 * 1024 * 1024
            || options.max_upload_bytes < options.max_request_bytes as u64
        {
            return Err(RegistryError::InvalidInput);
        }
        Ok(Self {
            registry,
            peers,
            clients: Arc::new([client]),
            next_client: Arc::default(),
            options,
            routes: Arc::default(),
            route_lookups: Arc::default(),
            body_failures: Arc::default(),
            protocol_observer: None,
        })
    }
    /// Tell `observer` of every request this forwarder does not send, or
    /// has refused unrun, because the owner speaks no peer protocol
    /// version this server does.
    pub fn with_peer_protocol_observer(mut self, observer: PeerProtocolObserver) -> Self {
        self.protocol_observer = Some(observer);
        self
    }
    fn protocol_refused(&self, refusal: PeerProtocolRefusal) {
        self.body_failures
            .peer_protocol_refused
            .fetch_add(1, Ordering::Relaxed);
        if let Some(observer) = &self.protocol_observer {
            observer(&refusal);
        }
    }
    /// Forward over these clients as well, taking them in turn per request.
    ///
    /// Quinn drives each connection under one lock and sends its packets
    /// while holding it, so one connection to an owner caps forwarded
    /// throughput at what a single core can encrypt and send. Each client
    /// keeps its own connection to every owner, on its own UDP socket.
    pub fn with_additional_clients(mut self, clients: Vec<Arc<PeerClient>>) -> Self {
        let mut all = self.clients.to_vec();
        all.extend(clients);
        self.clients = all.into();
        self
    }
    /// The membership this forwarder routes within.
    pub fn membership(&self) -> &Arc<PeerMembership> {
        &self.peers
    }
    /// Replace the trusted membership with `candidate`, or leave it as it
    /// was if `candidate` breaks a reload rule ([`PeerMembership::check`]).
    ///
    /// Once this returns `Ok`, a server that was removed or whose record
    /// changed is no longer dialled under its old record, and every pooled
    /// connection to its old address has been closed. A request in flight on
    /// such a connection fails; as with any lost peer connection, whether a
    /// write reached the owner is then unknown, and it is not replayed.
    /// Connections to members whose record did not change are untouched.
    pub async fn reload_membership(
        &self,
        candidate: PeerDirectory,
    ) -> Result<MembershipChange, MembershipError> {
        let change = self.peers.apply(candidate)?;
        for client in self.clients.iter() {
            // A retired address is closed even if its pin is still listed
            // (a server that moved, or two records sharing a key).
            for destination in &change.retired {
                let _ = client.close_peer(destination).await;
            }
            // The pin watchers have already closed every connection whose
            // pin left the set; this joins them and empties their pool slots.
            let _ = client.refresh_pins().await;
        }
        Ok(change)
    }
    fn next_client(&self) -> &Arc<PeerClient> {
        if let [only] = self.clients.as_ref() {
            return only;
        }
        let turn = self.next_client.fetch_add(1, Ordering::Relaxed);
        &self.clients[turn % self.clients.len()]
    }
    pub fn diagnostics(&self) -> ForwardDiagnostics {
        ForwardDiagnostics {
            reads: self.body_failures.reads.snapshot(),
            mutations: self.body_failures.mutations.snapshot(),
            session_rpc: self.body_failures.session_rpc.snapshot(),
            ingress_route_unavailable: self
                .body_failures
                .ingress_route_unavailable
                .load(Ordering::Relaxed),
            ingress_route_untrusted: self
                .body_failures
                .ingress_route_untrusted
                .load(Ordering::Relaxed),
            background_route_lookups: self
                .body_failures
                .background_route_lookups
                .load(Ordering::Relaxed),
            peer_not_dispatched_503: self
                .body_failures
                .peer_not_dispatched_503
                .load(Ordering::Relaxed),
            peer_protocol_refused: self
                .body_failures
                .peer_protocol_refused
                .load(Ordering::Relaxed),
            response_receive_errors: self
                .body_failures
                .response_receive_errors
                .load(Ordering::Relaxed),
            response_length_errors: self
                .body_failures
                .response_length_errors
                .load(Ordering::Relaxed),
            upload_completion_errors: self
                .body_failures
                .upload_completion_errors
                .load(Ordering::Relaxed),
        }
    }
    /// The volume's route and whether this request participated in discovery.
    async fn route(
        &self,
        volume: &str,
        timings: &TimingCounters,
        trace: Option<&ForwardRequestTrace>,
    ) -> Result<(Arc<crate::route_cache::CachedRoute>, RouteSource), ForwardError> {
        let started = Instant::now();
        let cached = if self.options.refresh_active_routes {
            self.routes.get_active(volume, started)
        } else {
            self.routes.get(volume, started)
        };
        if let Some(route) = cached {
            timings.route_cache_hits.fetch_add(1, Ordering::Relaxed);
            return Ok((route, RouteSource::Cached));
        }
        // Coalesce concurrent discovery for one volume. Cancellation drops
        // the caller's turn and its share; neither is held by a lock.
        let lookup_started = Instant::now();
        let lookup = self.route_lookups.join(volume);
        if let Some(trace) = trace {
            trace.record(Stage::LookupMapAdmission, lookup_started);
        }
        timings.route_registry_admission.record(lookup_started);
        let volume_wait_started = Instant::now();
        let _turn = match &lookup {
            None => None,
            Some(lookup) => Some(if let Some(trace) = trace {
                let (turn, elapsed) =
                    mount_rs_core::wait_timing::observe(lookup.turn().lock()).await;
                trace.record(Stage::VolumeAdmission, volume_wait_started);
                trace.interval(Stage::VolumePending, elapsed.pending_ns);
                trace.interval(Stage::VolumeNotified, elapsed.notified_ns);
                turn
            } else {
                lookup.turn().lock().await
            }),
        };
        timings.route_volume_wait.record(volume_wait_started);
        timings.route_lookup_wait.record(lookup_started);
        if let Some(trace) = trace {
            trace.record(Stage::RouteWait, lookup_started);
        }
        if let Some(route) = self.routes.get(volume, Instant::now()) {
            timings.route_cache_hits.fetch_add(1, Ordering::Relaxed);
            timings
                .route_cache_coalesced_hits
                .fetch_add(1, Ordering::Relaxed);
            // A newly published route came from the lookup we waited on.
            // An earlier entry can also reappear through a concurrent renewal.
            let source = if route.published_after(started) {
                RouteSource::SharedLookup
            } else {
                RouteSource::Cached
            };
            return Ok((route, source));
        }
        let revision = self.routes.revision();
        if let Some(lookup) = &lookup {
            if lookup.shares_absence(revision) {
                return Err(ForwardError::RouteUnavailable);
            }
            lookup.begin_read();
        }
        timings.route_cache_misses.fetch_add(1, Ordering::Relaxed);
        // Charge the registry round trip against its observation's TTL,
        // but not time spent waiting for a different caller's turn.
        let lookup_start = Instant::now();
        let result = self.registry.lookup_record(volume).await;
        if let Some(trace) = trace {
            trace.record(Stage::RegistryLookup, lookup_start);
        }
        let Some((route, record)) = result.map_err(|_| ForwardError::RouteUnavailable)? else {
            // Only a confirmed empty GETRANGE can answer queued callers.
            // An intervening cache change makes this revision ineligible.
            if let Some(lookup) = &lookup {
                lookup.record_absence(revision);
            }
            return Err(ForwardError::RouteUnavailable);
        };
        if self.peers.route_pin(&route).is_none() {
            return Err(ForwardError::UntrustedRoute);
        }
        use crate::route_cache::Publication;
        match self.routes.publish_record(
            route,
            &record,
            lookup_start + self.options.route_cache_ttl,
            self.options.max_cached_routes,
        ) {
            Publication::Inserted(entry) => {
                if self.options.refresh_active_routes {
                    self.schedule_refresh(lookup_start, &entry, record);
                }
                Ok((entry, RouteSource::Registry))
            }
            Publication::Superseded(entry) => Ok((entry, RouteSource::SharedLookup)),
            Publication::Uncached(entry) => Ok((entry, RouteSource::Registry)),
        }
    }
    fn schedule_refresh(
        &self,
        started: Instant,
        entry: &Arc<crate::route_cache::CachedRoute>,
        record: crate::RouteRecord,
    ) {
        use std::hash::{DefaultHasher, Hash, Hasher};
        let route = &entry.route;
        let mut hash = DefaultHasher::new();
        route.volume.hash(&mut hash);
        let ttl = self.options.route_cache_ttl;
        let idle = ttl * self.options.refresh_idle_ttls;
        let interval = ttl.mul_f64(0.6 + (hash.finish() % 201) as f64 / 1000.0);
        let cache = Arc::downgrade(&self.routes);
        let registry = self.registry.clone();
        let counters = self.body_failures.clone();
        let entry = Arc::downgrade(entry);
        tokio::spawn(async move {
            crate::route_cache::RouteCache::refresh_while_active(
                cache,
                entry,
                started,
                interval,
                ttl,
                idle,
                || async {
                    counters
                        .background_route_lookups
                        .fetch_add(1, Ordering::Relaxed);
                    registry
                        .matches_record(&record.key, record.encoded.as_bytes())
                        .await
                },
            )
            .await;
        });
    }
    async fn invalidate(&self, route: &VolumeRoute) {
        self.routes.invalidate(route);
    }
    fn failed_route(&self, route: &VolumeRoute) -> ForwardError {
        // Evict only this exact advisory entry for subsequent independent calls.
        // The failed operation remains uncertain and must never be replayed here.
        self.routes.invalidate(route);
        ForwardError::OutcomeUnknown
    }
    /// Forward once. The owner checks the original drive bearer token. No route
    /// redirect, private endpoint or Redis credential is sent to the CLI client.
    /// The caller must serve the returned streaming body or drop it to cancel.
    pub async fn forward(
        &self,
        request: Request<HttpBody>,
    ) -> Result<Response<HttpBody>, ForwardError> {
        let trace = request.extensions().get::<ForwardRequestTrace>().cloned();
        let forward_start = Instant::now();
        let is_head = request.method() == http::Method::HEAD;
        let request_class = RequestClass::classify(&request);
        let timings = self.body_failures.timings(request_class);
        let idle = self.options.operation_timeout;
        let deadline = forward_start + idle;
        let maximum = if mount_rs_http::is_file_upload(request.method(), request.uri().path()) {
            self.options.max_upload_bytes
        } else {
            self.options.max_request_bytes as u64
        };
        if request.headers().contains_key(ROUTE_HEADER)
            || request.headers().contains_key(HOP_HEADER)
        {
            return Err(ForwardError::InvalidRequest);
        }
        if let Some(length) = request.headers().get("content-length") {
            let length = length
                .to_str()
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .ok_or(ForwardError::InvalidRequest)?;
            if length > maximum {
                return Err(ForwardError::InvalidRequest);
            }
        }
        let client_version = request.version();
        let path = request.uri().path();
        let volume = path
            .strip_prefix("/v1/drives/")
            .and_then(|path| path.split_once('/'))
            .map(|(volume, _)| volume)
            .filter(|volume| identifier(volume))
            .ok_or(ForwardError::InvalidRequest)?;
        let route_start = Instant::now();
        let (mut entry, source) = timeout_at(deadline, self.route(volume, timings, trace.as_ref()))
            .await
            .map_err(|_| ForwardError::RouteUnavailable)??;
        // A cached route whose owner has no live connection may name a server
        // that has stopped since: dialing it would wait out the whole QUIC
        // handshake timeout. An owner that stopped cleanly has withdrawn its
        // route, so read the route again before dialing.
        let client = self.next_client();
        // No connection is expected while the first caller is still dialing.
        // A known closed connection still warrants rechecking the owner.
        if source != RouteSource::Registry
            && client
                .pooled_connection_closed(&entry.destination)
                .unwrap_or(source == RouteSource::Cached)
        {
            self.routes.discard_entry(&entry);
            (entry, _) = timeout_at(deadline, self.route(volume, timings, trace.as_ref()))
                .await
                .map_err(|_| ForwardError::RouteUnavailable)??;
        }
        timings.route.record(route_start);
        if let Some(trace) = &trace {
            trace.record(Stage::Route, route_start);
        }
        let route = &entry.route;
        // Read the membership in force now, not when the route was cached:
        // a reload since then may have removed or re-keyed this server.
        let expected_pin = self
            .peers
            .route_pin(route)
            .ok_or(ForwardError::UntrustedRoute)?;
        // The owner states which protocol versions it accepts. With none in
        // common, a request written in this server's would be misread: send
        // nothing. The route stays cached for its short lifetime; a newer
        // record replaces it as any other would.
        let Some(protocol) = PeerProtocolRange::SUPPORTED.common(&route.protocols) else {
            self.protocol_refused(PeerProtocolRefusal::Route {
                volume: route.volume.clone(),
                owner: route.node.clone(),
                accepts: route.protocols,
            });
            return Err(ForwardError::IncompatiblePeer);
        };
        let (mut parts, mut body) = request.into_parts();
        mesh_http::strip_connection_headers(&mut parts.headers);
        parts.headers.remove("host");
        parts.headers.remove("x-mount-peer-timing");
        if trace.is_some() {
            parts
                .headers
                .insert("x-mount-peer-timing", http::HeaderValue::from_static("1"));
        }
        parts.headers.insert(
            ROUTE_HEADER,
            entry.header.clone().ok_or(ForwardError::InvalidRequest)?,
        );
        parts
            .headers
            .insert(HOP_HEADER, http::HeaderValue::from_static("1"));
        // Replaces whatever a public client put under this name.
        parts
            .headers
            .insert(PEER_PROTOCOL_HEADER, http::HeaderValue::from(protocol));
        let path_query = parts
            .uri
            .path_and_query()
            .ok_or(ForwardError::InvalidRequest)?
            .as_str();
        parts.uri = Uri::builder()
            .scheme("https")
            .authority(route.tls_server_name.as_str())
            .path_and_query(path_query)
            .build()
            .map_err(|_| ForwardError::InvalidRequest)?;
        parts.version = http::Version::HTTP_3;
        let expected_route = entry.clone();
        let policy = move |identity: &TlsIdentity, _: &Request<()>| {
            identity.spki_sha256() == expected_pin
                && matches!(identity.role(), CertificateRole::Peer { id } if id == &expected_route.route.node)
        };
        let open_start = Instant::now();
        let connection = timeout_at(deadline, client.connect_ref(&entry.destination))
            .await
            .map_err(|_| self.failed_route(route))?
            .map_err(|_| self.failed_route(route))?;
        timings.connection.record(open_start);
        if let Some(trace) = &trace {
            trace.record(Stage::Connection, open_start);
        }
        let stream_start = Instant::now();
        let stream = timeout_at(
            deadline,
            connection.open_with_policy(Request::from_parts(parts, ()), &policy),
        )
        .await
        .map_err(|_| self.failed_route(route))?
        .map_err(|_| self.failed_route(route))?;
        timings.stream_open.record(stream_start);
        if let Some(trace) = &trace {
            trace.record(Stage::Stream, stream_start);
            let (connection, stream_id) = stream.diagnostic_ids();
            trace.interval(Stage::PeerConnectionId, connection);
            trace.interval(Stage::PeerStreamId, stream_id);
        }
        timings.open.record(open_start);
        let (send, recv) = stream.split();
        let send = CancelSend(Some(send));
        // End-of-stream guarantees no further frame. Avoid tracking
        // progress or boxing a whole body pump just to send FIN.
        let (upload, progress) = if body.is_end_stream() {
            drop(body);
            (Upload::finish_empty(send.finish(idle)), None)
        } else {
            let progress = Arc::new(UploadProgress::new(forward_start));
            let uploading = progress.clone();
            let transfer = async move {
                let mut send = send;
                let mut count = 0u64;
                // A large upload may take far longer than one operation timeout:
                // each chunk must arrive and be sent within it instead.
                while let Some(frame) = timeout_at(Instant::now() + idle, body.frame())
                    .await
                    .map_err(|_| ForwardError::OutcomeUnknown)?
                {
                    let frame = frame.map_err(|_| ForwardError::OutcomeUnknown)?;
                    if let Ok(bytes) = frame.into_data() {
                        count = count
                            .checked_add(bytes.len() as u64)
                            .filter(|n| *n <= maximum)
                            .ok_or(ForwardError::OutcomeUnknown)?;
                        send.0
                            .as_mut()
                            .unwrap()
                            .send_body_until(
                                tunnel_transport::PeerSendBody::Owned(bytes),
                                Instant::now() + idle,
                            )
                            .await
                            .map_err(|_| ForwardError::OutcomeUnknown)?;
                        uploading.advanced();
                    }
                }
                send.finish(idle).await
            };
            (
                Upload::Running(AbortUpload(tokio::spawn(transfer))),
                Some(progress),
            )
        };
        let mut state = ResponseState {
            failure_route: None,
            trace,
            forward_start,
            request_class,
            body_start: Instant::now(),
            received_bytes: 0,
            expected_bytes: None,
            body_recorded: false,
            first_payload_recorded: false,
            finished: false,
            recv: CancelRecv(recv),
            upload,
            idle,
            require_upload: true,
            body_failures: self.body_failures.clone(),
        };
        let headers_start = Instant::now();
        let receive = UploadProgress::wait(
            progress.as_deref(),
            state.recv.0.recv_response(),
            deadline,
            idle,
        );
        let response = if let Some(trace) = &state.trace {
            let (result, timing) = mount_rs_core::wait_timing::observe(receive).await;
            trace.interval(Stage::HeaderPending, timing.pending_ns);
            trace.interval(Stage::HeaderNotified, timing.notified_ns);
            result
        } else {
            receive.await
        }
        .map_err(|_| self.failed_route(route))?
        .map_err(|_| self.failed_route(route))?;
        timings.headers.record(headers_start);
        if let Some(trace) = &state.trace {
            trace.record(Stage::Headers, headers_start);
        }
        state.body_start = Instant::now();
        let (mut parts, _) = response.into_parts();
        for (header, stage) in [
            ("x-mount-owner-stream-queued-ns", Stage::OwnerStreamQueued),
            ("x-mount-owner-stream-resolve-ns", Stage::OwnerStreamResolve),
            ("x-mount-owner-admission-ns", Stage::OwnerAdmission),
            ("x-mount-owner-application-ns", Stage::OwnerApplication),
        ] {
            let value = parts.headers.remove(header);
            if let Some(trace) = &state.trace
                && let Some(ns) = value.and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
            {
                trace.interval(stage, ns);
            }
        }
        state.expected_bytes = expected_response_bytes(is_head, parts.status, &parts.headers);
        if parts
            .headers
            .get("x-mount-dispatch")
            .is_some_and(|value| value == "not-dispatched")
        {
            if parts.status == http::StatusCode::SERVICE_UNAVAILABLE {
                self.body_failures
                    .peer_not_dispatched_503
                    .fetch_add(1, Ordering::Relaxed);
            } else if parts.status == http::StatusCode::UPGRADE_REQUIRED {
                self.protocol_refused(PeerProtocolRefusal::Refused {
                    volume: route.volume.clone(),
                    owner: route.node.clone(),
                });
            }
            self.invalidate(route).await;
        } else if self.options.renew_route_on_success && parts.status.is_success() {
            let now = Instant::now();
            // A delayed response may have been authorized before a handoff.
            // Bound its routing hint by the age of this request.
            self.routes
                .renew(route, route_start, now, self.options.route_cache_ttl);
        }
        // Transfer the existing route into the streaming state without cloning
        // its strings. Only observed peer response failures invalidate it.
        state.failure_route = Some((self.routes.clone(), entry));
        state.require_upload = parts.status.is_success();
        // Public HTTP writers may never poll a zero-length/HEAD response body.
        // Complete peer validation before handing those headers to the writer.
        if state.expected_bytes == Some(0) {
            state
                .verify_end(false)
                .await
                .map_err(|_| ForwardError::OutcomeUnknown)?;
        }
        mesh_http::strip_connection_headers(&mut parts.headers);
        parts.headers.remove(ROUTE_HEADER);
        parts.headers.remove(HOP_HEADER);
        parts.headers.remove(PEER_PROTOCOL_HEADER);
        if parts.status == http::StatusCode::NO_CONTENT {
            // The peer hop states the length of every response. A 204 must
            // not carry one, and the owner's own listener sends none.
            parts.headers.remove(http::header::CONTENT_LENGTH);
        }
        let body = StreamBody::new(futures_util::stream::try_unfold(
            state,
            |mut state| async move {
                if state.finished {
                    return Ok(None);
                }
                match state
                    .recv
                    .0
                    .recv_owned_chunk_until(Instant::now() + state.idle)
                    .await
                {
                    Ok(Some(chunk)) => {
                        let bytes = chunk.into_bytes();
                        let first_payload = !bytes.is_empty() && !state.first_payload_recorded;
                        if first_payload {
                            if let Some(trace) = &state.trace {
                                trace.record(Stage::FirstPayloadReceived, state.body_start);
                            }
                            state
                                .body_failures
                                .timings(state.request_class)
                                .first_payload
                                .record(state.body_start);
                            state.first_payload_recorded = true;
                        }
                        state.received_bytes =
                            state.received_bytes.saturating_add(bytes.len() as u64);
                        state.check_length(false)?;
                        if !state.body_recorded
                            && state.expected_bytes == Some(state.received_bytes)
                        {
                            state
                                .body_failures
                                .timings(state.request_class)
                                .body
                                .record(state.body_start);
                            if let Some(trace) = &state.trace {
                                trace.record(Stage::Body, state.body_start);
                            }
                            state.body_recorded = true;
                        }
                        // A Content-Length writer can stop polling after this
                        // frame. Retain only the final chunk until peer EOF and
                        // successful-request upload completion are verified.
                        if state.expected_bytes == Some(state.received_bytes) {
                            state.verify_end(first_payload).await?;
                        } else if first_payload && let Some(trace) = &state.trace {
                            trace.record(Stage::FirstPayloadYielded, state.body_start);
                        }
                        Ok(Some((Frame::data(bytes), state)))
                    }
                    Ok(None) => {
                        state.finish(false).await?;
                        Ok(None)
                    }
                    Err(_) => {
                        state.invalidate_failed_response();
                        state
                            .body_failures
                            .response_receive_errors
                            .fetch_add(1, Ordering::Relaxed);
                        Err(Box::new(ForwardError::OutcomeUnknown) as BoxError)
                    }
                }
            },
        ))
        .boxed_unsync();
        parts.version = client_version;
        Ok(Response::from_parts(parts, body))
    }
}

struct CancelSend(Option<PeerClientSend>);
impl CancelSend {
    async fn finish(mut self, idle: Duration) -> Result<(), ForwardError> {
        timeout_at(Instant::now() + idle, self.0.as_mut().unwrap().finish())
            .await
            .map_err(|_| ForwardError::OutcomeUnknown)?
            .map_err(|_| ForwardError::OutcomeUnknown)?;
        self.0.take();
        Ok(())
    }
}
impl Drop for CancelSend {
    fn drop(&mut self) {
        if let Some(send) = self.0.as_mut() {
            send.cancel();
        }
    }
}
struct CancelRecv(PeerClientRecv);
impl Drop for CancelRecv {
    fn drop(&mut self) {
        self.0.cancel();
    }
}
struct AbortUpload(JoinHandle<Result<(), ForwardError>>);
impl Drop for AbortUpload {
    fn drop(&mut self) {
        self.0.abort();
    }
}
enum Upload {
    Complete(bool),
    Running(AbortUpload),
}
impl Upload {
    fn finish_empty(
        finish: impl std::future::Future<Output = Result<(), ForwardError>> + Send + 'static,
    ) -> Self {
        // Most FINs finish now. If a write is pending, keep the very same
        // pinned operation alive while the caller receives response headers.
        let mut finish = Box::pin(finish);
        match finish.as_mut().now_or_never() {
            Some(result) => Self::Complete(result.is_ok()),
            None => Self::Running(AbortUpload(tokio::spawn(finish))),
        }
    }
}
struct ResponseState {
    failure_route: Option<(
        Arc<crate::route_cache::RouteCache>,
        Arc<crate::route_cache::CachedRoute>,
    )>,
    trace: Option<ForwardRequestTrace>,
    forward_start: Instant,
    request_class: RequestClass,
    body_start: Instant,
    received_bytes: u64,
    expected_bytes: Option<u64>,
    body_recorded: bool,
    first_payload_recorded: bool,
    finished: bool,
    body_failures: Arc<BodyFailures>,
    recv: CancelRecv,
    upload: Upload,
    /// Each response chunk must arrive within this of the previous one.
    idle: Duration,
    require_upload: bool,
}

/// When a forwarded upload last made progress, so the wait for response
/// headers lasts as long as the upload keeps moving.
struct UploadProgress {
    start: Instant,
    /// Nanoseconds after `start` of the last chunk sent.
    last: AtomicU64,
}

impl UploadProgress {
    fn new(start: Instant) -> Self {
        Self {
            start,
            last: AtomicU64::new(0),
        }
    }

    fn advanced(&self) {
        let elapsed = u64::try_from(self.start.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.last.fetch_max(elapsed, Ordering::Relaxed);
    }

    /// The initial deadline already includes a full idle period. Only
    /// inspect the upload clock on a timeout. A busy sender may extend
    /// that deadline, but only until one idle period after its last chunk.
    async fn wait<F: std::future::Future>(
        progress: Option<&Self>,
        future: F,
        mut deadline: Instant,
        idle: Duration,
    ) -> Result<F::Output, ()> {
        tokio::pin!(future);
        loop {
            if let Ok(result) = timeout_at(deadline, future.as_mut()).await {
                return Ok(result);
            }
            let upload = progress.ok_or(())?;
            let sent = Duration::from_nanos(upload.last.load(Ordering::Relaxed));
            let extended = upload.start + sent + idle;
            if extended <= deadline {
                return Err(());
            }
            deadline = extended;
        }
    }
}

impl ResponseState {
    fn invalidate_failed_response(&self) {
        if let Some((routes, route)) = &self.failure_route {
            routes.invalidate(&route.route);
        }
    }

    async fn verify_end(&mut self, yielding_first_payload: bool) -> Result<(), BoxError> {
        let start = self.trace.as_ref().map(|_| Instant::now());
        loop {
            match self
                .recv
                .0
                .recv_chunk_until(Instant::now() + self.idle)
                .await
            {
                Ok(Some(chunk)) => {
                    self.received_bytes = self
                        .received_bytes
                        .saturating_add(chunk.as_bytes().len() as u64);
                    self.check_length(false)?;
                }
                Ok(None) => {
                    if let (Some(trace), Some(start)) = (&self.trace, start) {
                        trace.record(Stage::VerifyEnd, start);
                    }
                    return self.finish(yielding_first_payload).await;
                }
                Err(_) => {
                    self.invalidate_failed_response();
                    self.body_failures
                        .response_receive_errors
                        .fetch_add(1, Ordering::Relaxed);
                    return Err(Box::new(ForwardError::OutcomeUnknown));
                }
            }
        }
    }

    async fn finish(&mut self, yielding_first_payload: bool) -> Result<(), BoxError> {
        self.check_length(true)?;
        if self.require_upload {
            let start = self.trace.as_ref().map(|_| Instant::now());
            let completed = match &mut self.upload {
                Upload::Complete(ok) => *ok,
                Upload::Running(task) => {
                    matches!(
                        timeout_at(Instant::now() + self.idle, &mut task.0).await,
                        Ok(Ok(Ok(())))
                    )
                }
            };
            if let (Some(trace), Some(start)) = (&self.trace, start) {
                trace.record(Stage::UploadJoin, start);
            }
            if !completed {
                self.body_failures
                    .upload_completion_errors
                    .fetch_add(1, Ordering::Relaxed);
                return Err(Box::new(ForwardError::OutcomeUnknown));
            }
        }
        if !self.body_recorded {
            self.body_failures
                .timings(self.request_class)
                .body
                .record(self.body_start);
        }
        if let Some(trace) = &self.trace {
            if !self.body_recorded {
                trace.record(Stage::Body, self.body_start);
            }
            if yielding_first_payload {
                trace.record(Stage::FirstPayloadYielded, self.body_start);
            }
            trace.finish(self.forward_start);
        }
        self.finished = true;
        Ok(())
    }

    fn check_length(&self, finished: bool) -> Result<(), BoxError> {
        if response_length_valid(self.expected_bytes, self.received_bytes, finished) {
            return Ok(());
        }
        self.invalidate_failed_response();
        self.body_failures
            .response_length_errors
            .fetch_add(1, Ordering::Relaxed);
        Err(Box::new(ForwardError::OutcomeUnknown))
    }
}

fn response_length_valid(expected: Option<u64>, received: u64, finished: bool) -> bool {
    expected.is_none_or(|length| {
        if finished {
            received == length
        } else {
            received <= length
        }
    })
}

fn expected_response_bytes(
    is_head: bool,
    status: http::StatusCode,
    headers: &HeaderMap,
) -> Option<u64> {
    if is_head || status == http::StatusCode::NO_CONTENT || status == http::StatusCode::NOT_MODIFIED
    {
        Some(0)
    } else {
        headers
            .get(http::header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse().ok())
    }
}

impl mount_rs_http::HttpRequestHandler for IngressForwarder {
    fn handle(
        &self,
        request: Request<HttpBody>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Response<HttpBody>> + Send + '_>> {
        Box::pin(async move {
            match self.forward(request).await {
                Ok(response) => public_response(response),
                Err(error) => {
                    let (status, certainty) = match error {
                        ForwardError::InvalidRequest => {
                            (http::StatusCode::BAD_REQUEST, "not-dispatched")
                        }
                        ForwardError::RouteUnavailable | ForwardError::UntrustedRoute => {
                            let counter = if matches!(error, ForwardError::UntrustedRoute) {
                                &self.body_failures.ingress_route_untrusted
                            } else {
                                &self.body_failures.ingress_route_unavailable
                            };
                            counter.fetch_add(1, Ordering::Relaxed);
                            (http::StatusCode::SERVICE_UNAVAILABLE, "not-dispatched")
                        }
                        // Counted and reported where it was decided.
                        ForwardError::IncompatiblePeer => {
                            (http::StatusCode::SERVICE_UNAVAILABLE, "not-dispatched")
                        }
                        ForwardError::OutcomeUnknown => (http::StatusCode::BAD_GATEWAY, "unknown"),
                    };
                    cluster_response(status, certainty)
                }
            }
        })
    }
}

/// The response a public client gets when the cluster, not the drive's
/// filesystem, answers: the standard error body, and `x-mount-dispatch`
/// saying whether the request can have been executed.
fn cluster_response(status: http::StatusCode, certainty: &'static str) -> Response<HttpBody> {
    // No endpoint, credentials or provider diagnostics leave ingress.
    let body = http_body_util::Full::new(hyper::body::Bytes::from_static(
        b"{\"error\":{\"code\":\"EIO\",\"message\":\"volume request unavailable\"}}",
    ))
    .map_err(|never| match never {})
    .boxed_unsync();
    let mut response = Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .header("x-mount-dispatch", certainty);
    if status == http::StatusCode::SERVICE_UNAVAILABLE {
        // Nothing was executed and an owner may be published shortly (a
        // restart or a failover): tell the client to retry, as the
        // filesystem's own 503s do.
        response = response.header(http::header::RETRY_AFTER, "1");
    }
    response
        .body(body)
        .expect("static forwarding error response")
}

/// What a public client is given for `response`. A server asked for a drive
/// it does not hold under the route the request named refuses the request
/// before running it, with a status that is about routing: 404 (the drive
/// is not served there), 409 (it is served under another route) or 503 (its
/// lease is gone), and no body. None of those is the drive's answer, and a
/// client must not take the 404 for a missing file, so it is told the one
/// thing they all mean: nothing ran, ask again.
fn public_response(response: Response<HttpBody>) -> Response<HttpBody> {
    let refused = response
        .headers()
        .get("x-mount-dispatch")
        .is_some_and(|value| value == "not-dispatched");
    if refused {
        cluster_response(http::StatusCode::SERVICE_UNAVAILABLE, "not-dispatched")
    } else {
        response
    }
}

/// Public server application: serve owned volumes locally; discover and forward
/// other volumes internally. Clients use the same URL shape for both paths.
#[derive(Clone)]
pub struct ClusterIngress {
    local: crate::OwnerHttpRouter,
    remote: IngressForwarder,
    /// Answers the requests that name no drive: `/healthz`, `/readyz`,
    /// `GET /v1/drives` and every path that is no route. It holds no drive
    /// of its own; each request is served against the drives owned then.
    /// The listener in front applies its own limits, timeout and access
    /// log before a request gets here.
    node: Arc<mount_rs_http::HttpServer>,
}
impl ClusterIngress {
    pub fn new(local: crate::OwnerHttpRouter, remote: IngressForwarder) -> Self {
        let node = mount_rs_http::HttpServer::unbound(
            mount_rs_http::DriveRegistry::new(),
            mount_rs_http::HttpServerOptions {
                // This server forwards, so it can serve while it owns nothing.
                ready_without_drives: true,
                ..Default::default()
            },
        );
        Self {
            local,
            remote,
            node: Arc::new(node),
        }
    }
}
impl mount_rs_http::HttpRequestHandler for ClusterIngress {
    fn handle(
        &self,
        request: Request<HttpBody>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Response<HttpBody>> + Send + '_>> {
        Box::pin(async move {
            if !request.headers().contains_key(ROUTE_HEADER)
                && !request.headers().contains_key(HOP_HEADER)
            {
                let volume = request
                    .uri()
                    .path()
                    .strip_prefix("/v1/drives/")
                    .and_then(|path| path.split_once('/'))
                    .map(|(volume, _)| volume);
                let Some(volume) = volume else {
                    // No drive is named, so there is nothing to forward: the
                    // probes, discovery and unknown paths are this server's
                    // own to answer, about the drives it owns now.
                    return self
                        .node
                        .handle_with_drives(self.local.drives(), request)
                        .await;
                };
                if let Some(owner) = self.local.local(volume) {
                    return public_response(owner.local(request).await);
                }
            }
            mount_rs_http::HttpRequestHandler::handle(&self.remote, request).await
        })
    }
}

#[cfg(test)]
mod directory_size_tests {
    use super::*;

    fn members(count: usize) -> Vec<TrustedPeer> {
        (0..count)
            .map(|index| {
                let mut pin = [0u8; 32];
                pin[..8].copy_from_slice(&(index as u64).to_be_bytes());
                TrustedPeer {
                    node: format!("node-{index}"),
                    boot: format!("boot-{index}"),
                    address: std::net::SocketAddr::from((
                        [10, 0, (index / 250) as u8, (index % 250) as u8 + 1],
                        4433,
                    )),
                    tls_server_name: format!("node-{index}.cluster"),
                    pin: SpkiSha256::from_bytes(pin),
                }
            })
            .collect()
    }

    #[tokio::test]
    async fn a_thousand_server_membership_is_accepted_end_to_end() {
        assert!(PeerDirectory::new(members(MAX_PEER_DIRECTORY_MEMBERS + 1)).is_err());
        let directory = PeerDirectory::new(members(MAX_PEER_DIRECTORY_MEMBERS)).unwrap();
        assert_eq!(directory.len(), MAX_PEER_DIRECTORY_MEMBERS);
        // The transport's client and server take every member's key.
        let pins = directory.approved_pins().unwrap();
        assert_eq!(pins.len(), MAX_PEER_DIRECTORY_MEMBERS);
        PeerClient::new(
            quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap(),
            pins,
            PeerTransportLimits {
                max_connections: directory.len(),
                max_destinations: directory.len(),
                ..PeerTransportLimits::default()
            },
        )
        .unwrap();
    }
}

#[cfg(test)]
mod response_length_tests {
    use super::*;
    #[test]
    fn stage_thresholds_are_inclusive_and_support_snapshot_deltas() {
        let counter = StageCounter::default();
        for micros in [999, 1000, 4999, 5000, 9999, 10000] {
            counter.record_duration(Duration::from_micros(micros));
        }
        let before = counter.snapshot();
        assert_eq!(before.completed, 6);
        assert_eq!(before.nanoseconds, 31_997_000);
        assert_eq!(before.at_least_1ms, 5);
        assert_eq!(before.at_least_5ms, 3);
        assert_eq!(before.at_least_10ms, 1);
        counter.record_duration(Duration::from_millis(20));
        let after = counter.snapshot();
        assert_eq!(after.completed - before.completed, 1);
        assert_eq!(after.at_least_1ms - before.at_least_1ms, 1);
        assert_eq!(after.at_least_5ms - before.at_least_5ms, 1);
        assert_eq!(after.at_least_10ms - before.at_least_10ms, 1);
    }
    #[test]
    fn advertised_length_rejects_short_eof_and_extra_bytes() {
        assert!(response_length_valid(Some(4096), 2048, false));
        assert!(!response_length_valid(Some(4096), 2048, true));
        assert!(!response_length_valid(Some(4096), 4097, false));
        assert!(response_length_valid(Some(4096), 4096, true));
        assert!(response_length_valid(None, 2048, true));
    }
    #[test]
    fn head_and_bodyless_statuses_ignore_representation_length() {
        let mut headers = HeaderMap::new();
        headers.insert(http::header::CONTENT_LENGTH, "4096".parse().unwrap());
        assert_eq!(
            expected_response_bytes(true, http::StatusCode::OK, &headers),
            Some(0)
        );
        assert_eq!(
            expected_response_bytes(false, http::StatusCode::NOT_MODIFIED, &headers),
            Some(0)
        );
        assert_eq!(
            expected_response_bytes(false, http::StatusCode::NO_CONTENT, &headers),
            Some(0)
        );
        assert_eq!(
            expected_response_bytes(false, http::StatusCode::PARTIAL_CONTENT, &headers),
            Some(4096)
        );
    }
}

#[cfg(test)]
mod route_lookup_tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// One complete RESP command at the front of `buffer` and its length.
    fn command(buffer: &[u8]) -> Option<(Vec<Vec<u8>>, usize)> {
        fn line(buffer: &[u8], from: usize) -> Option<(&[u8], usize)> {
            let end = from + buffer[from..].windows(2).position(|w| w == b"\r\n")?;
            Some((&buffer[from..end], end + 2))
        }
        fn number(line: &[u8], prefix: u8) -> usize {
            assert_eq!(line[0], prefix);
            std::str::from_utf8(&line[1..]).unwrap().parse().unwrap()
        }
        let (head, mut at) = line(buffer, 0)?;
        let mut parts = Vec::new();
        for _ in 0..number(head, b'*') {
            let (length, start) = line(buffer, at)?;
            let end = start + number(length, b'$');
            parts.push(buffer.get(start..end)?.to_vec());
            buffer.get(end..end + 2)?;
            at = end + 2;
        }
        Some((parts, at))
    }

    /// A registry that counts route lookups and answers none of them until
    /// told, so every caller that is going to ask has asked.
    async fn registry(
        lookups: Arc<AtomicUsize>,
        answer: tokio::sync::watch::Receiver<Option<String>>,
    ) -> RedisRouteRegistry {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let (mut read, mut write) = socket.into_split();
            let (replies, mut queued) = tokio::sync::mpsc::unbounded_channel::<bool>();
            tokio::spawn(async move {
                let mut answer = answer;
                while let Some(lookup) = queued.recv().await {
                    let reply = if lookup {
                        let answer = answer.wait_for(Option::is_some).await.unwrap();
                        let record = answer.as_ref().unwrap();
                        format!("${}\r\n{record}\r\n", record.len())
                    } else {
                        "+OK\r\n".to_owned()
                    };
                    write.write_all(reply.as_bytes()).await.unwrap();
                }
            });
            let mut buffer = Vec::new();
            loop {
                while let Some((parts, used)) = command(&buffer) {
                    buffer.drain(..used);
                    let lookup = parts[0].eq_ignore_ascii_case(b"GETRANGE");
                    if lookup {
                        lookups.fetch_add(1, Ordering::SeqCst);
                    }
                    replies.send(lookup).unwrap();
                }
                if read.read_buf(&mut buffer).await.unwrap_or(0) == 0 {
                    return;
                }
            }
        });
        let connection = redis::Client::open(format!("redis://{address}/"))
            .unwrap()
            .get_multiplexed_async_connection()
            .await
            .unwrap();
        RedisRouteRegistry::new(connection, "test".into(), Duration::from_secs(10)).unwrap()
    }

    fn test_forwarder(
        registry: RedisRouteRegistry,
    ) -> (IngressForwarder, VolumeRoute, VolumeRoute) {
        let peer = TrustedPeer {
            node: "owner".into(),
            boot: "boot".into(),
            address: "127.0.0.1:4443".parse().unwrap(),
            tls_server_name: "localhost".into(),
            pin: SpkiSha256::from_bytes([7; 32]),
        };
        let successor = TrustedPeer {
            node: "successor".into(),
            address: "127.0.0.1:4444".parse().unwrap(),
            pin: SpkiSha256::from_bytes([8; 32]),
            ..peer.clone()
        };
        // Stop just before the dial. No client has a warm connection, but
        // every caller goes through the full pre-dial discovery decision.
        let next = PeerProtocolRange::SUPPORTED.max + 1;
        let route = |peer: &TrustedPeer, fence| VolumeRoute {
            volume: "volume".into(),
            node: peer.node.clone(),
            boot: peer.boot.clone(),
            registration: "registration".into(),
            fence,
            address: peer.address,
            tls_server_name: peer.tls_server_name.clone(),
            protocols: PeerProtocolRange {
                min: next,
                max: next,
            },
        };
        let first = route(&peer, 1);
        let moved = route(&successor, 2);
        let client = PeerClient::new(
            quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap(),
            ApprovedPeerPins::new([peer.pin, successor.pin]).unwrap(),
            PeerTransportLimits::default(),
        )
        .unwrap();
        let forwarder = IngressForwarder::new(
            registry,
            Arc::new(PeerDirectory::new(vec![peer, successor]).unwrap()),
            Arc::new(client),
            ForwardOptions {
                route_cache_ttl: Duration::from_secs(5),
                refresh_active_routes: false,
                ..ForwardOptions::default()
            },
        )
        .unwrap();
        (forwarder, first, moved)
    }

    #[tokio::test]
    async fn concurrent_absent_lookups_share_only_reads_started_after_admission() {
        let lookups = Arc::new(AtomicUsize::new(0));
        let (answer, held) = tokio::sync::watch::channel(None);
        let (forwarder, first, _) = test_forwarder(registry(lookups.clone(), held).await);
        let timings = TimingCounters::default();
        let read = || Box::pin(forwarder.route("volume", &timings, None));
        // Keep the gate allocated even after the callers finish. A fresh
        // request must never reuse the preceding group's negative result.
        let _share = forwarder.route_lookups.join("volume").unwrap();
        let mut callers = Vec::new();
        for _ in 0..32 {
            let mut caller = read();
            assert!(futures_util::poll!(&mut caller).is_pending());
            callers.push(caller);
        }
        answer.send(Some(String::new())).unwrap();
        for result in futures_util::future::join_all(callers).await {
            assert!(matches!(result, Err(ForwardError::RouteUnavailable)));
        }
        // Caller one had already started its read. Caller two's read covers
        // all the remaining waiters, including those who missed the first.
        assert_eq!(lookups.load(Ordering::SeqCst), 2);
        assert_eq!(timings.snapshot().route_cache_misses, 2);
        assert_eq!(timings.snapshot().route_cache_hits, 0);
        answer.send(Some(first.encode().unwrap())).unwrap();
        assert_eq!(read().await.unwrap().0.route, first);
        assert_eq!(lookups.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn missing_routes_do_not_mask_a_new_publication_or_invalidation() {
        for change in ["unchanged", "publish", "invalidate", "malformed", "cancel"] {
            let lookups = Arc::new(AtomicUsize::new(0));
            let (answer, held) = tokio::sync::watch::channel(None);
            let (forwarder, first, moved) = test_forwarder(registry(lookups.clone(), held).await);
            let timings = TimingCounters::default();
            let read = || Box::pin(forwarder.route("volume", &timings, None));
            let share = forwarder.route_lookups.join("volume").unwrap();
            // Queue both callers before Redis is asked.
            let turn = share.turn().lock().await;
            let mut leader = read();
            let mut early = read();
            assert!(futures_util::poll!(&mut leader).is_pending());
            assert!(futures_util::poll!(&mut early).is_pending());
            drop(turn);
            assert!(futures_util::poll!(&mut leader).is_pending());
            tokio::time::timeout(Duration::from_secs(2), async {
                while lookups.load(Ordering::SeqCst) == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            if change == "invalidate" {
                // Even if the old record has already been evicted, a stream
                // can still report a failure against it during this read.
                forwarder.routes.invalidate(&first);
            }
            let reply = if change == "malformed" { "bad" } else { "" };
            answer.send(Some(reply.into())).unwrap();
            // The server has decided its reply. A later caller must ask
            // again even though the leader has not consumed it yet.
            let mut late = read();
            assert!(futures_util::poll!(&mut late).is_pending());
            if change == "cancel" {
                drop(leader);
            } else {
                assert!(matches!(leader.await, Err(ForwardError::RouteUnavailable)));
            }
            answer.send(Some(moved.encode().unwrap())).unwrap();
            if change == "publish" {
                forwarder
                    .routes
                    .insert(moved.clone(), Instant::now() + Duration::from_secs(5), 1);
            }
            if change == "unchanged" {
                assert!(matches!(early.await, Err(ForwardError::RouteUnavailable)));
                assert_eq!(lookups.load(Ordering::SeqCst), 1);
            } else {
                assert_eq!(early.await.unwrap().0.route, moved, "{change}");
            }
            assert_eq!(late.await.unwrap().0.route, moved, "{change}");
            let expected = if change == "publish" { 1 } else { 2 };
            assert_eq!(lookups.load(Ordering::SeqCst), expected, "{change}");
        }
    }

    #[tokio::test]
    async fn a_queued_lookup_gets_its_own_ttl_when_the_registry_recovers() {
        let lookups = Arc::new(AtomicUsize::new(0));
        let (answer, held) = tokio::sync::watch::channel(None);
        let (forwarder, first, _) = test_forwarder(registry(lookups.clone(), held).await);
        let timings = TimingCounters::default();
        let gate = forwarder.route_lookups.join("volume").unwrap();
        let turn = gate.turn().lock().await;
        let mut waiting = Vec::new();
        // A preceding caller stalls and then cancels. No queued caller
        // has dispatched its own registry GETRANGE yet.
        tokio::time::pause();
        for _ in 0..8 {
            let mut call = Box::pin(forwarder.route("volume", &timings, None));
            assert!(futures_util::poll!(&mut call).is_pending());
            waiting.push(call);
        }
        tokio::time::advance(forwarder.options.route_cache_ttl + Duration::from_millis(1)).await;
        tokio::time::resume();
        assert_eq!(lookups.load(Ordering::SeqCst), 0);
        answer.send(Some(first.encode().unwrap())).unwrap();
        drop(turn);
        for answer in futures_util::future::join_all(waiting).await {
            assert_eq!(answer.unwrap().0.route, first);
        }
        assert_eq!(lookups.load(Ordering::SeqCst), 1);
        assert_eq!(timings.snapshot().route_cache_coalesced_hits, 7);
    }

    #[tokio::test]
    async fn a_delayed_registry_reply_never_returns_an_owner_behind_the_cached_fence() {
        let lookups = Arc::new(AtomicUsize::new(0));
        let (answer, held) = tokio::sync::watch::channel(None);
        let (forwarder, first, moved) = test_forwarder(registry(lookups.clone(), held).await);
        let timings = TimingCounters::default();
        let mut waiting = Box::pin(forwarder.route("volume", &timings, None));
        assert!(futures_util::poll!(&mut waiting).is_pending());
        tokio::time::timeout(Duration::from_secs(2), async {
            while lookups.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        // The coalescing table can fill. A second, unshared read publishes
        // the successor while the first Redis response is still in transit.
        let current =
            forwarder
                .routes
                .insert(moved.clone(), Instant::now() + Duration::from_secs(5), 1);
        answer.send(Some(first.encode().unwrap())).unwrap();
        let (chosen, source) = waiting.await.unwrap();
        assert!(matches!(source, RouteSource::SharedLookup));
        assert!(Arc::ptr_eq(&chosen, &current));
        assert_eq!(lookups.load(Ordering::SeqCst), 1);
        assert!(Arc::ptr_eq(
            &current,
            &forwarder.routes.get("volume", Instant::now()).unwrap()
        ));
        assert_eq!(chosen.route, moved);
    }

    #[tokio::test]
    async fn concurrent_requests_on_a_cold_route_make_one_registry_lookup() {
        const CALLERS: usize = 8;
        let lookups = Arc::new(AtomicUsize::new(0));
        let (answer, held) = tokio::sync::watch::channel(None);
        let (forwarder, first, moved) = test_forwarder(registry(lookups.clone(), held).await);
        let request = || {
            Request::get("/v1/drives/volume/fs/data")
                .body(
                    http_body_util::Empty::new()
                        .map_err(|never| match never {})
                        .boxed_unsync(),
                )
                .unwrap()
        };
        let mut callers = Vec::new();
        for _ in 0..CALLERS {
            let mut caller = Box::pin(forwarder.forward(request()));
            // Each request misses the cache before the first reply arrives.
            assert!(futures_util::poll!(&mut caller).is_pending());
            callers.push(caller);
        }
        answer.send(Some(first.encode().unwrap())).unwrap();
        for response in futures_util::future::join_all(callers).await {
            assert!(matches!(response, Err(ForwardError::IncompatiblePeer)));
        }
        assert_eq!(
            lookups.load(Ordering::SeqCst),
            1,
            "callers for one cold route each asked the registry"
        );
        let timings = forwarder.diagnostics().reads;
        assert_eq!(timings.route_cache_misses, 1);
        assert_eq!(timings.route_cache_coalesced_hits, CALLERS as u64 - 1);

        // The next independent call finds an old route and no connection.
        // It must check Redis again, both on handoff and on withdrawal.
        answer.send(Some(moved.encode().unwrap())).unwrap();
        assert!(matches!(
            forwarder.forward(request()).await,
            Err(ForwardError::IncompatiblePeer)
        ));
        assert_eq!(lookups.load(Ordering::SeqCst), 2);
        assert_eq!(
            forwarder
                .routes
                .get("volume", Instant::now())
                .unwrap()
                .route,
            moved
        );
        answer.send(Some(String::new())).unwrap();
        assert!(matches!(
            forwarder.forward(request()).await,
            Err(ForwardError::RouteUnavailable)
        ));
        assert_eq!(lookups.load(Ordering::SeqCst), 3);
        assert!(forwarder.routes.get("volume", Instant::now()).is_none());

        // A late peer response can renew an expired entry while a caller
        // waits. It did not observe Redis, so the caller must still check.
        forwarder.routes.insert(first.clone(), Instant::now(), 1);
        let lookup = forwarder.route_lookups.join("volume").unwrap();
        let turn = lookup.turn().lock().await;
        let mut waiting = Box::pin(forwarder.forward(request()));
        assert!(futures_util::poll!(&mut waiting).is_pending());
        let now = Instant::now();
        forwarder
            .routes
            .renew(&first, now, now, Duration::from_secs(5));
        assert!(forwarder.routes.get("volume", now).is_some());
        drop(turn);
        assert!(matches!(waiting.await, Err(ForwardError::RouteUnavailable)));
        assert_eq!(lookups.load(Ordering::SeqCst), 4);
    }
}

#[cfg(test)]
mod upload_progress_tests {
    use super::{ForwardError, Upload, UploadProgress};
    use std::{sync::Arc, time::Duration};
    use tokio::time::{Instant, sleep};

    #[tokio::test]
    async fn empty_fin_completes_here_or_continues_the_same_future() {
        assert!(matches!(
            Upload::finish_empty(async { Ok(()) }),
            Upload::Complete(true)
        ));
        assert!(matches!(
            Upload::finish_empty(async { Err(ForwardError::OutcomeUnknown) }),
            Upload::Complete(false)
        ));
        let (ready, pending) = tokio::sync::oneshot::channel();
        let Upload::Running(mut task) =
            Upload::finish_empty(
                async move { pending.await.map_err(|_| ForwardError::OutcomeUnknown) },
            )
        else {
            panic!("pending FIN must allow early response headers")
        };
        ready.send(()).unwrap();
        assert!(matches!((&mut task.0).await, Ok(Ok(()))));
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_a_pending_empty_fin_aborts_its_work() {
        let (mut ready, pending) = tokio::sync::oneshot::channel::<()>();
        let upload =
            Upload::finish_empty(
                async move { pending.await.map_err(|_| ForwardError::OutcomeUnknown) },
            );
        assert!(matches!(&upload, Upload::Running(_)));
        drop(upload);
        tokio::time::timeout(Duration::from_secs(1), ready.closed())
            .await
            .expect("aborted");
    }

    #[tokio::test(start_paused = true)]
    async fn no_upload_keeps_the_original_deadline_after_a_slow_open() {
        let start = Instant::now();
        let idle = Duration::from_millis(100);
        sleep(Duration::from_millis(60)).await;
        let waited =
            UploadProgress::wait(None, std::future::pending::<()>(), start + idle, idle).await;
        assert!(waited.is_err());
        assert!(start.elapsed() >= idle);
        assert!(start.elapsed() < idle + Duration::from_millis(5));
    }

    #[tokio::test(start_paused = true)]
    async fn progress_already_seen_before_waiting_extends_the_first_timeout() {
        let start = Instant::now();
        let idle = Duration::from_millis(100);
        let progress = UploadProgress::new(start);
        sleep(Duration::from_millis(60)).await;
        progress.advanced();
        let waited = UploadProgress::wait(
            Some(&progress),
            sleep(Duration::from_millis(70)),
            start + idle,
            idle,
        )
        .await;
        assert!(waited.is_ok());
        assert!(start.elapsed() > idle);
    }

    // Keep the simulated chunk interval independent of runner load.
    #[tokio::test(start_paused = true)]
    async fn the_header_wait_lasts_while_the_upload_advances() {
        let idle = Duration::from_millis(150);
        let start = Instant::now();
        let progress = Arc::new(UploadProgress::new(start));
        let uploading = progress.clone();
        let upload = tokio::spawn(async move {
            for _ in 0..12 {
                sleep(Duration::from_millis(50)).await;
                uploading.advanced();
            }
        });
        // Ready long after both the deadline and one idle period.
        let waited = UploadProgress::wait(
            Some(&progress),
            sleep(Duration::from_millis(500)),
            start + idle,
            idle,
        )
        .await;
        assert!(waited.is_ok(), "the wait ended while the upload advanced");
        assert!(start.elapsed() >= Duration::from_millis(500));
        upload.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn the_header_wait_ends_when_the_upload_stalls() {
        let idle = Duration::from_millis(100);
        let start = Instant::now();
        let progress = UploadProgress::new(start);
        let waited = UploadProgress::wait(
            Some(&progress),
            sleep(Duration::from_secs(5)),
            start + idle,
            idle,
        )
        .await;
        assert!(waited.is_err());
        assert!(start.elapsed() >= idle);
        assert!(start.elapsed() < idle * 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stalled_upload_expires_one_idle_period_after_its_last_chunk() {
        let idle = Duration::from_millis(100);
        let start = Instant::now();
        let progress = UploadProgress::new(start);
        let send_chunk = async {
            sleep(Duration::from_millis(60)).await;
            progress.advanced();
            Instant::now()
        };
        let wait = UploadProgress::wait(
            Some(&progress),
            sleep(Duration::from_secs(5)),
            start + idle,
            idle,
        );
        let (sent, waited) = tokio::join!(send_chunk, wait);
        assert!(waited.is_err());
        assert!(sent.elapsed() >= idle);
        // Restarting the timer at the original deadline would wait 200 ms.
        assert!(start.elapsed() < idle * 2);
    }
}
