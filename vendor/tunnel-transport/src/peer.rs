//! Reusable, bounded HTTP/3 transport for authenticated relay peers.
//!
//! This module owns the QUIC/HTTP/3 connection lifecycle and body chunk
//! accounting.  It deliberately does not know about relay ownership,
//! tenants, Redis, or application routing.  A caller supplies a policy which
//! is evaluated after the peer certificate has been verified and before a
//! request body is admitted.

use arc_swap::ArcSwapOption;
use mount_rs_core::take_cell::TakeCell;
use std::{
    future::Future,
    net::SocketAddr,
    pin::Pin,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering},
    },
    task::{Context, Wake, Waker},
    time::Duration,
};

use bytes::Bytes;
use http::{Request, Response};
use mesh_http::{Body, BodyBudget, Chunk, LimitExceeded, ReceivedChunk};
use mesh_transport::h3_body;
use mesh_transport::requests::{RequestCounters, RequestGuard, RequestOutcome};
use thiserror::Error;
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, watch},
    task::{JoinHandle, JoinSet},
    time::{Instant, sleep_until, timeout, timeout_at},
};
use tokio_util::sync::CancellationToken;

use crate::{
    peer_probe::{ApprovedPeerPins, PeerProbeError, verified_peer_identity},
    tls::TlsIdentity,
};

pub use mesh_transport::flow::{
    DEFAULT_PEER_CONNECTION_BODY_BYTES, DEFAULT_PEER_STREAM_BODY_BYTES,
    DEFAULT_PEER_STREAMS_PER_CONNECTION,
};

/// The default maximum size of one body chunk exposed by this transport.
pub const DEFAULT_PEER_BODY_CHUNK_BYTES: usize = 64 * 1024;

/// The default number of simultaneously admitted peer connections.
pub const DEFAULT_PEER_CONNECTIONS: usize = 16;

/// The default number of distinct destinations retained by a client pool.
pub const DEFAULT_PEER_DESTINATIONS: usize = 32;

/// The default HTTP/3 header section bound.
pub const DEFAULT_PEER_HEADER_BYTES: usize = 16 * 1024;

/// The default deadline for a QUIC/TLS handshake and HTTP/3 setup.
pub const DEFAULT_PEER_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a connection checkout waits for a permit that is about to be
/// released before it reports typed capacity exhaustion.
///
/// Replacing an unusable pooled connection releases its permit when the last
/// handle drops, which is ordinarily immediate; this grace covers that handoff
/// without letting a caller sit on an exhausted pool. It is far below any
/// probe or request budget, so exhaustion stays observable as capacity rather
/// than surfacing as that caller's own timeout.
const CAPACITY_RELEASE_GRACE: Duration = Duration::from_millis(250);

/// The default absolute checkout/setup deadline for one request stream.
pub const DEFAULT_PEER_STREAM_TIMEOUT: Duration = Duration::from_secs(5 * 60);

/// The default QUIC and per-operation peer inactivity timeout.
pub const DEFAULT_PEER_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// The default bounded budget for a peer connection drain and joined shutdown.
pub const DEFAULT_PEER_DRAIN_TIMEOUT: Duration = Duration::from_secs(30);

pub use mesh_transport::pins::MAX_DYNAMIC_PEER_PINS;
use mesh_transport::pins::{PinUpdates, TooManyPins};

/// Bounds applied independently to peer connections, streams, and body
/// chunks.
///
/// `max_stream_body_bytes` and `max_connection_body_bytes` bound bytes that
/// are currently in flight through the transport in either direction.  A
/// returned receive chunk carries its reservation until the caller drops it;
/// a send reservation lasts until the write completes, is cancelled, or
/// fails.  An application forwarding queue must apply its own charged
/// reservation before retaining a copy.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PeerTransportLimits {
    /// Maximum body chunk accepted or returned by one API call.
    pub max_chunk_bytes: usize,
    /// Maximum in-flight body bytes across one request stream's directions.
    pub max_stream_body_bytes: usize,
    /// Maximum in-flight body bytes across one connection.
    pub max_connection_body_bytes: usize,
    /// Maximum active connections supervised by one server or client pool.
    pub max_connections: usize,
    /// Maximum active request streams on one connection.
    pub max_streams_per_connection: usize,
    /// Maximum distinct destinations retained by one client pool.
    pub max_destinations: usize,
    /// Maximum encoded HTTP/3 header section accepted from a peer.
    pub max_header_bytes: usize,
    /// Deadline for QUIC/TLS connection establishment and HTTP/3 setup.
    pub handshake_timeout: Duration,
    /// Absolute checkout/setup deadline for each admitted request stream.
    ///
    /// This is deliberately not a total lifetime for an admitted request.
    /// Long-lived streams are governed by [`Self::idle_timeout`] between
    /// transport operations.
    pub stream_timeout: Duration,
    /// Maximum allowed inactivity between HTTP/3 operations on a stream and
    /// the QUIC connection idle timeout advertised to the peer.
    pub idle_timeout: Duration,
    /// Absolute budget used while closing a peer connection and joining its
    /// child tasks.
    pub drain_timeout: Duration,
}

impl Default for PeerTransportLimits {
    fn default() -> Self {
        Self {
            max_chunk_bytes: DEFAULT_PEER_BODY_CHUNK_BYTES,
            max_stream_body_bytes: DEFAULT_PEER_STREAM_BODY_BYTES,
            max_connection_body_bytes: DEFAULT_PEER_CONNECTION_BODY_BYTES,
            max_connections: DEFAULT_PEER_CONNECTIONS,
            max_streams_per_connection: DEFAULT_PEER_STREAMS_PER_CONNECTION,
            max_destinations: DEFAULT_PEER_DESTINATIONS,
            max_header_bytes: DEFAULT_PEER_HEADER_BYTES,
            handshake_timeout: DEFAULT_PEER_HANDSHAKE_TIMEOUT,
            stream_timeout: DEFAULT_PEER_STREAM_TIMEOUT,
            idle_timeout: DEFAULT_PEER_IDLE_TIMEOUT,
            drain_timeout: DEFAULT_PEER_DRAIN_TIMEOUT,
        }
    }
}

impl PeerTransportLimits {
    /// Validate all configured bounds before creating a supervisor or pool.
    pub fn validate(&self) -> Result<(), PeerTransportError> {
        if self.max_chunk_bytes == 0
            || self.max_stream_body_bytes == 0
            || self.max_connection_body_bytes == 0
            || self.max_connections == 0
            || self.max_streams_per_connection == 0
            || self.max_destinations == 0
            || self.max_header_bytes == 0
            || self.handshake_timeout.is_zero()
            || self.stream_timeout.is_zero()
            || self.idle_timeout.is_zero()
            || self.drain_timeout.is_zero()
            || self.max_chunk_bytes > self.max_stream_body_bytes
            || self.max_stream_body_bytes > self.max_connection_body_bytes
        {
            return Err(PeerTransportError::InvalidLimits);
        }
        Ok(())
    }

    /// Construct and validate transport limits.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        max_chunk_bytes: usize,
        max_stream_body_bytes: usize,
        max_connection_body_bytes: usize,
        max_connections: usize,
        max_streams_per_connection: usize,
        max_destinations: usize,
        max_header_bytes: usize,
        handshake_timeout: Duration,
        stream_timeout: Duration,
    ) -> Result<Self, PeerTransportError> {
        let limits = Self {
            max_chunk_bytes,
            max_stream_body_bytes,
            max_connection_body_bytes,
            max_connections,
            max_streams_per_connection,
            max_destinations,
            max_header_bytes,
            handshake_timeout,
            stream_timeout,
            idle_timeout: DEFAULT_PEER_IDLE_TIMEOUT,
            drain_timeout: DEFAULT_PEER_DRAIN_TIMEOUT,
        };
        limits.validate()?;
        Ok(limits)
    }

    /// Construct and validate transport limits with explicit idle and drain
    /// policy values.
    #[allow(clippy::too_many_arguments)]
    pub fn new_with_timeouts(
        max_chunk_bytes: usize,
        max_stream_body_bytes: usize,
        max_connection_body_bytes: usize,
        max_connections: usize,
        max_streams_per_connection: usize,
        max_destinations: usize,
        max_header_bytes: usize,
        handshake_timeout: Duration,
        stream_timeout: Duration,
        idle_timeout: Duration,
        drain_timeout: Duration,
    ) -> Result<Self, PeerTransportError> {
        Self::new(
            max_chunk_bytes,
            max_stream_body_bytes,
            max_connection_body_bytes,
            max_connections,
            max_streams_per_connection,
            max_destinations,
            max_header_bytes,
            handshake_timeout,
            stream_timeout,
        )?
        .with_timeouts(idle_timeout, drain_timeout)
    }

    /// Return these limits with the deployment's peer idle and drain policy.
    ///
    /// The idle timeout is refreshed by each successful transport operation,
    /// so an active stream is not killed merely because it has been open for a
    /// long time.
    pub fn with_timeouts(
        mut self,
        idle_timeout: Duration,
        drain_timeout: Duration,
    ) -> Result<Self, PeerTransportError> {
        self.idle_timeout = idle_timeout;
        self.drain_timeout = drain_timeout;
        self.validate()?;
        Ok(self)
    }

    /// Apply this peer policy to a QUIC server configuration before creating
    /// its endpoint. QUIC idle timeout and stream ceilings are negotiated
    /// during the handshake and cannot be added after a connection is
    /// established.
    pub fn apply_to_server_config(
        &self,
        config: &mut quinn::ServerConfig,
    ) -> Result<(), PeerTransportError> {
        config.transport_config(self.quic_transport_config()?);
        Ok(())
    }

    /// Apply this peer policy to a QUIC client configuration before it is
    /// installed on an endpoint.
    pub fn apply_to_client_config(
        &self,
        config: &mut quinn::ClientConfig,
    ) -> Result<(), PeerTransportError> {
        config.transport_config(self.quic_transport_config()?);
        Ok(())
    }

    fn windows(&self) -> mesh_transport::flow::PeerWindows {
        mesh_transport::flow::PeerWindows {
            stream_bytes: self.max_stream_body_bytes,
            connection_bytes: self.max_connection_body_bytes,
            streams: self.max_streams_per_connection,
        }
    }

    /// Set the initial H3 stream counts and byte windows, preserving idle settings.
    /// Call before creating the endpoint. QUIC cannot retract credit that was
    /// already advertised to the peer during the handshake.
    pub fn apply_connection_windows(
        &self,
        transport: &mut quinn::TransportConfig,
    ) -> Result<(), PeerTransportError> {
        self.validate()?;
        if self
            .windows()
            .apply_initial(transport)
            .map_err(|_| PeerTransportError::InvalidLimits)?
        {
            transport.share_stream_receive_window();
        }
        Ok(())
    }

    fn quic_transport_config(&self) -> Result<Arc<quinn::TransportConfig>, PeerTransportError> {
        let mut transport = quinn::TransportConfig::default();
        self.apply_connection_windows(&mut transport)?;
        let idle_timeout = quinn::IdleTimeout::try_from(self.idle_timeout)
            .map_err(|_| PeerTransportError::InvalidLimits)?;
        transport.max_idle_timeout(Some(idle_timeout));
        Ok(Arc::new(transport))
    }
}

/// A bounded body chunk returned by or supplied to the peer transport.
///
/// Chunks returned by a receive operation retain their in-flight transport
/// reservation for as long as any clone of the chunk is retained.  Consuming
/// a chunk with [`Self::into_bytes`] transfers ownership to the caller and
/// releases that transport reservation; caller-owned copies are governed by
/// the caller's own budget.  Zero-length chunks carry no reservation metadata.
#[derive(Clone, PartialEq, Eq)]
pub struct PeerBodyChunk(Chunk);

impl std::fmt::Debug for PeerBodyChunk {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(formatter)
    }
}

impl PeerBodyChunk {
    /// Construct a chunk using the default 64 KiB chunk bound.
    pub fn new(bytes: Bytes) -> Result<Self, PeerTransportError> {
        Self::with_limit(bytes, DEFAULT_PEER_BODY_CHUNK_BYTES)
    }

    /// Construct a chunk with an explicit caller-selected bound.
    pub fn with_limit(bytes: Bytes, maximum: usize) -> Result<Self, PeerTransportError> {
        Ok(Self(Chunk::outbound(bytes, maximum)?))
    }

    /// Return the chunk length.
    #[must_use]
    pub fn len(&self) -> usize {
        self.as_bytes().len()
    }

    /// Return whether the chunk is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.as_bytes().is_empty()
    }

    /// Borrow the chunk bytes.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        self.0.as_ref()
    }

    /// Consume the wrapper and return the owned bytes.
    #[must_use]
    pub fn into_bytes(self) -> Bytes {
        self.0.into_bytes()
    }
}

/// A peer destination selected by the caller's membership snapshot.
///
/// The transport never resolves or chooses a destination.  The `server_name`
/// is used only for TLS certificate-name verification; the address must come
/// from an already-authorized membership record.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct PeerDestination {
    /// Private QUIC endpoint address.
    pub address: SocketAddr,
    /// TLS server name expected for the peer certificate.
    pub server_name: String,
}

impl PeerDestination {
    /// Construct a destination from an approved address and TLS name.
    #[must_use]
    pub fn new(address: SocketAddr, server_name: impl Into<String>) -> Self {
        Self {
            address,
            server_name: server_name.into(),
        }
    }
}

/// A redacted snapshot of one pooled peer connection's admission state.
///
/// This is intentionally observational: it does not expose certificates,
/// payloads, or endpoint names, and it cannot alter pool admission.  The
/// capacity fixtures use it to distinguish a full stream semaphore from a
/// closed pooled connection whose connection permit is still retained by a
/// long-lived stream handle.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PeerPoolConnectionStats {
    /// Number of stream permits currently available on this connection.
    pub available_stream_permits: usize,
    /// Configured stream permit ceiling for this connection.
    pub max_stream_permits: usize,
    /// Whether QUIC has reported a terminal close reason.
    pub closed: bool,
}

/// A bounded, redacted snapshot of the client pool.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PeerPoolStats {
    /// Number of connection permits not currently owned by a connection.
    pub available_connection_permits: usize,
    /// Configured connection permit ceiling.
    pub max_connection_permits: usize,
    /// Connections currently retained in the destination map.
    pub pooled_connections: Vec<PeerPoolConnectionStats>,
}

/// The transport stage currently executing for one request-stream open.
///
/// This observer is optional and read-only.  It exists for bounded fixtures
/// that need to distinguish stream-permit checkout, sender cloning, and
/// HTTP/3 dispatch when their outer deadline cancels an open attempt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum PeerTransportOpenStage {
    /// Waiting for the configured per-connection stream permit.
    StreamPermitCheckout = 0,
    /// Cloning the HTTP/3 request sender.
    SenderClone = 1,
    /// Dispatching the HTTP/3 request, including QUIC bidi-stream checkout.
    H3Dispatch = 2,
    /// The request stream was returned to the caller.
    Complete = 3,
}

/// A bounded stage observer for one transport request-stream attempt.
#[derive(Clone, Debug)]
pub struct PeerOpenProgress {
    stage: Arc<AtomicU8>,
}

impl PeerOpenProgress {
    /// Create an observer whose initial stage is stream-permit checkout.
    #[must_use]
    pub fn new() -> Self {
        Self {
            stage: Arc::new(AtomicU8::new(
                PeerTransportOpenStage::StreamPermitCheckout as u8,
            )),
        }
    }

    /// Return the last stage recorded by this request attempt.
    #[must_use]
    pub fn stage(&self) -> PeerTransportOpenStage {
        match self.stage.load(Ordering::Acquire) {
            1 => PeerTransportOpenStage::SenderClone,
            2 => PeerTransportOpenStage::H3Dispatch,
            3 => PeerTransportOpenStage::Complete,
            _ => PeerTransportOpenStage::StreamPermitCheckout,
        }
    }

    fn set_stage(&self, stage: PeerTransportOpenStage) {
        self.stage.store(stage as u8, Ordering::Release);
    }
}

impl Default for PeerOpenProgress {
    fn default() -> Self {
        Self::new()
    }
}

/// A bounded, immutable view of the relay SPKI pins currently approved by a
/// caller-owned membership coordinator.
///
/// An empty snapshot is fail-closed: it rejects every peer and causes active
/// connections whose pin is absent to close.  Transport does not mint or
/// validate membership records; callers must update [`SharedPeerPins`] only
/// from an already verified membership snapshot.
pub type PeerPinSnapshot = mesh_transport::pins::PinSnapshot<crate::SpkiSha256>;

trait VerifyPinSnapshot {
    fn verify(&self, identity: &TlsIdentity) -> Result<(), PeerProbeError>;
}

impl VerifyPinSnapshot for PeerPinSnapshot {
    fn verify(&self, identity: &TlsIdentity) -> Result<(), PeerProbeError> {
        if !identity.role().is_peer() {
            return Err(PeerProbeError::WrongPeerRole);
        }
        if !self.contains(identity.spki_sha256()) {
            return Err(PeerProbeError::UnapprovedPeer(identity.spki_sha256()));
        }
        Ok(())
    }
}

/// Shared dynamic relay pin state for peer clients and servers.
///
/// Updates publish a bounded watch revision.  Existing connections observe
/// revocation and close themselves; callers can invoke
/// [`PeerClient::refresh_pins`] or [`PeerClient::close_peer`] when they need a
/// joined cleanup point.  Replacing with an empty iterator is supported and
/// deliberately fails closed.  Certificate expiry is also a caller concern:
/// the membership coordinator must remove expired keys (or publish an empty
/// snapshot) so the watcher can close the corresponding connection.
#[derive(Clone, Debug)]
pub struct SharedPeerPins {
    updates: PinUpdates<crate::SpkiSha256>,
}

impl From<TooManyPins> for PeerTransportError {
    fn from(error: TooManyPins) -> Self {
        Self::TooManyPeerPins {
            observed: error.observed,
            maximum: MAX_DYNAMIC_PEER_PINS,
        }
    }
}

impl SharedPeerPins {
    /// Create dynamic pin state from the static pin set.
    pub fn new(pins: ApprovedPeerPins) -> Result<Self, PeerTransportError> {
        Ok(Self {
            updates: PinUpdates::new(Some(pins.pins))?,
        })
    }

    /// Create fail-closed dynamic pin state with no approved keys.
    #[must_use]
    pub fn empty() -> Self {
        Self {
            updates: PinUpdates::new(None).expect("empty pin set fits"),
        }
    }

    /// Return the current immutable pin snapshot.
    #[must_use]
    pub fn snapshot(&self) -> PeerPinSnapshot {
        self.updates.snapshot()
    }

    /// Replace the caller-verified membership. Empty input revokes every key.
    pub fn replace<I>(&self, pins: I) -> Result<(), PeerTransportError>
    where
        I: IntoIterator<Item = crate::SpkiSha256>,
    {
        Ok(self.updates.replace(pins)?)
    }

    /// Install a previously validated and deduplicated set without copying.
    pub fn replace_approved(&self, pins: ApprovedPeerPins) -> Result<(), PeerTransportError> {
        Ok(self.updates.replace_set(pins.pins)?)
    }

    fn subscribe(&self) -> watch::Receiver<PeerPinSnapshot> {
        self.updates.subscribe()
    }
}

/// Policy callback error returned when a caller rejects a request.
#[derive(Clone, Debug, Eq, PartialEq, Error)]
#[error("peer request rejected by caller policy")]
pub struct PeerPolicyRejected;

/// Routing/membership policy consulted after TLS peer authentication and
/// before request body admission.
pub trait PeerRequestPolicy: Send + Sync + 'static {
    /// Return `true` only when this authenticated peer and request are
    /// allowed by the caller's current membership snapshot.
    fn authorize(&self, identity: &TlsIdentity, request: &Request<()>) -> bool;
}

impl<F> PeerRequestPolicy for F
where
    F: Fn(&TlsIdentity, &Request<()>) -> bool + Send + Sync + 'static,
{
    fn authorize(&self, identity: &TlsIdentity, request: &Request<()>) -> bool {
        self(identity, request)
    }
}

/// A boxed asynchronous server request handler.
pub type PeerHandlerFuture = Pin<Box<dyn Future<Output = Result<(), PeerTransportError>> + Send>>;

/// Application callback for admitted peer requests.
pub trait PeerRequestHandler: Send + Sync + 'static {
    /// Handle one request after its headers and authenticated peer identity
    /// have been admitted.
    fn handle(
        &self,
        identity: TlsIdentity,
        request: Request<()>,
        stream: PeerServerStream,
    ) -> PeerHandlerFuture;
}

impl<F, Fut> PeerRequestHandler for F
where
    F: Fn(TlsIdentity, Request<()>, PeerServerStream) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), PeerTransportError>> + Send + 'static,
{
    fn handle(
        &self,
        identity: TlsIdentity,
        request: Request<()>,
        stream: PeerServerStream,
    ) -> PeerHandlerFuture {
        Box::pin(self(identity, request, stream))
    }
}

/// Errors from peer transport setup, admission, body bounds, or supervision.
#[derive(Debug, Error)]
pub enum PeerTransportError {
    /// One or more limits were zero, inconsistent, or otherwise unusable.
    #[error("peer transport limits are invalid")]
    InvalidLimits,
    /// The connection or destination pool is at capacity.
    #[error("peer transport capacity is exhausted")]
    Capacity,
    /// A dynamic pin snapshot exceeded its configured key bound.
    #[error("peer pin snapshot exceeds bound: observed {observed} keys, maximum {maximum}")]
    TooManyPeerPins {
        /// Number of keys observed before rejecting the snapshot.
        observed: usize,
        /// Maximum number of keys retained by one dynamic snapshot.
        maximum: usize,
    },
    /// The authenticated peer failed the role or SPKI check.
    #[error("peer authentication failed: {0}")]
    Authentication(String),
    /// No approved peer SPKI pins are published, so no peer can be dialled.
    ///
    /// This is a pre-dispatch outcome and is deliberately distinct from
    /// [`Self::Authentication`]: no peer certificate was examined, no socket
    /// was opened and nothing was written, because the caller's own
    /// membership coordinator currently publishes no trust evidence at all.
    /// A caller can therefore report it as `not_dispatched` and, since the
    /// coordinator republishes on its own bounded schedule, as retryable.
    #[error("no approved peer SPKI pins are published")]
    PinsUnavailable,
    /// A request was rejected by the caller-supplied policy.
    #[error("peer request rejected by caller policy")]
    PolicyRejected,
    /// A body chunk exceeded the explicit per-call bound.
    #[error("peer body chunk exceeds bound: observed {observed} bytes, maximum {maximum} bytes")]
    ChunkTooLarge {
        /// Bytes in the rejected chunk.
        observed: usize,
        /// Maximum permitted chunk bytes.
        maximum: usize,
    },
    /// A stream or connection body budget would be exceeded.
    #[error("peer body exceeds bound: observed {observed} bytes, maximum {maximum} bytes")]
    BodyTooLarge {
        /// Bytes observed after the rejected chunk.
        observed: usize,
        /// Maximum permitted bytes.
        maximum: usize,
    },
    /// A QUIC operation failed.
    #[error("peer QUIC operation failed: {0}")]
    Quic(String),
    /// An HTTP/3 operation failed.
    #[error("peer HTTP/3 operation failed: {0}")]
    H3(String),
    /// The peer is gracefully closing and did not process this request.
    ///
    /// This is a pre-dispatch outcome: either the request never reached the
    /// peer's request-stream admission boundary (HTTP/3 GOAWAY observed before
    /// the stream was created), or a raced stream was refused with
    /// `H3_REQUEST_REJECTED`, which per RFC 9114 means the peer did not process
    /// it.  Both are safe to report as `not_dispatched`.  A stream the peer
    /// reset for any other reason after it may have been dispatched still
    /// reports [`Self::H3`] or [`Self::Quic`], preserving `unknown` certainty.
    #[error("peer HTTP/3 connection is gracefully closing")]
    GoAway,
    /// A bounded operation exceeded its deadline.
    #[error("peer transport operation timed out")]
    Timeout,
    /// This relay retired the local peer identity the connection was
    /// established under (a completed key rotation, task row M8-C45), and
    /// closed it.  Nothing further is sent on the stream; whether the peer
    /// had already acted on an earlier request body is the caller's
    /// ordinary unknown-outcome question.  The peer sees an application
    /// close with reason [`LOCAL_IDENTITY_RETIRED_REASON`].
    #[error(
        "peer connection closed: this relay retired the local identity it was established under"
    )]
    LocalIdentityRetired,
    /// The caller cancelled a transport operation.
    #[error("peer transport operation cancelled")]
    Cancelled,
    /// A supervised task could not be joined.
    #[error("peer transport task failed: {0}")]
    Task(#[source] tokio::task::JoinError),
}

type ClientSender = h3::client::SendRequest<h3_quinn::OpenStreams, Bytes>;
type ClientStream = h3::client::RequestStream<h3_quinn::BidiStream<Bytes>, Bytes>;
type ClientSendStream = h3::client::RequestStream<h3_quinn::SendStream<Bytes>, Bytes>;
type ClientRecvStream = h3::client::RequestStream<h3_quinn::RecvStream, Bytes>;
type ServerStream = h3::server::RequestStream<h3_quinn::BidiStream<Bytes>, Bytes>;
type ServerSendStream = h3::server::RequestStream<h3_quinn::SendStream<Bytes>, Bytes>;
type ServerRecvStream = h3::server::RequestStream<h3_quinn::RecvStream, Bytes>;

/// Classify how a connection ended while its client driver was in a planned
/// GOAWAY drain.
///
/// Every local close of a pooled client connection -- `shutdown_until`, the
/// handle's `Drop` and the pin watcher -- cancels the connection's token
/// before it closes the connection.  So once that token is cancelled, the
/// close this driver observed may be the local one, which quinn reports as
/// `LocallyClosed` and h3 as `Remote error: Error undefined by h3: closed`.
/// That is the end the local side asked for, not a transport failure.  The
/// driver's cancellation arms are polled first, but on a multi-threaded
/// runtime the cancellation can land after the driver polled that arm and
/// before it polled the idle one, so the race has to be settled here (task
/// row M7-C105).  Without a local cancellation the peer's close is classified
/// by [`planned_idle_result`].
fn planned_drain_result(
    connection_result: h3::error::ConnectionError,
    cancel: &CancellationToken,
) -> Result<(), PeerTransportError> {
    if cancel.is_cancelled() {
        return Ok(());
    }
    planned_idle_result(connection_result)
}

fn planned_idle_result(
    connection_result: h3::error::ConnectionError,
) -> Result<(), PeerTransportError> {
    if connection_result.is_h3_no_error()
        || connection_result.is_remote_no_error_application_close()
    {
        Ok(())
    } else {
        Err(PeerTransportError::H3(connection_result.to_string()))
    }
}

/// Classify an HTTP/3 client stream error raised after a request stream was
/// created.  A peer that is gracefully closing refuses or resets the stream
/// with `RemoteClosing` or a `H3_REQUEST_REJECTED` terminate code; per
/// [RFC 9114 §8.1](https://www.rfc-editor.org/rfc/rfc9114.html#section-8.1)
/// `H3_REQUEST_REJECTED` means the owner did not process the request, so both
/// map to the typed pre-dispatch [`PeerTransportError::GoAway`]
/// (`not_dispatched`).  An already admitted stream that the owner reset for any
/// other reason keeps its generic HTTP/3 classification, preserving the
/// `unknown`-certainty contract for work that may have been dispatched.
fn classify_client_stream_error(error: h3::error::StreamError) -> PeerTransportError {
    match &error {
        h3::error::StreamError::RemoteClosing { .. } => PeerTransportError::GoAway,
        h3::error::StreamError::RemoteTerminate { code, .. }
            if *code == h3::error::Code::H3_REQUEST_REJECTED =>
        {
            PeerTransportError::GoAway
        }
        _ => PeerTransportError::H3(error.to_string()),
    }
}

impl From<h3_body::Error> for PeerTransportError {
    fn from(error: h3_body::Error) -> Self {
        match error {
            h3_body::Error::Timeout => Self::Timeout,
            h3_body::Error::Limit(error) => error.into(),
            h3_body::Error::Client(error) => classify_client_stream_error(error),
            h3_body::Error::Server(error) => Self::H3(error.to_string()),
        }
    }
}

impl From<LimitExceeded> for PeerTransportError {
    fn from(error: LimitExceeded) -> Self {
        match error {
            LimitExceeded::Chunk { observed, maximum } => Self::ChunkTooLarge { observed, maximum },
            LimitExceeded::Body { observed, maximum } => Self::BodyTooLarge { observed, maximum },
        }
    }
}

fn body_budget(
    limits: &PeerTransportLimits,
    connection_bytes: Arc<AtomicUsize>,
) -> Arc<BodyBudget> {
    BodyBudget::new(
        connection_bytes,
        limits.max_stream_body_bytes,
        limits.max_connection_body_bytes,
        limits.max_chunk_bytes,
    )
}

fn map_probe_error(error: PeerProbeError) -> PeerTransportError {
    PeerTransportError::Authentication(error.to_string())
}

/// Await one checkout step without resetting the caller's absolute deadline.
/// Pool lock, capacity, handshake, and H3 setup waits all use the same
/// deadline so a slow or cancelled creator cannot strand later waiters behind
/// a sequence of fresh per-phase timers.
async fn with_checkout_deadline<F, T>(
    cancel: &CancellationToken,
    deadline: Instant,
    future: F,
) -> Result<T, PeerTransportError>
where
    F: Future<Output = T>,
{
    tokio::select! {
        _ = cancel.cancelled() => Err(PeerTransportError::Cancelled),
        result = timeout_at(deadline, future) => {
            result.map_err(|_| PeerTransportError::Timeout)
        }
    }
}

fn spawn_pin_watcher(
    identity: &TlsIdentity,
    pins: &SharedPeerPins,
    connection: &quinn::Connection,
    cancel: CancellationToken,
) -> JoinHandle<()> {
    let pin = identity.spki_sha256();
    let mut updates = pins.subscribe();
    let connection = connection.clone();
    tokio::spawn(async move {
        loop {
            if !updates.borrow().contains(pin) {
                cancel.cancel();
                connection.close(quinn::VarInt::from_u32(0), b"peer pin revoked");
                break;
            }
            tokio::select! {
                _ = cancel.cancelled() => break,
                changed = updates.changed() => {
                    if changed.is_err() {
                        break;
                    }
                }
            }
        }
    })
}

fn configure_quic_connection(
    connection: &quinn::Connection,
    limits: &PeerTransportLimits,
) -> Result<(), PeerTransportError> {
    limits
        .windows()
        .apply_live(connection)
        .map_err(|_| PeerTransportError::InvalidLimits)
}

/// Server-side stream with a request body and response body on the same
/// long-lived HTTP/3 request stream.
pub struct PeerServerStream {
    inner: Option<ServerStream>,
    budget: Arc<BodyBudget>,
    permit: OwnedSemaphorePermit,
    idle_timeout: Duration,
}

impl PeerServerStream {
    fn new(
        inner: ServerStream,
        budget: Arc<BodyBudget>,
        permit: OwnedSemaphorePermit,
        idle_timeout: Duration,
    ) -> Self {
        Self {
            inner: Some(inner),
            budget,
            permit,
            idle_timeout,
        }
    }

    /// Split request receive and response send directions so they can make
    /// progress concurrently.  This is required for response headers/body to
    /// be sent before the request body reaches request-end.
    pub fn split(mut self) -> (PeerServerSend, PeerServerRecv) {
        let inner = self.inner.take().expect("peer server stream is present");
        let (send, recv) = inner.split();
        // Only split streams need shared ownership. Retained chunks keep
        // their byte budget independently of the last live stream half.
        let permit = Arc::new(self.permit);
        (
            PeerServerSend {
                inner: send,
                budget: self.budget.clone(),
                _permit: Arc::clone(&permit),
                idle_timeout: self.idle_timeout,
            },
            PeerServerRecv {
                inner: recv,
                budget: self.budget,
                _permit: permit,
                idle_timeout: self.idle_timeout,
            },
        )
    }

    /// Send response headers before reading or finishing the request body.
    pub async fn send_response(
        &mut self,
        response: Response<()>,
    ) -> Result<(), PeerTransportError> {
        let inner = self.inner.as_mut().expect("peer server stream is present");
        match timeout(self.idle_timeout, inner.send_response(response)).await {
            Ok(result) => result.map_err(|error| PeerTransportError::H3(error.to_string())),
            Err(_) => {
                inner.stop_stream(h3::error::Code::H3_REQUEST_CANCELLED);
                Err(PeerTransportError::Timeout)
            }
        }
    }

    /// Send one bounded response body chunk.
    pub async fn send_chunk(&mut self, chunk: Bytes) -> Result<(), PeerTransportError> {
        h3_body::server::send_chunk_until(
            self.inner.as_mut().expect("peer server stream is present"),
            &self.budget,
            Instant::now() + self.idle_timeout,
            chunk,
        )
        .await
        .map_err(PeerTransportError::from)
    }

    /// Send one logical body as bounded HTTP/3 body chunks.
    ///
    /// This preserves the supplied byte sequence as one application payload
    /// while allowing the transport to fragment it at its configured body
    /// chunk limit.  The peer record decoder reassembles records across these
    /// arbitrary HTTP/3 chunk boundaries.
    pub async fn send_chunked(&mut self, bytes: &[u8]) -> Result<(), PeerTransportError> {
        h3_body::server::send_body_until(
            self.inner.as_mut().expect("peer server stream is present"),
            &self.budget,
            Instant::now() + self.idle_timeout,
            Body::Borrowed(bytes),
        )
        .await
        .map_err(PeerTransportError::from)
    }

    /// Send one already bounded response body chunk.
    pub async fn send_body_chunk(
        &mut self,
        chunk: PeerBodyChunk,
    ) -> Result<(), PeerTransportError> {
        self.send_chunk(chunk.into_bytes()).await
    }

    /// Finish the response body.
    pub async fn finish(&mut self) -> Result<(), PeerTransportError> {
        let inner = self.inner.as_mut().expect("peer server stream is present");
        match timeout(self.idle_timeout, inner.finish()).await {
            Ok(result) => result.map_err(|error| PeerTransportError::H3(error.to_string())),
            Err(_) => {
                inner.stop_stream(h3::error::Code::H3_REQUEST_CANCELLED);
                Err(PeerTransportError::Timeout)
            }
        }
    }

    /// Receive one bounded request body chunk.
    pub async fn recv_chunk(&mut self) -> Result<Option<PeerBodyChunk>, PeerTransportError> {
        h3_body::server::recv_chunk_until(
            self.inner.as_mut().expect("peer server stream is present"),
            &self.budget,
            Instant::now() + self.idle_timeout,
        )
        .await
        .map(|chunk| chunk.map(PeerBodyChunk))
        .map_err(PeerTransportError::from)
    }

    /// Cancel both directions of this stream.
    pub fn cancel(&mut self) {
        if let Some(inner) = self.inner.as_mut() {
            inner.stop_sending(h3::error::Code::H3_REQUEST_CANCELLED);
            inner.stop_stream(h3::error::Code::H3_REQUEST_CANCELLED);
        }
    }
}

/// Server-side response sender returned by [`PeerServerStream::split`].
pub struct PeerServerSend {
    inner: ServerSendStream,
    budget: Arc<BodyBudget>,
    _permit: Arc<OwnedSemaphorePermit>,
    idle_timeout: Duration,
}

impl PeerServerSend {
    /// Send response headers before request-end.
    pub async fn send_response(
        &mut self,
        response: Response<()>,
    ) -> Result<(), PeerTransportError> {
        match timeout(self.idle_timeout, self.inner.send_response(response)).await {
            Ok(result) => result.map_err(|error| PeerTransportError::H3(error.to_string())),
            Err(_) => {
                self.inner
                    .stop_stream(h3::error::Code::H3_REQUEST_CANCELLED);
                Err(PeerTransportError::Timeout)
            }
        }
    }

    /// Send one bounded response body chunk.
    pub async fn send_chunk(&mut self, chunk: Bytes) -> Result<(), PeerTransportError> {
        h3_body::server::send_chunk_until(
            &mut self.inner,
            &self.budget,
            Instant::now() + self.idle_timeout,
            chunk,
        )
        .await
        .map_err(PeerTransportError::from)
    }

    /// Send one logical body as bounded HTTP/3 body chunks.
    ///
    /// The bytes remain one application payload; only the HTTP/3 body
    /// representation is fragmented at the configured transport limit.
    pub async fn send_chunked(&mut self, bytes: &[u8]) -> Result<(), PeerTransportError> {
        self.send_chunked_until(bytes, Instant::now() + self.idle_timeout)
            .await
    }

    /// Send one logical response body under an absolute deadline supplied by
    /// the caller's operation.  See
    /// [`PeerClientSend::send_chunked_until`] for the shared contract.
    pub async fn send_chunked_until(
        &mut self,
        bytes: &[u8],
        deadline: Instant,
    ) -> Result<(), PeerTransportError> {
        self.send_body_until(Body::Borrowed(bytes), deadline).await
    }

    /// Send owned or borrowed bytes under one absolute deadline. Owned
    /// frames retain their backing allocation through backpressure. Bound
    /// and charge that allocation until its last slice drops. For unbounded
    /// input use the borrowed form. Cancelling a pending DATA write resets
    /// this send direction. Discard the sender after cancellation.
    pub async fn send_body_until(
        &mut self,
        body: Body<'_>,
        deadline: Instant,
    ) -> Result<(), PeerTransportError> {
        h3_body::server::send_body_until(&mut self.inner, &self.budget, deadline, body)
            .await
            .map_err(PeerTransportError::from)
    }

    /// Send a bounded owned response body using the stream idle deadline.
    /// The ownership and cancellation rules of [`Self::send_body_until`] apply.
    pub async fn send_bytes(&mut self, bytes: Bytes) -> Result<(), PeerTransportError> {
        self.send_body_until(Body::Owned(bytes), Instant::now() + self.idle_timeout)
            .await
    }

    /// Send one already bounded response body chunk.
    pub async fn send_body_chunk(
        &mut self,
        chunk: PeerBodyChunk,
    ) -> Result<(), PeerTransportError> {
        self.send_chunk(chunk.into_bytes()).await
    }

    /// Finish the response body.
    pub async fn finish(&mut self) -> Result<(), PeerTransportError> {
        match timeout(self.idle_timeout, self.inner.finish()).await {
            Ok(result) => result.map_err(|error| PeerTransportError::H3(error.to_string())),
            Err(_) => {
                self.inner
                    .stop_stream(h3::error::Code::H3_REQUEST_CANCELLED);
                Err(PeerTransportError::Timeout)
            }
        }
    }

    /// Cancel the response direction.
    pub fn cancel(&mut self) {
        self.inner
            .stop_stream(h3::error::Code::H3_REQUEST_CANCELLED);
    }
}

/// Server-side request body receiver returned by [`PeerServerStream::split`].
pub struct PeerServerRecv {
    inner: ServerRecvStream,
    budget: Arc<BodyBudget>,
    _permit: Arc<OwnedSemaphorePermit>,
    idle_timeout: Duration,
}

impl PeerServerRecv {
    /// Configured idle bound for this peer's request body.
    #[must_use]
    pub fn idle_timeout(&self) -> Duration {
        self.idle_timeout
    }

    /// Receive one bounded request body chunk.
    pub async fn recv_chunk(&mut self) -> Result<Option<PeerBodyChunk>, PeerTransportError> {
        h3_body::server::recv_chunk_until(
            &mut self.inner,
            &self.budget,
            Instant::now() + self.idle_timeout,
        )
        .await
        .map(|chunk| chunk.map(PeerBodyChunk))
        .map_err(PeerTransportError::from)
    }

    /// Receive one request chunk with an inline reservation. Use this when
    /// transferring its bytes directly to the application without cloning.
    pub async fn recv_owned_chunk(&mut self) -> Result<Option<ReceivedChunk>, PeerTransportError> {
        h3_body::server::recv_owned_chunk_until(
            &mut self.inner,
            &self.budget,
            Instant::now() + self.idle_timeout,
        )
        .await
        .map_err(PeerTransportError::from)
    }

    /// Receive one bounded request body chunk under an absolute deadline
    /// supplied by the caller's operation instead of the idle timeout.
    ///
    /// A peer that is legitimately silent because it waits on this side's
    /// parked response is not idle-faulted; the caller's own bound (the
    /// consumer's absolute authorization deadline) applies.  Resets, request
    /// end and malformed chunks are still surfaced immediately.
    pub async fn recv_chunk_until(
        &mut self,
        deadline: Instant,
    ) -> Result<Option<PeerBodyChunk>, PeerTransportError> {
        h3_body::server::recv_chunk_until(&mut self.inner, &self.budget, deadline)
            .await
            .map(|chunk| chunk.map(PeerBodyChunk))
            .map_err(PeerTransportError::from)
    }

    /// Ask the peer to stop sending the request body.
    pub fn cancel(&mut self) {
        self.inner
            .stop_sending(h3::error::Code::H3_REQUEST_CANCELLED);
    }
}

/// Client-side request/response stream before splitting its directions.
pub struct PeerClientStream {
    inner: Option<ClientStream>,
    budget: Arc<BodyBudget>,
    permit: OwnedSemaphorePermit,
    _connection: Arc<ClientConnection>,
    idle_timeout: Duration,
}

impl PeerClientStream {
    /// Process-local connection sequence and HTTP/3 request stream ID for diagnostic traces.
    pub fn diagnostic_ids(&self) -> (u64, u64) {
        let stream = self.inner.as_ref().expect("peer client stream is present");
        (self._connection.diagnostic_id, stream.id().into_inner())
    }

    /// Split request sending and response receiving so both directions can
    /// make progress concurrently.
    pub fn split(mut self) -> (PeerClientSend, PeerClientRecv) {
        let inner = self.inner.take().expect("peer client stream is present");
        let (send, recv) = inner.split();
        // Only split streams need shared ownership. Retained chunks keep
        // their byte budget independently of the last live stream half.
        let permit = Arc::new(self.permit);
        (
            PeerClientSend {
                inner: send,
                budget: self.budget.clone(),
                _permit: Arc::clone(&permit),
                _connection: self._connection.clone(),
                idle_timeout: self.idle_timeout,
            },
            PeerClientRecv {
                inner: recv,
                budget: self.budget,
                _permit: permit,
                _connection: self._connection,
                idle_timeout: self.idle_timeout,
            },
        )
    }

    /// Send one bounded request body chunk.
    pub async fn send_chunk(&mut self, chunk: Bytes) -> Result<(), PeerTransportError> {
        let result = h3_body::client::send_chunk_until(
            self.inner.as_mut().expect("peer client stream is present"),
            &self.budget,
            Instant::now() + self.idle_timeout,
            chunk,
        )
        .await
        .map_err(PeerTransportError::from);
        self._connection.observe_stream_result(result)
    }

    /// Send one logical body as bounded HTTP/3 body chunks.
    ///
    /// This preserves the supplied byte sequence as one application payload
    /// while allowing the transport to fragment it at its configured body
    /// chunk limit.  The peer record decoder reassembles records across these
    /// arbitrary HTTP/3 chunk boundaries.
    pub async fn send_chunked(&mut self, bytes: &[u8]) -> Result<(), PeerTransportError> {
        let result = h3_body::client::send_body_until(
            self.inner.as_mut().expect("peer client stream is present"),
            &self.budget,
            Instant::now() + self.idle_timeout,
            Body::Borrowed(bytes),
        )
        .await
        .map_err(PeerTransportError::from);
        self._connection.observe_stream_result(result)
    }

    /// Send one already bounded request body chunk.
    pub async fn send_body_chunk(
        &mut self,
        chunk: PeerBodyChunk,
    ) -> Result<(), PeerTransportError> {
        self.send_chunk(chunk.into_bytes()).await
    }

    /// Finish the request body.
    pub async fn finish(&mut self) -> Result<(), PeerTransportError> {
        let inner = self.inner.as_mut().expect("peer client stream is present");
        let result = match timeout(self.idle_timeout, inner.finish()).await {
            Ok(result) => result.map_err(classify_client_stream_error),
            Err(_) => {
                inner.stop_stream(h3::error::Code::H3_REQUEST_CANCELLED);
                Err(PeerTransportError::Timeout)
            }
        };
        self._connection.observe_stream_result(result)
    }

    /// Receive response headers.  This may complete before the request body
    /// has been finished.
    pub async fn recv_response(&mut self) -> Result<Response<()>, PeerTransportError> {
        let inner = self.inner.as_mut().expect("peer client stream is present");
        let result = match timeout(self.idle_timeout, inner.recv_response()).await {
            Ok(result) => result.map_err(classify_client_stream_error),
            Err(_) => {
                inner.stop_stream(h3::error::Code::H3_REQUEST_CANCELLED);
                Err(PeerTransportError::Timeout)
            }
        };
        self._connection.observe_stream_result(result)
    }

    /// Receive one bounded response body chunk.
    pub async fn recv_chunk(&mut self) -> Result<Option<PeerBodyChunk>, PeerTransportError> {
        let result = h3_body::client::recv_chunk_until(
            self.inner.as_mut().expect("peer client stream is present"),
            &self.budget,
            Instant::now() + self.idle_timeout,
        )
        .await
        .map(|chunk| chunk.map(PeerBodyChunk))
        .map_err(PeerTransportError::from);
        self._connection.observe_stream_result(result)
    }

    /// Cancel both directions of this stream.
    pub fn cancel(&mut self) {
        if let Some(inner) = self.inner.as_mut() {
            inner.stop_stream(h3::error::Code::H3_REQUEST_CANCELLED);
        }
    }
}

/// Client-side request sender returned by [`PeerClientStream::split`].
pub struct PeerClientSend {
    inner: ClientSendStream,
    budget: Arc<BodyBudget>,
    _permit: Arc<OwnedSemaphorePermit>,
    _connection: Arc<ClientConnection>,
    idle_timeout: Duration,
}

impl PeerClientSend {
    /// Send one bounded request body chunk.
    pub async fn send_chunk(&mut self, chunk: Bytes) -> Result<(), PeerTransportError> {
        let result = h3_body::client::send_chunk_until(
            &mut self.inner,
            &self.budget,
            Instant::now() + self.idle_timeout,
            chunk,
        )
        .await
        .map_err(PeerTransportError::from);
        self._connection.observe_stream_result(result)
    }

    /// Send one logical body as bounded HTTP/3 body chunks.
    ///
    /// The bytes remain one application payload; only the HTTP/3 body
    /// representation is fragmented at the configured transport limit.
    pub async fn send_chunked(&mut self, bytes: &[u8]) -> Result<(), PeerTransportError> {
        self.send_chunked_until(bytes, Instant::now() + self.idle_timeout)
            .await
    }

    /// Send one logical body under an absolute deadline supplied by the
    /// caller's operation.
    ///
    /// Every physical write of this body is bounded by the same instant, so a
    /// blackholed peer cannot hold the writer past the operation's budget by
    /// accepting one chunk at a time.  An elapsed deadline cancels the send
    /// stream and returns [`PeerTransportError::Timeout`].
    pub async fn send_chunked_until(
        &mut self,
        bytes: &[u8],
        deadline: Instant,
    ) -> Result<(), PeerTransportError> {
        self.send_body_until(Body::Borrowed(bytes), deadline).await
    }

    /// Send owned or borrowed bytes under one absolute deadline. Owned
    /// frames retain their backing allocation through backpressure. Bound
    /// and charge that allocation until its last slice drops. For unbounded
    /// input use the borrowed form. Cancelling a pending DATA write resets
    /// this send direction. Discard the sender after cancellation.
    pub async fn send_body_until(
        &mut self,
        body: Body<'_>,
        deadline: Instant,
    ) -> Result<(), PeerTransportError> {
        let result =
            h3_body::client::send_body_until(&mut self.inner, &self.budget, deadline, body)
                .await
                .map_err(PeerTransportError::from);
        self._connection.observe_stream_result(result)
    }

    /// Send one already bounded request body chunk.
    pub async fn send_body_chunk(
        &mut self,
        chunk: PeerBodyChunk,
    ) -> Result<(), PeerTransportError> {
        self.send_chunk(chunk.into_bytes()).await
    }

    /// Finish the request body.
    pub async fn finish(&mut self) -> Result<(), PeerTransportError> {
        let result = match timeout(self.idle_timeout, self.inner.finish()).await {
            Ok(result) => result.map_err(classify_client_stream_error),
            Err(_) => {
                self.inner
                    .stop_stream(h3::error::Code::H3_REQUEST_CANCELLED);
                Err(PeerTransportError::Timeout)
            }
        };
        self._connection.observe_stream_result(result)
    }

    /// Cancel the request direction.
    pub fn cancel(&mut self) {
        self.inner
            .stop_stream(h3::error::Code::H3_REQUEST_CANCELLED);
    }
}

/// Client-side response receiver returned by [`PeerClientStream::split`].
pub struct PeerClientRecv {
    inner: ClientRecvStream,
    budget: Arc<BodyBudget>,
    _permit: Arc<OwnedSemaphorePermit>,
    _connection: Arc<ClientConnection>,
    idle_timeout: Duration,
}

impl PeerClientRecv {
    /// Receive response headers before request-end.
    pub async fn recv_response(&mut self) -> Result<Response<()>, PeerTransportError> {
        let result = match timeout(self.idle_timeout, self.inner.recv_response()).await {
            Ok(result) => result.map_err(classify_client_stream_error),
            Err(_) => {
                self.inner
                    .stop_sending(h3::error::Code::H3_REQUEST_CANCELLED);
                Err(PeerTransportError::Timeout)
            }
        };
        self._connection.observe_stream_result(result)
    }

    /// Receive one bounded response body chunk.
    pub async fn recv_chunk(&mut self) -> Result<Option<PeerBodyChunk>, PeerTransportError> {
        let result = h3_body::client::recv_chunk_until(
            &mut self.inner,
            &self.budget,
            Instant::now() + self.idle_timeout,
        )
        .await
        .map(|chunk| chunk.map(PeerBodyChunk))
        .map_err(PeerTransportError::from);
        self._connection.observe_stream_result(result)
    }

    /// Receive one response chunk with an inline reservation under the
    /// caller's absolute deadline, as in [`Self::recv_chunk_until`].
    pub async fn recv_owned_chunk_until(
        &mut self,
        deadline: Instant,
    ) -> Result<Option<ReceivedChunk>, PeerTransportError> {
        let result =
            h3_body::client::recv_owned_chunk_until(&mut self.inner, &self.budget, deadline)
                .await
                .map_err(PeerTransportError::from);
        self._connection.observe_stream_result(result)
    }

    /// Receive one bounded response body chunk under an absolute deadline
    /// supplied by the caller's operation instead of the idle timeout.
    ///
    /// The mirror of [`PeerServerRecv::recv_chunk_until`] on the ingress
    /// side.  A saturated-but-healthy owner is legitimately silent while it
    /// queues this response, so it is not idle-faulted; the caller's own
    /// bound (the consumer's absolute authorization deadline) applies.
    /// Resets, response end and malformed chunks are still surfaced
    /// immediately, and the QUIC connection idle timeout remains the
    /// transport-level liveness check for a peer that has actually gone
    /// away.
    pub async fn recv_chunk_until(
        &mut self,
        deadline: Instant,
    ) -> Result<Option<PeerBodyChunk>, PeerTransportError> {
        let result = h3_body::client::recv_chunk_until(&mut self.inner, &self.budget, deadline)
            .await
            .map(|chunk| chunk.map(PeerBodyChunk))
            .map_err(PeerTransportError::from);
        self._connection.observe_stream_result(result)
    }

    /// Ask the peer to stop sending the response body.
    pub fn cancel(&mut self) {
        self.inner
            .stop_sending(h3::error::Code::H3_REQUEST_CANCELLED);
    }
}

/// GOAWAY is a one-way signal. Reusing a connection and opening a stream
/// each check it, while only the driver and queued requests need a wake.
#[derive(Default)]
struct PeerGoAway {
    seen: AtomicBool,
    wake: tokio::sync::Notify,
}

impl PeerGoAway {
    fn observed(&self) -> bool {
        self.seen.load(Ordering::Acquire)
    }

    fn observe(&self) {
        if !self.seen.swap(true, Ordering::AcqRel) {
            self.wake.notify_waiters();
        }
    }

    async fn announced(&self) {
        // notify_waiters covers futures created before the announcement,
        // even before their first poll. Later arrivals see the flag.
        let event = self.wake.notified();
        if !self.observed() {
            event.await;
        }
    }

    fn after_wait(
        &self,
        local: &CancellationToken,
        permit: Option<OwnedSemaphorePermit>,
    ) -> Result<OwnedSemaphorePermit, PeerTransportError> {
        // A GOAWAY can arrive between the stop and grant branch polls.
        if !self.observed() {
            return permit.ok_or(PeerTransportError::Capacity);
        }
        if local.is_cancelled() {
            Err(PeerTransportError::Cancelled)
        } else {
            Err(PeerTransportError::GoAway)
        }
    }
}

struct ClientConnection {
    diagnostic_id: u64,
    destination: Arc<PeerDestination>,
    identity: TlsIdentity,
    pin_provider: SharedPeerPins,
    connection: quinn::Connection,
    sender: ClientSender,
    stream_permits: Arc<Semaphore>,
    connection_bytes: Arc<AtomicUsize>,
    limits: PeerTransportLimits,
    cancel: CancellationToken,
    /// A peer-observed H3 GOAWAY asks the client driver to acknowledge it
    /// after every existing stream lease has been returned.  This is kept
    /// separate from `cancel`, which is reserved for emergency/local close.
    planned_remote_closing: Arc<PeerGoAway>,
    // Each is taken once, by shutdown or `Drop`.
    driver: TakeCell<JoinHandle<Result<(), PeerTransportError>>>,
    pin_watcher: TakeCell<JoinHandle<()>>,
    /// The local peer identity generation read immediately before this
    /// connection's handshake began (0 when the client has no rotating
    /// identity).  Read *before* the dial, so a rotation racing the handshake
    /// can only make a connection look older than it is -- which retires it
    /// early -- and never newer.
    local_generation: u64,
    /// Set when [`PeerClient::retire_local_generations_before`] closes this
    /// connection, so its streams report the typed cause.
    retired: AtomicBool,
    _connection_permit: OwnedSemaphorePermit,
}

/// The QUIC application close code a relay uses when it closes a connection
/// established under a local peer identity it has retired.  Distinct from
/// the transport's ordinary `0` so a peer's diagnostics can tell a rotation
/// apart from a shutdown.
pub const LOCAL_IDENTITY_RETIRED_CODE: u32 = 0x4b52;

/// The close reason sent with [`LOCAL_IDENTITY_RETIRED_CODE`].
pub const LOCAL_IDENTITY_RETIRED_REASON: &[u8] = b"local identity retired";

impl ClientConnection {
    fn is_closed(&self) -> bool {
        self.connection.close_reason().is_some() || self.cancel.is_cancelled()
    }

    /// Record a stream-level outcome on its pooled connection.
    ///
    /// A typed [`PeerTransportError::GoAway`] observed on an already opened
    /// stream means the peer is closing this connection, so later opens are
    /// gated pre-dispatch here exactly as they are after a GOAWAY observed at
    /// request open; the existing driver still owns the bounded
    /// acknowledgement and lease drain.  Every other result passes through.
    fn observe_stream_result<T>(
        &self,
        result: Result<T, PeerTransportError>,
    ) -> Result<T, PeerTransportError> {
        if matches!(result, Err(PeerTransportError::GoAway)) {
            self.planned_remote_closing.observe();
        }
        match result {
            // The typed cause wins over whatever the torn-down stream reported.
            Err(_) if self.retired.load(Ordering::Acquire) => {
                Err(PeerTransportError::LocalIdentityRetired)
            }
            other => other,
        }
    }

    /// Close this connection because its local identity was retired.
    async fn retire_local_identity(&self, deadline: Instant) {
        self.retired.store(true, Ordering::Release);
        // Cancel before closing, as every local close does (M7-C105), so the
        // driver classifies the close as the one this side asked for.
        self.cancel.cancel();
        self.connection.close(
            quinn::VarInt::from_u32(LOCAL_IDENTITY_RETIRED_CODE),
            LOCAL_IDENTITY_RETIRED_REASON,
        );
        let _ = self.shutdown_until(deadline).await;
    }

    /// Keep a parked checkout's place in the same FIFO queue. Register
    /// QUIC's close notification only if the first acquisition is pending.
    /// The stream semaphore also belongs to admitted streams and drains.
    async fn acquire_stream_permit_until(
        &self,
        deadline: Instant,
    ) -> Result<OwnedSemaphorePermit, PeerTransportError> {
        use std::task::Poll;

        if self.cancel.is_cancelled() {
            return Err(PeerTransportError::Cancelled);
        }
        let permit = self.stream_permits.clone().acquire_owned();
        tokio::pin!(permit);
        let first = std::future::poll_fn(|cx| Poll::Ready(permit.as_mut().poll(cx))).await;
        if let Poll::Ready(result) = first {
            return result.map_err(|_| PeerTransportError::Capacity);
        }

        tokio::select! {
            biased;
            () = self.cancel.cancelled() => Err(PeerTransportError::Cancelled),
            () = self.planned_remote_closing.announced() => Err(PeerTransportError::GoAway),
            _ = self.connection.closed() => {
                // Local close can race this poll after the first branch ran.
                if self.cancel.is_cancelled() {
                    Err(PeerTransportError::Cancelled)
                } else if self.planned_remote_closing.observed() {
                    Err(PeerTransportError::GoAway)
                } else {
                    Err(PeerTransportError::Quic("peer connection is closed".to_owned()))
                }
            }
            result = timeout_at(deadline, permit) => {
                self.planned_remote_closing.after_wait(&self.cancel, result.ok().and_then(Result::ok))
            }
        }
    }

    async fn open(
        self: &Arc<Self>,
        request: Request<()>,
    ) -> Result<PeerClientStream, PeerTransportError> {
        self.open_until(request, Instant::now() + self.limits.stream_timeout)
            .await
    }

    /// Open a request stream before an absolute caller-owned deadline.
    ///
    /// The permit wait has its own configured stream checkout bound, clipped
    /// to the caller deadline, and is the only setup step classified as
    /// [`PeerTransportError::Capacity`] on expiry.  HTTP/3
    /// request dispatch retains the ordinary [`PeerTransportError::Timeout`]
    /// classification when the caller deadline expires.
    async fn open_until(
        self: &Arc<Self>,
        request: Request<()>,
        deadline: Instant,
    ) -> Result<PeerClientStream, PeerTransportError> {
        self.open_until_with_progress(request, deadline, None).await
    }

    async fn open_until_with_progress(
        self: &Arc<Self>,
        request: Request<()>,
        deadline: Instant,
        progress: Option<&PeerOpenProgress>,
    ) -> Result<PeerClientStream, PeerTransportError> {
        self.pin_provider
            .snapshot()
            .verify(&self.identity)
            .map_err(map_probe_error)?;
        if self.connection.close_reason().is_some() {
            return Err(PeerTransportError::Quic(
                "peer connection is closed".to_owned(),
            ));
        }
        if self.planned_remote_closing.observed() {
            // Once a peer GOAWAY has been observed, do not acquire a permit
            // or touch the sender again.  The existing driver owns the
            // bounded acknowledgement and stream-lease drain.
            return Err(PeerTransportError::GoAway);
        }
        let traced = request
            .headers()
            .get("x-mount-peer-timing")
            .is_some_and(|v| v == "1");
        let admission_start = traced.then(Instant::now);
        let permit_deadline = std::cmp::min(deadline, Instant::now() + self.limits.stream_timeout);
        if let Some(progress) = progress {
            progress.set_stage(PeerTransportOpenStage::StreamPermitCheckout);
        }
        let permit = self.acquire_stream_permit_until(permit_deadline).await?;
        let permit_done = traced.then(Instant::now);
        if let Some(progress) = progress {
            progress.set_stage(PeerTransportOpenStage::SenderClone);
        }
        let mut sender = self.sender.clone();
        let sender_cloned = traced.then(Instant::now);
        if let Some(progress) = progress {
            progress.set_stage(PeerTransportOpenStage::H3Dispatch);
        }
        let stream = with_checkout_deadline(&self.cancel, deadline, sender.send_request(request))
            .await?
            .map_err(|error| {
                let classified = classify_client_stream_error(error);
                if matches!(classified, PeerTransportError::GoAway) {
                    // Do not reuse the emergency token: a peer that is closing
                    // has not dispatched this request (`RemoteClosing`, or an
                    // `H3_REQUEST_REJECTED` reset of a raced stream), while
                    // existing streams must remain alive until their leases are
                    // returned.
                    self.planned_remote_closing.observe();
                }
                classified
            })?;
        let dispatch_done = traced.then(Instant::now);
        drop(sender);
        if let (Some(start), Some(permit), Some(cloned), Some(end)) =
            (admission_start, permit_done, sender_cloned, dispatch_done)
        {
            for (stage, duration) in [
                ("stream_permit", permit - start),
                ("sender_clone", cloned - permit),
                ("h3_dispatch", end - cloned),
            ] {
                tracing::trace!(target:"mount_audit_pool",stage,ns=duration.as_nanos() as u64);
            }
        }

        let budget = body_budget(&self.limits, self.connection_bytes.clone());
        if let Some(progress) = progress {
            progress.set_stage(PeerTransportOpenStage::Complete);
        }
        Ok(PeerClientStream {
            inner: Some(stream),
            budget,
            permit,
            _connection: self.clone(),
            idle_timeout: self.limits.idle_timeout,
        })
    }

    async fn shutdown_until(&self, deadline: Instant) -> Result<(), PeerTransportError> {
        self.cancel.cancel();
        self.connection
            .close(quinn::VarInt::from_u32(0), b"shutdown");
        let driver = self.driver.take();
        let watcher = self.pin_watcher.take();
        let mut first_error = None;
        if let Some(driver) = driver {
            match join_handle_until(driver, deadline).await {
                Some(Err(error)) => first_error = Some(PeerTransportError::Task(error)),
                Some(Ok(Err(error))) => first_error = Some(error),
                None => {
                    first_error.get_or_insert(PeerTransportError::Timeout);
                    tracing::warn!("peer HTTP/3 driver exceeded drain timeout");
                }
                Some(Ok(Ok(()))) => {}
            }
        }
        if let Some(watcher) = watcher {
            match join_handle_until(watcher, deadline).await {
                Some(Err(error)) => {
                    first_error.get_or_insert(PeerTransportError::Task(error));
                }
                None => {
                    first_error.get_or_insert(PeerTransportError::Timeout);
                    tracing::warn!("peer pin watcher exceeded drain timeout");
                }
                Some(Ok(())) => {}
            }
        }
        if let Some(error) = first_error {
            return Err(error);
        }
        Ok(())
    }

    async fn shutdown(&self) -> Result<(), PeerTransportError> {
        self.shutdown_until(Instant::now() + self.limits.drain_timeout)
            .await
    }
}

async fn join_handle_until<T>(
    mut handle: JoinHandle<T>,
    deadline: Instant,
) -> Option<Result<T, tokio::task::JoinError>> {
    match timeout_at(deadline, &mut handle).await {
        Ok(result) => Some(result),
        Err(_) => {
            handle.abort();
            let _ = handle.await;
            None
        }
    }
}

async fn join_handle_until_bounded<T>(
    mut handle: JoinHandle<T>,
    deadline: Instant,
) -> Option<Result<T, tokio::task::JoinError>> {
    match timeout_at(deadline, &mut handle).await {
        Ok(result) => Some(result),
        Err(_) => {
            handle.abort();
            // Do not await an aborted planned-drain task beyond the shared
            // deadline.  A task that does not join in this final bounded
            // window is reported as incomplete by the caller; dropping the
            // handle here cannot extend the transport drain budget.
            let _ = timeout_at(deadline, &mut handle).await;
            None
        }
    }
}

const FORCED_JOIN_GRACE: Duration = Duration::from_millis(100);

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct DrainOutcome {
    forced: bool,
    incomplete: bool,
}

async fn drain_peer_tasks(
    tasks: &mut JoinSet<Result<(), PeerTransportError>>,
    deadline: Instant,
    cancellation_requested: bool,
    first_error: &mut Option<PeerTransportError>,
    label: &'static str,
) -> DrainOutcome {
    drain_peer_tasks_with_grace(
        tasks,
        deadline,
        cancellation_requested,
        first_error,
        label,
        true,
        true,
    )
    .await
}

/// Drain a task group without recording an individual task's own error as the
/// group's failure.  Used for forwarded-stream groups, where a stream ending
/// with an error is a stream-local lifecycle event (exactly as in normal
/// serving) and only a forced-deadline abort or a task panic fails the drain.
async fn drain_peer_tasks_without_recording_task_errors(
    tasks: &mut JoinSet<Result<(), PeerTransportError>>,
    deadline: Instant,
    cancellation_requested: bool,
    first_error: &mut Option<PeerTransportError>,
    label: &'static str,
) -> DrainOutcome {
    drain_peer_tasks_with_grace(
        tasks,
        deadline,
        cancellation_requested,
        first_error,
        label,
        true,
        false,
    )
    .await
}

async fn drain_peer_tasks_with_grace(
    tasks: &mut JoinSet<Result<(), PeerTransportError>>,
    deadline: Instant,
    cancellation_requested: bool,
    first_error: &mut Option<PeerTransportError>,
    label: &'static str,
    reserve_grace: bool,
    record_task_errors: bool,
) -> DrainOutcome {
    let wait_deadline = if cancellation_requested || !reserve_grace {
        deadline
    } else {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining > FORCED_JOIN_GRACE {
            deadline - FORCED_JOIN_GRACE
        } else {
            deadline
        }
    };
    let mut outcome = DrainOutcome::default();
    loop {
        match timeout_at(wait_deadline, tasks.join_next()).await {
            Ok(Some(Ok(Ok(())))) => {}
            Ok(Some(Ok(Err(error)))) if cancellation_requested || !record_task_errors => {
                tracing::debug!(
                    ?error,
                    task_group = label,
                    "peer task stopped during shutdown"
                );
            }
            Ok(Some(Ok(Err(error)))) => {
                first_error.get_or_insert(error);
            }
            Ok(Some(Err(error))) => {
                first_error.get_or_insert(PeerTransportError::Task(error));
            }
            Ok(None) => break,
            Err(_) => {
                tracing::warn!(
                    task_group = label,
                    "peer drain deadline exceeded; aborting tasks"
                );
                outcome.forced = true;
                // A forced abort is a terminal timeout outcome even when all
                // cancelled tasks subsequently join. Never report a forced
                // drain as a clean success. Emergency cancellation preserves
                // the existing full join; planned drains reserve the final
                // grace window and report incomplete cleanup explicitly.
                if !cancellation_requested {
                    first_error.get_or_insert(PeerTransportError::Timeout);
                }
                tasks.abort_all();
                if cancellation_requested {
                    while tasks.join_next().await.is_some() {}
                    break;
                }
                loop {
                    match timeout_at(deadline, tasks.join_next()).await {
                        Ok(Some(_)) => {}
                        Ok(None) => break,
                        Err(_) => {
                            outcome.incomplete = true;
                            first_error.get_or_insert(PeerTransportError::Timeout);
                            tasks.abort_all();
                            break;
                        }
                    }
                }
                break;
            }
        }
    }
    outcome
}

impl Drop for ClientConnection {
    fn drop(&mut self) {
        self.cancel.cancel();
        self.connection
            .close(quinn::VarInt::from_u32(0), b"connection dropped");
        if let Some(driver) = self.driver.take() {
            driver.abort();
        }
        if let Some(watcher) = self.pin_watcher.take() {
            watcher.abort();
        }
    }
}

/// A reusable handle to one authenticated, pooled peer connection.
#[derive(Clone)]
pub struct PeerConnectionHandle {
    inner: Arc<ClientConnection>,
}

impl PeerConnectionHandle {
    /// Return the destination selected by the caller's membership snapshot.
    #[must_use]
    pub fn destination(&self) -> &PeerDestination {
        &self.inner.destination
    }

    /// Return the verified peer identity obtained from the TLS connection.
    #[must_use]
    pub fn peer_identity(&self) -> &TlsIdentity {
        &self.inner.identity
    }

    /// Body bytes currently charged against this connection's budget:
    /// in-flight sends and received chunks not yet dropped.  A payload-free
    /// diagnostic (task row M7-C120): it reads the same counter the budget
    /// enforces.
    #[must_use]
    pub fn body_bytes_charged(&self) -> usize {
        self.inner.connection_bytes.load(Ordering::Acquire)
    }

    /// Open one request stream on this reusable connection.
    pub async fn open(&self, request: Request<()>) -> Result<PeerClientStream, PeerTransportError> {
        self.inner.open(request).await
    }

    /// Open one request stream before an absolute transport deadline.
    ///
    /// This is used by bounded health probes so stream-permit exhaustion can
    /// be reported as capacity even when the probe deadline is shorter than
    /// the connection's normal stream checkout timeout.  Sender locking and
    /// HTTP/3 dispatch retain their normal timeout classification.
    pub async fn open_until(
        &self,
        request: Request<()>,
        deadline: Instant,
    ) -> Result<PeerClientStream, PeerTransportError> {
        self.inner.open_until(request, deadline).await
    }

    /// Open one request stream while recording the bounded transport stage.
    ///
    /// The observer is scoped to this attempt and does not alter admission,
    /// deadlines, or transport error classification.
    pub async fn open_with_progress(
        &self,
        request: Request<()>,
        progress: &PeerOpenProgress,
    ) -> Result<PeerClientStream, PeerTransportError> {
        self.inner
            .open_until_with_progress(
                request,
                Instant::now() + self.inner.limits.stream_timeout,
                Some(progress),
            )
            .await
    }

    /// Authorize and open a request using a caller-owned membership snapshot.
    ///
    /// This check is local to the caller and is deliberately repeated by a
    /// receiving [`PeerServer`] before it admits the request body.
    pub async fn open_with_policy<P>(
        &self,
        request: Request<()>,
        policy: &P,
    ) -> Result<PeerClientStream, PeerTransportError>
    where
        P: PeerRequestPolicy,
    {
        if !policy.authorize(&self.inner.identity, &request) {
            return Err(PeerTransportError::PolicyRejected);
        }
        self.inner.open(request).await
    }

    /// Cancel and join the connection's HTTP/3 driver task.
    pub async fn shutdown(&self) -> Result<(), PeerTransportError> {
        self.inner.shutdown().await
    }
}

#[path = "peer_pool.rs"]
mod peer_pool;

struct PeerPoolState {
    connections: peer_pool::PublishedPool,
    /// One gate per destination being dialled.  The table is published; the
    /// gate inside it is still held across the dial, so two callers cannot
    /// dial one destination at once.
    dial_locks: peer_pool::DialLocks,
    /// Connections established under a superseded local peer identity that
    /// still carry in-flight streams.  Bounded by
    /// [`MAX_ROTATION_DRAINING_CONNECTIONS`]; each is closed when its streams
    /// finish, at the drain budget, or when its generation is retired.
    draining: peer_pool::DrainSet,
}

/// The most connections a client keeps draining under a superseded local
/// peer identity at once.
///
/// Each drained predecessor has exactly one replacement dialed under the
/// current identity, so this bounds the **additional outbound** connections a
/// rotation adds to four.  `docs/cluster.md` budgets "at most four additional
/// key-rotation replacement connections per node across both directions";
/// this constant enforces the outbound half.  The inbound half -- connections
/// peers opened to this relay under its predecessor -- is not replaced by
/// this relay at all (task row M8-C47), so it adds none.  When the bound is
/// reached, a destination keeps using its predecessor connection -- whose key
/// is still approved during the overlap -- instead of tearing it down.
pub const MAX_ROTATION_DRAINING_CONNECTIONS: usize = 4;

/// An on-demand authenticated peer client with one pooled connection and one
/// in-flight dial per destination.
#[derive(Clone)]
pub struct PeerClient {
    endpoint: quinn::Endpoint,
    pin_provider: SharedPeerPins,
    limits: PeerTransportLimits,
    connections: Arc<Semaphore>,
    state: Arc<PeerPoolState>,
    cancel: CancellationToken,
    local_identity: Option<Arc<crate::RotatingPeerIdentity>>,
}

impl PeerClient {
    /// Construct a client from a Quinn endpoint configured with the mandatory
    /// TLS 1.3 peer client configuration.
    pub fn new(
        endpoint: quinn::Endpoint,
        approved_pins: ApprovedPeerPins,
        limits: PeerTransportLimits,
    ) -> Result<Self, PeerTransportError> {
        let pin_provider = SharedPeerPins::new(approved_pins)?;
        Self::new_with_pin_provider(endpoint, pin_provider, limits)
    }

    /// Construct a client backed by a caller-updated dynamic peer pin
    /// snapshot.  The initial snapshot may be empty, which fails closed until
    /// the caller publishes approved keys.
    pub fn new_with_pin_provider(
        endpoint: quinn::Endpoint,
        pin_provider: SharedPeerPins,
        limits: PeerTransportLimits,
    ) -> Result<Self, PeerTransportError> {
        limits.validate()?;
        Ok(Self {
            endpoint,
            pin_provider,
            connections: Arc::new(Semaphore::new(limits.max_connections)),
            state: Arc::new(PeerPoolState {
                connections: peer_pool::PublishedPool::default(),
                dial_locks: peer_pool::DialLocks::default(),
                draining: peer_pool::DrainSet::default(),
            }),
            cancel: CancellationToken::new(),
            limits,
            local_identity: None,
        })
    }

    /// Track the rotating local identity this client's endpoint presents.
    ///
    /// The endpoint's client configuration must resolve its certificate
    /// through the same [`crate::RotatingPeerIdentity`]
    /// ([`crate::RotatingPeerIdentity::quinn_client_config`]).  With it, a
    /// pooled connection established under an older generation is not used
    /// for new streams once the identity changes: it moves to a bounded drain
    /// set and a fresh connection presents the current identity.
    #[must_use]
    pub fn with_local_identity(mut self, identity: Arc<crate::RotatingPeerIdentity>) -> Self {
        self.local_identity = Some(identity);
        self
    }

    fn local_generation(&self) -> u64 {
        self.local_identity
            .as_ref()
            .map_or(0, |identity| identity.generation())
    }

    /// Move `connection` into the bounded drain set, or refuse when the set
    /// is full.  A drained connection closes when its last stream lease is
    /// returned, at the drain budget, or when its generation is retired.
    fn begin_rotation_drain(&self, connection: &Arc<ClientConnection>) -> bool {
        // The drain task is started only by the caller whose publication
        // added the connection, so a connection never has two.
        match self.state.draining.admit(
            connection,
            connection.local_generation,
            MAX_ROTATION_DRAINING_CONNECTIONS,
        ) {
            peer_pool::DrainAdmission::Present => return true,
            peer_pool::DrainAdmission::Full => return false,
            peer_pool::DrainAdmission::Added => {}
        }
        let weak = Arc::downgrade(connection);
        let permits = connection.stream_permits.clone();
        let permit_count =
            u32::try_from(self.limits.max_streams_per_connection).unwrap_or(u32::MAX);
        let budget = self.limits.drain_timeout;
        let cancel = self.cancel.clone();
        tokio::spawn(async move {
            let deadline = Instant::now() + budget;
            tokio::select! {
                _ = cancel.cancelled() => {}
                _ = timeout_at(deadline, permits.acquire_many_owned(permit_count)) => {}
            }
            if let Some(connection) = weak.upgrade() {
                let _ = connection
                    .shutdown_until(Instant::now() + Duration::from_secs(1))
                    .await;
            }
        });
        true
    }

    /// Close every connection -- pooled or draining -- established under a
    /// local identity generation older than `generation`, and return how many
    /// were closed.  In-flight streams on them end with a transport error.
    pub async fn retire_local_generations_before(&self, generation: u64) -> usize {
        let mut retired: Vec<Arc<ClientConnection>> = self.state.draining.retire_before(generation);
        retired.extend(
            self.state
                .connections
                .remove_matching(|c| c.local_generation < generation),
        );
        let count = retired.len();
        let deadline = Instant::now() + Duration::from_secs(1);
        for connection in retired {
            connection.retire_local_identity(deadline).await;
        }
        count
    }

    /// The number of connections still draining under a superseded local
    /// peer identity.  Bounded by [`MAX_ROTATION_DRAINING_CONNECTIONS`].
    #[must_use]
    pub fn draining_connection_count(&self) -> usize {
        self.state.draining.live_count()
    }

    /// Return a pooled connection, dialing at most once concurrently for this
    /// destination.
    pub async fn connect(
        &self,
        destination: PeerDestination,
    ) -> Result<PeerConnectionHandle, PeerTransportError> {
        self.connect_ref(&destination).await
    }

    /// Like [`Self::connect`], borrowing the destination through checkout.
    /// A pooled request does not need to copy the caller's server name.
    pub async fn connect_ref(
        &self,
        destination: &PeerDestination,
    ) -> Result<PeerConnectionHandle, PeerTransportError> {
        if self.cancel.is_cancelled() {
            return Err(PeerTransportError::Cancelled);
        }
        let current_pins = self.pin_provider.snapshot();
        if current_pins.is_empty() {
            return Err(PeerTransportError::PinsUnavailable);
        }
        if let Some(connection) = self.state.connections.get(destination)
            && connection.connection.close_reason().is_none()
            && !connection.cancel.is_cancelled()
            && !connection.planned_remote_closing.observed()
            && !connection.retired.load(Ordering::Acquire)
            && connection.local_generation == self.local_generation()
            && current_pins.verify(&connection.identity).is_ok()
        {
            return Ok(PeerConnectionHandle { inner: connection });
        }
        let deadline = Instant::now() + self.limits.handshake_timeout;
        let entry = peer_pool::acquire_dial_entry(
            &self.state.dial_locks,
            &self.state.connections,
            destination,
            self.limits.max_destinations,
        )?;
        let dial_key = with_checkout_deadline(&self.cancel, deadline, entry.lock()).await?;

        let local_generation = self.local_generation();
        let current_pins = self.pin_provider.snapshot();
        let usable = self
            .state
            .connections
            .get(destination)
            .filter(|connection| {
                connection.connection.close_reason().is_none()
                    && !connection.cancel.is_cancelled()
                    && current_pins.verify(&connection.identity).is_ok()
            });
        if let Some(connection) = usable {
            // Same local identity: reuse.  A superseded local identity:
            // drain the predecessor and dial with the current one -- unless
            // the bounded drain set is full, in which case the predecessor
            // (still approved during the overlap) keeps serving.
            if connection.local_generation >= local_generation
                || !self.begin_rotation_drain(&connection)
            {
                return Ok(PeerConnectionHandle { inner: connection });
            }
            self.state.connections.remove(destination);
        } else {
            let previous = self.state.connections.remove(destination);
            if let Some(previous) = previous {
                previous.shutdown_until(deadline).await?;
            }
        }

        // Connection-pool exhaustion is a typed capacity condition and must
        // be reported as one, promptly.  Waiting on the semaphore under the
        // handshake deadline reported `Timeout` instead: it is
        // `with_checkout_deadline` that maps deadline expiry to `Timeout`,
        // and the `?` propagated that before the `map_err` intended to
        // produce `Capacity`, which only ever saw the semaphore's own closed
        // error.  So a caller learned nothing about capacity, and learned it
        // only after the whole handshake budget: the readiness probe
        // recorded the route `Unreachable` rather than `CapacityExhausted`,
        // collapsing the distinction that model is built on.
        //
        // A permit can also be moments from release: the branch above
        // removes and shuts down an unusable pooled connection for this
        // destination, and its permit lands when the last handle to it
        // drops.  Refusing instantly turns that ordinary replacement into a
        // spurious capacity error (measured: the peer-capacity gate went
        // from roughly one failure in six to five in fourteen).  So take a
        // free permit immediately, otherwise wait a short bounded grace
        // that stays well inside a probe's budget, and report exhaustion as
        // typed capacity either way.
        let connection_permit = match self.connections.clone().try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => {
                let grace = deadline.min(Instant::now() + CAPACITY_RELEASE_GRACE);
                match timeout_at(grace, self.connections.clone().acquire_owned()).await {
                    Ok(Ok(permit)) => permit,
                    Ok(Err(_)) | Err(_) => return Err(PeerTransportError::Capacity),
                }
            }
        };
        let connecting = self
            .endpoint
            .connect(destination.address, &destination.server_name)
            .map_err(|error| PeerTransportError::Quic(error.to_string()))?;
        let connection = with_checkout_deadline(&self.cancel, deadline, connecting)
            .await?
            .map_err(|error| PeerTransportError::Quic(error.to_string()))?;
        configure_quic_connection(&connection, &self.limits)?;
        let identity = verified_peer_identity(&connection).map_err(map_probe_error)?;
        self.pin_provider
            .snapshot()
            .verify(&identity)
            .map_err(map_probe_error)?;

        let quic = h3_quinn::Connection::new(connection.clone());
        let mut builder = h3::client::builder();
        // SendRequest clones copy their first-request GREASE flag. Disable
        // optional GREASE on internal peer clients so each stream can dispatch
        // independently without coordinating the first request.
        builder.send_grease(false);
        builder.max_field_section_size(self.limits.max_header_bytes as u64);
        let (driver, sender) =
            with_checkout_deadline(&self.cancel, deadline, builder.build::<_, _, Bytes>(quic))
                .await?
                .map_err(|error| PeerTransportError::H3(error.to_string()))?;
        let connection_cancel = self.cancel.child_token();
        let driver_cancel = connection_cancel.clone();
        let planned_remote_closing = Arc::new(PeerGoAway::default());
        let driver_planned_remote_closing = planned_remote_closing.clone();
        let driver_stream_permits =
            Arc::new(Semaphore::new(self.limits.max_streams_per_connection));
        let driver_wait_permits = driver_stream_permits.clone();
        let driver_max_streams = self.limits.max_streams_per_connection;
        let driver_drain_timeout = self.limits.drain_timeout;
        let driver_connection = connection.clone();
        let driver_task = tokio::spawn(async move {
            let mut driver = driver;
            loop {
                tokio::select! {
                    biased;
                    _ = driver_cancel.cancelled() => {
                        let _ = driver.shutdown(0).await;
                        break Ok(());
                    }
                    _ = driver_planned_remote_closing.announced() => {
                    let permit_count = match u32::try_from(driver_max_streams) {
                        Ok(count) => count,
                        Err(_) => {
                            driver_connection.close(
                                quinn::VarInt::from_u32(0),
                                b"invalid peer stream permit bound",
                            );
                            return Err(PeerTransportError::InvalidLimits);
                        }
                    };
                    let deadline = Instant::now() + driver_drain_timeout;
                    // Keep polling the HTTP/3 driver while existing stream
                    // leases drain.  Waiting only on the semaphore can
                    // starve control/QPACK progress for an admitted stream.
                    let mut idle = Box::pin(driver.wait_idle());
                    let all_streams = tokio::select! {
                        biased;
                        _ = driver_cancel.cancelled() => {
                            driver_connection.close(
                                quinn::VarInt::from_u32(0),
                                b"peer emergency during GOAWAY acknowledgement",
                            );
                            return Ok(());
                        }
                        connection_result = &mut idle => {
                            // The connection went idle before the stream
                            // leases drained.  That is only a failure if
                            // the close itself was one: a peer that
                            // finished its own planned close first ends
                            // the connection with no error, and the wait
                            // below classifies exactly that case with
                            // `planned_idle_result`.  Classifying it the
                            // same way here is what keeps a benign close
                            // from being reported as a transport failure
                            // depending on which branch of this race wins.
                            let result =
                                planned_drain_result(connection_result, &driver_cancel);
                            driver_connection.close(
                                quinn::VarInt::from_u32(0),
                                if result.is_ok() {
                                    b"peer connection closed cleanly during GOAWAY drain"
                                        as &[u8]
                                } else {
                                    b"peer HTTP/3 driver stopped during GOAWAY drain" as &[u8]
                                },
                            );
                            return result;
                        }
                        result = timeout_at(
                            deadline,
                            driver_wait_permits.acquire_many_owned(permit_count),
                        ) => result,
                    };
                    drop(idle);
                    let Ok(Ok(_all_streams)) = all_streams else {
                        driver_connection.close(
                            quinn::VarInt::from_u32(0),
                            b"peer GOAWAY stream drain deadline",
                        );
                        return Err(PeerTransportError::Timeout);
                    };
                    let shutdown = tokio::select! {
                        biased;
                        _ = driver_cancel.cancelled() => {
                            driver_connection.close(
                                quinn::VarInt::from_u32(0),
                                b"peer emergency during GOAWAY acknowledgement",
                            );
                            return Ok(());
                        }
                        result = timeout_at(deadline, driver.shutdown(0)) => result,
                    };
                    match shutdown {
                        Ok(Ok(())) => {}
                        // This connection's own shutdown, drop or pin
                        // withdrawal closed it while the acknowledgement
                        // was being written (M7-C105).
                        Ok(Err(_)) if driver_cancel.is_cancelled() => return Ok(()),
                        // The peer finished its own planned close first:
                        // it closed the connection cleanly (application
                        // code 0 or H3_NO_ERROR) while this side was
                        // writing its acknowledgement.  That is the end
                        // the drain waits for, not a failure, and the
                        // idle wait below classifies it the same way
                        // (M7-C116).
                        Ok(Err(error))
                            if error.is_h3_no_error()
                                || error.is_remote_no_error_application_close() =>
                        {
                            return Ok(());
                        }
                        Ok(Err(error)) => {
                            driver_connection.close(
                                quinn::VarInt::from_u32(0),
                                b"peer GOAWAY acknowledgement failed",
                            );
                            return Err(PeerTransportError::H3(error.to_string()));
                        }
                        Err(_) => {
                            driver_connection.close(
                                quinn::VarInt::from_u32(0),
                                b"peer GOAWAY acknowledgement deadline",
                            );
                            return Err(PeerTransportError::Timeout);
                        }
                    }
                    let idle = tokio::select! {
                        biased;
                        _ = driver_cancel.cancelled() => {
                            driver_connection.close(
                                quinn::VarInt::from_u32(0),
                                b"peer emergency during GOAWAY wait",
                            );
                            return Ok(());
                        }
                        result = timeout_at(deadline, driver.wait_idle()) => result,
                    };
                    let idle_result = match idle {
                        Err(_) => {
                            driver_connection.close(
                                quinn::VarInt::from_u32(0),
                                b"peer GOAWAY idle deadline",
                            );
                            Err(PeerTransportError::Timeout)
                        }
                        Ok(connection_result) => {
                            let result =
                                planned_drain_result(connection_result, &driver_cancel);
                            if result.is_err() {
                                driver_connection.close(
                                    quinn::VarInt::from_u32(0),
                                    b"peer GOAWAY idle failure",
                                );
                            }
                            result
                        }
                    };
                    break idle_result;
                    }
                    result = driver.wait_for_remote_goaway() => {
                        if result.is_ok() {
                            // Reuse the same bounded acknowledgement path
                            // as an attempted post-GOAWAY open. The typed
                            // gate remains in `open_until`; this passive
                            // event only removes the need for a failed
                            // probe to wake the driver.
                            driver_planned_remote_closing.observe();
                        } else {
                            // A normal close or protocol error before
                            // GOAWAY preserves the existing terminal
                            // driver behavior and is never promoted to a
                            // planned drain.
                            break Ok(());
                        }
                    }
                }
            }
        });
        let pin_watcher = spawn_pin_watcher(
            &identity,
            &self.pin_provider,
            &connection,
            connection_cancel.clone(),
        );

        static NEXT_CONNECTION_ID: AtomicU64 = AtomicU64::new(1);
        let pooled = Arc::new(ClientConnection {
            diagnostic_id: NEXT_CONNECTION_ID.fetch_add(1, Ordering::Relaxed),
            destination: Arc::clone(&dial_key),
            identity,
            pin_provider: self.pin_provider.clone(),
            connection,
            sender,
            stream_permits: driver_stream_permits,
            connection_bytes: Arc::new(AtomicUsize::new(0)),
            limits: self.limits.clone(),
            cancel: connection_cancel,
            planned_remote_closing,
            driver: TakeCell::new(driver_task),
            pin_watcher: TakeCell::new(pin_watcher),
            local_generation,
            retired: AtomicBool::new(false),
            _connection_permit: connection_permit,
        });
        self.state
            .connections
            .insert(&dial_key, pooled.clone(), &self.cancel)?;
        Ok(PeerConnectionHandle { inner: pooled })
    }

    /// Return the current dynamic peer pin snapshot used for admission.
    #[must_use]
    pub fn pin_snapshot(&self) -> PeerPinSnapshot {
        self.pin_provider.snapshot()
    }

    /// Return bounded, redacted pool admission counters for diagnostics.
    ///
    /// The snapshot deliberately reports only semaphore counts and terminal
    /// state.  It is read-only and does not keep any pooled connection alive.
    pub async fn pool_stats(&self) -> PeerPoolStats {
        let pooled_connections = self
            .state
            .connections
            .values()
            .into_iter()
            .map(|connection| PeerPoolConnectionStats {
                available_stream_permits: connection.stream_permits.available_permits(),
                max_stream_permits: self.limits.max_streams_per_connection,
                closed: connection.is_closed(),
            })
            .collect();
        PeerPoolStats {
            available_connection_permits: self.connections.available_permits(),
            max_connection_permits: self.limits.max_connections,
            pooled_connections,
        }
    }

    /// Whether the selected route's pooled connection has closed, or `None`
    /// if no connection is published. This hint does not reserve a stream
    /// or replace the checks performed during checkout.
    #[must_use]
    pub fn pooled_connection_closed(&self, destination: &PeerDestination) -> Option<bool> {
        self.state
            .connections
            .inspect(destination, ClientConnection::is_closed)
    }

    /// Return one bounded, redacted admission snapshot for a selected route.
    ///
    /// This diagnostic view correlates a caller's route with its pooled
    /// connection without exposing the destination address or TLS name.
    pub async fn pool_stats_for(
        &self,
        destination: &PeerDestination,
    ) -> Option<PeerPoolConnectionStats> {
        self.state
            .connections
            .inspect(destination, |connection| PeerPoolConnectionStats {
                available_stream_permits: connection.stream_permits.available_permits(),
                max_stream_permits: self.limits.max_streams_per_connection,
                closed: connection.is_closed(),
            })
    }

    /// Close and join one pooled peer connection, if present.
    pub async fn close_peer(
        &self,
        destination: &PeerDestination,
    ) -> Result<(), PeerTransportError> {
        let connection = self.state.connections.remove(destination);
        if let Some(connection) = connection {
            connection
                .shutdown_until(Instant::now() + self.limits.drain_timeout)
                .await?;
        }
        Ok(())
    }

    /// Close and join every pooled connection whose SPKI pin is absent from
    /// the current dynamic snapshot.
    ///
    /// Pin watchers close revoked connections immediately; this method gives
    /// callers an explicit joined cleanup point after publishing a snapshot.
    pub async fn refresh_pins(&self) -> Result<usize, PeerTransportError> {
        let snapshot = self.pin_provider.snapshot();
        let stale = self
            .state
            .connections
            .remove_matching(|c| !snapshot.contains(c.identity.spki_sha256()));
        let count = stale.len();
        let deadline = Instant::now() + self.limits.drain_timeout;
        let mut first_error = None;
        for connection in stale {
            if let Err(error) = connection.shutdown_until(deadline).await {
                first_error.get_or_insert(error);
            }
        }
        if let Some(error) = first_error {
            return Err(error);
        }
        Ok(count)
    }

    /// Open a request using a pooled connection selected from the destination.
    pub async fn open(
        &self,
        destination: PeerDestination,
        request: Request<()>,
    ) -> Result<PeerClientStream, PeerTransportError> {
        self.connect(destination).await?.open(request).await
    }

    /// Authorize and open a request using a caller-owned membership snapshot.
    pub async fn open_with_policy<P>(
        &self,
        destination: PeerDestination,
        request: Request<()>,
        policy: &P,
    ) -> Result<PeerClientStream, PeerTransportError>
    where
        P: PeerRequestPolicy,
    {
        self.connect(destination)
            .await?
            .open_with_policy(request, policy)
            .await
    }

    /// Cancel and join every pooled connection driver task.
    pub async fn shutdown(&self) -> Result<(), PeerTransportError> {
        self.cancel.cancel();
        let connections = self.state.connections.remove_matching(|_| true);
        let deadline = Instant::now() + self.limits.drain_timeout;
        let mut first_error = None;
        for connection in connections {
            if let Err(error) = connection.shutdown_until(deadline).await {
                first_error.get_or_insert(error);
            }
        }
        if let Some(error) = first_error {
            return Err(error);
        }

        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PeerShutdownMode {
    Emergency,
    PlannedDrain,
}

/// Shared signal for one planned server drain.
///
/// The deadline is written before the token is cancelled so every connection
/// task uses the same absolute budget.  Emergency server shutdown never
/// cancels this token.
#[derive(Clone)]
struct PlannedDrainSignal {
    token: CancellationToken,
    deadline: Arc<OnceLock<Instant>>,
    admission_closed: Arc<AtomicBool>,
}

impl PlannedDrainSignal {
    fn new() -> Self {
        Self {
            token: CancellationToken::new(),
            deadline: Arc::new(OnceLock::new()),
            admission_closed: Arc::new(AtomicBool::new(false)),
        }
    }

    fn set_deadline(&self, deadline: Instant) {
        let _ = self.deadline.set(deadline);
    }

    fn deadline(&self) -> Option<Instant> {
        self.deadline.get().copied()
    }

    fn close_admission(&self) {
        self.admission_closed.store(true, Ordering::Release);
    }

    fn begin_admission(&self) -> bool {
        // This final check is the admission linearization point.  A stream
        // that passes it before close_admission is already admitted and may
        // finish after GOAWAY; a resolver/policy path that reaches it after
        // the boundary is rejected before handler dispatch.
        !self.admission_closed.load(Ordering::Acquire)
    }
}

/// A server supervisor for authenticated, long-lived HTTP/3 peer requests.
pub struct PeerServer<P, H>
where
    P: PeerRequestPolicy,
    H: PeerRequestHandler,
{
    endpoint: quinn::Endpoint,
    pin_provider: SharedPeerPins,
    limits: PeerTransportLimits,
    policy: Arc<P>,
    handler: Arc<H>,
    slots: PeerServerSlots,
}

/// A bounded snapshot of one authenticated incoming peer connection.
///
/// The counters describe the target-side H3 stream lifecycle.  The QUIC
/// frame counters are cumulative for the connection and intentionally expose
/// only stream-credit/control categories; they contain no request payload or
/// header values.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PeerServerConnectionStats {
    /// Verified peer role identity.
    pub peer_node_id: String,
    /// The TLS server name the calling peer presented when it opened this
    /// connection, when the handshake carried one.
    ///
    /// This is the caller's SNI as the listener observed it, not a value this
    /// side chose.  It is a bounded identifier with no payload or credential
    /// content, and it lets an observer check that a dialling relay used the
    /// server name from its verified membership record.
    pub observed_server_name: Option<String>,
    /// Listener-local diagnostic identifier for this connection lifetime.
    ///
    /// Identifiers are allocated from a monotonic counter starting at one, so
    /// zero always means "no connection" to callers and an identifier is never
    /// reused by a later connection on the same listener, unlike the QUIC
    /// stack's slab-indexed stable id.
    pub connection_id: usize,
    /// H3 requests accepted by the target connection.
    pub accepted_streams: u64,
    /// Accepted requests currently resolving headers/policy.
    pub resolving_streams: u64,
    /// Requests currently owned by the application handler.
    pub active_streams: u64,
    /// Requests whose handler completed without an error.
    pub completed_streams: u64,
    /// Requests cancelled before normal completion, including requests
    /// rejected because the target stream permit ceiling was reached.
    pub cancelled_streams: u64,
    /// Requests that ended with a transport, authentication, or policy error.
    pub error_streams: u64,
    /// Server-side H3 stream permits available at the snapshot instant.
    pub available_stream_permits: usize,
    /// Configured server-side H3 stream permit ceiling.
    pub max_stream_permits: usize,
    /// Number of MAX_STREAMS (bidirectional) frames sent by the target.
    pub frame_tx_max_streams_bidi: u64,
    /// Number of MAX_STREAMS (bidirectional) frames received by the target.
    pub frame_rx_max_streams_bidi: u64,
    /// Number of STREAMS_BLOCKED (bidirectional) frames sent by the target.
    pub frame_tx_streams_blocked_bidi: u64,
    /// Number of STREAMS_BLOCKED (bidirectional) frames received by the target.
    pub frame_rx_streams_blocked_bidi: u64,
    /// Number of RESET_STREAM frames sent by the target.
    pub frame_tx_reset_stream: u64,
    /// Number of RESET_STREAM frames received by the target.
    pub frame_rx_reset_stream: u64,
    /// Number of STOP_SENDING frames sent by the target.
    pub frame_tx_stop_sending: u64,
    /// Number of STOP_SENDING frames received by the target.
    pub frame_rx_stop_sending: u64,
    /// Whether this connection successfully wrote its planned H3 GOAWAY.
    pub planned_goaway_sent: bool,
    /// Whether the planned drain had to cancel an admitted stream at its
    /// shared deadline.
    pub forced_stream_cancellation: bool,
    /// Whether the planned drain had to close QUIC at its shared deadline.
    pub forced_connection_close: bool,
    /// Whether a bounded cleanup join could not complete before the deadline.
    pub drain_join_incomplete: bool,
}

/// A bounded target-side snapshot of currently supervised peer connections.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PeerServerStats {
    /// One entry per currently supervised authenticated QUIC connection.
    pub connections: Vec<PeerServerConnectionStats>,
}

struct PeerServerConnectionDiagnostics {
    peer_node_id: String,
    observed_server_name: Option<String>,
    connection_id: usize,
    connection: quinn::Connection,
    stream_permits: Arc<Semaphore>,
    max_stream_permits: usize,
    requests: RequestCounters,
    planned_goaway_sent: AtomicBool,
    forced_stream_cancellation: AtomicBool,
    forced_connection_close: AtomicBool,
    drain_join_incomplete: AtomicBool,
    closed: Arc<CloseMarker>,
}

/// Save the next registration number at close. A registration that preceded
/// the close must not hide the final drain counters. Quinn can wake the
/// waiter from inside its driver, so this callback only touches atomics.
struct CloseMarker {
    next_id: Arc<AtomicUsize>,
    at_close: AtomicUsize,
}

impl Wake for CloseMarker {
    fn wake(self: Arc<Self>) {
        self.at_close
            .store(self.next_id.load(Ordering::Acquire), Ordering::Release);
    }
}

impl CloseMarker {
    fn listen(next_id: &Arc<AtomicUsize>, closed: Pin<&mut impl Future>) -> Arc<Self> {
        let marker = Arc::new(Self {
            next_id: next_id.clone(),
            at_close: AtomicUsize::new(0),
        });
        // Quinn's closed() is a one-shot notification. The serving task
        // keeps the waiter pinned, with no extra task to schedule or join.
        let waker = Waker::from(marker.clone());
        if closed.poll(&mut Context::from_waker(&waker)).is_ready() {
            waker.wake();
        }
        marker
    }

    fn superseded(&self, connection: &quinn::Connection) -> bool {
        let at_close = self.at_close.load(Ordering::Acquire);
        // A wake alone is never evidence that a live connection has ended.
        at_close != 0
            && at_close != self.next_id.load(Ordering::Acquire)
            && connection.close_reason().is_some()
    }
}

/// In-process, bounded target-side peer diagnostics.
///
/// Each admitted connection owns one cell through handshake and drain.
/// A closed connection stops appearing after the next registration or
/// when its task ends. At most `max_connections` entries are retained.
pub struct PeerServerDiagnostics {
    next_connection_id: Arc<AtomicUsize>,
    cells: Box<[ArcSwapOption<PeerServerConnectionDiagnostics>]>,
    returned: mpsc::Sender<usize>,
}

/// The listener alone allocates connection permits. Each permit is the
/// exclusive lease of a diagnostics cell, even during the handshake.
struct PeerServerSlots {
    diagnostics: Arc<PeerServerDiagnostics>,
    free: mpsc::Receiver<usize>,
    next_unused: usize,
}

impl PeerServerSlots {
    fn new(max_connections: usize) -> Result<Self, PeerTransportError> {
        if !(1..=Semaphore::MAX_PERMITS).contains(&max_connections) {
            return Err(PeerTransportError::InvalidLimits);
        }
        let mut cells = Vec::new();
        cells
            .try_reserve_exact(max_connections)
            .map_err(|_| PeerTransportError::InvalidLimits)?;
        cells.resize_with(max_connections, ArcSwapOption::empty);
        let (returned, free) = mpsc::channel(max_connections);
        Ok(Self {
            diagnostics: Arc::new(PeerServerDiagnostics {
                next_connection_id: Arc::new(AtomicUsize::new(1)),
                cells: cells.into_boxed_slice(),
                returned,
            }),
            free,
            next_unused: 0,
        })
    }

    fn try_acquire(&mut self) -> Option<PeerServerSlot> {
        let index = if let Ok(index) = self.free.try_recv() {
            index
        } else if self.next_unused < self.diagnostics.cells.len() {
            let index = self.next_unused;
            self.next_unused += 1;
            index
        } else {
            return None;
        };
        Some(PeerServerSlot {
            diagnostics: self.diagnostics.clone(),
            index,
        })
    }
}

impl PeerServerDiagnostics {
    /// Return a bounded snapshot without exposing request payloads.
    pub fn snapshot(&self) -> PeerServerStats {
        // The quinn statistics read below takes that connection's own
        // mutex; nothing here is held while it does.
        let connections = self
            .cells
            .iter()
            .filter_map(ArcSwapOption::load_full)
            .filter(|entry| !entry.closed.superseded(&entry.connection))
            .map(|connection| {
                let stats = connection.connection.stats();
                let requests = connection.requests.snapshot();
                PeerServerConnectionStats {
                    peer_node_id: connection.peer_node_id.clone(),
                    observed_server_name: connection.observed_server_name.clone(),
                    connection_id: connection.connection_id,
                    accepted_streams: requests.accepted,
                    resolving_streams: requests.resolving,
                    active_streams: requests.active,
                    completed_streams: requests.completed,
                    cancelled_streams: requests.cancelled,
                    error_streams: requests.errors,
                    available_stream_permits: connection.stream_permits.available_permits(),
                    max_stream_permits: connection.max_stream_permits,
                    frame_tx_max_streams_bidi: stats.frame_tx.max_streams_bidi,
                    frame_rx_max_streams_bidi: stats.frame_rx.max_streams_bidi,
                    frame_tx_streams_blocked_bidi: stats.frame_tx.streams_blocked_bidi,
                    frame_rx_streams_blocked_bidi: stats.frame_rx.streams_blocked_bidi,
                    frame_tx_reset_stream: stats.frame_tx.reset_stream,
                    frame_rx_reset_stream: stats.frame_rx.reset_stream,
                    frame_tx_stop_sending: stats.frame_tx.stop_sending,
                    frame_rx_stop_sending: stats.frame_rx.stop_sending,
                    planned_goaway_sent: connection.planned_goaway_sent.load(Ordering::Acquire),
                    forced_stream_cancellation: connection
                        .forced_stream_cancellation
                        .load(Ordering::Acquire),
                    forced_connection_close: connection
                        .forced_connection_close
                        .load(Ordering::Acquire),
                    drain_join_incomplete: connection.drain_join_incomplete.load(Ordering::Acquire),
                }
            })
            .collect();
        PeerServerStats { connections }
    }
}

struct PeerServerSlot {
    diagnostics: Arc<PeerServerDiagnostics>,
    index: usize,
}

impl PeerServerSlot {
    /// Publish only after the handshake and peer verification have succeeded.
    fn register(
        &self,
        peer_node_id: &str,
        connection: &quinn::Connection,
        closed: Pin<&mut impl Future>,
        stream_permits: Arc<Semaphore>,
        max_stream_permits: usize,
    ) -> Arc<PeerServerConnectionDiagnostics> {
        let next_id = &self.diagnostics.next_connection_id;
        let observation = Arc::new(PeerServerConnectionDiagnostics {
            peer_node_id: peer_node_id.to_owned(),
            observed_server_name: observed_server_name(connection),
            // Never expose a reusable cell index or QUIC stable id.
            connection_id: next_id.fetch_add(1, Ordering::AcqRel),
            connection: connection.clone(),
            stream_permits,
            max_stream_permits,
            requests: RequestCounters::default(),
            planned_goaway_sent: AtomicBool::new(false),
            forced_stream_cancellation: AtomicBool::new(false),
            forced_connection_close: AtomicBool::new(false),
            drain_join_incomplete: AtomicBool::new(false),
            closed: CloseMarker::listen(next_id, closed),
        });
        self.diagnostics.cells[self.index].store(Some(observation.clone()));
        observation
    }
}

impl Drop for PeerServerSlot {
    fn drop(&mut self) {
        // Clear before returning capacity, including a cancelled handshake.
        // There is room for every index. Only listener shutdown closes it.
        self.diagnostics.cells[self.index].store(None);
        let _ = self.diagnostics.returned.try_send(self.index);
    }
}

/// Read the TLS server name the calling peer presented on this connection.
///
/// The value comes from the completed handshake, so it is what the caller
/// actually sent rather than anything this side derived. Returning `None`
/// when the handshake carried no server name keeps the observation honest
/// instead of substituting a local default.
fn observed_server_name(connection: &quinn::Connection) -> Option<String> {
    connection
        .handshake_data()?
        .downcast::<quinn::crypto::rustls::HandshakeData>()
        .ok()?
        .server_name
}

impl<P, H> PeerServer<P, H>
where
    P: PeerRequestPolicy,
    H: PeerRequestHandler,
{
    /// Construct a server over a Quinn endpoint configured with mandatory
    /// TLS 1.3 relay peer authentication.
    pub fn new(
        endpoint: quinn::Endpoint,
        approved_pins: ApprovedPeerPins,
        limits: PeerTransportLimits,
        policy: P,
        handler: H,
    ) -> Result<Self, PeerTransportError> {
        let pin_provider = SharedPeerPins::new(approved_pins)?;
        Self::new_with_pin_provider(endpoint, pin_provider, limits, policy, handler)
    }

    /// Construct a server backed by caller-updated dynamic peer pin state.
    /// The initial snapshot may be empty, which rejects every peer until the
    /// caller publishes approved keys.
    pub fn new_with_pin_provider(
        endpoint: quinn::Endpoint,
        pin_provider: SharedPeerPins,
        limits: PeerTransportLimits,
        policy: P,
        handler: H,
    ) -> Result<Self, PeerTransportError> {
        limits.validate()?;
        let max_connections = limits.max_connections;
        Ok(Self {
            endpoint,
            pin_provider,
            limits,
            policy: Arc::new(policy),
            handler: Arc::new(handler),
            slots: PeerServerSlots::new(max_connections)?,
        })
    }

    /// Return the bounded in-process target-side diagnostics view.
    pub fn diagnostics(&self) -> Arc<PeerServerDiagnostics> {
        self.slots.diagnostics.clone()
    }

    /// Run until cancellation, then close the endpoint and join all
    /// connection and request tasks immediately.
    pub async fn serve(self, cancel: CancellationToken) -> Result<(), PeerTransportError> {
        self.serve_with_mode(cancel, PeerShutdownMode::Emergency)
            .await
    }

    /// Run until cancellation, then send HTTP/3 GOAWAY to established
    /// connections and join admitted streams under the transport drain
    /// deadline.  Pin revocation and connection-local cancellation remain
    /// emergency closes; this mode only applies to the caller's planned
    /// listener shutdown signal.
    pub async fn serve_planned(self, cancel: CancellationToken) -> Result<(), PeerTransportError> {
        self.serve_with_mode(cancel, PeerShutdownMode::PlannedDrain)
            .await
    }

    /// Run with independent emergency and planned listener signals.
    ///
    /// An ordinary process/identity/pin cancellation remains emergency and
    /// closes immediately.  The separate planned token is the only signal
    /// allowed to enter the bounded HTTP/3 GOAWAY drain.  This seam is used by
    /// the in-process three-relay acceptance fixture; it does not change the
    /// default [`Self::serve`] behavior.
    pub async fn serve_with_planned_shutdown(
        self,
        emergency: CancellationToken,
        planned: CancellationToken,
    ) -> Result<(), PeerTransportError> {
        serve_peer_inner(
            self.endpoint,
            self.pin_provider,
            self.limits,
            self.policy,
            self.handler,
            self.slots,
            emergency,
            PeerShutdownMode::PlannedDrain,
            Some(planned),
        )
        .await
    }

    async fn serve_with_mode(
        self,
        cancel: CancellationToken,
        mode: PeerShutdownMode,
    ) -> Result<(), PeerTransportError> {
        serve_peer_inner(
            self.endpoint,
            self.pin_provider,
            self.limits,
            self.policy,
            self.handler,
            self.slots,
            cancel,
            mode,
            None,
        )
        .await
    }
}

/// Serve authenticated peer HTTP/3 requests until cancellation.
pub async fn serve_peer<P, H>(
    endpoint: quinn::Endpoint,
    approved_pins: ApprovedPeerPins,
    limits: PeerTransportLimits,
    policy: P,
    handler: H,
    cancel: CancellationToken,
) -> Result<(), PeerTransportError>
where
    P: PeerRequestPolicy,
    H: PeerRequestHandler,
{
    PeerServer::new(endpoint, approved_pins, limits, policy, handler)?
        .serve(cancel)
        .await
}

enum ServerEvent<T> {
    Cancelled,
    Planned,
    Finished(Result<Result<(), PeerTransportError>, tokio::task::JoinError>),
    Incoming(T),
}

/// Both the listener and each connection may always have another arrival.
/// Give shutdown signals priority, then collect a finished task before
/// admitting more work so a busy peer cannot retain completed tasks.
async fn next_server_event<T>(
    cancel: &CancellationToken,
    planned: Option<&CancellationToken>,
    tasks: &mut JoinSet<Result<(), PeerTransportError>>,
    incoming: impl Future<Output = T>,
) -> ServerEvent<T> {
    tokio::select! {
        biased;
        () = cancel.cancelled() => ServerEvent::Cancelled,
        () = async {
            if let Some(token) = planned {
                token.cancelled().await;
            }
        }, if planned.is_some() => ServerEvent::Planned,
        Some(result) = tasks.join_next() => ServerEvent::Finished(result),
        accepted = incoming => ServerEvent::Incoming(accepted),
    }
}

#[allow(clippy::too_many_arguments)]
async fn serve_peer_inner<P, H>(
    endpoint: quinn::Endpoint,
    pin_provider: SharedPeerPins,
    limits: PeerTransportLimits,
    policy: Arc<P>,
    handler: Arc<H>,
    mut slots: PeerServerSlots,
    cancel: CancellationToken,
    mode: PeerShutdownMode,
    planned_cancel: Option<CancellationToken>,
) -> Result<(), PeerTransportError>
where
    P: PeerRequestPolicy,
    H: PeerRequestHandler,
{
    let mut tasks = JoinSet::new();
    let child_cancel = cancel.child_token();
    let planned = PlannedDrainSignal::new();
    let planned_cancel_enabled = planned_cancel.is_some();
    let mut requested_mode = mode;
    let mut supervisor_error = None;

    loop {
        match next_server_event(
            &cancel,
            planned_cancel.as_ref(),
            &mut tasks,
            endpoint.accept(),
        )
        .await
        {
            ServerEvent::Cancelled => {
                // With the dual-signal API this is the emergency path. The
                // legacy PlannedDrain API has no second token, so its caller
                // cancellation remains the planned signal.
                requested_mode = if planned_cancel_enabled {
                    PeerShutdownMode::Emergency
                } else {
                    mode
                };
                break;
            }
            ServerEvent::Planned => {
                requested_mode = PeerShutdownMode::PlannedDrain;
                break;
            }
            ServerEvent::Finished(result) => match result {
                Ok(Ok(())) => {}
                Ok(Err(error)) => tracing::debug!(?error, "HTTP/3 peer connection closed"),
                Err(error) => {
                    supervisor_error = Some(PeerTransportError::Task(error));
                    break;
                }
            },
            ServerEvent::Incoming(incoming) => {
                let Some(incoming) = incoming else { break };
                let Some(slot) = slots.try_acquire() else {
                    continue;
                };
                let pin_provider = pin_provider.clone();
                let limits = limits.clone();
                let policy = policy.clone();
                let handler = handler.clone();
                // In planned mode the caller cancellation is the drain
                // request itself.  Keep established connection/stream
                // cancellation independent so admitted handlers survive
                // long enough to observe GOAWAY and finish under the shared
                // deadline.  Emergency mode retains the existing child
                // token propagation.
                // A dual-signal server gives established connection tasks an
                // emergency child token while the planned signal is carried by
                // `planned`. The legacy PlannedDrain form already has a
                // cancelled parent token, so it keeps its independent token.
                let connection_cancel = if planned_cancel_enabled {
                    child_cancel.child_token()
                } else {
                    match mode {
                        PeerShutdownMode::Emergency => child_cancel.child_token(),
                        PeerShutdownMode::PlannedDrain => CancellationToken::new(),
                    }
                };
                let planned = planned.clone();
                tasks.spawn(async move {
                    let handshake_cancel = connection_cancel.clone();
                    let handshake_planned = planned.clone();
                    let connection = tokio::select! {
                        biased;
                        _ = handshake_cancel.cancelled() => {
                            return Ok(())
                        }
                        _ = handshake_planned.token.cancelled(), if mode == PeerShutdownMode::PlannedDrain => {
                            return Ok(())
                        }
                        result = timeout(limits.handshake_timeout, incoming) => {
                            result
                                .map_err(|_| PeerTransportError::Timeout)?
                                .map_err(|error| PeerTransportError::Quic(error.to_string()))?
                        }
                    };
                    serve_incoming_connection(
                        connection,
                        &pin_provider,
                        &limits,
                        policy,
                        handler,
                        slot,
                        connection_cancel,
                        mode,
                        planned,
                    )
                    .await
                });
            }
        }
    }

    let deadline = Instant::now() + limits.drain_timeout;
    match requested_mode {
        PeerShutdownMode::Emergency => {
            child_cancel.cancel();
            endpoint.close(quinn::VarInt::from_u32(0), b"peer shutdown");
            let _ = drain_peer_tasks(
                &mut tasks,
                deadline,
                cancel.is_cancelled(),
                &mut supervisor_error,
                "peer-connections",
            )
            .await;
        }
        PeerShutdownMode::PlannedDrain => {
            // Quinn Endpoint::close() also closes established connections.
            // Remove the server configuration first so existing H3
            // connections can send GOAWAY and drain independently.
            endpoint.set_server_config(None);
            planned.close_admission();
            planned.set_deadline(deadline);
            planned.token.cancel();
            let _ = drain_peer_tasks_with_grace(
                &mut tasks,
                deadline,
                false,
                &mut supervisor_error,
                "peer-connections",
                false,
                true,
            )
            .await;
            // All connection tasks have either drained or been joined/aborted
            // at the shared deadline before the endpoint is closed.
            endpoint.close(quinn::VarInt::from_u32(0), b"peer planned drain");
            child_cancel.cancel();
        }
    }
    if let Some(error) = supervisor_error {
        return Err(error);
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn serve_incoming_connection<P, H>(
    connection: quinn::Connection,
    pin_provider: &SharedPeerPins,
    limits: &PeerTransportLimits,
    policy: Arc<P>,
    handler: Arc<H>,
    slot: PeerServerSlot,
    cancel: CancellationToken,
    mode: PeerShutdownMode,
    planned: PlannedDrainSignal,
) -> Result<(), PeerTransportError>
where
    P: PeerRequestPolicy,
    H: PeerRequestHandler,
{
    configure_quic_connection(&connection, limits)?;
    let identity = verified_peer_identity(&connection).map_err(map_probe_error)?;
    pin_provider
        .snapshot()
        .verify(&identity)
        .map_err(map_probe_error)?;

    let quic = h3_quinn::Connection::new(connection.clone());
    let mut builder = h3::server::builder();
    builder.max_field_section_size(limits.max_header_bytes as u64);
    let mut h3_connection = timeout(limits.handshake_timeout, builder.build::<_, Bytes>(quic))
        .await
        .map_err(|_| PeerTransportError::Timeout)?
        .map_err(|error| PeerTransportError::H3(error.to_string()))?;
    let pin_watcher = spawn_pin_watcher(&identity, pin_provider, &connection, cancel.clone());
    let stream_permits = Arc::new(Semaphore::new(limits.max_streams_per_connection));
    // Drop the cell lease before detaching the close waiter.
    let closed = std::pin::pin!(connection.closed());
    let lease = slot;
    let connection_diagnostics = lease.register(
        identity.role_id(),
        &connection,
        closed,
        stream_permits.clone(),
        limits.max_streams_per_connection,
    );
    let connection_bytes = Arc::new(AtomicUsize::new(0));
    let mut stream_tasks = JoinSet::new();
    let stream_cancel = cancel.child_token();
    let mut connection_error = None;
    let mut planned_requested = false;

    let planned_stop = (mode == PeerShutdownMode::PlannedDrain).then_some(&planned.token);
    loop {
        match next_server_event(
            &cancel,
            planned_stop,
            &mut stream_tasks,
            h3_connection.accept(),
        )
        .await
        {
            ServerEvent::Cancelled => {
                // A pin revocation or connection-local emergency wins if it
                // races the listener's planned signal.  If the planned
                // signal was already published, the deadline selection below
                // retains its absolute budget while preserving the emergency
                // close path.
                break;
            }
            ServerEvent::Planned => {
                planned_requested = true;
                break;
            }
            ServerEvent::Finished(result) => match result {
                Ok(Ok(())) => {}
                Ok(Err(error)) => tracing::debug!(?error, "HTTP/3 peer stream closed"),
                Err(error) => {
                    connection_error = Some(PeerTransportError::Task(error));
                    break;
                }
            },
            ServerEvent::Incoming(result) => {
                let resolver = match result {
                    Ok(Some(resolver)) => resolver,
                    Ok(None) => break,
                    Err(error) => {
                        connection_error = Some(PeerTransportError::H3(error.to_string()));
                        break;
                    }
                };
                connection_diagnostics.requests.record_accepted();
                let permit = match stream_permits.clone().try_acquire_owned() {
                    Ok(permit) => permit,
                    Err(_) => {
                        connection_diagnostics.requests.record_refused();
                        resolver.reject(h3::error::Code::H3_REQUEST_REJECTED);
                        continue;
                    }
                };
                let identity = identity.clone();
                let policy = policy.clone();
                let handler = handler.clone();
                let limits = limits.clone();
                let pin_provider = pin_provider.clone();
                let stream_cancel = stream_cancel.child_token();
                let connection_bytes = connection_bytes.clone();
                let connection_diagnostics = connection_diagnostics.clone();
                let planned = planned.clone();
                #[cfg(feature = "peer-stream-timing")]
                let queued = Instant::now();
                stream_tasks.spawn(async move {
                    handle_incoming_stream(
                        #[cfg(feature = "peer-stream-timing")]
                        queued,
                        resolver,
                        identity,
                        pin_provider,
                        policy,
                        handler,
                        limits,
                        connection_bytes,
                        permit,
                        Some(connection_diagnostics),
                        stream_cancel,
                        planned,
                    )
                    .await
                });
            }
        }
    }

    let planned_deadline_published =
        mode == PeerShutdownMode::PlannedDrain && planned.token.is_cancelled();
    let deadline = if planned_requested || planned_deadline_published {
        planned.deadline().ok_or(PeerTransportError::Timeout)?
    } else {
        Instant::now() + limits.drain_timeout
    };
    if planned_requested {
        let mut forced_stream_cancellation = false;
        let mut forced_connection_close = false;
        let mut drain_join_incomplete = false;
        let mut connection_closed = false;
        let drain_wait_deadline = {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining > FORCED_JOIN_GRACE {
                deadline - FORCED_JOIN_GRACE
            } else {
                deadline
            }
        };
        // Send GOAWAY while QUIC is still open.  The accepted stream tasks
        // remain live while the H3 connection is driven to its post-GOAWAY
        // completion boundary.
        let goaway_sent = match timeout_at(drain_wait_deadline, h3_connection.shutdown(0)).await {
            Ok(Ok(())) => true,
            Ok(Err(error)) => {
                connection_error = Some(PeerTransportError::H3(error.to_string()));
                false
            }
            Err(_) => {
                connection_error = Some(PeerTransportError::Timeout);
                forced_connection_close = true;
                false
            }
        };
        if goaway_sent {
            connection_diagnostics
                .planned_goaway_sent
                .store(true, Ordering::Release);
        } else {
            connection.close(quinn::VarInt::from_u32(0), b"peer planned drain failure");
            connection_closed = true;
        }
        if goaway_sent {
            let mut h3_complete = false;
            while !h3_complete {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => {
                        // A pin revocation or connection-local emergency
                        // cancellation wins over a planned drain already in
                        // progress. The watcher has already closed QUIC;
                        // leave the planned loop immediately and join below.
                        connection_error.get_or_insert(PeerTransportError::Cancelled);
                        connection.close(quinn::VarInt::from_u32(0), b"peer emergency during drain");
                        connection_closed = true;
                        break;
                    }
                    _ = sleep_until(drain_wait_deadline) => {
                        connection_error.get_or_insert(PeerTransportError::Timeout);
                        forced_connection_close = true;
                        forced_stream_cancellation = !stream_tasks.is_empty();
                        connection.close(quinn::VarInt::from_u32(0), b"peer planned drain deadline");
                        connection_closed = true;
                        break;
                    }
                    result = h3_connection.accept() => match result {
                        Ok(Some(resolver)) => {
                            // h3 rejects streams above the GOAWAY boundary
                            // before returning a resolver. If a resolver does
                            // surface here, consume and reset it with
                            // H3_REQUEST_REJECTED ("not processed") without
                            // dispatching; it is a bounded late-admission
                            // observation, not an application success.
                            if let Ok(Ok((_request, mut stream))) =
                                timeout_at(
                                    drain_wait_deadline,
                                    resolver.resolve_request_with_rejection_on_cancel(
                                        h3::error::Code::H3_REQUEST_REJECTED,
                                    ),
                                ).await
                            {
                                stream.stop_sending(h3::error::Code::H3_REQUEST_REJECTED);
                                stream.stop_stream(h3::error::Code::H3_REQUEST_REJECTED);
                            }
                        }
                        Ok(None) => h3_complete = true,
                        Err(error) => {
                            connection_error = Some(PeerTransportError::H3(error.to_string()));
                            connection.close(quinn::VarInt::from_u32(0), b"peer planned H3 error");
                            connection_closed = true;
                            break;
                        }
                    },
                    Some(result) = stream_tasks.join_next() => match result {
                        Ok(Ok(())) => {}
                        // A forwarded stream ending with an error is a
                        // stream-local lifecycle event, exactly as in normal
                        // serving.  Peers tearing down around GOAWAY reset
                        // their streams (H3_REQUEST_CANCELLED/REJECTED); that
                        // is the expected drain outcome, not a listener
                        // failure.  Only a task panic or the forced-deadline
                        // path above fails the drain.
                        Ok(Err(error)) => {
                            tracing::debug!(
                                ?error,
                                "peer stream closed during planned drain"
                            );
                        }
                        Err(error) => {
                            connection_error = Some(PeerTransportError::Task(error));
                        }
                    },
                }
            }
        }
        if goaway_sent && !connection_closed && !forced_connection_close {
            while !stream_tasks.is_empty() {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => {
                        connection_error.get_or_insert(PeerTransportError::Cancelled);
                        connection.close(quinn::VarInt::from_u32(0), b"peer emergency during drain");
                        forced_connection_close = true;
                        forced_stream_cancellation = true;
                        connection_closed = true;
                        break;
                    }
                    _ = sleep_until(drain_wait_deadline) => {
                        connection_error.get_or_insert(PeerTransportError::Timeout);
                        forced_connection_close = true;
                        forced_stream_cancellation = true;
                        connection.close(quinn::VarInt::from_u32(0), b"peer planned drain deadline");
                        connection_closed = true;
                        break;
                    }
                    Some(result) = stream_tasks.join_next() => match result {
                        Ok(Ok(())) => {}
                        // A forwarded stream's own error is stream-local, as in
                        // normal serving; the drain joins it rather than
                        // treating an expected GOAWAY-induced reset as a
                        // listener failure.
                        Ok(Err(error)) => {
                            tracing::debug!(
                                ?error,
                                "peer stream closed during planned drain"
                            );
                        }
                        Err(error) => {
                            connection_error = Some(PeerTransportError::Task(error));
                        }
                    },
                }
            }
        }
        if forced_connection_close && !connection_closed {
            connection.close(quinn::VarInt::from_u32(0), b"peer planned drain deadline");
            connection_closed = true;
        }
        stream_cancel.cancel();
        // Join any stragglers.  Stream-handler errors here are stream-local and
        // must not fail the listener (matching normal serving); only a forced
        // abort at the shared deadline is reported as incomplete cleanup.
        let stream_drain = drain_peer_tasks_without_recording_task_errors(
            &mut stream_tasks,
            deadline,
            false,
            &mut connection_error,
            "peer-streams",
        )
        .await;
        forced_stream_cancellation |= stream_drain.forced;
        drain_join_incomplete |= stream_drain.incomplete;
        forced_connection_close |= stream_drain.forced || stream_drain.incomplete;
        connection_diagnostics
            .forced_stream_cancellation
            .store(forced_stream_cancellation, Ordering::Release);
        connection_diagnostics
            .forced_connection_close
            .store(forced_connection_close, Ordering::Release);
        connection_diagnostics
            .drain_join_incomplete
            .store(drain_join_incomplete, Ordering::Release);
        // This is the terminal action after GOAWAY/accepted-stream draining,
        // or the explicit forced-close action at the shared deadline.
        if !connection_closed {
            connection.close(
                quinn::VarInt::from_u64(h3::error::Code::H3_NO_ERROR.value())
                    .expect("H3_NO_ERROR fits a QUIC application close code"),
                b"peer planned drain",
            );
        }
    } else {
        // Preserve the existing emergency ordering for process cancellation,
        // pin revocation, and connection-local failures.
        stream_cancel.cancel();
        connection.close(quinn::VarInt::from_u32(0), b"peer drain");
        if timeout_at(deadline, h3_connection.shutdown(0))
            .await
            .is_err()
        {
            tracing::warn!("HTTP/3 peer connection drain deadline exceeded");
        }
        // A forwarded stream's own terminal error is stream-local; the
        // emergency close already cancelled it, and an expected reset must not
        // be promoted to a listener failure.  Only a forced-deadline abort is
        // reported as incomplete cleanup below.
        let stream_drain = drain_peer_tasks_without_recording_task_errors(
            &mut stream_tasks,
            deadline,
            cancel.is_cancelled() && !planned_deadline_published,
            &mut connection_error,
            "peer-streams",
        )
        .await;
        if planned_deadline_published {
            connection_diagnostics
                .forced_stream_cancellation
                .store(stream_drain.forced, Ordering::Release);
            connection_diagnostics.forced_connection_close.store(
                stream_drain.forced || stream_drain.incomplete,
                Ordering::Release,
            );
            connection_diagnostics
                .drain_join_incomplete
                .store(stream_drain.incomplete, Ordering::Release);
        }
    }
    cancel.cancel();
    let pin_watcher_result = if planned_requested || planned_deadline_published {
        join_handle_until_bounded(pin_watcher, deadline).await
    } else {
        join_handle_until(pin_watcher, deadline).await
    };
    match pin_watcher_result {
        Some(Err(error)) => {
            connection_error.get_or_insert(PeerTransportError::Task(error));
        }
        None => {
            tracing::warn!("peer pin watcher exceeded drain timeout");
            connection_error.get_or_insert(PeerTransportError::Timeout);
            if planned_requested || planned_deadline_published {
                connection_diagnostics
                    .drain_join_incomplete
                    .store(true, Ordering::Release);
            }
        }
        Some(Ok(())) => {}
    }
    if let Some(error) = connection_error {
        return Err(error);
    }
    Ok(())
}

/// Owner-local wall times for a sampled inbound stream before application admission.
#[derive(Clone, Copy, Debug)]
pub struct PeerStreamTiming {
    /// From spawning the handler task until its first poll.
    pub queued: Duration,
    /// From first poll through pin validation and resolving the request headers.
    pub resolve: Duration,
}

#[allow(clippy::too_many_arguments)]
async fn handle_incoming_stream<P, H>(
    #[cfg(feature = "peer-stream-timing")] queued: Instant,
    resolver: h3::server::RequestResolver<h3_quinn::Connection, Bytes>,
    identity: TlsIdentity,
    pin_provider: SharedPeerPins,
    policy: Arc<P>,
    handler: Arc<H>,
    limits: PeerTransportLimits,
    connection_bytes: Arc<AtomicUsize>,
    permit: OwnedSemaphorePermit,
    diagnostics: Option<Arc<PeerServerConnectionDiagnostics>>,
    cancel: CancellationToken,
    planned: PlannedDrainSignal,
) -> Result<(), PeerTransportError>
where
    P: PeerRequestPolicy,
    H: PeerRequestHandler,
{
    #[cfg(feature = "peer-stream-timing")]
    let task_start = Instant::now();
    let mut diagnostics =
        RequestGuard::new(diagnostics.as_ref().map(|connection| &connection.requests));
    let planned_token = planned.token.clone();
    let result = async {
        if !pin_provider.snapshot().contains(identity.spki_sha256()) {
            resolver.reject(h3::error::Code::H3_REQUEST_CANCELLED);
            cancel.cancel();
            return Err(PeerTransportError::Authentication(
                "peer SPKI pin was revoked".to_owned(),
            ));
        }
        let (request, stream) = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Ok(()),
            _ = planned.token.cancelled() => return Ok(()),
            result = timeout(
                limits.idle_timeout,
                resolver.resolve_request_with_rejection_on_cancel(
                    h3::error::Code::H3_REQUEST_REJECTED,
                ),
            ) => {
                result
                    .map_err(|_| PeerTransportError::Timeout)?
                    .map_err(|error| PeerTransportError::H3(error.to_string()))?
            }
        };
        #[cfg(feature = "peer-stream-timing")]
        let request = {
            let mut request = request;
            if request
                .headers()
                .get("x-mount-peer-timing")
                .is_some_and(|value| value == "1")
            {
                request.extensions_mut().insert(PeerStreamTiming {
                    queued: task_start.duration_since(queued),
                    resolve: task_start.elapsed(),
                });
            }
            request
        };
        if planned.admission_closed.load(Ordering::Acquire) {
            // A planned drain closed admission before this stream was
            // dispatched.  Reset with H3_REQUEST_REJECTED ("not processed")
            // so the caller classifies it as a pre-dispatch GoAway rather than
            // an ambiguous cancellation.
            let mut stream = stream;
            stream.stop_sending(h3::error::Code::H3_REQUEST_REJECTED);
            stream.stop_stream(h3::error::Code::H3_REQUEST_REJECTED);
            return Ok(());
        }
        diagnostics.mark_active();
        if !policy.authorize(&identity, &request) {
            let mut stream = stream;
            stream.stop_sending(h3::error::Code::H3_REQUEST_CANCELLED);
            stream.stop_stream(h3::error::Code::H3_REQUEST_CANCELLED);
            return Err(PeerTransportError::PolicyRejected);
        }
        if !planned.begin_admission() {
            // The planned-drain admission boundary closed while this stream was
            // resolving; it was never dispatched, so signal not-processed.
            let mut stream = stream;
            stream.stop_sending(h3::error::Code::H3_REQUEST_REJECTED);
            stream.stop_stream(h3::error::Code::H3_REQUEST_REJECTED);
            return Ok(());
        }
        let budget = body_budget(&limits, connection_bytes);
        let stream = PeerServerStream::new(stream, budget, permit, limits.idle_timeout);
        let handler_future = handler.handle(identity, request, stream);
        tokio::select! {
            biased;
            // The handler owns the request stream after admission.  On
            // cancellation its future is dropped, then the enclosing
            // connection performs the bounded QUIC close/join at the shared
            // deadline; do not move the stream into two select branches.
            _ = cancel.cancelled() => Ok(()),
            result = handler_future => result,
        }
    }
    .await;
    diagnostics.finish(
        if cancel.is_cancelled()
            || planned_token.is_cancelled()
            || matches!(&result, Err(PeerTransportError::Cancelled))
        {
            RequestOutcome::Cancelled
        } else if result.is_ok() {
            RequestOutcome::Completed
        } else {
            RequestOutcome::Error
        },
    );
    result
}

#[cfg(test)]
#[path = "peer_resolver_lifecycle_tests.rs"]
mod resolver_lifecycle_tests;

#[cfg(test)]
mod tests {
    use super::peer_pool::acquire_dial_entry;
    use super::*;

    #[tokio::test]
    async fn server_prioritizes_shutdown_then_finished_tasks_over_ready_arrivals() {
        use std::future::ready;

        let open = CancellationToken::new();
        let stopped = CancellationToken::new();
        stopped.cancel();
        let mut tasks = JoinSet::new();
        let finished = tasks.spawn(async { Ok(()) });
        timeout(Duration::from_secs(5), async {
            while !finished.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("task completed before selecting");

        assert!(matches!(
            next_server_event(&stopped, Some(&stopped), &mut tasks, ready(())).await,
            ServerEvent::Cancelled
        ));
        assert!(matches!(
            next_server_event(&open, Some(&stopped), &mut tasks, ready(())).await,
            ServerEvent::Planned
        ));
        assert!(matches!(
            next_server_event(&open, Some(&open), &mut tasks, ready(())).await,
            ServerEvent::Finished(Ok(Ok(())))
        ));
        assert!(matches!(
            next_server_event(&open, None, &mut tasks, ready(())).await,
            ServerEvent::Incoming(())
        ));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn diagnostics_slots_return_capacity_on_handshake_abort() {
        const LIMIT: usize = 16;
        let mut slots = PeerServerSlots::new(LIMIT).unwrap();
        for _ in 0..8 {
            let mut handshakes = JoinSet::new();
            let mut held = [false; LIMIT];
            for _ in 0..LIMIT {
                let slot = slots.try_acquire().expect("available slot");
                assert!(!std::mem::replace(&mut held[slot.index], true));
                handshakes.spawn(async move {
                    let _slot = slot;
                    std::future::pending::<()>().await;
                });
            }
            assert!(slots.try_acquire().is_none());
            assert!(slots.diagnostics.snapshot().connections.is_empty());
            handshakes.abort_all();
            while let Some(result) = handshakes.join_next().await {
                assert!(result.unwrap_err().is_cancelled());
            }
        }
    }

    #[tokio::test]
    async fn goaway_between_select_branches_returns_the_raced_grant() {
        let local = CancellationToken::new();
        let goaway = PeerGoAway::default();
        let permits = Arc::new(Semaphore::new(2));
        let held = permits.clone().try_acquire_owned().unwrap();
        let returning = permits.clone().try_acquire_owned().unwrap();
        let queued = permits.clone().acquire_owned();
        tokio::pin!(queued);
        assert!(futures_util::poll!(&mut queued).is_pending());

        // Publish after the stop branch has already returned Pending.
        let grant = tokio::select! {
            biased;
            () = goaway.announced() => panic!("admission was still open"),
            permit = async {
                drop(returning);
                let grant = queued.await.unwrap();
                goaway.observe();
                grant
            } => permit,
        };
        assert_eq!(permits.available_permits(), 0);
        assert!(matches!(
            goaway.after_wait(&local, Some(grant)),
            Err(PeerTransportError::GoAway)
        ));
        assert_eq!(permits.available_permits(), 1);
        drop(held);
        assert_eq!(permits.available_permits(), 2);
        local.cancel();
        assert!(matches!(
            goaway.after_wait(&local, None),
            Err(PeerTransportError::Cancelled)
        ));
    }

    #[tokio::test]
    async fn dialling_with_no_published_pins_is_its_own_typed_refusal() {
        // M7-C83.  An empty pin snapshot means the caller's membership
        // coordinator currently publishes no trust evidence at all.  The dial
        // is refused before a socket is opened or a certificate examined, so
        // it must not share a variant with a peer that *was* dialled and
        // failed its SPKI check: a caller that cannot tell them apart has to
        // report the first as `unknown` too, and deny a safe request the
        // retry it is entitled to.
        let endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap())
            .expect("bind a client endpoint");
        let client = PeerClient::new_with_pin_provider(
            endpoint,
            SharedPeerPins::empty(),
            PeerTransportLimits::default(),
        )
        .expect("client with fail-closed pins");
        let destination = PeerDestination::new("127.0.0.1:1".parse().unwrap(), "peer.test");
        assert!(matches!(
            client.connect(destination).await,
            Err(PeerTransportError::PinsUnavailable)
        ));
    }

    #[test]
    fn limits_are_explicit_and_bounded() {
        let defaults = PeerTransportLimits::default();
        assert!(defaults.validate().is_ok());
        assert_eq!(defaults.idle_timeout, DEFAULT_PEER_IDLE_TIMEOUT);
        assert_eq!(defaults.drain_timeout, DEFAULT_PEER_DRAIN_TIMEOUT);
        assert_eq!(
            defaults
                .clone()
                .with_timeouts(Duration::from_secs(7), Duration::from_secs(3))
                .unwrap()
                .idle_timeout,
            Duration::from_secs(7)
        );
        assert!(matches!(
            defaults.with_timeouts(Duration::ZERO, Duration::from_secs(3)),
            Err(PeerTransportError::InvalidLimits)
        ));
        assert!(matches!(
            PeerTransportLimits::new(
                0,
                1,
                1,
                1,
                1,
                1,
                1,
                Duration::from_secs(1),
                Duration::from_secs(1)
            ),
            Err(PeerTransportError::InvalidLimits)
        ));
        assert!(matches!(
            PeerBodyChunk::new(Bytes::from(vec![0; DEFAULT_PEER_BODY_CHUNK_BYTES + 1])),
            Err(PeerTransportError::ChunkTooLarge { .. })
        ));
    }

    #[test]
    fn body_budget_rejects_stream_and_connection_limits() {
        let budget = BodyBudget::new(Arc::new(AtomicUsize::new(0)), 4, 8, 4);
        let held = budget.reserve(4).unwrap();
        assert!(matches!(
            budget.reserve(1).map_err(PeerTransportError::from),
            Err(PeerTransportError::BodyTooLarge { maximum: 4, .. })
        ));
        drop(held);
        assert_eq!(budget.stream_bytes(), 0);
        assert_eq!(budget.connection_bytes(), 0);
    }

    #[test]
    fn body_budget_retained_chunks_saturate_and_connection_failure_rolls_back() {
        let connection_bytes = Arc::new(AtomicUsize::new(0));
        let budget = BodyBudget::new(connection_bytes.clone(), 8, 8, 8);
        let retained = PeerBodyChunk(budget.receive(Bytes::from_static(b"1234")).unwrap());
        let retained_clone = retained.clone();
        assert_eq!(budget.stream_bytes(), 4);
        assert_eq!(connection_bytes.load(Ordering::Acquire), 4);
        assert!(matches!(
            budget.reserve(5).map_err(PeerTransportError::from),
            Err(PeerTransportError::BodyTooLarge { maximum: 8, .. })
        ));
        drop(retained);
        assert_eq!(budget.stream_bytes(), 4);
        drop(retained_clone);
        assert_eq!(budget.stream_bytes(), 0);
        assert_eq!(connection_bytes.load(Ordering::Acquire), 0);

        let budget = BodyBudget::new(Arc::new(AtomicUsize::new(0)), 8, 4, 8);
        let held = budget.reserve(4).unwrap();
        assert!(matches!(
            budget.reserve(4).map_err(PeerTransportError::from),
            Err(PeerTransportError::BodyTooLarge { maximum: 4, .. })
        ));
        assert_eq!(budget.stream_bytes(), 4);
        assert_eq!(budget.connection_bytes(), 4);
        drop(held);
        assert_eq!(budget.stream_bytes(), 0);
        assert_eq!(budget.connection_bytes(), 0);
    }

    #[test]
    fn body_budget_allows_repeated_transfers_after_each_write_releases() {
        let budget = BodyBudget::new(Arc::new(AtomicUsize::new(0)), 4, 4, 4);
        // The byte ceilings are in-flight bounds, not a lifetime transfer
        // quota: completed writes release their charge and a long-lived H3
        // stream can keep transferring bounded chunks.
        for _ in 0..256 {
            let charge = budget.reserve(4).unwrap();
            drop(charge);
        }
        assert_eq!(budget.stream_bytes(), 0);
        assert_eq!(budget.connection_bytes(), 0);
    }

    #[test]
    fn full_rotation_sets_fit_and_oversize_updates_preserve_the_previous_set() {
        let pin = |n: u32| {
            let mut bytes = [0; 32];
            bytes[..4].copy_from_slice(&n.to_be_bytes());
            crate::SpkiSha256::from_bytes(bytes)
        };
        let shared = SharedPeerPins::empty();
        shared.replace((0..2048).rev().map(pin)).unwrap();
        let active = shared.snapshot();
        assert_eq!(active.len(), 2048);
        assert!(active.contains(pin(0)) && active.contains(pin(2047)));
        assert!(!active.contains(pin(2048)));
        let excessive = ApprovedPeerPins::new((0..2049).map(pin)).unwrap();
        for result in [
            shared.replace((0..2049).map(pin)),
            shared.replace_approved(excessive.clone()),
            SharedPeerPins::new(excessive).map(drop),
        ] {
            assert!(matches!(
                result,
                Err(PeerTransportError::TooManyPeerPins {
                    observed: 2049,
                    maximum: 2048
                })
            ));
            assert_eq!(shared.snapshot(), active);
        }
    }

    #[test]
    fn dynamic_pin_snapshots_are_bounded_and_fail_closed() {
        let first = crate::SpkiSha256::from_bytes([1; 32]);
        let second = crate::SpkiSha256::from_bytes([2; 32]);
        let approved = ApprovedPeerPins::new([first, second]).unwrap();
        let shared = SharedPeerPins::new(approved).unwrap();
        let initial = shared.snapshot();
        assert_eq!(initial.len(), 2);
        assert!(initial.contains(first));
        assert_eq!(initial.revision(), 0);

        shared.replace(std::iter::empty()).unwrap();
        let revoked = shared.snapshot();
        assert!(revoked.is_empty());
        assert!(!revoked.contains(first));
        assert_eq!(revoked.revision(), 1);

        shared
            .replace_approved(ApprovedPeerPins::default())
            .unwrap();
        assert!(shared.snapshot().is_empty());
        assert_eq!(shared.snapshot().len(), 0);

        let too_many = (0..=MAX_DYNAMIC_PEER_PINS)
            .map(|value| crate::SpkiSha256::from_bytes([value as u8; 32]));
        assert!(matches!(
            shared.replace(too_many),
            Err(PeerTransportError::TooManyPeerPins { .. })
        ));
        assert!(shared.snapshot().is_empty());
    }

    #[test]
    fn dial_pool_retires_stale_markers_before_enforcing_saturation() {
        let destination = PeerDestination::new("127.0.0.1:1".parse().unwrap(), "peer.test");
        let other = PeerDestination::new("127.0.0.1:2".parse().unwrap(), "peer.test");
        let locks = peer_pool::DialLocks::default();
        let pool = peer_pool::PublishedPool::<ClientConnection>::default();
        let first = acquire_dial_entry(&locks, &pool, &destination, 1).unwrap();
        let waiter = acquire_dial_entry(&locks, &pool, &destination, 1).unwrap();
        assert!(Arc::ptr_eq(&first, &waiter));
        drop(first);
        assert!(matches!(
            acquire_dial_entry(&locks, &pool, &other, 1),
            Err(PeerTransportError::Capacity)
        ));
        drop(waiter);
        let _replacement = acquire_dial_entry(&locks, &pool, &other, 1).unwrap();
        assert_eq!(locks.load().len(), 1);
    }

    #[tokio::test]
    async fn checkout_deadline_is_absolute_and_cancellation_wakes_waiters() {
        let cancel = CancellationToken::new();
        let deadline = Instant::now() + Duration::from_millis(35);
        with_checkout_deadline(
            &cancel,
            deadline,
            tokio::time::sleep(Duration::from_millis(10)),
        )
        .await
        .unwrap();
        assert!(matches!(
            with_checkout_deadline(
                &cancel,
                deadline,
                tokio::time::sleep(Duration::from_millis(50)),
            )
            .await,
            Err(PeerTransportError::Timeout)
        ));

        cancel.cancel();
        assert!(matches!(
            with_checkout_deadline(
                &cancel,
                Instant::now() + Duration::from_secs(1),
                tokio::time::sleep(Duration::from_secs(1)),
            )
            .await,
            Err(PeerTransportError::Cancelled)
        ));
    }

    #[tokio::test]
    async fn cancelled_dial_creator_leaves_one_gate_for_existing_waiters() {
        let pool = peer_pool::PublishedPool::<ClientConnection>::default();
        let destination = PeerDestination::new("127.0.0.1:1".parse().unwrap(), "peer.test");
        let locks = peer_pool::DialLocks::default();
        let creator = acquire_dial_entry(&locks, &pool, &destination, 1).unwrap();
        let guard = creator.lock_owned().await;
        let waiter = acquire_dial_entry(&locks, &pool, &destination, 1).unwrap();
        assert!(waiter.try_lock().is_none());
        drop(guard);
        let next = acquire_dial_entry(&locks, &pool, &destination, 1).unwrap();
        assert!(Arc::ptr_eq(&waiter, &next));
        let _guard = waiter.try_lock().unwrap();
        assert!(next.try_lock().is_none());
    }

    #[tokio::test]
    async fn peer_shutdown_uses_one_shared_drain_deadline() {
        let mut tasks = JoinSet::new();
        tasks.spawn(async {
            tokio::time::sleep(Duration::from_secs(60)).await;
            Ok(())
        });
        let started = Instant::now();
        let mut first_error = None;
        let _ = drain_peer_tasks(
            &mut tasks,
            started + Duration::from_millis(25),
            true,
            &mut first_error,
            "test-drain",
        )
        .await;
        assert!(started.elapsed() < Duration::from_secs(1));
        assert!(tasks.is_empty());
        assert!(first_error.is_none());
    }

    #[test]
    fn planned_admission_gate_preserves_preboundary_and_rejects_postboundary() {
        let planned = PlannedDrainSignal::new();
        let preadmitted = planned.begin_admission();
        planned.close_admission();

        assert!(preadmitted);
        assert!(!planned.begin_admission());
    }
}
