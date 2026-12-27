use mount_rs_core::diagnostics::RequestTrace;
use mount_rs_core::turn_cell::TurnCell;

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;
use std::io::Write;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::atomic::{AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use bytes::Bytes;
use http_body_util::{BodyExt, Full, combinators::UnsyncBoxBody};
use hyper::body::{Body as HttpBodyTrait, Frame, Incoming, SizeHint};
use hyper::header;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};

use crate::conditional::{self, Current, Outcome};
use mount_rs_core::{
    ErrorCode, FileHandle, FileType, FsDriver, FsError, MkdirOptions, Stats, StreamedFileWrite,
};
#[cfg(feature = "observability")]
use mount_rs_observability::Telemetry;
#[cfg(feature = "observability-otlp")]
use mount_rs_observability::extract_headers;
use percent_encoding::percent_decode_str;
use serde::{Deserialize, Serialize};
use tokio::net::{TcpListener, TcpSocket};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, SemaphorePermit, watch};

pub const DEFAULT_MAX_REQUEST_BYTES: usize = 8 * 1024 * 1024;
/// The largest file a `PUT` may upload. Bodies above `max_request_bytes` are
/// streamed to storage rather than held in memory.
pub const DEFAULT_MAX_UPLOAD_BYTES: u64 = 5 * 1024 * 1024 * 1024;
/// How much of a streamed upload is gathered before each write to the drive,
/// at most. Each write through a handle commits the file's metadata, so
/// fewer, larger writes are much cheaper for large files.
const STREAM_UPLOAD_BUFFER: usize = 8 * 1024 * 1024;
pub const DEFAULT_MAX_RESPONSE_BYTES: usize = 32 * 1024 * 1024;
pub const DEFAULT_READ_CHUNK_BYTES: usize = 64 * 1024;
/// Longer than [`DEFAULT_REQUEST_TIMEOUT`], so a graceful stop lets every
/// request that was accepted either finish or time out by itself.
pub const DEFAULT_DRAIN_TIMEOUT: Duration = Duration::from_secs(35);
pub const DEFAULT_MAX_CONNECTIONS: usize = 256;
const MIN_LISTEN_BACKLOG: usize = 128;
const MAX_LISTEN_BACKLOG: usize = 4096;
const MAX_ACCEPT_TASKS: usize = 8;
const CONNECTION_HANDOVER: Duration = Duration::from_millis(10);
pub const DEFAULT_MAX_DIRECTORY_ENTRIES: usize = 100_000;
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// The default upload memory budget, as a multiple of `max_request_bytes`.
pub const DEFAULT_BUFFERED_UPLOAD_REQUESTS: usize = 4;
/// Names beginning with this are the server's own: the temporary sibling an
/// upload is written to before it replaces its target on a driver whose
/// `write_file` is not atomic. Clients can neither name nor list them.
/// The header that names a request. A request that carries one valid value
/// (1 to 128 characters of `A-Z a-z 0-9 . _ -`) keeps it; any other request
/// is given a generated one. Every response the application produces
/// carries the value, and so does the request a handler or a forwarding hop
/// sees.
pub const REQUEST_ID_HEADER: &str = "x-request-id";
/// Longest client-supplied request id that is echoed.
pub const MAX_REQUEST_ID_BYTES: usize = 128;

pub const RESERVED_NAME_PREFIX: &str = ".mount-rs-upload.";

/// How long a close that ran out of drain time waits (at most; never longer
/// than the drain timeout itself) for the requests it aborted to let go of
/// their file handles and finish publishing.
const ABORT_GRACE: Duration = Duration::from_secs(5);
/// The upload budget is counted in units of this many bytes.
const UPLOAD_BUDGET_UNIT: usize = 1024;

pub type BoxError = Box<dyn std::error::Error + Send + Sync>;
pub type HttpBody = UnsyncBoxBody<Bytes, BoxError>;

/// Errors found while constructing a named-drive registry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RegistryError {
    InvalidDriveId,
    EmptyBearerToken,
    DuplicateDrive,
    /// A drive was given no token, or more than [`MAX_DRIVE_TOKENS`].
    TokenCount,
}

impl fmt::Display for RegistryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidDriveId => {
                f.write_str("drive id must be 1-64 ASCII letters, digits, '-', '_' or '.' and cannot equal '.' or '..'")
            }
            Self::EmptyBearerToken => {
                f.write_str("drive bearer token must be non-empty and contain no whitespace")
            }
            Self::DuplicateDrive => f.write_str("drive id is already registered"),
            Self::TokenCount => f.write_str("a drive accepts one or two bearer tokens"),
        }
    }
}

impl std::error::Error for RegistryError {}

/// Most bearer tokens a drive accepts at once: the current one and, while
/// its clients move to it, the one before.
pub const MAX_DRIVE_TOKENS: usize = 2;

/// The bearer tokens a drive accepts. A request is authorized by any of
/// them. The set can be replaced while the server runs, which is how a
/// token is rotated without a restart: accept the new token beside the old
/// one, move the clients, then drop the old one.
///
/// A clone is another handle on the same set: replacing the tokens through
/// one is seen by the server that holds another. The tokens are never
/// included in `Debug`.
#[derive(Clone)]
pub struct DriveTokens(Arc<ArcSwap<Vec<String>>>);

impl fmt::Debug for DriveTokens {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DriveTokens")
            .field("count", &self.len())
            .field("tokens", &"<redacted>")
            .finish()
    }
}

impl DriveTokens {
    /// One to [`MAX_DRIVE_TOKENS`] tokens, each valid by
    /// [`DriveConfig::validate_bearer_token`].
    pub fn new(tokens: Vec<String>) -> Result<Self, RegistryError> {
        Self::validate(&tokens)?;
        Ok(Self(Arc::new(ArcSwap::from_pointee(tokens))))
    }

    /// Accept `tokens` instead of the current set, from the next request
    /// on. A set that is not valid is refused and the current one stays.
    /// Returns whether the set changed.
    pub fn replace(&self, tokens: Vec<String>) -> Result<bool, RegistryError> {
        Self::validate(&tokens)?;
        let changed = **self.0.load() != tokens;
        if changed {
            self.0.store(Arc::new(tokens));
        }
        Ok(changed)
    }

    /// How many tokens are accepted.
    pub fn len(&self) -> usize {
        self.0.load().len()
    }

    /// Never true: a drive always accepts at least one token.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn validate(tokens: &[String]) -> Result<(), RegistryError> {
        if tokens.is_empty() || tokens.len() > MAX_DRIVE_TOKENS {
            return Err(RegistryError::TokenCount);
        }
        tokens
            .iter()
            .try_for_each(|token| DriveConfig::validate_bearer_token(token))
    }

    /// Whether `candidate` is one of the tokens. Every token is compared
    /// in full, whether or not an earlier one matched, so the time taken
    /// says nothing about which token it was or how much of one matched.
    ///
    /// Public for an application that authorizes a drive's requests itself
    /// (the session routes of a cluster), so that it reads the same set as
    /// the drive's own routes and follows a rotation with them.
    pub fn matches(&self, candidate: &str) -> bool {
        let tokens = self.0.load();
        let mut matched = false;
        for token in tokens.iter() {
            matched |= constant_time_eq(token.as_bytes(), candidate.as_bytes());
        }
        matched
    }
}

/// A named logical drive.  Its bearer tokens are intentionally private and
/// are never included in `Debug`, discovery responses, or error responses.
pub struct DriveConfig {
    id: String,
    driver: Arc<dyn FsDriver>,
    tokens: DriveTokens,
    health_check: Option<HealthCheck>,
}

/// A readiness check for a drive beyond its driver's own
/// [`FsDriver::health`]: see [`DriveConfig::with_health_check`].
pub type HealthCheck = Arc<dyn Fn() -> Result<(), FsError> + Send + Sync>;

impl fmt::Debug for DriveConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DriveConfig")
            .field("id", &self.id)
            .field("driver", &"<FsDriver>")
            .field("bearer_tokens", &"<redacted>")
            .finish()
    }
}

impl Clone for DriveConfig {
    fn clone(&self) -> Self {
        Self {
            id: self.id.clone(),
            driver: Arc::clone(&self.driver),
            // The same set, so that a rotation reaches every copy.
            tokens: self.tokens.clone(),
            health_check: self.health_check.clone(),
        }
    }
}

impl DriveConfig {
    /// Create a drive from the same trait-object seam used by native mounts.
    pub fn new(
        id: impl Into<String>,
        driver: Arc<dyn FsDriver>,
        bearer_token: impl Into<String>,
    ) -> Result<Self, RegistryError> {
        Self::with_tokens(id, driver, DriveTokens::new(vec![bearer_token.into()])?)
    }

    /// Create a drive that accepts `tokens`. Keep a clone of them to
    /// [`DriveTokens::replace`] the set while the server runs.
    pub fn with_tokens(
        id: impl Into<String>,
        driver: Arc<dyn FsDriver>,
        tokens: DriveTokens,
    ) -> Result<Self, RegistryError> {
        let id = id.into();
        Self::validate_id(&id)?;
        Ok(Self {
            id,
            driver,
            tokens,
            health_check: None,
        })
    }

    /// Make `/readyz` also ask `check` whether this drive can serve.
    ///
    /// It is for what the driver cannot know by itself, such as whether
    /// the directory or file under it is still there. Like
    /// [`FsDriver::health`] it runs on every probe, so it must answer from
    /// memory: no I/O and no waiting. Whatever does the looking does it
    /// elsewhere and leaves the answer for `check` to read.
    pub fn with_health_check(mut self, check: HealthCheck) -> Self {
        self.health_check = Some(check);
        self
    }

    /// Whether the drive can serve: its driver has not failed, and the
    /// drive's own check, when it has one, agrees.
    pub(crate) fn health(&self) -> Result<(), FsError> {
        self.driver.health()?;
        self.health_check.as_ref().map_or(Ok(()), |check| check())
    }

    /// Validate a public drive path segment before opening its backend.
    pub fn validate_id(id: &str) -> Result<(), RegistryError> {
        if id.is_empty()
            || id.len() > 64
            || id == "."
            || id == ".."
            || !id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
        {
            return Err(RegistryError::InvalidDriveId);
        }
        Ok(())
    }

    /// Validate the configured token before acquiring backend resources.
    pub fn validate_bearer_token(token: &str) -> Result<(), RegistryError> {
        if token.is_empty() || token.bytes().any(|byte| byte.is_ascii_whitespace()) {
            return Err(RegistryError::EmptyBearerToken);
        }
        Ok(())
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn driver(&self) -> Arc<dyn FsDriver> {
        Arc::clone(&self.driver)
    }

    fn token_matches(&self, candidate: &str) -> bool {
        self.tokens.matches(candidate)
    }
}

/// Configuration-time registry of stable drive names.
#[derive(Debug, Clone, Default)]
pub struct DriveRegistry {
    drives: BTreeMap<String, DriveConfig>,
}

impl DriveRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&mut self, drive: DriveConfig) -> Result<(), RegistryError> {
        if self.drives.contains_key(drive.id()) {
            return Err(RegistryError::DuplicateDrive);
        }
        self.drives.insert(drive.id.clone(), drive);
        Ok(())
    }

    pub fn get(&self, id: &str) -> Option<&DriveConfig> {
        self.drives.get(id)
    }

    pub fn ids(&self) -> impl Iterator<Item = &str> {
        self.drives.keys().map(String::as_str)
    }

    /// The drives, ordered by id.
    pub(crate) fn drives(&self) -> impl Iterator<Item = &DriveConfig> {
        self.drives.values()
    }

    pub fn len(&self) -> usize {
        self.drives.len()
    }

    pub fn is_empty(&self) -> bool {
        self.drives.is_empty()
    }
}

/// One request, as an [`AccessLog`] is told about it.
///
/// It names no path and no credential: the route is a template, and the
/// drive is given only when the request named a drive this server is
/// configured with, so nothing a client typed into the URL is repeated.
#[derive(Debug, Clone, Copy)]
pub struct AccessRecord<'a> {
    /// The value of the response's `x-request-id`.
    pub request_id: &'a str,
    pub method: &'a str,
    /// The route's template, such as `/v1/drives/{id}/fs/{path}`;
    /// `unmatched` for a path that is no route, and `invalid` for one the
    /// server rejects before routing.
    pub route: &'static str,
    /// The configured drive the request named, whether or not it was
    /// authorized for it.
    pub drive: Option<&'a str>,
    /// The response status; `None` when the request ended before the
    /// server produced a response (the client went away, or a shutdown
    /// ran out of drain time).
    pub status: Option<u16>,
    /// From the request's arrival until its response body was finished
    /// with: sent in full, or abandoned.
    pub duration: Duration,
    /// Request body bytes the server read.
    pub bytes_in: u64,
    /// Response body bytes handed to the connection. A `HEAD` response
    /// counts none, and a download that was cut short counts what it sent.
    pub bytes_out: u64,
    /// The request did not arrive on a listener of this process: it was
    /// given to the application by another transport
    /// ([`HttpServer::handle`]). On the owner of a drive in a forwarding
    /// cluster that is a request another server forwarded to it, which
    /// that server has counted as well.
    pub from_peer: bool,
}

/// What the HTTP body handed to the connection, independent of the status
/// sent in the headers. This cannot tell if the peer received the bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum DownloadOutcome {
    /// The number of bytes matched the file or selected range.
    Complete,
    /// A timed-out file read reached the body consumer.
    TimedOut,
    /// The body reported another error, including unexpected EOF on read.
    BodyError,
    /// The body ended or was dropped with a length mismatch and no
    /// observed error. This includes cancellation and shutdown.
    Incomplete,
}

impl DownloadOutcome {
    pub(crate) const ALL: [Self; 4] = [
        Self::Complete,
        Self::TimedOut,
        Self::BodyError,
        Self::Incomplete,
    ];

    /// Stable, low-cardinality label for access logs and counters.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Complete => "complete",
            Self::TimedOut => "timed_out",
            Self::BodyError => "body_error",
            Self::Incomplete => "incomplete",
        }
    }
}

/// Receives one [`AccessRecord`] per request.
///
/// `record` runs on the request's task, as its response body is dropped: it
/// must not block and should hand the line to something that writes it
/// elsewhere.
pub trait AccessLog: fmt::Debug + Send + Sync + 'static {
    /// A request has arrived. Exactly one of `record` or `record_download`
    /// follows when the request finishes. These callbacks must not block.
    fn begin(&self) {}

    fn record(&self, record: &AccessRecord<'_>);

    /// A 200 or 206 file GET with a declared body length. The default
    /// forwards to `record` so existing sinks see every request once.
    fn record_download(
        &self,
        record: &AccessRecord<'_>,
        _expected_bytes: u64,
        _outcome: DownloadOutcome,
    ) {
        self.record(record);
    }
}

/// HTTP listener and transport limits.
#[derive(Debug, Clone)]
pub struct HttpServerOptions {
    pub host: String,
    pub port: u16,
    /// Let `host` be an address other than loopback (default: false). The
    /// listener speaks cleartext HTTP, so bearer tokens and file contents
    /// cross the network unencrypted: enable this only where the network
    /// between the clients, or the load balancer that terminates TLS, and
    /// this listener is private, such as a container network or a VPC.
    pub allow_non_loopback: bool,
    pub max_request_bytes: usize,
    /// Largest file body a `PUT` may upload. Bodies up to `max_request_bytes`
    /// are received whole before the drive is touched; larger ones are
    /// written to a temporary file as they arrive and renamed into place.
    /// Values below `max_request_bytes` are raised to it.
    pub max_upload_bytes: u64,
    pub max_response_bytes: usize,
    pub max_directory_entries: usize,
    pub read_chunk_bytes: usize,
    /// Disable TCP packet coalescing on accepted connections (default: true).
    pub tcp_nodelay: bool,
    /// Accept prior-knowledge HTTP/2 instead of HTTP/1.1 (default: false).
    pub http2_prior_knowledge: bool,
    pub drain_timeout: Duration,
    /// Maximum active connections. Above 256, each accept loop can hold
    /// one additional socket for up to 10 ms waiting for a vacated slot.
    /// Also sets separate limits for outstanding file downloads and drive
    /// publications. Includes pending closes and commits after disconnects.
    /// Multiplexed streams share each budget.
    pub max_connections: usize,
    pub request_timeout: Duration,
    /// Memory that uploads being received may hold in total. A `PUT`
    /// reserves its declared length (or `max_request_bytes` when it declares
    /// none) before its body is read, and waits while the budget is spent.
    /// `None` is four times `max_request_bytes`; a smaller value than
    /// `max_request_bytes` is raised to it.
    pub max_buffered_upload_bytes: Option<usize>,
    /// Told about every request once its response is finished with
    /// (default: none). Without one a request pays for a single check.
    pub access_log: Option<Arc<dyn AccessLog>>,
    /// Report ready from `/readyz` while no drive is registered (default:
    /// false). For a server that forwards requests to the servers that own
    /// the drives: it can serve without a drive of its own. A registered
    /// drive that has failed still makes the server not ready.
    pub ready_without_drives: bool,
    #[cfg(feature = "observability")]
    pub telemetry: Telemetry,
}

impl Default for HttpServerOptions {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_owned(),
            port: 0,
            allow_non_loopback: false,
            max_request_bytes: DEFAULT_MAX_REQUEST_BYTES,
            max_upload_bytes: DEFAULT_MAX_UPLOAD_BYTES,
            max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
            max_directory_entries: DEFAULT_MAX_DIRECTORY_ENTRIES,
            read_chunk_bytes: DEFAULT_READ_CHUNK_BYTES,
            tcp_nodelay: true,
            http2_prior_knowledge: false,
            drain_timeout: DEFAULT_DRAIN_TIMEOUT,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            max_buffered_upload_bytes: None,
            access_log: None,
            ready_without_drives: false,
            #[cfg(feature = "observability")]
            telemetry: Telemetry::disabled(),
        }
    }
}

#[cfg(feature = "observability")]
impl HttpServerOptions {
    /// Enable application-owned HTTP telemetry for this listener.
    pub fn with_telemetry(mut self, telemetry: Telemetry) -> Self {
        self.telemetry = telemetry;
        self
    }
}

/// Errors from binding or stopping the HTTP listener.
#[derive(Debug)]
pub enum HttpServerError {
    Bind(std::io::Error),
    Io(std::io::Error),
    InsecureBind { host: String },
    Join(Arc<tokio::task::JoinError>),
    Timeout,
}

impl fmt::Display for HttpServerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bind(error) | Self::Io(error) => error.fmt(f),
            Self::InsecureBind { host } => write!(
                f,
                "HTTP listener host '{host}' is not loopback; bind to loopback behind a TLS reverse proxy, or set allow_non_loopback where the network to this listener is private"
            ),
            Self::Join(error) => error.fmt(f),
            Self::Timeout => f.write_str("HTTP server close timed out"),
        }
    }
}

impl std::error::Error for HttpServerError {}

/// Request adapter for an HTTP listener (for example, server-side forwarding).
/// Implementations own authorization, request limits and response semantics.
/// Bodies remain streaming; dropping a response must release its resources.
pub trait HttpRequestHandler: Send + Sync + 'static {
    fn on_http_service_call(&self, _request: &mut Request<HttpBody>) {}

    fn handle(
        &self,
        request: Request<HttpBody>,
    ) -> Pin<Box<dyn std::future::Future<Output = Response<HttpBody>> + Send + '_>>;
}

struct AppState {
    handler: Option<Arc<dyn HttpRequestHandler>>,
    registry: Arc<DriveRegistry>,
    config: RequestConfig,
}

#[derive(Clone)]
struct RequestConfig {
    max_request_bytes: usize,
    max_upload_bytes: u64,
    max_response_bytes: usize,
    max_directory_entries: usize,
    read_chunk_bytes: usize,
    request_timeout: Duration,
    upload_budget: Arc<Semaphore>,
    publications: Arc<Semaphore>,
    download_handles: Arc<Semaphore>,
    control: RuntimeControl,
    access_log: Option<Arc<dyn AccessLog>>,
    ready_without_drives: bool,
    #[cfg(feature = "observability")]
    telemetry: Telemetry,
}

impl RequestConfig {
    /// How much of a streamed upload is gathered before each drive write.
    /// The upload budget always has room for `max_request_bytes`.
    fn stream_buffer(&self) -> usize {
        STREAM_UPLOAD_BUFFER.min(self.max_request_bytes)
    }
}

/// A stalled HTTP/1.1 response may stop its own connection. HTTP/2
/// cancels one stream independently of other requests on the connection.
#[derive(Clone)]
struct ConnectionKill(Arc<Notify>);

impl ConnectionKill {
    fn for_protocol(http2: bool) -> Option<Self> {
        (!http2).then(|| Self(Arc::new(Notify::new())))
    }
}

/// Both protocols obey the server's final drain deadline. Losing the
/// server handle alone does not request an abrupt stop.
async fn connection_stop(kill: Option<&ConnectionKill>, stop_all: &mut watch::Receiver<bool>) {
    let force = async {
        let stop = stop_all.wait_for(|stop| *stop).await.is_ok();
        if !stop {
            std::future::pending::<()>().await;
        }
    };
    match kill {
        None => force.await,
        Some(kill) => tokio::select! {
            _ = kill.0.notified() => {}
            _ = force => {}
        },
    }
}

#[derive(Clone)]
struct RuntimeControl {
    background_tasks: Arc<AtomicUsize>,
    drained: Arc<Notify>,
    shutdown: Arc<Notify>,
    closing: Arc<AtomicUsize>,
}

#[derive(Clone, Debug)]
enum CloseOutcome {
    Success,
    Join(Arc<tokio::task::JoinError>),
    /// The runtime went away before the accept task's result was published.
    Abandoned,
}

impl CloseOutcome {
    fn result(&self) -> Result<(), HttpServerError> {
        match self {
            Self::Success => Ok(()),
            Self::Join(error) => Err(HttpServerError::Join(Arc::clone(error))),
            Self::Abandoned => Err(HttpServerError::Timeout),
        }
    }
}

/// The one listener a server ever has. Its accept task is joined by a
/// supervisor task that publishes the result, so any number of closes can
/// wait for it, and a close that is cancelled takes nothing with it.
struct ListenerHandle {
    /// `None` for a server with no TCP listener.
    abort: Option<tokio::task::AbortHandle>,
    /// The port the listener is bound to, when there is one.
    port: Option<u16>,
    /// `Some` once the accept task has ended.
    done: watch::Receiver<Option<CloseOutcome>>,
}

impl ListenerHandle {
    /// Supervise `task` as the accept task of a listener bound to `port`.
    fn supervise(task: tokio::task::JoinHandle<()>, port: Option<u16>) -> Self {
        let abort = task.abort_handle();
        let (publish, done) = watch::channel(None);
        tokio::spawn(async move {
            let outcome = match task.await {
                Ok(()) => CloseOutcome::Success,
                Err(error) => CloseOutcome::Join(Arc::new(error)),
            };
            publish.send_replace(Some(outcome));
        });
        Self {
            abort: Some(abort),
            port,
            done,
        }
    }

    /// A listener that was never opened and has already ended cleanly.
    fn unbound() -> Self {
        let (_publish, done) = watch::channel(Some(CloseOutcome::Success));
        Self {
            abort: None,
            port: None,
            done,
        }
    }
}

/// A running multi-drive HTTP server.
pub struct HttpServer {
    state: Arc<AppState>,
    host: String,
    allow_non_loopback: bool,
    requested_port: u16,
    tcp_nodelay: bool,
    http2_prior_knowledge: bool,
    drain_timeout: Duration,
    shutdown: Arc<Notify>,
    closing: Arc<AtomicUsize>,
    drained: Arc<Notify>,
    state_changed: Notify,
    /// Set once, by the close that finishes draining.
    close_outcome: std::sync::OnceLock<CloseOutcome>,
    /// Set once, by the `listen` whose listener is kept.
    listener: OnceLock<ListenerHandle>,
    connections: Arc<AtomicUsize>,
    connection_permits: Arc<Semaphore>,
    /// Set to true by a close that ran out of drain time: every connection
    /// still being served stops.
    stop_all: watch::Sender<bool>,
    accept_failures: Arc<AtomicU64>,
    connection_rejections: Arc<AtomicU64>,
}

impl fmt::Debug for HttpServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpServer")
            .field("host", &self.host)
            .field("port", &self.port())
            .field("connections", &self.connections())
            .finish()
    }
}

impl HttpServer {
    pub async fn start(
        registry: DriveRegistry,
        options: HttpServerOptions,
    ) -> Result<Self, HttpServerError> {
        let server = Self::new(registry, options);
        server.listen().await?;
        Ok(server)
    }

    /// Bind a public listener to an application-owned streaming request adapter.
    /// This retains the normal connection and graceful-shutdown lifecycle.
    pub async fn start_with_handler(
        handler: Arc<dyn HttpRequestHandler>,
        options: HttpServerOptions,
    ) -> Result<Self, HttpServerError> {
        let mut server = Self::new(DriveRegistry::new(), options);
        Arc::get_mut(&mut server.state)
            .expect("new application state is unique")
            .handler = Some(handler);
        server.listen().await?;
        Ok(server)
    }

    fn new(registry: DriveRegistry, options: HttpServerOptions) -> Self {
        let background_tasks = Arc::new(AtomicUsize::new(0));
        let drained = Arc::new(Notify::new());
        let shutdown = Arc::new(Notify::new());
        let closing = Arc::new(AtomicUsize::new(0));
        let control = RuntimeControl {
            background_tasks,
            drained: Arc::clone(&drained),
            shutdown: Arc::clone(&shutdown),
            closing: Arc::clone(&closing),
        };
        let max_request_bytes = options.max_request_bytes.max(1);
        let upload_budget = options
            .max_buffered_upload_bytes
            .unwrap_or_else(|| max_request_bytes.saturating_mul(DEFAULT_BUFFERED_UPLOAD_REQUESTS))
            .max(max_request_bytes);
        Self {
            state: Arc::new(AppState {
                handler: None,
                registry: Arc::new(registry),
                config: RequestConfig {
                    max_request_bytes,
                    max_upload_bytes: options.max_upload_bytes.max(max_request_bytes as u64),
                    max_response_bytes: options.max_response_bytes.max(1),
                    max_directory_entries: options.max_directory_entries.max(1),
                    read_chunk_bytes: options.read_chunk_bytes.max(1),
                    request_timeout: positive_duration(options.request_timeout),
                    upload_budget: Arc::new(Semaphore::new(upload_budget_units(upload_budget))),
                    publications: Arc::new(Semaphore::new(options.max_connections.max(1))),
                    download_handles: Arc::new(Semaphore::new(options.max_connections.max(1))),
                    control,
                    access_log: options.access_log,
                    ready_without_drives: options.ready_without_drives,
                    #[cfg(feature = "observability")]
                    telemetry: options.telemetry,
                },
            }),
            host: options.host,
            allow_non_loopback: options.allow_non_loopback,
            requested_port: options.port,
            tcp_nodelay: options.tcp_nodelay,
            http2_prior_knowledge: options.http2_prior_knowledge,
            drain_timeout: options.drain_timeout,
            shutdown,
            closing,
            drained,
            state_changed: Notify::new(),
            close_outcome: std::sync::OnceLock::new(),
            listener: OnceLock::new(),
            connections: Arc::new(AtomicUsize::new(0)),
            connection_permits: Arc::new(Semaphore::new(options.max_connections.max(1))),
            stop_all: watch::channel(false).0,
            accept_failures: Arc::new(AtomicU64::new(0)),
            connection_rejections: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Construct the HTTP application without opening a TCP listener.
    /// Alternate transports must call `close` after draining their requests.
    pub fn unbound(registry: DriveRegistry, options: HttpServerOptions) -> Self {
        let server = Self::new(registry, options);
        // There is deliberately no listener task to await during close.
        let _ = server.listener.set(ListenerHandle::unbound());
        server
    }

    /// Serve one request from an alternate transport using the same authorization,
    /// filesystem semantics, limits and shutdown tracking as the TCP listener.
    pub async fn handle(&self, request: Request<HttpBody>) -> Response<HttpBody> {
        self.handle_in(self.state.clone(), request).await
    }

    /// Serve one request as [`HttpServer::handle`] does, but against
    /// `drives` instead of the drives this application was built with.
    ///
    /// For a listener whose drives are each held by an application of
    /// their own and may change while it runs (a cluster owner): it gives
    /// the requests that name no drive (the probes, discovery and paths
    /// that are no route) to one application together with every drive it
    /// serves at that moment, so that they are answered as a single
    /// application holding those drives would answer them.
    pub async fn handle_with_drives(
        &self,
        drives: DriveRegistry,
        request: Request<HttpBody>,
    ) -> Response<HttpBody> {
        let state = Arc::new(AppState {
            handler: None,
            registry: Arc::new(drives),
            config: self.state.config.clone(),
        });
        self.handle_in(state, request).await
    }

    /// Give one request from an alternate transport to `handler` in place
    /// of this application's own routes, observed as those are: it gets its
    /// request id here and is reported to the access log (and so counted
    /// by the metrics) once, by the first application of this process to
    /// see it. Everything else is the handler's: authorization, limits,
    /// the response and what happens during shutdown.
    ///
    /// For routes that belong beside a drive's own and are served by
    /// something else (the session routes of a cluster owner), which would
    /// otherwise be invisible in that server's log and metrics.
    pub async fn handle_observed(
        &self,
        handler: &dyn HttpRequestHandler,
        mut request: Request<HttpBody>,
    ) -> Response<HttpBody> {
        mark_peer_delivery(&mut request);
        let id = assign_request_id(&mut request);
        let observed = ObservedRequest::begin(&mut request, id.as_ref(), &self.state, true);
        let response = handler.handle(request).await;
        ObservedRequest::finish(observed, with_request_id(response, id))
    }

    async fn handle_in(
        &self,
        state: Arc<AppState>,
        mut request: Request<HttpBody>,
    ) -> Response<HttpBody> {
        mark_peer_delivery(&mut request);
        self.connections.fetch_add(1, Ordering::AcqRel);
        let _guard = ConnectionGuard {
            counter: self.connections.clone(),
            drained: self.drained.clone(),
        };
        // Serve under the shutdown of the listener that received the
        // request, when there is one in front of this application.
        let state = match request.extensions().get::<ListenerShutdown>() {
            Some(ListenerShutdown(listener)) => Arc::new(AppState {
                handler: None,
                registry: Arc::clone(&state.registry),
                config: RequestConfig {
                    control: RuntimeControl {
                        shutdown: Arc::clone(&listener.shutdown),
                        closing: Arc::clone(&listener.closing),
                        ..state.config.control.clone()
                    },
                    ..state.config.clone()
                },
            }),
            None => state,
        };
        if self.closing.load(Ordering::Acquire) != 0 {
            let mut request = request;
            let id = assign_request_id(&mut request);
            let observed = ObservedRequest::begin(&mut request, id.as_ref(), &state, false);
            let response = with_request_id(error_response(RequestError::server_closing()), id);
            return ObservedRequest::finish(observed, response);
        }
        match handle_request(request, state).await {
            Ok(response) => response,
            Err(never) => match never {},
        }
    }

    pub fn host(&self) -> &str {
        &self.host
    }

    /// The bound port once a listener is up, and the requested port before.
    /// It comes from the listener that was kept, so a `listen` that lost to a
    /// concurrent one never shows through here.
    pub fn port(&self) -> u16 {
        self.listener
            .get()
            .and_then(|listener| listener.port)
            .unwrap_or(self.requested_port)
    }

    pub fn url(&self) -> String {
        let host = if self.host.contains(':') && !self.host.starts_with('[') {
            format!("[{}]", self.host)
        } else {
            self.host.clone()
        };
        format!("http://{host}:{}", self.port())
    }

    pub fn connections(&self) -> usize {
        self.connections.load(Ordering::Acquire)
    }

    /// How many times accepting a connection has failed and been retried.
    /// The listener keeps running through these (for example while the
    /// process is out of file descriptors); a rising count is the only sign.
    pub fn accept_failures(&self) -> u64 {
        self.accept_failures.load(Ordering::Relaxed)
    }

    /// Accepted sockets closed before HTTP parsing because every connection
    /// permit was in use. These never produce a request or an access log.
    pub fn connection_rejections(&self) -> u64 {
        self.connection_rejections.load(Ordering::Relaxed)
    }

    pub async fn listen(&self) -> Result<(), HttpServerError> {
        if self.listener.get().is_some() {
            return Ok(());
        }

        if !self.allow_non_loopback {
            validate_bind_host(&self.host)?;
        }
        let address = socket_address(&self.host, self.requested_port)
            .await
            .map_err(HttpServerError::Bind)?;
        let capacity = self.connection_permits.available_permits();
        let listener = bind_listener(address, capacity).map_err(HttpServerError::Bind)?;
        let port = listener.local_addr().map_err(HttpServerError::Io)?.port();

        // When many drives reconnect together one accept task can get
        // stuck behind the requests it just spawned. Drain the same
        // listener concurrently, sharing one admission limit and one
        // shutdown signal. Leave small servers on the single-task path.
        let listener = Arc::new(listener);
        let task = if capacity <= DEFAULT_MAX_CONNECTIONS {
            tokio::spawn(self.accept_loop(listener, false))
        } else {
            let mut tasks = tokio::task::JoinSet::new();
            let target = capacity.div_ceil(MIN_LISTEN_BACKLOG).min(MAX_ACCEPT_TASKS);
            // Keep up to half the loops independent of the request workers.
            // If the OS cannot start one, run the rest on the runtime.
            for _ in 0..target / 2 {
                let Ok(monitor) = independent_accept(self.accept_loop(Arc::clone(&listener), true))
                else {
                    break;
                };
                tasks.spawn(monitor);
            }
            for _ in tasks.len()..target {
                tasks.spawn(self.accept_loop(Arc::clone(&listener), true));
            }
            // Propagate a failed accept task to the existing supervisor
            // and abort its siblings. On shutdown all loops must finish.
            tokio::spawn(async move {
                tasks.join_all().await;
            })
        };
        self.adopt_listener(task, Some(port));
        Ok(())
    }

    fn accept_loop(
        &self,
        listener: Arc<TcpListener>,
        concurrent: bool,
    ) -> impl std::future::Future<Output = ()> + Send + 'static + use<> {
        let state = Arc::clone(&self.state);
        let shutdown = Arc::clone(&self.shutdown);
        let counter = Arc::clone(&self.connections);
        let drained = Arc::clone(&self.drained);
        let closing = Arc::clone(&self.closing);
        let connection_permits = Arc::clone(&self.connection_permits);
        let tcp_nodelay = self.tcp_nodelay;
        let http2_prior_knowledge = self.http2_prior_knowledge;
        let stop_all = self.stop_all.clone();
        let accept_failures = Arc::clone(&self.accept_failures);
        let connection_rejections = Arc::clone(&self.connection_rejections);
        async move {
            // Shutdown is terminal. Keep one registration per accept loop
            // across successful accepts, handovers and failed handovers.
            let shutdown_notified = shutdown.notified();
            tokio::pin!(shutdown_notified);
            shutdown_notified.as_mut().enable();
            loop {
                if closing.load(Ordering::Acquire) != 0 {
                    break;
                }
                let accepted = accept_next(
                    || listener.accept(),
                    |_error| {
                        accept_failures.fetch_add(1, Ordering::Relaxed);
                    },
                );
                tokio::select! {
                    _ = &mut shutdown_notified => break,
                    (stream, _peer) = accepted => {
                        if stream.set_nodelay(tcp_nodelay).is_err() {
                            continue;
                        }
                        let slot = connection_slot(
                            &connection_permits, concurrent, state.config.request_timeout,
                            shutdown_notified.as_mut(),
                        ).await;
                        if closing.load(Ordering::Acquire) != 0 {
                            break;
                        }
                        let Some(permit) = slot else {
                            connection_rejections.fetch_add(1, Ordering::Relaxed);
                            continue;
                        };
                        let state = Arc::clone(&state);
                        let shutdown = Arc::clone(&shutdown);
                        let closing = Arc::clone(&closing);
                        let at_accept = counter.fetch_add(1, Ordering::AcqRel) + 1;
                        let kill = ConnectionKill::for_protocol(http2_prior_knowledge);
                        let mut stop_all = stop_all.subscribe();
                        let guard = ConnectionGuard {
                            counter: Arc::clone(&counter),
                            drained: Arc::clone(&drained),
                        };
                        tokio::spawn(async move {
                            let _permit = permit;
                            if concurrent {
                                guard.yield_to_accepts(at_accept).await;
                            }
                            let _guard = guard;
                            let request_timeout = state.config.request_timeout;
                            let request_kill = kill.clone();
                            let service = service_fn(move |request: Request<Incoming>| {
                                let mut request = request.map(|body| {
                                    body.map_err(|error| -> BoxError { Box::new(error) })
                                        .boxed_unsync()
                                });
                                if let Some(request_kill) = &request_kill {
                                    // One HTTP/1.1 connection carries one
                                    // response at a time, so a stalled
                                    // download may take its connection down.
                                    request.extensions_mut().insert(request_kill.clone());
                                }
                                if let Some(handler) = &state.handler {
                                    handler.on_http_service_call(&mut request);
                                }
                                // Hyper may run HTTP/2 streams on independent tasks.
                                // Count the stream before it leaves the connection,
                                // including the handoff of any disconnected commit.
                                let stream = http2_prior_knowledge.then(|| TaskGuard::new(
                                    Arc::clone(&state.config.control.background_tasks),
                                    Arc::clone(&state.config.control.drained),
                                ));
                                let state = Arc::clone(&state);
                                async move {
                                    let _stream = stream;
                                    handle_request(request, state).await
                                }
                            });
                            let io = TokioIo::new(stream);
                            // Serve until the connection ends, the server
                            // drains it, or it is stopped outright.
                            macro_rules! serve {
                                ($connection:expr) => {{
                                    let connection = $connection;
                                    tokio::pin!(connection);
                                    let shutdown_notified = shutdown.notified();
                                    tokio::pin!(shutdown_notified);
                                    shutdown_notified.as_mut().enable();
                                    if closing.load(Ordering::Acquire) != 0 {
                                        return;
                                    }
                                    // Stopped alone, by a download whose
                                    // client stopped reading, or with every
                                    // other connection.
                                    let killed = connection_stop(kill.as_ref(), &mut stop_all);
                                    tokio::pin!(killed);
                                    tokio::select! {
                                        _ = &mut killed => {}
                                        _ = shutdown_notified => {
                                            connection.as_mut().graceful_shutdown();
                                            tokio::select! {
                                                _ = &mut killed => {}
                                                _ = &mut connection => {}
                                            }
                                        }
                                        _ = &mut connection => {}
                                    }
                                }};
                            }
                            if http2_prior_knowledge {
                                let mut builder = hyper::server::conn::http2::Builder::new(
                                    hyper_util::rt::TokioExecutor::new(),
                                );
                                builder.timer(TokioTimer::new());
                                serve!(builder.serve_connection(io, service));
                                return;
                            }
                            let mut builder = hyper::server::conn::http1::Builder::new();
                            builder
                                .keep_alive(true)
                                .header_read_timeout(Some(request_timeout))
                                .timer(TokioTimer::new());
                            serve!(builder.serve_connection(io, service));
                        });
                    }
                }
            }
        }
    }

    /// Keep `task` as this server's listener, or abort it when a concurrent
    /// `listen` got there first.
    fn adopt_listener(&self, task: tokio::task::JoinHandle<()>, port: Option<u16>) {
        let handle = ListenerHandle::supervise(task, port);
        match self.listener.set(handle) {
            Ok(()) => self.state_changed.notify_waiters(),
            Err(lost) => {
                if let Some(abort) = &lost.abort {
                    abort.abort();
                }
            }
        }
    }

    /// Report an accept task that terminated before shutdown was requested.
    /// Checking the join handle leaves it available for the normal drain path.
    pub fn listener_failed(&self) -> bool {
        self.listener
            .get()
            .and_then(|listener| listener.abort.as_ref())
            .is_some_and(tokio::task::AbortHandle::is_finished)
            && self.closing.load(Ordering::Acquire) == 0
    }

    pub async fn close(&self) -> Result<(), HttpServerError> {
        if let Some(outcome) = self.close_outcome.get() {
            return outcome.result();
        }
        self.closing
            .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
            .ok();
        self.shutdown.notify_waiters();
        if let Some(outcome) = self.close_outcome.get() {
            return outcome.result();
        }
        match tokio::time::timeout(self.drain_timeout, self.complete_close()).await {
            Ok(result) => result,
            Err(_) => {
                // Out of drain time: stop what is still being served, so the
                // caller can release the drives. A stopped request lets go at
                // its next await; closing its file handles, and a publication
                // already under way, are given a little longer to land.
                self.stop_all.send_replace(true);
                let grace = ABORT_GRACE.min(self.drain_timeout);
                let _ = tokio::time::timeout(grace, self.complete_close()).await;
                Err(HttpServerError::Timeout)
            }
        }
    }

    async fn complete_close(&self) -> Result<(), HttpServerError> {
        let listener_outcome = self.await_listener().await;
        let connections = Arc::clone(&self.connections);
        let background_tasks = Arc::clone(&self.state.config.control.background_tasks);
        let drained = Arc::clone(&self.drained);
        wait_for_drain(connections, background_tasks, drained).await;

        // The first close to get here decides the outcome for all of them.
        let mut first = false;
        let outcome = self.close_outcome.get_or_init(|| {
            first = true;
            listener_outcome
        });
        if first {
            self.closing.store(2, Ordering::Release);
            self.state_changed.notify_waiters();
        }
        outcome.result()
    }

    async fn await_listener(&self) -> CloseOutcome {
        let listener = loop {
            if let Some(listener) = self.listener.get() {
                break listener;
            }
            let notified = self.state_changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(listener) = self.listener.get() {
                break listener;
            }
            notified.await;
        };
        // Every close waits on its own receiver, so cancelling one leaves
        // the published result where the others and a retry will find it.
        let mut done = listener.done.clone();
        match done.wait_for(Option::is_some).await {
            Ok(outcome) => outcome.clone().unwrap_or(CloseOutcome::Abandoned),
            Err(_) => CloseOutcome::Abandoned,
        }
    }
}

impl Drop for HttpServer {
    fn drop(&mut self) {
        self.closing.store(1, Ordering::Release);
        self.shutdown.notify_waiters();
        if let Some(abort) = self
            .listener
            .get()
            .and_then(|listener| listener.abort.as_ref())
        {
            abort.abort();
        }
    }
}

async fn wait_for_drain(
    connections: Arc<AtomicUsize>,
    background_tasks: Arc<AtomicUsize>,
    drained: Arc<Notify>,
) {
    while connections.load(Ordering::Acquire) != 0 || background_tasks.load(Ordering::Acquire) != 0
    {
        let notified = drained.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if connections.load(Ordering::Acquire) == 0 && background_tasks.load(Ordering::Acquire) == 0
        {
            break;
        }
        notified.await;
    }
}

struct ConnectionGuard {
    counter: Arc<AtomicUsize>,
    drained: Arc<Notify>,
}

impl ConnectionGuard {
    // Give runnable accept tasks a chance before handling a first request.
    // Keep yielding only while the connection count grows. Limit the work
    // even if clients keep arriving. There is no timer or minimum batch.
    async fn yield_to_accepts(&self, mut previous: usize) {
        for _ in 0..MAX_ACCEPT_TASKS {
            tokio::task::yield_now().await;
            let live = self.counter.load(Ordering::Relaxed);
            if live <= previous {
                break;
            }
            previous = live;
        }
    }
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::AcqRel);
        self.drained.notify_waiters();
    }
}

struct TaskGuard {
    counter: Arc<AtomicUsize>,
    drained: Arc<Notify>,
}

impl TaskGuard {
    fn new(counter: Arc<AtomicUsize>, drained: Arc<Notify>) -> Self {
        counter.fetch_add(1, Ordering::AcqRel);
        Self { counter, drained }
    }
}

impl Drop for TaskGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::AcqRel);
        self.drained.notify_waiters();
    }
}

/// Ensures a handle is closed even if a request future is cancelled while a
/// client disconnects or the server begins shutdown.  The fallback close is
/// itself tracked by the server drain counter.
struct FileCloseGuard {
    handle: Option<Arc<dyn FileHandle>>,
    // A disconnect frees the socket before a slow driver frees the handle.
    // Keep its slot even if cleanup passes to a different task.
    download_slot: Option<OwnedSemaphorePermit>,
    background_tasks: Arc<AtomicUsize>,
    drained: Arc<Notify>,
}

impl FileCloseGuard {
    fn new(handle: Arc<dyn FileHandle>, control: &RuntimeControl) -> Self {
        Self {
            handle: Some(handle),
            download_slot: None,
            background_tasks: Arc::clone(&control.background_tasks),
            drained: Arc::clone(&control.drained),
        }
    }

    fn handle(&self) -> Arc<dyn FileHandle> {
        Arc::clone(self.handle.as_ref().expect("file close guard handle"))
    }

    async fn close(&mut self) -> mount_rs_core::Result<()> {
        let Some(handle) = self.handle.as_ref() else {
            return Ok(());
        };
        let result = handle.close().await;
        // A download reports even a failed close to the client. The
        // driver may already have consumed the handle on that error.
        if result.is_ok() || self.download_slot.is_some() {
            self.handle = None;
        }
        result
    }

    // Empty and conditional GETs have no body producer. Keep the original
    // close running if the request times out before the headers are sent.
    async fn close_before_headers(mut self) -> Result<(), RequestError> {
        self.spawn_close()
            .ok_or_else(RequestError::server_closing)?
            .await
            .map_err(|_| RequestError::Fs(FsError::backend("file close task failed")))?
            .map_err(RequestError::Fs)
    }

    fn spawn_close(&mut self) -> Option<tokio::task::JoinHandle<mount_rs_core::Result<()>>> {
        let handle = self.handle.take()?;
        let runtime = tokio::runtime::Handle::try_current().ok()?;
        let background_tasks = Arc::clone(&self.background_tasks);
        let drained = Arc::clone(&self.drained);
        // Reserve the drain slot before handing the task to Tokio.  If the
        // request and the server close race, close() must see this cleanup
        // even while the spawned future is still waiting in the scheduler.
        let task = TaskGuard::new(background_tasks, drained);
        let slot = self.download_slot.take();
        Some(runtime.spawn(async move {
            let _task = task;
            let _slot = slot;
            handle.close().await
        }))
    }
}

impl Drop for FileCloseGuard {
    fn drop(&mut self) {
        drop(self.spawn_close());
    }
}

#[derive(Debug)]
enum RequestError {
    Fs(FsError),
    Client {
        status: StatusCode,
        code: &'static str,
        message: String,
        close: bool,
        content_range: Option<String>,
        allow: Option<String>,
        authenticate: bool,
    },
}

impl RequestError {
    fn bad_request(message: impl Into<String>) -> Self {
        Self::Client {
            status: StatusCode::BAD_REQUEST,
            code: ErrorCode::Einval.as_str(),
            message: message.into(),
            close: false,
            content_range: None,
            allow: None,
            authenticate: false,
        }
    }

    fn unauthorized() -> Self {
        Self::Client {
            status: StatusCode::UNAUTHORIZED,
            code: ErrorCode::Eacces.as_str(),
            message: "bearer authorization required".to_owned(),
            close: false,
            content_range: None,
            allow: None,
            authenticate: true,
        }
    }

    fn not_found() -> Self {
        Self::Client {
            status: StatusCode::NOT_FOUND,
            code: ErrorCode::Enoent.as_str(),
            message: "drive or route not found".to_owned(),
            close: false,
            content_range: None,
            allow: None,
            authenticate: false,
        }
    }

    fn method_not_allowed(allow: &'static str) -> Self {
        Self::Client {
            status: StatusCode::METHOD_NOT_ALLOWED,
            code: ErrorCode::Enotsup.as_str(),
            message: "method is not supported for this route".to_owned(),
            close: false,
            content_range: None,
            allow: Some(allow.to_owned()),
            authenticate: false,
        }
    }

    fn body_too_large() -> Self {
        Self::Client {
            status: StatusCode::PAYLOAD_TOO_LARGE,
            code: ErrorCode::Efbig.as_str(),
            message: "request body exceeds the configured limit".to_owned(),
            close: true,
            content_range: None,
            allow: None,
            authenticate: false,
        }
    }

    fn response_too_large() -> Self {
        Self::Client {
            status: StatusCode::PAYLOAD_TOO_LARGE,
            code: ErrorCode::Eoverflow.as_str(),
            message: "directory response exceeds the configured limit".to_owned(),
            close: true,
            content_range: None,
            allow: None,
            authenticate: false,
        }
    }

    /// The server ran out of time; the client did nothing wrong, and a
    /// write may or may not have been published.
    fn request_timeout() -> Self {
        Self::Client {
            status: StatusCode::GATEWAY_TIMEOUT,
            code: "ETIMEDOUT",
            message: "request exceeded the configured timeout".to_owned(),
            close: true,
            content_range: None,
            allow: None,
            authenticate: false,
        }
    }

    fn not_acceptable() -> Self {
        Self::Client {
            status: StatusCode::NOT_ACCEPTABLE,
            code: ErrorCode::Enotsup.as_str(),
            message: "no acceptable content encoding: identity or gzip is required".to_owned(),
            close: false,
            content_range: None,
            allow: None,
            authenticate: false,
        }
    }

    fn reserved_name() -> Self {
        Self::bad_request("names beginning with .mount-rs-upload. are reserved")
    }

    fn server_closing() -> Self {
        Self::Client {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: ErrorCode::Eio.as_str(),
            message: "server is shutting down".to_owned(),
            close: true,
            content_range: None,
            allow: None,
            authenticate: false,
        }
    }

    fn range_not_satisfiable(size: u64) -> Self {
        Self::Client {
            status: StatusCode::RANGE_NOT_SATISFIABLE,
            code: ErrorCode::Einval.as_str(),
            message: "range is not satisfiable".to_owned(),
            close: false,
            content_range: Some(format!("bytes */{size}")),
            allow: None,
            authenticate: false,
        }
    }

    fn precondition_failed() -> Self {
        Self::Client {
            status: StatusCode::PRECONDITION_FAILED,
            code: "EPRECONDITION",
            message: "the file does not match the request's preconditions".to_owned(),
            close: false,
            content_range: None,
            allow: None,
            authenticate: false,
        }
    }
}

#[derive(Debug)]
enum Route<'a> {
    Health {
        readiness: bool,
    },
    Discovery,
    File {
        drive: Cow<'a, str>,
        path: String,
    },
    Entries {
        drive: Cow<'a, str>,
        path: String,
    },
    Metadata {
        drive: Cow<'a, str>,
        path: String,
        kind: String,
    },
    Operation {
        drive: Cow<'a, str>,
        operation: String,
    },
}

#[derive(Serialize)]
struct ErrorEnvelope {
    error: ErrorDetail,
}

#[derive(Serialize)]
struct ErrorDetail {
    code: String,
    message: String,
}

#[derive(Serialize)]
struct DriveSummary<'a> {
    id: &'a str,
}

#[derive(Serialize)]
struct HealthPayload<'a> {
    status: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    drives: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    failed: Option<usize>,
}

#[derive(Serialize)]
struct MetadataPayload<'a> {
    path: &'a str,
    stats: &'a Stats,
}

#[derive(Serialize)]
struct DirectoryPayload<'a> {
    path: &'a str,
    stats: &'a Stats,
    entries: Vec<mount_rs_core::DirEntry>,
}

#[derive(Serialize)]
struct WritePayload<'a> {
    path: &'a str,
    bytes: usize,
}

#[derive(Serialize)]
struct MkdirPayload<'a> {
    path: &'a str,
    created: Option<String>,
}

#[derive(Deserialize)]
struct MkdirRequest {
    path: String,
    #[serde(default)]
    recursive: bool,
    mode: Option<u32>,
}

#[derive(Deserialize)]
struct RenameRequest {
    from: String,
    to: String,
}

#[derive(Deserialize)]
struct TruncateRequest {
    path: String,
    length: u64,
}

#[derive(Clone, Copy)]
struct ByteRange {
    start: u64,
    length: u64,
}

#[cfg(feature = "observability")]
struct HttpResponseFailure {
    response: Response<HttpBody>,
    error_code: &'static str,
}

#[cfg(feature = "observability")]
impl HttpResponseFailure {
    fn from_response(
        response: Response<HttpBody>,
    ) -> std::result::Result<Response<HttpBody>, Box<Self>> {
        let status = response.status();
        let error_code = if status.is_client_error() {
            Some("http_client_error")
        } else if status.is_server_error() {
            Some("http_server_error")
        } else {
            None
        };
        match error_code {
            Some(error_code) => Err(Box::new(Self {
                response,
                error_code,
            })),
            None => Ok(response),
        }
    }
}

/// Marks a request whose id has been settled, so that an application nested
/// behind a handler (session routing in front of the drive routes) leaves
/// the id to the listener that received the request.
#[derive(Clone, Copy)]
struct RequestScope;

/// Marks a request that an application was handed by a transport other
/// than a listener of this process: see [`AccessRecord::from_peer`].
#[derive(Clone, Copy)]
struct PeerDelivered;

/// Mark `request` as [`PeerDelivered`] if no listener of this process has
/// settled its id, which is to say none received it.
fn mark_peer_delivery(request: &mut Request<HttpBody>) {
    if request.extensions().get::<RequestScope>().is_none() {
        request.extensions_mut().insert(PeerDelivered);
    }
}

/// Carried by a request that a listener gave to its handler: the shutdown
/// of that listener. An application the handler passes the request to
/// (`HttpServer::handle`) is closed only after the listener has drained, so
/// without this a request in progress would not learn of the shutdown: an
/// upload still arriving would hold the drain for all of its timeout
/// instead of being refused at once, as the listener's own routes refuse it.
#[derive(Clone)]
struct ListenerShutdown(RuntimeControl);

fn valid_request_id(value: &[u8]) -> bool {
    (1..=MAX_REQUEST_ID_BYTES).contains(&value.len())
        && value
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

/// A new request id: 32 lowercase hexadecimal characters, unique for
/// practical purposes across processes. It identifies a request; it is not a
/// secret and authorizes nothing.
fn generate_request_id() -> header::HeaderValue {
    use std::hash::{BuildHasher, RandomState};
    static KEYS: OnceLock<(RandomState, RandomState)> = OnceLock::new();
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let (high, low) = KEYS.get_or_init(|| (RandomState::new(), RandomState::new()));
    let sequence = NEXT.fetch_add(1, Ordering::Relaxed);
    let id = format!(
        "{:016x}{:016x}",
        high.hash_one(sequence),
        low.hash_one(sequence)
    );
    header::HeaderValue::from_maybe_shared(Bytes::from(id))
        .expect("hexadecimal digits are a valid header value")
}

/// Settle the id of a request that does not have one yet: keep the single
/// valid `x-request-id` the client sent, or replace whatever it sent with a
/// generated id. The request then carries exactly that value, which is what
/// a handler forwards. Returns `None` for a request an outer listener has
/// already settled.
fn assign_request_id(request: &mut Request<HttpBody>) -> Option<header::HeaderValue> {
    if request.extensions().get::<RequestScope>().is_some() {
        return None;
    }
    request.extensions_mut().insert(RequestScope);
    let headers = request.headers_mut();
    let mut sent = headers.get_all(REQUEST_ID_HEADER).iter();
    if let (Some(value), None) = (sent.next(), sent.next())
        && valid_request_id(value.as_bytes())
    {
        return Some(value.clone());
    }
    let id = generate_request_id();
    headers.insert(REQUEST_ID_HEADER, id.clone());
    Some(id)
}

fn with_request_id(
    mut response: Response<HttpBody>,
    id: Option<header::HeaderValue>,
) -> Response<HttpBody> {
    if let Some(id) = id {
        response.headers_mut().insert(REQUEST_ID_HEADER, id);
    }
    response
}

async fn handle_request(
    mut request: Request<HttpBody>,
    state: Arc<AppState>,
) -> Result<Response<HttpBody>, std::convert::Infallible> {
    let id = assign_request_id(&mut request);
    if id.is_some() && state.handler.is_some() {
        // This listener received the request and a handler will serve it:
        // let an application behind the handler see this listener close.
        request
            .extensions_mut()
            .insert(ListenerShutdown(state.config.control.clone()));
    }
    // A listener with a handler in front of it (session routing, forwarding)
    // may serve the session routes; one without has none.
    let sessions = state.handler.is_some();
    let observed = ObservedRequest::begin(&mut request, id.as_ref(), &state, sessions);
    let response = match handle_request_instrumented(request, state).await {
        Ok(response) => response,
        Err(never) => match never {},
    };
    Ok(ObservedRequest::finish(
        observed,
        with_request_id(response, id),
    ))
}

const FILE_ROUTE: &str = "/v1/drives/{id}/fs/{path}";

/// The template of the route a request path names and, when the path names
/// a configured drive, that drive's id. Decoding follows `parse_route`, so
/// a request is labelled as it is routed.
///
/// `sessions` says whether the session routes of a cluster may be served
/// behind this listener; where they cannot be, their paths are no route.
fn describe_route<'a>(
    path: &str,
    registry: &'a DriveRegistry,
    sessions: bool,
) -> (&'static str, Option<&'a str>) {
    let Ok(segments) = decode_uri_segments(path) else {
        return ("invalid", None);
    };
    let segment = |index: usize| segments.get(index).map(|s| s.as_ref());
    if segments.len() == 1 {
        return match segment(0) {
            Some("healthz") => ("/healthz", None),
            Some("readyz") => ("/readyz", None),
            _ => ("unmatched", None),
        };
    }
    if segment(0) != Some("v1") || segment(1) != Some("drives") {
        return ("unmatched", None);
    }
    let Some(drive) = segment(2) else {
        return ("/v1/drives", None);
    };
    let route = match (segment(3), segments.len()) {
        (Some("fs"), _) => FILE_ROUTE,
        (Some("entries"), _) => "/v1/drives/{id}/entries/{path}",
        (Some("stat"), _) => "/v1/drives/{id}/stat/{path}",
        (Some("lstat"), _) => "/v1/drives/{id}/lstat/{path}",
        (Some("statfs"), _) => "/v1/drives/{id}/statfs/{path}",
        (Some("readlink"), _) => "/v1/drives/{id}/readlink/{path}",
        (Some("ops"), 5) => match segment(4) {
            Some("mkdir") => "/v1/drives/{id}/ops/mkdir",
            Some("rename") => "/v1/drives/{id}/ops/rename",
            Some("truncate") => "/v1/drives/{id}/ops/truncate",
            Some("sync") => "/v1/drives/{id}/ops/sync",
            _ => return ("unmatched", None),
        },
        (Some("sessions"), 4) if sessions => "/v1/drives/{id}/sessions",
        (Some("sessions"), 5) if sessions && segment(4) == Some("handles") => {
            "/v1/drives/{id}/sessions/handles"
        }
        _ => return ("unmatched", None),
    };
    (route, registry.get(drive).map(DriveConfig::id))
}

/// What the access log is told about one request. It reports itself when
/// it is dropped: with the response body once that has been sent or
/// abandoned, or with the request's future if that never got as far as a
/// response.
struct ObservedRequest {
    log: Arc<dyn AccessLog>,
    id: header::HeaderValue,
    method: Method,
    route: &'static str,
    drive: Option<String>,
    started: Instant,
    received: Arc<AtomicU64>,
    status: Option<u16>,
    sent: u64,
    expected: Option<u64>,
    body_error: Option<DownloadOutcome>,
    from_peer: bool,
}

impl ObservedRequest {
    /// Start observing a request whose id this listener settled, when an
    /// access log is configured; otherwise nothing is measured or wrapped.
    fn begin(
        request: &mut Request<HttpBody>,
        id: Option<&header::HeaderValue>,
        state: &AppState,
        sessions: bool,
    ) -> Option<Box<Self>> {
        let log = state.config.access_log.as_ref()?;
        let id = id?;
        let started = Instant::now();
        log.begin();
        let (route, drive) = describe_route(request.uri().path(), &state.registry, sessions);
        let from_peer = request.extensions().get::<PeerDelivered>().is_some();
        let received = Arc::new(AtomicU64::new(0));
        let body = std::mem::replace(request.body_mut(), empty_body());
        *request.body_mut() = CountedRequestBody {
            inner: body,
            received: Arc::clone(&received),
        }
        .boxed_unsync();
        Some(Box::new(Self {
            log: Arc::clone(log),
            id: id.clone(),
            method: request.method().clone(),
            route,
            drive: drive.map(str::to_owned),
            started,
            received,
            status: None,
            sent: 0,
            expected: None,
            body_error: None,
            from_peer,
        }))
    }

    /// Attach the observation to the response, so that it ends with the
    /// response body.
    fn finish(observed: Option<Box<Self>>, response: Response<HttpBody>) -> Response<HttpBody> {
        let Some(mut observed) = observed else {
            return response;
        };
        observed.status = Some(response.status().as_u16());
        if observed.method == Method::GET
            && observed.route == FILE_ROUTE
            && matches!(
                response.status(),
                StatusCode::OK | StatusCode::PARTIAL_CONTENT
            )
        {
            observed.expected = response
                .headers()
                .get(header::CONTENT_LENGTH)
                .and_then(|length| length.to_str().ok()?.parse().ok());
        }
        response.map(|inner| ObservedResponseBody { inner, observed }.boxed_unsync())
    }
}

impl Drop for ObservedRequest {
    fn drop(&mut self) {
        let record = AccessRecord {
            request_id: self.id.to_str().unwrap_or(""),
            method: self.method.as_str(),
            route: self.route,
            drive: self.drive.as_deref(),
            status: self.status,
            duration: self.started.elapsed(),
            bytes_in: self.received.load(Ordering::Relaxed),
            bytes_out: self.sent,
            from_peer: self.from_peer,
        };
        if let Some(expected) = self.expected {
            let outcome = self.body_error.unwrap_or(if self.sent == expected {
                DownloadOutcome::Complete
            } else {
                DownloadOutcome::Incomplete
            });
            self.log.record_download(&record, expected, outcome);
        } else {
            self.log.record(&record);
        }
    }
}

/// Counts the request body bytes the application reads.
struct CountedRequestBody {
    inner: HttpBody,
    received: Arc<AtomicU64>,
}

impl HttpBodyTrait for CountedRequestBody {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let frame = Pin::new(&mut self.inner).poll_frame(context);
        if let Poll::Ready(Some(Ok(frame))) = &frame
            && let Some(data) = frame.data_ref()
        {
            self.received
                .fetch_add(data.len() as u64, Ordering::Relaxed);
        }
        frame
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

/// Counts the response body bytes handed to the connection and reports the
/// request when the connection is done with the body.
struct ObservedResponseBody {
    inner: HttpBody,
    observed: Box<ObservedRequest>,
}

impl HttpBodyTrait for ObservedResponseBody {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let frame = Pin::new(&mut self.inner).poll_frame(context);
        match &frame {
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    self.observed.sent += data.len() as u64;
                }
            }
            Poll::Ready(Some(Err(error))) => {
                let timed_out = error
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|error| error.kind() == std::io::ErrorKind::TimedOut);
                self.observed.body_error = Some(if timed_out {
                    DownloadOutcome::TimedOut
                } else {
                    DownloadOutcome::BodyError
                });
            }
            _ => {}
        }
        frame
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

async fn handle_request_instrumented(
    request: Request<HttpBody>,
    state: Arc<AppState>,
) -> Result<Response<HttpBody>, std::convert::Infallible> {
    #[cfg(feature = "observability")]
    if state.config.telemetry.is_enabled() {
        let path = request.uri().path().to_owned();
        let telemetry = state.config.telemetry.clone();
        #[cfg(feature = "observability-otlp")]
        let parent_context = extract_headers(request.headers());
        #[cfg(feature = "observability-otlp")]
        let response = telemetry
            .observe_result_with_context(
                "http",
                "request",
                Some(&path),
                &parent_context,
                async move {
                    HttpResponseFailure::from_response(
                        handle_request_with_timeout(request, state).await,
                    )
                },
                |failure| Some(failure.error_code),
            )
            .await;
        #[cfg(not(feature = "observability-otlp"))]
        let response = telemetry
            .observe_result(
                "http",
                "request",
                Some(&path),
                async move {
                    HttpResponseFailure::from_response(
                        handle_request_with_timeout(request, state).await,
                    )
                },
                |failure| Some(failure.error_code),
            )
            .await;
        return Ok(match response {
            Ok(response) => response,
            Err(failure) => failure.response,
        });
    }

    Ok(handle_request_with_timeout(request, state).await)
}

// If the peer goes away with a commit in progress, dropping the
// driver's future can leave the drive unable to tell whether the
// revision was published. Keep polling *that same call* with its
// original timeout, path lock, byte reservation and admission slot.
// Never restart a request or finish receiving an abandoned upload.
#[derive(Default)]
struct Publication(AtomicU8);

impl Publication {
    const IDLE: u8 = 0;
    const STARTED: u8 = 1;
    const DISCONNECTED: u8 = 2;

    fn disconnected(&self) -> bool {
        self.0.load(Ordering::Acquire) == Self::DISCONNECTED
    }

    // An open for writing can truncate a symlink's target, and each
    // handle write can publish separately. Finish the submitted change
    // but never take another piece of an abandoned upload, even if the
    // piece is buffered. Only the drain task sees this error.
    fn check_upload(&self) -> Result<(), RequestError> {
        if self.disconnected() {
            Err(RequestError::bad_request("upload cancelled"))
        } else {
            Ok(())
        }
    }

    async fn submit<T>(
        &self,
        config: &RequestConfig,
        call: impl Future<Output = mount_rs_core::Result<T>>,
    ) -> Result<T, RequestError> {
        // A streamed PUT has no overall deadline. Include any slot wait
        // in the original budget for the commit itself.
        let result = tokio::time::timeout(config.request_timeout, async {
            let _slot = reserve_budget(config, &config.publications, 1).await?;
            self.0.store(Self::STARTED, Ordering::Release);
            call.await.map_err(RequestError::Fs)
        })
        .await;
        let _ = self.0.compare_exchange(
            Self::STARTED,
            Self::IDLE,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
        result.map_err(|_| RequestError::request_timeout())?
    }
}

struct PendingPublication<'a, F: Future<Output = Response<HttpBody>> + Send + 'static> {
    request: Option<Pin<Box<F>>>,
    publication: Arc<Publication>,
    control: &'a RuntimeControl,
}

impl<F: Future<Output = Response<HttpBody>> + Send + 'static> Drop for PendingPublication<'_, F> {
    fn drop(&mut self) {
        let Some(request) = self.request.take() else {
            return;
        };
        // Do not poll a future again if its own poll panicked.
        if std::thread::panicking()
            || self.publication.0.load(Ordering::Acquire) != Publication::STARTED
        {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        self.publication
            .0
            .store(Publication::DISCONNECTED, Ordering::Release);
        // Reserve before spawning, while the listener still counts the
        // connection. Shutdown must see this even before the next poll.
        let task = TaskGuard::new(
            Arc::clone(&self.control.background_tasks),
            Arc::clone(&self.control.drained),
        );
        runtime.spawn(async move {
            let _task = task;
            drop(request.await);
        });
    }
}

async fn handle_request_with_timeout(
    request: Request<HttpBody>,
    state: Arc<AppState>,
) -> Response<HttpBody> {
    if state.handler.is_some()
        || !matches!(
            *request.method(),
            Method::PUT | Method::DELETE | Method::POST
        )
    {
        return timed_request(request, state, None).await;
    }
    let publication = Arc::new(Publication::default());
    let mut pending = PendingPublication {
        request: Some(Box::pin(timed_request(
            request,
            Arc::clone(&state),
            Some(publication.clone()),
        ))),
        publication,
        control: &state.config.control,
    };
    let response = pending
        .request
        .as_mut()
        .expect("request not yet returned")
        .await;
    pending.request = None;
    response
}

async fn timed_request(
    request: Request<HttpBody>,
    state: Arc<AppState>,
    publication: Option<Arc<Publication>>,
) -> Response<HttpBody> {
    // A streamed upload may take far longer than one request timeout. Its
    // body, drive writes and publication each have to make progress within
    // the timeout instead.
    if streams_upload(&request, state.config.max_request_bytes) {
        return handle_request_uninstrumented(request, state, publication.as_deref()).await;
    }
    match tokio::time::timeout(
        state.config.request_timeout,
        handle_request_uninstrumented(request, state, publication.as_deref()),
    )
    .await
    {
        Ok(response) => response,
        Err(_) => error_response(RequestError::request_timeout()),
    }
}

async fn handle_request_uninstrumented(
    request: Request<HttpBody>,
    state: Arc<AppState>,
    publication: Option<&Publication>,
) -> Response<HttpBody> {
    if state.config.control.closing.load(Ordering::Acquire) != 0 {
        return error_response(RequestError::server_closing());
    }
    if let Some(handler) = &state.handler {
        // A handler (session routing, forwarding) gets the same answer to a
        // declared oversized upload as the built-in routes: 413 after the
        // body is read, rather than a connection closed mid-upload.
        if content_length_exceeds(
            request.headers(),
            body_limit(request.method(), request.uri().path(), &state.config),
        ) {
            let body = request.into_body();
            return refuse(body, RequestError::body_too_large(), &state.config.control).await;
        }
        return handler.handle(request).await;
    }
    let (parts, body) = request.into_parts();
    let route = match parse_route(parts.uri.path()) {
        Ok(route) => route,
        Err(error) => return refuse(body, error, &state.config.control).await,
    };

    match &route {
        Route::Health { readiness } => {
            return handle_health(
                &parts.method,
                &state.registry,
                *readiness,
                state.config.ready_without_drives,
            );
        }
        Route::Discovery => {
            return handle_discovery(&parts.method, &parts.headers, &state.registry);
        }
        Route::File { .. }
        | Route::Metadata { .. }
        | Route::Entries { .. }
        | Route::Operation { .. } => {}
    }

    let drive_id = match &route {
        Route::File { drive, .. }
        | Route::Metadata { drive, .. }
        | Route::Entries { drive, .. }
        | Route::Operation { drive, .. } => drive,
        Route::Discovery | Route::Health { .. } => unreachable!(),
    };
    // An unknown drive answers exactly as a wrong token does, so the
    // response does not say which drive ids exist.
    let Some(drive) = state
        .registry
        .get(drive_id)
        .filter(|drive| authorized(&parts.headers, drive))
    else {
        return refuse(body, RequestError::unauthorized(), &state.config.control).await;
    };
    if content_length_exceeds(
        &parts.headers,
        body_limit(&parts.method, parts.uri.path(), &state.config),
    ) {
        return refuse(body, RequestError::body_too_large(), &state.config.control).await;
    }

    let result = match route {
        Route::File { path, .. } => {
            handle_file(parts, body, drive, path, &state.config, publication).await
        }
        Route::Metadata { path, kind, .. } => {
            handle_metadata(parts.method, drive, path, kind).await
        }
        Route::Entries { path, .. } => {
            handle_entries(
                parts.method,
                &parts.headers,
                parts.uri.query(),
                drive,
                path,
                &state.config,
            )
            .await
        }
        Route::Operation { operation, .. } => {
            handle_operation(
                parts.method,
                body,
                drive,
                operation,
                &state.config,
                publication,
            )
            .await
        }
        Route::Discovery | Route::Health { .. } => unreachable!(),
    };
    result.unwrap_or_else(error_response)
}

async fn handle_metadata(
    method: Method,
    drive: &DriveConfig,
    path: String,
    kind: String,
) -> Result<Response<HttpBody>, RequestError> {
    if method != Method::GET && method != Method::HEAD {
        return Err(RequestError::method_not_allowed("GET, HEAD"));
    }
    let payload = match kind.as_str() {
        "stat" => serde_json::to_vec(&drive.driver.stat(&path).await.map_err(RequestError::Fs)?),
        "lstat" => serde_json::to_vec(&drive.driver.lstat(&path).await.map_err(RequestError::Fs)?),
        "statfs" => {
            serde_json::to_vec(&drive.driver.statfs(&path).await.map_err(RequestError::Fs)?)
        }
        "readlink" => serde_json::to_vec(
            &drive
                .driver
                .readlink(&path)
                .await
                .map_err(RequestError::Fs)?,
        ),
        _ => return Err(RequestError::not_found()),
    }
    .map_err(|_| RequestError::Fs(FsError::backend("failed to encode metadata result")))?;
    Ok(json_response(
        StatusCode::OK,
        Bytes::from(payload),
        method == Method::HEAD,
    ))
}

fn handle_discovery(
    method: &Method,
    headers: &hyper::HeaderMap,
    registry: &DriveRegistry,
) -> Response<HttpBody> {
    let Some(token) = bearer_token(headers) else {
        return error_response(RequestError::unauthorized());
    };
    if method != Method::GET && method != Method::HEAD {
        return error_response(RequestError::method_not_allowed("GET, HEAD"));
    }
    let drives: Vec<_> = registry
        .drives
        .values()
        .filter(|drive| drive.token_matches(token))
        .map(|drive| DriveSummary { id: drive.id() })
        .collect();
    if drives.is_empty() {
        return error_response(RequestError::unauthorized());
    }
    let body = serde_json::to_vec(&drives).unwrap_or_else(|_| b"[]".to_vec());
    json_response(StatusCode::OK, Bytes::from(body), method == Method::HEAD)
}

fn handle_health(
    method: &Method,
    registry: &DriveRegistry,
    readiness: bool,
    ready_without_drives: bool,
) -> Response<HttpBody> {
    if method != Method::GET && method != Method::HEAD {
        return error_response(RequestError::method_not_allowed("GET, HEAD"));
    }

    // Readiness asks every drive whether it can still serve. A drive that
    // failed closed answers every request with an error until the process
    // is replaced, and one whose storage is unreachable cannot serve until
    // it is back, so one such drive takes the whole process out of rotation.
    let failed = if readiness {
        registry
            .drives
            .values()
            .filter(|drive| drive.health().is_err())
            .count()
    } else {
        0
    };
    let is_ready = !readiness || ((!registry.is_empty() || ready_without_drives) && failed == 0);
    let status = if is_ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    let payload = HealthPayload {
        status: if readiness {
            if is_ready { "ready" } else { "not_ready" }
        } else {
            "ok"
        },
        drives: readiness.then_some(registry.len()),
        failed: (readiness && !is_ready).then_some(failed),
    };
    let bytes = serde_json::to_vec(&payload).unwrap_or_else(|_| b"{\"status\":\"error\"}".to_vec());
    health_json_response(status, Bytes::from(bytes), method == Method::HEAD)
}

async fn handle_file(
    parts: hyper::http::request::Parts,
    body: HttpBody,
    drive: &DriveConfig,
    path: String,
    config: &RequestConfig,
    publication: Option<&Publication>,
) -> Result<Response<HttpBody>, RequestError> {
    let method = parts.method;
    let mut headers = parts.headers;
    // URI and header bytes can pin the socket's entire read buffer.
    // Routing and authentication are done. Keep the declared length
    // and the early refusal policy before releasing any headers.
    let info = UploadInfo {
        declared: if method == Method::PUT {
            declared_length(&headers)
        } else {
            None
        },
        discard_refused: parts.extensions.get::<ConnectionKill>().is_some()
            && !headers.contains_key(header::EXPECT),
    };
    if !conditional::is_conditional(&headers) && !headers.contains_key(header::RANGE) {
        headers = hyper::HeaderMap::new();
    }
    drop(parts.uri);
    match (method, publication) {
        (method @ (Method::GET | Method::HEAD), _) => {
            let kill = parts.extensions.get::<ConnectionKill>().cloned();
            handle_file_read(method == Method::HEAD, &headers, drive, path, config, kill).await
        }
        (Method::PUT, Some(publication)) => {
            handle_file_write(&headers, info, body, drive, path, config, publication).await
        }
        (Method::DELETE, Some(publication)) => {
            handle_file_delete(&headers, drive, path, config, publication).await
        }
        _ => Err(RequestError::method_not_allowed("GET, HEAD, PUT, DELETE")),
    }
}

async fn handle_file_read(
    head: bool,
    headers: &hyper::HeaderMap,
    drive: &DriveConfig,
    path: String,
    config: &RequestConfig,
    kill: Option<ConnectionKill>,
) -> Result<Response<HttpBody>, RequestError> {
    // A one-frame read can return its bytes, size and validator together.
    // Keep ranges and preconditions on the normal path so a request for
    // headers or a slice never forces a full read. Leave directory and
    // other requests free to proceed when all download slots are in use.
    if !head
        && !headers.contains_key(header::RANGE)
        && !conditional::is_conditional(headers)
        && let Some(response) = try_file_snapshot(drive, &path, config).await?
    {
        return Ok(response);
    }
    let (stats, head_tag) = if head {
        // HEAD consumes no download slot. Ask for both headers in one
        // lookup so a concurrent PUT cannot mix size and entity tag.
        drive
            .driver
            .stat_with_content_tag(&path)
            .await
            .map_err(RequestError::Fs)?
    } else {
        let lstat = drive.driver.lstat(&path).await.map_err(RequestError::Fs)?;
        let stats = if lstat.is_symbolic_link() {
            drive.driver.stat(&path).await.map_err(RequestError::Fs)?
        } else {
            lstat
        };
        (stats, None)
    };
    if stats.is_directory() {
        let entries = list_directory(drive, &path, config.max_directory_entries).await?;
        let payload = listing_json(
            &DirectoryPayload {
                path: &path,
                stats: &stats,
                entries,
            },
            config.max_response_bytes,
        )?;
        return Ok(json_response(StatusCode::OK, Bytes::from(payload), head));
    }
    if stats.file_type() != FileType::File && stats.file_type() != FileType::Symlink {
        let payload = serde_json::to_vec(&MetadataPayload {
            path: &path,
            stats: &stats,
        })
        .map_err(|_| RequestError::Fs(FsError::backend("failed to encode metadata")))?;
        return Ok(json_response(StatusCode::OK, Bytes::from(payload), head));
    }

    // Bind representation metadata to the same open inode as the body. Path
    // metadata above only selects directory/special handling and can race rename.
    let opened = if head {
        None
    } else {
        let slot = reserve_budget(config, &config.download_handles, 1).await?;
        let mut guard = FileCloseGuard::new(
            drive
                .driver
                .open(&path, "r", 0)
                .await
                .map_err(RequestError::Fs)?,
            &config.control,
        );
        guard.download_slot = Some(slot);
        Some(guard)
    };
    let stats = if let Some(guard) = &opened {
        // A single inode can be replaced in place between two response
        // frames. Bind the length, ETag and every range to the same bytes
        // on providers that can retain a version without delaying writers.
        let handle = guard.handle();
        let stats = match handle.pin_read_version().await.map_err(RequestError::Fs)? {
            Some(stats) => stats,
            None => handle.stat().await.map_err(RequestError::Fs)?,
        };
        if !stats.is_file() {
            return Err(RequestError::Fs(FsError::new(if stats.is_directory() {
                ErrorCode::Eisdir
            } else {
                ErrorCode::Enxio
            })));
        }
        stats
    } else {
        stats
    };
    let content = match &opened {
        Some(guard) => guard
            .handle()
            .content_tag()
            .await
            .map_err(RequestError::Fs)?,
        None => head_tag,
    };
    let etag = conditional::entity_tag(&stats, content);
    match conditional::evaluate(headers, &Current::Tagged(etag.as_str().into()), true) {
        Outcome::Proceed => {}
        Outcome::NotModified => {
            if let Some(guard) = opened {
                guard.close_before_headers().await?;
            }
            return Ok(not_modified(etag));
        }
        Outcome::Failed => return Err(RequestError::precondition_failed()),
    }

    let range = match headers.get(header::RANGE) {
        Some(_) if !conditional::range_applies(headers, &etag) => None,
        None => None,
        Some(value) => {
            let value = value
                .to_str()
                .map_err(|_| RequestError::bad_request("range header is not valid UTF-8"))?;
            Some(
                parse_range(value, stats.size)
                    .map_err(|_| RequestError::range_not_satisfiable(stats.size))?,
            )
        }
    };
    let (start, length, status, content_range) = match range {
        Some(range) => (
            range.start,
            range.length,
            StatusCode::PARTIAL_CONTENT,
            Some(format!(
                "bytes {}-{}/{}",
                range.start,
                range.start.saturating_add(range.length).saturating_sub(1),
                stats.size
            )),
        ),
        None => (0, stats.size, StatusCode::OK, None),
    };

    let mut builder = file_response(status, length, etag);
    if let Some(content_range) = content_range {
        builder = builder.header(header::CONTENT_RANGE, content_range);
    }
    if head {
        return builder
            .body(head_body(length))
            .map_err(|_| RequestError::Fs(FsError::backend("failed to build HTTP response")));
    }

    let guard = opened.expect("GET opened handle");
    if length == 0 {
        // No frame to delay. Resolve the close before sending a success.
        guard.close_before_headers().await?;
        return builder
            .body(empty_body())
            .map_err(|_| RequestError::Fs(FsError::backend("failed to build HTTP response")));
    }
    builder
        .body(stream_file(
            guard,
            start,
            length,
            config.read_chunk_bytes,
            config.request_timeout,
            kill,
            config.control.clone(),
        ))
        .map_err(|_| RequestError::Fs(FsError::backend("failed to build HTTP response")))
}

async fn try_file_snapshot(
    drive: &DriveConfig,
    path: &str,
    config: &RequestConfig,
) -> Result<Option<Response<HttpBody>>, RequestError> {
    let Ok(_slot) = Arc::clone(&config.download_handles).try_acquire_owned() else {
        return Ok(None);
    };
    // The outer request timeout bounds this read. A stalled provider
    // should also release the slot as soon as shutdown begins. Only join
    // the notification queue if the first poll actually needs to wait.
    let shutdown = config.control.shutdown.notified();
    if config.control.closing.load(Ordering::Acquire) != 0 {
        return Err(RequestError::server_closing());
    }
    let (stats, tag, length, body) = if let Some(file) = drive
        .driver
        .try_cached_file_snapshot(path, config.read_chunk_bytes)
        .map_err(RequestError::Fs)?
    {
        let len = file
            .bytes
            .iter()
            .try_fold(0usize, |n, b| n.checked_add(b.as_ref().len()))
            .ok_or_else(|| RequestError::Fs(FsError::backend("invalid file snapshot")))?;
        let body = CachedBody {
            blocks: file.bytes.into_iter(),
            remaining: len as u64,
        };
        (file.stats, file.content_tag, len, body.boxed_unsync())
    } else {
        let file = tokio::select! {
            biased;
            result = drive.driver.read_file_snapshot(path, config.read_chunk_bytes) => {
                result.map_err(RequestError::Fs)
            }
            () = shutdown => Err(RequestError::server_closing()),
        }?;
        let Some(file) = file else { return Ok(None) };
        let len = file.bytes.len();
        (
            file.stats,
            file.content_tag,
            len,
            full_body(Bytes::from(file.bytes)),
        )
    };

    if !stats.is_file() || length > config.read_chunk_bytes || length as u64 != stats.size {
        return Err(RequestError::Fs(FsError::backend("invalid file snapshot")));
    }
    let etag = conditional::entity_tag(&stats, tag);
    file_response(StatusCode::OK, stats.size, etag)
        .body(body)
        .map(Some)
        .map_err(|_| RequestError::Fs(FsError::backend("failed to build HTTP response")))
}

/// These owners have no open handle or lease. Hyper can keep a block
/// alive through a partial socket write without pinning the full file.
struct CachedBody {
    blocks: std::vec::IntoIter<mount_rs_core::storage::SharedBlock>,
    remaining: u64,
}
impl HttpBodyTrait for CachedBody {
    type Data = Bytes;
    type Error = BoxError;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let Some(block) = self.blocks.next() else {
            return Poll::Ready(None);
        };
        let bytes = Bytes::from_owner(block);
        self.remaining -= bytes.len() as u64;
        Poll::Ready(Some(Ok(Frame::data(bytes))))
    }
    fn is_end_stream(&self) -> bool {
        self.remaining == 0
    }
    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.remaining)
    }
}

fn file_response(status: StatusCode, length: u64, etag: String) -> hyper::http::response::Builder {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .header(header::CONTENT_LENGTH, length.to_string())
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::ETAG, etag)
}

struct UploadInfo {
    declared: Option<u64>,
    discard_refused: bool,
}

/// Replace a file with the request body, in one step.
///
/// A body of up to `max_request_bytes` is received in full before the drive
/// is touched, then published in one step of the driver. A larger body, or
/// one without a declared length that grows past `max_request_bytes`, is
/// handed to the driver's streamed whole-file write as it arrives where the
/// driver has one, and otherwise written to a temporary sibling and renamed
/// over the target once complete. Either way a request that fails, is abandoned, times out
/// or meets a shutdown while its body is arriving leaves the target as it
/// was, and a reader, another writer or a restart sees the previous content
/// or the new, never a prefix. A request abandoned during publication is
/// published or not, as the driver got to it.
async fn handle_file_write(
    headers: &hyper::HeaderMap,
    info: UploadInfo,
    body: HttpBody,
    drive: &DriveConfig,
    path: String,
    config: &RequestConfig,
    publication: &Publication,
) -> Result<Response<HttpBody>, RequestError> {
    let mut trace = RequestTrace::new("http", "file_write");
    let preconditions = Preconditions::new(headers, drive, &path);
    // Decide before reserving memory or staging any bytes. Check again
    // under the path lock just before publication.
    if let Err(error) = preconditions.check(drive.driver.as_ref(), config).await {
        drop(preconditions);
        // Only the HTTP/1 socket service installs ConnectionKill. A
        // send-first client can lose the 412 to a TCP reset if we close
        // with unread bytes. Never solicit a body with 100 Continue or
        // poll an in-process caller's body after a failed condition.
        if info.discard_refused {
            Box::pin(discard_body(body, &config.control)).await;
        }
        return Err(error);
    }
    let declared = info.declared;
    let (source, permit) =
        if declared.is_some_and(|length| length > config.max_request_bytes as u64) {
            // Streaming holds one write buffer, not the body.
            let permit = reserve_upload_budget(config, config.stream_buffer()).await?;
            (
                UploadSource::Stream(StreamedUpload::new(Vec::new(), body, declared)),
                permit,
            )
        } else {
            // An upload with no declared length may grow to the request limit
            // before it is known to need streaming.
            let declared = declared.map(|length| length as usize);
            let permit =
                reserve_upload_budget(config, declared.unwrap_or(config.max_request_bytes)).await?;
            trace.stage("reserved", format_args!(""));
            (read_body_or_spill(body, declared, config).await?, permit)
        };
    trace.stage("received", format_args!(""));
    if config.control.closing.load(Ordering::Acquire) != 0 {
        return Err(RequestError::server_closing());
    }
    let (written, version) = publish_upload(
        drive.driver(),
        &path,
        source,
        &preconditions,
        config,
        publication,
    )
    .await?;
    drop(permit);
    if publication.disconnected() {
        // Nobody can use the response. Do not start an ETag lookup.
        return Ok(empty_response(StatusCode::OK));
    }
    trace.stage("published", format_args!("bytes={written}"));
    let etag = match version {
        UploadedVersion::Tagged(tag) => conditional::quoted_content_tag(tag),
        UploadedVersion::Lookup(_lock) => {
            match current_state(drive.driver.as_ref(), &path, config).await {
                Ok(Current::Tagged(etag)) => Some(etag.into_owned()),
                _ => None,
            }
        }
    };
    let payload = serde_json::to_vec(&WritePayload {
        path: &path,
        bytes: written,
    })
    .map_err(|_| RequestError::Fs(FsError::backend("failed to encode write result")))?;
    let mut response = json_response(StatusCode::OK, Bytes::from(payload), false);
    if let Some(value) = etag.and_then(|etag| header::HeaderValue::try_from(etag).ok()) {
        response.headers_mut().insert(header::ETAG, value);
    }
    trace.finish(format_args!("bytes={written}"));
    Ok(response)
}

/// A write's `If-Match` and `If-None-Match`, and the lock that makes
/// checking them and publishing one step for HTTP requests.
struct Preconditions<'a> {
    headers: &'a hyper::HeaderMap,
    target: Arc<WriteTarget>,
}

impl<'a> Preconditions<'a> {
    fn new(headers: &'a hyper::HeaderMap, drive: &DriveConfig, path: &str) -> Self {
        Self {
            headers,
            target: write_target(&drive.id, path),
        }
    }

    /// Fail with 412 unless the preconditions hold now.
    async fn check(
        &self,
        driver: &dyn FsDriver,
        config: &RequestConfig,
    ) -> Result<(), RequestError> {
        if !conditional::is_conditional(self.headers) {
            return Ok(());
        }
        let current = current_state(driver, &self.target.path, config).await?;
        match conditional::evaluate(self.headers, &current, false) {
            Outcome::Proceed => Ok(()),
            Outcome::NotModified | Outcome::Failed => Err(RequestError::precondition_failed()),
        }
    }

    async fn enter(
        &self,
        config: &RequestConfig,
        permits: u32,
    ) -> Result<SemaphorePermit<'_>, RequestError> {
        tokio::time::timeout(
            positive_duration(config.request_timeout),
            self.target.gate.acquire_many(permits),
        )
        .await
        .map_err(|_| RequestError::request_timeout())?
        .map_err(|_| RequestError::server_closing())
    }

    /// Drain any unconditional replacements before checking the
    /// preconditions. Hold every permit through publication and
    /// any lookup needed to return this version's ETag.
    async fn lock(
        &self,
        driver: &dyn FsDriver,
        config: &RequestConfig,
    ) -> Result<SemaphorePermit<'_>, RequestError> {
        let lock = self.enter(config, REPLACEMENTS_PER_PATH).await?;
        self.check(driver, config).await?;
        Ok(lock)
    }
}

// Bound memory and block writes on a hot path. The semaphore queues
// requests for all permits fairly with requests for one, so a stream
// of unconditional replacements cannot starve a conditional request.
const REPLACEMENTS_PER_PATH: u32 = 4;

/// Only writers to the same drive and path share a publication gate.
/// The last request drops the gate and its strings, even on cancellation.
struct WriteTarget {
    drive: String,
    path: String,
    gate: Semaphore,
}

#[derive(Default)]
struct WriteBucket(TurnCell<Vec<Weak<WriteTarget>>>);

impl WriteBucket {
    // Hold the bucket only for lookup and insertion, never across driver I/O.
    fn target(&self, drive: &str, path: &str) -> Arc<WriteTarget> {
        let mut entries = self.0.lock_recovered();
        let mut found = None;
        entries.retain(|entry| {
            let Some(target) = entry.upgrade() else {
                return false;
            };
            if target.drive == drive && target.path == path {
                found = Some(target);
            }
            true
        });
        found.unwrap_or_else(|| {
            let target = Arc::new(WriteTarget {
                drive: drive.to_owned(),
                path: path.to_owned(),
                gate: Semaphore::new(REPLACEMENTS_PER_PATH as usize),
            });
            entries.push(Arc::downgrade(&target));
            target
        })
    }
}

fn write_target(drive: &str, path: &str) -> Arc<WriteTarget> {
    use std::hash::{BuildHasher, RandomState};
    static WRITE_LOCKS: OnceLock<(RandomState, Vec<WriteBucket>)> = OnceLock::new();
    let (hasher, table) = WRITE_LOCKS.get_or_init(|| {
        (
            RandomState::new(),
            (0..1024).map(|_| WriteBucket::default()).collect(),
        )
    });
    table[hasher.hash_one((drive, path)) as usize % table.len()].target(drive, path)
}

/// What a write's preconditions are evaluated against: the file the path
/// names, following symbolic links as a write does.
async fn current_state(
    driver: &dyn FsDriver,
    path: &str,
    config: &RequestConfig,
) -> Result<Current<'static>, RequestError> {
    let missing = |error: &RequestError| {
        matches!(error, RequestError::Fs(error)
            if matches!(error.code, ErrorCode::Enoent | ErrorCode::Enotdir))
    };
    match bounded(config, driver.stat_with_content_tag(path)).await {
        Ok((stats, content)) if stats.is_file() => Ok(Current::Tagged(
            conditional::entity_tag(&stats, content).into(),
        )),
        Ok(_) => Ok(Current::Untagged),
        Err(error) if missing(&error) => Ok(Current::Missing),
        Err(error) => Err(error),
    }
}

fn not_modified(etag: String) -> Response<HttpBody> {
    let mut response = Response::new(full_body(Bytes::new()));
    *response.status_mut() = StatusCode::NOT_MODIFIED;
    if let Ok(value) = header::HeaderValue::try_from(etag) {
        response.headers_mut().insert(header::ETAG, value);
    }
    response
}

/// Where an upload's bytes come from.
enum UploadSource {
    /// Received in full, at most `max_request_bytes`.
    Whole(Vec<u8>),
    /// Still arriving: what was received so far, then the rest of the body.
    Stream(StreamedUpload),
}

/// Receive a body of up to `max_request_bytes`, or return what arrived so
/// far with the rest of the body once it outgrows that.
async fn read_body_or_spill(
    mut body: HttpBody,
    expected_bytes: Option<usize>,
    config: &RequestConfig,
) -> Result<UploadSource, RequestError> {
    let mut bytes = Vec::new();
    while let Some(frame) = next_upload_frame(&mut body, config).await? {
        let Ok(data) = frame.into_data() else {
            continue;
        };
        let total = bytes.len().saturating_add(data.len());
        if total as u64 > config.max_upload_bytes {
            drop(bytes);
            discard_body(body, &config.control).await;
            return Err(RequestError::body_too_large());
        }
        // Alternate transports can supply frames independently of the
        // declared length, which is also this request's memory reservation.
        if expected_bytes.is_some_and(|n| total > n) {
            return Err(upload_length_mismatch());
        }
        if total > config.max_request_bytes {
            let mut stream = StreamedUpload::new(bytes, body, None);
            stream.frame = data;
            return Ok(UploadSource::Stream(stream));
        }
        if bytes.is_empty()
            && !data.is_empty()
            && (expected_bytes == Some(total) || (expected_bytes.is_none() && body.is_end_stream()))
        {
            // Even after receiving the declared length we must still poll
            // through EOF for later errors, trailers and excess data.
            bytes = take_upload_frame(data);
        } else if let Some(length) = expected_bytes {
            append_upload(&mut bytes, &data, length.min(config.max_request_bytes));
        } else {
            append_bounded(&mut bytes, &data, config.max_request_bytes);
        }
    }
    if expected_bytes.is_some_and(|n| n != bytes.len()) {
        return Err(upload_length_mismatch());
    }
    Ok(UploadSource::Whole(bytes))
}

// Take an exact, uniquely owned allocation without copying. Subranges
// must not retain an entire receive slab or its flow-control reservation.
fn take_upload_frame(data: Bytes) -> Vec<u8> {
    Vec::from(data).into_boxed_slice().into_vec()
}

// Keep the admission permit from the start of the request. A client
// waiting for 100 Continue, or between headers and its first data
// frame, does not need a body allocation yet. Callers verify lengths
// before appending, including on transports that supply their own frames.
fn append_upload(bytes: &mut Vec<u8>, data: &[u8], limit: usize) {
    if data.is_empty() {
        return;
    }
    debug_assert!(data.len() <= limit - bytes.len());
    // A few initial bytes can arrive well ahead of the rest. Keep
    // those prefixes small without growing a full upload frame by frame.
    // Even the first few complete transport frames of a large
    // upload can represent a tiny fraction of its declared length.
    let prefix = (limit / 8).min(64 * 1024);
    if limit > 4096 && bytes.len() + data.len() <= prefix {
        append_bounded(bytes, data, prefix);
        return;
    }
    bytes.reserve_exact(limit - bytes.len());
    bytes.extend_from_slice(data);
}

fn upload_length_mismatch() -> RequestError {
    RequestError::bad_request("upload body does not match Content-Length")
}

/// The next frame of an upload body, which must arrive within the request
/// timeout of the previous one.
async fn next_upload_frame(
    body: &mut HttpBody,
    config: &RequestConfig,
) -> Result<Option<Frame<Bytes>>, RequestError> {
    tokio::time::timeout(
        config.request_timeout,
        next_request_frame(body, &config.control.shutdown, &config.control.closing),
    )
    .await
    .map_err(|_| RequestError::request_timeout())?
}

/// One drive call of an upload, which must finish within the request timeout.
async fn bounded<T>(
    config: &RequestConfig,
    call: impl std::future::Future<Output = mount_rs_core::Result<T>>,
) -> Result<T, RequestError> {
    tokio::time::timeout(config.request_timeout, call)
        .await
        .map_err(|_| RequestError::request_timeout())?
        .map_err(RequestError::Fs)
}

struct StreamedUpload {
    /// Received but not yet handed out, or the piece last handed out.
    pending: Vec<u8>,
    /// Unconsumed bytes of the current frame. A frame may cross several
    /// write buffers, particularly when another transport supplies the body.
    frame: Bytes,
    body: HttpBody,
    expected: Option<u64>,
    /// Bytes handed out before `pending`.
    offset: u64,
    /// `pending` is the piece last handed out.
    handed: bool,
    finished: bool,
}

impl StreamedUpload {
    fn new(prefix: Vec<u8>, body: HttpBody, expected: Option<u64>) -> Self {
        Self {
            pending: prefix,
            frame: Bytes::new(),
            body,
            expected,
            offset: 0,
            handed: false,
            finished: false,
        }
    }

    fn whole(data: Vec<u8>) -> Self {
        Self {
            finished: true,
            ..Self::new(data, empty_body(), None)
        }
    }

    /// The next piece of the upload, of about one write buffer, or `None`
    /// once it has all been handed out.
    async fn next_piece(&mut self, config: &RequestConfig) -> Result<Option<&[u8]>, RequestError> {
        if self.handed {
            self.offset += self.pending.len() as u64;
            self.pending.clear();
            self.handed = false;
        }
        let buffer = config.stream_buffer();
        let remaining = self
            .expected
            .and_then(|total| usize::try_from(total - self.offset).ok())
            .unwrap_or(buffer)
            .min(buffer);
        // A short final piece might not arrive for another request
        // timeout. Keep the full buffer for successive large writes,
        // but give it back before waiting for that small tail.
        if self.pending.is_empty()
            && self.pending.capacity() >= 16 * 1024
            && remaining < self.pending.capacity() / 4
        {
            self.pending = Vec::new();
        }
        // Limit the reservation, not the loop. Even with zero bytes
        // remaining we have to validate all trailing frames and EOF.
        while !self.finished && self.pending.len() < buffer {
            if !self.frame.is_empty() {
                if self.pending.capacity() == 0 && self.frame.len() == remaining {
                    self.pending = take_upload_frame(std::mem::take(&mut self.frame));
                } else {
                    let count = self.frame.len().min(buffer - self.pending.len());
                    append_upload(&mut self.pending, &self.frame[..count], remaining);
                    if count == self.frame.len() {
                        // Return credit before awaiting another frame.
                        self.frame = Bytes::new();
                    } else {
                        // No second owner is needed for a synchronous copy.
                        bytes::Buf::advance(&mut self.frame, count);
                    }
                }
                continue;
            }
            let Some(frame) = next_upload_frame(&mut self.body, config).await? else {
                if self
                    .expected
                    .is_some_and(|n| n != self.offset + self.pending.len() as u64)
                {
                    return Err(upload_length_mismatch());
                }
                self.finished = true;
                break;
            };
            if let Ok(data) = frame.into_data() {
                let total = self
                    .offset
                    .saturating_add(self.pending.len() as u64)
                    .saturating_add(data.len() as u64);
                if total > config.max_upload_bytes {
                    let body = std::mem::replace(&mut self.body, empty_body());
                    discard_body(body, &config.control).await;
                    return Err(RequestError::body_too_large());
                }
                if self.expected.is_some_and(|n| total > n) {
                    return Err(upload_length_mismatch());
                }
                self.frame = data;
            }
        }
        if self.pending.is_empty() {
            return Ok(None);
        }
        self.handed = true;
        Ok(Some(&self.pending))
    }

    /// Write the whole upload to `file` from offset zero, a buffer at a time,
    /// and return its length.
    async fn write_to(
        mut self,
        file: &dyn FileHandle,
        path: &str,
        config: &RequestConfig,
        publication: &Publication,
    ) -> Result<u64, RequestError> {
        let mut offset = 0_u64;
        while let Some(piece) = self.next_piece(config).await? {
            write_all_at(file, piece, offset, path, config, publication).await?;
            offset += piece.len() as u64;
        }
        Ok(offset)
    }

    /// Hand the whole upload to a driver's streamed write, a buffer at a
    /// time, and return the write ready to commit.
    async fn write_into(
        mut self,
        mut write: Box<dyn StreamedFileWrite>,
        config: &RequestConfig,
    ) -> Result<Box<dyn StreamedFileWrite>, RequestError> {
        while let Some(piece) = self.next_piece(config).await? {
            bounded(config, write.write(piece)).await?;
        }
        Ok(write)
    }
}

fn empty_body() -> HttpBody {
    http_body_util::Empty::new()
        .map_err(|never| match never {})
        .boxed_unsync()
}

async fn write_all_at(
    file: &dyn FileHandle,
    data: &[u8],
    start: u64,
    path: &str,
    config: &RequestConfig,
    publication: &Publication,
) -> Result<(), RequestError> {
    let mut written = 0;
    while written < data.len() {
        let write = file.write(&data[written..], Some(start + written as u64));
        let count = if file.write_requires_completion() {
            let count = publication.submit(config, write).await?;
            publication.check_upload()?;
            count
        } else {
            bounded(config, write).await?
        };
        if count == 0 || count > data.len() - written {
            return Err(RequestError::Fs(
                FsError::new(ErrorCode::Eio)
                    .with_syscall("write")
                    .with_path(path)
                    .with_message("driver returned an invalid write length"),
            ));
        }
        written += count;
    }
    Ok(())
}

fn upload_budget_units(bytes: usize) -> usize {
    bytes
        .div_ceil(UPLOAD_BUDGET_UNIT)
        .clamp(1, (u32::MAX as usize).min(Semaphore::MAX_PERMITS))
}

/// Wait for room in the upload memory budget. The wait is part of the
/// request, so it ends with the request timeout or the server's shutdown.
async fn reserve_upload_budget(
    config: &RequestConfig,
    bytes: usize,
) -> Result<OwnedSemaphorePermit, RequestError> {
    reserve_budget(
        config,
        &config.upload_budget,
        upload_budget_units(bytes) as u32,
    )
    .await
}

async fn reserve_budget(
    config: &RequestConfig,
    budget: &Arc<Semaphore>,
    units: u32,
) -> Result<OwnedSemaphorePermit, RequestError> {
    let control = &config.control;
    if control.closing.load(Ordering::Acquire) == 0
        && let Ok(permit) = Arc::clone(budget).try_acquire_many_owned(units)
    {
        return Ok(permit);
    }
    let notified = control.shutdown.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();
    if control.closing.load(Ordering::Acquire) != 0 {
        return Err(RequestError::server_closing());
    }
    tokio::select! {
        _ = notified => Err(RequestError::server_closing()),
        // A streamed upload has no overall request timeout to end the wait.
        () = tokio::time::sleep(config.request_timeout) => Err(RequestError::request_timeout()),
        permit = Arc::clone(budget).acquire_many_owned(units) => permit
            .map_err(|_| RequestError::server_closing()),
    }
}

enum UploadedVersion<'a> {
    Tagged(String),
    Lookup(SemaphorePermit<'a>),
}

/// Publish a received upload. A driver whose `write_file` is atomic does it
/// in one call when the body was received whole; a driver with a streamed
/// whole-file write takes the body as it arrives; for any other the bytes go
/// to a hidden sibling first.
async fn publish_upload<'a>(
    driver: Arc<dyn FsDriver>,
    path: &str,
    source: UploadSource,
    preconditions: &'a Preconditions<'_>,
    config: &RequestConfig,
    publication: &Publication,
) -> Result<(usize, UploadedVersion<'a>), RequestError> {
    if driver.write_file_is_atomic()
        && let UploadSource::Whole(data) = source
    {
        let mut trace = RequestTrace::new("http", "atomic_write");
        // Only a writer that returns the exact committed tag can
        // release its place before the response is built.
        if !conditional::is_conditional(preconditions.headers)
            && let Some(writer) = driver.tagged_file_writer()
        {
            let permits = if writer.overlap_replacements() {
                1
            } else {
                REPLACEMENTS_PER_PATH
            };
            let _guard = preconditions.enter(config, permits).await?;
            trace.stage("locked", format_args!(""));
            let len = data.len();
            let tag = publication
                .submit(config, writer.write_file_tagged(path, data))
                .await?;
            trace.finish(format_args!("bytes={len}"));
            return Ok((len, UploadedVersion::Tagged(tag)));
        }
        let lock = preconditions.lock(driver.as_ref(), config).await?;
        trace.stage("locked", format_args!(""));
        let len = data.len();
        publication
            .submit(config, driver.write_file_owned(path, data))
            .await?;
        trace.finish(format_args!("bytes={len}"));
        return Ok((len, UploadedVersion::Lookup(lock)));
    }
    // A staged upload owns a stream, a temporary file or several
    // pending handle operations. Reserve their space only on this path.
    Box::pin(publish_staged(
        driver,
        path,
        source,
        preconditions,
        config,
        publication,
    ))
    .await
    .map(|(len, lock)| (len, UploadedVersion::Lookup(lock)))
}

async fn publish_staged<'a>(
    driver: Arc<dyn FsDriver>,
    path: &str,
    source: UploadSource,
    preconditions: &'a Preconditions<'_>,
    config: &RequestConfig,
    publication: &Publication,
) -> Result<(usize, SemaphorePermit<'a>), RequestError> {
    let existing = match bounded(config, driver.lstat(path)).await {
        Ok(stats) => Some(stats),
        Err(RequestError::Fs(error)) if error.code == ErrorCode::Enoent => None,
        Err(error) => return Err(error),
    };
    if let Some(stats) = &existing {
        if stats.is_directory() {
            return Err(RequestError::Fs(
                FsError::new(ErrorCode::Eisdir)
                    .with_syscall("open")
                    .with_path(path),
            ));
        }
        if !stats.is_file() && !stats.is_symbolic_link() {
            return Err(RequestError::Fs(
                FsError::new(ErrorCode::Enxio)
                    .with_syscall("open")
                    .with_path(path),
            ));
        }
    }
    // A streamed whole-file write follows the final link at commit.
    // Opening its target with "w" here could truncate it before the
    // first body frame, even if no commit is ever attempted.
    if let Some(write) = bounded(config, driver.begin_file_write(path)).await? {
        // The driver stores the body as it arrives and publishes it in one
        // step, without a sibling to write and rename.
        let stream = match source {
            UploadSource::Whole(data) => StreamedUpload::whole(data),
            UploadSource::Stream(stream) => stream,
        };
        let write = stream.write_into(write, config).await?;
        // As for a sibling: the body is stored, so check the preconditions
        // under the path's lock and publish while holding it.
        let lock = preconditions.lock(driver.as_ref(), config).await?;
        let written = publication.submit(config, write.commit()).await?;
        let written = usize::try_from(written).map_err(|_| {
            RequestError::Fs(
                FsError::new(ErrorCode::Efbig)
                    .with_syscall("write")
                    .with_path(path),
            )
        })?;
        return Ok((written, lock));
    }
    if existing
        .as_ref()
        .is_some_and(|stats| stats.is_symbolic_link())
    {
        // Drivers without a streamed replacement still need the in-place
        // fallback. A sibling rename would replace the link itself.
        let lock = preconditions.lock(driver.as_ref(), config).await?;
        let written = write_through(driver.as_ref(), path, source, config, publication).await?;
        return Ok((written, lock));
    }
    let mut sibling = SiblingGuard {
        sibling: Some(ActiveSibling::new(path)),
        driver: Arc::clone(&driver),
        control: config.control.clone(),
    };
    let name = sibling.path().to_owned();
    let result = async {
        let written = write_sibling(driver.as_ref(), &name, source, config, publication).await?;
        if let Some(stats) = &existing {
            // The replacement is a new file: keep the permissions the
            // previous one had where the driver can.
            let _ = publication
                .submit(config, driver.chmod(&name, stats.mode & 0o7777))
                .await;
            publication.check_upload()?;
        }
        let lock = preconditions.lock(driver.as_ref(), config).await?;
        publication
            .submit(config, driver.rename(&name, path))
            .await?;
        Ok((written, lock))
    }
    .await;
    match result {
        Ok((written, lock)) => {
            sibling.sibling = None;
            // Make the new name durable where the driver can sync a
            // directory; a driver that cannot has nothing more to offer.
            if !publication.disconnected()
                && let Ok(directory) = bounded(config, driver.open(parent_path(path), "r", 0)).await
            {
                sync_upload_directory(directory, config).await;
            }
            Ok((written, lock))
        }
        Err(error) => {
            // Leave cleanup to the tracked guard when a disconnected
            // mutation has just completed or shutdown blocks admission.
            if !publication.disconnected()
                && matches!(
                    publication.submit(config, driver.unlink(&name)).await,
                    Ok(()) | Err(RequestError::Fs(_))
                )
            {
                sibling.sibling = None;
            }
            Err(error)
        }
    }
}

async fn sync_upload_directory(directory: Arc<dyn FileHandle>, config: &RequestConfig) {
    let guard = FileCloseGuard::new(directory, &config.control);
    let _ = bounded(config, guard.handle().sync()).await;
    // A timeout stops waiting for the close. Keep the same close running
    // under the server's drain counter even if the request is cancelled.
    let _ = tokio::time::timeout(config.request_timeout, guard.close_before_headers()).await;
}

/// Write an upload through a symbolic link, in place.
async fn write_through(
    driver: &dyn FsDriver,
    path: &str,
    source: UploadSource,
    config: &RequestConfig,
    publication: &Publication,
) -> Result<usize, RequestError> {
    match source {
        UploadSource::Whole(data) => {
            publication
                .submit(config, driver.write_file(path, &data))
                .await?;
            Ok(data.len())
        }
        UploadSource::Stream(stream) => {
            write_handle(driver, path, "w", stream, config, publication).await
        }
    }
}

/// Write and sync an upload to a new file that nothing else names.
async fn write_sibling(
    driver: &dyn FsDriver,
    sibling: &str,
    source: UploadSource,
    config: &RequestConfig,
    publication: &Publication,
) -> Result<usize, RequestError> {
    let stream = match source {
        UploadSource::Whole(data) => StreamedUpload::whole(data),
        UploadSource::Stream(stream) => stream,
    };
    write_handle(driver, sibling, "wx", stream, config, publication).await
}

async fn write_handle(
    driver: &dyn FsDriver,
    path: &str,
    flags: &str,
    stream: StreamedUpload,
    config: &RequestConfig,
    publication: &Publication,
) -> Result<usize, RequestError> {
    let mut handle = FileCloseGuard::new(
        publication
            .submit(config, driver.open(path, flags, 0o666))
            .await?,
        &config.control,
    );
    publication.check_upload()?;
    let file = handle.handle();
    let written = async {
        let written = stream
            .write_to(file.as_ref(), path, config, publication)
            .await?;
        publication.submit(config, file.sync()).await?;
        Ok::<_, RequestError>(written)
    }
    .await;
    publication.check_upload()?;
    let closed = publication.submit(config, handle.close()).await;
    publication.check_upload()?;
    let written = written?;
    closed?;
    usize::try_from(written).map_err(|_| {
        RequestError::Fs(
            FsError::new(ErrorCode::Efbig)
                .with_syscall("write")
                .with_path(path),
        )
    })
}

/// Removes an upload's temporary sibling when the request that was writing
/// it is dropped part-way: abandoned by its client, timed out or aborted.
struct SiblingGuard {
    sibling: Option<ActiveSibling>,
    driver: Arc<dyn FsDriver>,
    control: RuntimeControl,
}

impl SiblingGuard {
    fn path(&self) -> &str {
        self.sibling
            .as_ref()
            .map_or("", |sibling| sibling.path.as_str())
    }
}

impl Drop for SiblingGuard {
    fn drop(&mut self) {
        let Some(sibling) = self.sibling.take() else {
            return;
        };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let driver = Arc::clone(&self.driver);
        // Counted before it is spawned, so a close waits for the removal.
        let task = TaskGuard::new(
            Arc::clone(&self.control.background_tasks),
            Arc::clone(&self.control.drained),
        );
        runtime.spawn(async move {
            let _task = task;
            // If the rename had already happened there is nothing here.
            let _ = driver.unlink(&sibling.path).await;
        });
    }
}

fn parent_path(path: &str) -> &str {
    match path.rsplit_once('/') {
        Some(("", _)) | None => "/",
        Some((parent, _)) => parent,
    }
}

fn child_path(directory: &str, name: &str) -> String {
    format!("{}/{name}", directory.trim_end_matches('/'))
}

/// The temporary siblings this process is writing right now. Any other
/// reserved name in a directory was left by a process that stopped mid-upload.
fn active_siblings() -> &'static ArcSwap<im::HashSet<String>> {
    static ACTIVE: OnceLock<ArcSwap<im::HashSet<String>>> = OnceLock::new();
    ACTIVE.get_or_init(Default::default)
}

struct ActiveSibling {
    path: String,
}

impl ActiveSibling {
    /// A name beside `target` that no client can use and no other upload has.
    fn new(target: &str) -> Self {
        use std::hash::{BuildHasher, Hasher};
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let sequence = NEXT.fetch_add(1, Ordering::Relaxed);
        // Two independently keyed hashes of a per-process sequence number:
        // unique here, and not repeated by another process on the same drive.
        let word = || {
            let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
            hasher.write_u64(sequence);
            hasher.write_u32(std::process::id());
            hasher.finish()
        };
        let path = child_path(
            parent_path(target),
            &format!("{RESERVED_NAME_PREFIX}{:016x}{:016x}", word(), word()),
        );
        active_siblings().rcu(|active| active.update(path.clone()));
        Self { path }
    }
}

impl Drop for ActiveSibling {
    fn drop(&mut self) {
        active_siblings().rcu(|active| active.without(&self.path));
    }
}

/// List a directory without the server's own temporary names.
async fn list_directory(
    drive: &DriveConfig,
    path: &str,
    max_entries: usize,
) -> Result<Vec<mount_rs_core::DirEntry>, RequestError> {
    let mut entries = drive
        .driver
        .readdir_bounded(path, max_entries)
        .await
        .map_err(directory_listing_error)?;
    entries.retain(|entry| !entry.name.starts_with(RESERVED_NAME_PREFIX));
    Ok(entries)
}

async fn handle_file_delete(
    headers: &hyper::HeaderMap,
    drive: &DriveConfig,
    path: String,
    config: &RequestConfig,
    publication: &Publication,
) -> Result<Response<HttpBody>, RequestError> {
    // Drives answer EBUSY here, which would reach the client as a 503 that
    // invites a retry. The refusal is permanent, so say so.
    if path == "/" {
        return Err(RequestError::bad_request(
            "the drive root cannot be removed",
        ));
    }
    let driver = &drive.driver;
    let preconditions = Preconditions::new(headers, drive, &path);
    let _lock = preconditions.lock(driver.as_ref(), config).await?;
    let stats = driver.lstat(&path).await.map_err(RequestError::Fs)?;
    if stats.is_directory() {
        match publication.submit(config, driver.rmdir(&path)).await {
            Err(RequestError::Fs(error))
                if error.code == ErrorCode::Enotempty
                    && !publication.disconnected()
                    && remove_abandoned_siblings(driver.as_ref(), &path, config, publication)
                        .await =>
            {
                publication.submit(config, driver.rmdir(&path)).await?;
            }
            result => result?,
        }
    } else {
        publication.submit(config, driver.unlink(&path)).await?;
    }
    Ok(empty_response(StatusCode::NO_CONTENT))
}

/// A directory that lists as empty may still hold temporary siblings left
/// by a process that stopped mid-upload; no client can name them, so remove
/// them here. Returns whether the directory is worth another `rmdir`.
async fn remove_abandoned_siblings(
    driver: &dyn FsDriver,
    path: &str,
    config: &RequestConfig,
    publication: &Publication,
) -> bool {
    let Ok(entries) = driver
        .readdir_bounded(path, config.max_directory_entries)
        .await
    else {
        return false;
    };
    let abandoned = |name: &str| {
        name.starts_with(RESERVED_NAME_PREFIX)
            && !active_siblings().load().contains(&child_path(path, name))
    };
    if entries.is_empty() || !entries.iter().all(|entry| abandoned(&entry.name)) {
        return false;
    }
    for entry in entries {
        if publication
            .submit(config, driver.unlink(&child_path(path, &entry.name)))
            .await
            .is_err()
            || publication.disconnected()
        {
            return false;
        }
    }
    true
}

/// Grow geometrically until another doubling would exceed the limit.
/// The caller checks the new length before accepting any bytes.
fn append_bounded(bytes: &mut Vec<u8>, data: &[u8], limit: usize) {
    if data.len() > bytes.capacity() - bytes.len() {
        let capacity = bytes.capacity().saturating_mul(2).max(128).min(limit);
        bytes.reserve_exact(data.len().max(capacity - bytes.len()));
    }
    bytes.extend_from_slice(data);
}

/// Enforce the limit during serialization. A single directory entry may
/// include a long parent path repeated across the entire listing.
fn listing_json(value: &impl Serialize, limit: usize) -> Result<Vec<u8>, RequestError> {
    struct ListingBuffer {
        bytes: Vec<u8>,
        limit: usize,
    }
    impl Write for ListingBuffer {
        fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
            if data.len() > self.limit - self.bytes.len() {
                return Err(std::io::ErrorKind::FileTooLarge.into());
            }
            append_bounded(&mut self.bytes, data, self.limit);
            Ok(data.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut output = ListingBuffer {
        bytes: Vec::new(),
        limit,
    };
    serde_json::to_writer(&mut output, value).map_err(|error| {
        if error.io_error_kind() == Some(std::io::ErrorKind::FileTooLarge) {
            RequestError::response_too_large()
        } else {
            RequestError::Fs(FsError::backend("failed to encode directory entries"))
        }
    })?;
    Ok(output.bytes)
}

async fn handle_entries(
    method: Method,
    headers: &hyper::HeaderMap,
    query: Option<&str>,
    drive: &DriveConfig,
    path: String,
    config: &RequestConfig,
) -> Result<Response<HttpBody>, RequestError> {
    if method != Method::GET && method != Method::HEAD {
        return Err(RequestError::method_not_allowed("GET, HEAD"));
    }
    let page = ListingPage::from_query(query, config.max_directory_entries)?;
    let payload = match page {
        // Without `limit` the response is the whole listing, as an array.
        None => {
            let entries = list_directory(drive, &path, config.max_directory_entries).await?;
            listing_json(&entries, config.max_response_bytes)
        }
        Some(page) => {
            let selected = drive
                .driver
                .readdir_page_bounded(&path, config.max_directory_entries, page.selection())
                .await
                .map_err(directory_listing_error)?;
            listing_json(&EntriesPage::new(selected), config.max_response_bytes)
        }
    }?;
    entries_response(payload, headers, method == Method::HEAD).await
}

/// What a continuation token starts with. The rest is the name of the last
/// entry of the page before, in lowercase hexadecimal.
const CURSOR_PREFIX: &str = "v1.";
/// Longest continuation token accepted: a name of 4096 bytes.
const MAX_CURSOR_BYTES: usize = CURSOR_PREFIX.len() + 2 * 4096;

/// One page of a listing asked for with `limit`: the entries whose names
/// follow `after` in byte order, at most `limit` of them.
#[derive(Debug, PartialEq, Eq)]
struct ListingPage {
    limit: usize,
    after: Option<String>,
}

#[derive(Serialize)]
struct EntriesPage {
    entries: Vec<mount_rs_core::DirEntry>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_cursor: Option<String>,
}

impl ListingPage {
    /// Read `limit` and `cursor` from a query string. A query without
    /// `limit` asks for no page, whatever else it holds: such requests keep
    /// the unpaginated response they have always had.
    fn from_query(query: Option<&str>, max_limit: usize) -> Result<Option<Self>, RequestError> {
        let mut limit = None;
        let mut cursor = None;
        for parameter in query.unwrap_or("").split('&') {
            let (name, value) = parameter.split_once('=').unwrap_or((parameter, ""));
            let slot = match name {
                "limit" => &mut limit,
                "cursor" => &mut cursor,
                _ => continue,
            };
            if slot.replace(value).is_some() {
                return Err(RequestError::bad_request(format!(
                    "{name} is given more than once"
                )));
            }
        }
        let Some(limit) = limit else {
            return Ok(None);
        };
        // Plain decimal digits only: no sign, no leading zero, no encoding.
        let limit = Some(limit)
            .filter(|text| {
                (1..=20).contains(&text.len())
                    && text.bytes().all(|byte| byte.is_ascii_digit())
                    && !text.starts_with('0')
            })
            .and_then(|text| text.parse::<usize>().ok())
            .filter(|limit| *limit <= max_limit)
            .ok_or_else(|| {
                RequestError::bad_request(format!(
                    "limit must be a whole number from 1 to {max_limit}"
                ))
            })?;
        let after = cursor
            .map(|token| {
                decode_cursor(token).ok_or_else(|| {
                    RequestError::bad_request("cursor is not a next_cursor returned by this API")
                })
            })
            .transpose()?;
        Ok(Some(Self { limit, after }))
    }

    fn selection(&self) -> mount_rs_core::DirectoryPage<'_> {
        mount_rs_core::DirectoryPage {
            after: self.after.as_deref(),
            exclude_prefix: Some(RESERVED_NAME_PREFIX),
            limit: self.limit,
        }
    }
}

impl EntriesPage {
    fn new((mut entries, more): (Vec<mount_rs_core::DirEntry>, bool)) -> Self {
        // Keep temporary uploads private even with a custom page driver.
        entries.retain(|entry| !entry.name.starts_with(RESERVED_NAME_PREFIX));
        let next_cursor = entries
            .last()
            .filter(|_| more)
            .map(|last| encode_cursor(&last.name));
        EntriesPage {
            entries,
            next_cursor,
        }
    }
}

fn encode_cursor(name: &str) -> String {
    use fmt::Write as _;
    let mut token = String::with_capacity(CURSOR_PREFIX.len() + 2 * name.len());
    token.push_str(CURSOR_PREFIX);
    for byte in name.bytes() {
        let _ = write!(token, "{byte:02x}");
    }
    token
}

/// The name a continuation token stands for, or `None` for anything that
/// `encode_cursor` could not have produced.
fn decode_cursor(token: &str) -> Option<String> {
    if token.len() > MAX_CURSOR_BYTES {
        return None;
    }
    let digits = token.strip_prefix(CURSOR_PREFIX)?.as_bytes();
    if digits.is_empty() || digits.len() % 2 != 0 {
        return None;
    }
    let nibble = |digit: u8| match digit {
        b'0'..=b'9' => Some(digit - b'0'),
        b'a'..=b'f' => Some(digit - b'a' + 10),
        _ => None,
    };
    let name = digits
        .chunks_exact(2)
        .map(|pair| Some(nibble(pair[0])? << 4 | nibble(pair[1])?))
        .collect::<Option<Vec<u8>>>()?;
    String::from_utf8(name).ok()
}

// Bound compression work across all drives without occupying async executor threads.
static LISTING_ENCODERS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);

fn encoding_quality(value: &str) -> Option<u16> {
    let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
    if fraction.len() > 3 || !fraction.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    match whole {
        "0" => Some(fraction.parse::<u16>().unwrap_or(0) * 10u16.pow(3 - fraction.len() as u32)),
        "1" if fraction.bytes().all(|b| b == b'0') => Some(1000),
        _ => None,
    }
}

fn listing_encodings(headers: &hyper::HeaderMap) -> (u16, u16) {
    let mut gzip = None;
    let mut identity = None;
    let mut wildcard = None;
    for header in headers.get_all(header::ACCEPT_ENCODING) {
        let Ok(value) = header.to_str() else { continue };
        for item in value.split(',') {
            let mut parts = item.trim().split(';');
            let name = parts.next().unwrap_or("").trim();
            let mut quality = 1000;
            let mut seen_quality = false;
            for parameter in parts {
                let Some((key, value)) = parameter.trim().split_once('=') else {
                    quality = 0;
                    break;
                };
                if !key.trim().eq_ignore_ascii_case("q") || seen_quality {
                    quality = 0;
                    break;
                }
                seen_quality = true;
                quality = encoding_quality(value.trim()).unwrap_or(0);
            }
            let slot = if name.eq_ignore_ascii_case("gzip") {
                &mut gzip
            } else if name.eq_ignore_ascii_case("identity") {
                &mut identity
            } else if name == "*" {
                &mut wildcard
            } else {
                continue;
            };
            // Conflicting duplicate preferences resolve conservatively.
            *slot = Some(slot.map_or(quality, |old: u16| old.min(quality)));
        }
    }
    (
        gzip.or(wildcard).unwrap_or(0),
        identity.unwrap_or(if wildcard == Some(0) { 0 } else { 1000 }),
    )
}

async fn entries_response(
    payload: Vec<u8>,
    headers: &hyper::HeaderMap,
    head: bool,
) -> Result<Response<HttpBody>, RequestError> {
    let (gzip, identity) = listing_encodings(headers);
    if gzip == 0 && identity == 0 {
        let mut response = error_response(RequestError::not_acceptable());
        response.headers_mut().insert(
            header::VARY,
            header::HeaderValue::from_static("Accept-Encoding"),
        );
        return Ok(response);
    }
    let use_gzip = gzip > 0 && gzip >= identity && (payload.len() >= 1024 || identity == 0);
    let bytes = if use_gzip {
        let permit = LISTING_ENCODERS
            .acquire()
            .await
            .map_err(|_| RequestError::Fs(FsError::backend("listing encoder unavailable")))?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let mut encoder =
                flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
            encoder.write_all(&payload)?;
            encoder.finish()
        })
        .await
        .map_err(|_| RequestError::Fs(FsError::backend("listing encoder failed")))?
        .map_err(|_| RequestError::Fs(FsError::backend("listing compression failed")))?
    } else {
        payload
    };
    let mut response = json_response(StatusCode::OK, Bytes::from(bytes), head);
    response.headers_mut().insert(
        header::VARY,
        header::HeaderValue::from_static("Accept-Encoding"),
    );
    if use_gzip {
        response.headers_mut().insert(
            header::CONTENT_ENCODING,
            header::HeaderValue::from_static("gzip"),
        );
    }
    Ok(response)
}

fn directory_listing_error(error: FsError) -> RequestError {
    if error.code == ErrorCode::Eoverflow {
        RequestError::response_too_large()
    } else {
        RequestError::Fs(error)
    }
}

async fn handle_operation(
    method: Method,
    body: HttpBody,
    drive: &DriveConfig,
    operation: String,
    config: &RequestConfig,
    publication: Option<&Publication>,
) -> Result<Response<HttpBody>, RequestError> {
    let (Method::POST, Some(publication)) = (method, publication) else {
        return Err(RequestError::method_not_allowed("POST"));
    };
    match operation.as_str() {
        "mkdir" => {
            let request: MkdirRequest =
                parse_json_body(body, config.max_request_bytes, &config.control).await?;
            let path = validate_virtual_path(&request.path)?;
            let created = publication
                .submit(
                    config,
                    drive.driver.mkdir(
                        &path,
                        MkdirOptions {
                            recursive: request.recursive,
                            // Permission bits only: a client does not get to
                            // set the file type, setuid, setgid or sticky bits.
                            mode: request.mode.map(|mode| mode & 0o777),
                        },
                    ),
                )
                .await?;
            let payload = serde_json::to_vec(&MkdirPayload {
                path: &path,
                created,
            })
            .map_err(|_| RequestError::Fs(FsError::backend("failed to encode mkdir result")))?;
            Ok(json_response(StatusCode::OK, Bytes::from(payload), false))
        }
        "rename" => {
            let request: RenameRequest =
                parse_json_body(body, config.max_request_bytes, &config.control).await?;
            let from = validate_virtual_path(&request.from)?;
            let to = validate_virtual_path(&request.to)?;
            publication
                .submit(config, drive.driver.rename(&from, &to))
                .await?;
            Ok(json_response(
                StatusCode::OK,
                Bytes::from_static(br#"{"ok":true}"#),
                false,
            ))
        }
        "truncate" => {
            let request: TruncateRequest =
                parse_json_body(body, config.max_request_bytes, &config.control).await?;
            let path = validate_virtual_path(&request.path)?;
            publication
                .submit(config, drive.driver.truncate(&path, request.length))
                .await?;
            Ok(json_response(
                StatusCode::OK,
                Bytes::from_static(br#"{"ok":true}"#),
                false,
            ))
        }
        "sync" => {
            let bytes =
                read_limited_body(body, config.max_request_bytes, 0, &config.control).await?;
            if !bytes.is_empty() {
                return Err(RequestError::bad_request(
                    "sync does not accept a request body",
                ));
            }
            publication.submit(config, drive.driver.syncfs()).await?;
            Ok(empty_response(StatusCode::NO_CONTENT))
        }
        _ => Err(RequestError::not_found()),
    }
}

async fn next_request_frame(
    body: &mut HttpBody,
    shutdown: &Notify,
    closing: &AtomicUsize,
) -> Result<Option<Frame<Bytes>>, RequestError> {
    // notify_waiters reaches futures created before shutdown even
    // when the first poll of the body triggers it. Only join the
    // shared notification queue if the frame actually needs to wait.
    let notified = shutdown.notified();
    tokio::pin!(notified);
    std::future::poll_fn(|cx| {
        if closing.load(Ordering::Acquire) != 0 {
            return Poll::Ready(Err(RequestError::server_closing()));
        }
        let Poll::Ready(frame) = Pin::new(&mut *body).poll_frame(cx) else {
            return notified
                .as_mut()
                .poll(cx)
                .map(|()| Err(RequestError::server_closing()));
        };
        Poll::Ready(match frame {
            _ if closing.load(Ordering::Acquire) != 0 => Err(RequestError::server_closing()),
            None => Ok(None),
            Some(Ok(frame)) => Ok(Some(frame)),
            Some(Err(_)) => Err(RequestError::Client {
                status: StatusCode::BAD_REQUEST,
                code: ErrorCode::Eio.as_str(),
                message: "request body read failed".to_owned(),
                close: true,
                content_range: None,
                allow: None,
                authenticate: false,
            }),
        })
    })
    .await
}

async fn parse_json_body<T: for<'de> Deserialize<'de>>(
    body: HttpBody,
    max_request_bytes: usize,
    control: &RuntimeControl,
) -> Result<T, RequestError> {
    let bytes = read_limited_body(body, max_request_bytes, 0, control).await?;
    serde_json::from_slice(&bytes).map_err(|_| RequestError::bad_request("invalid JSON request"))
}

async fn read_limited_body(
    mut body: HttpBody,
    max_request_bytes: usize,
    expected_bytes: usize,
    control: &RuntimeControl,
) -> Result<Vec<u8>, RequestError> {
    let mut bytes = Vec::with_capacity(expected_bytes.min(max_request_bytes));
    while let Some(frame) =
        next_request_frame(&mut body, &control.shutdown, &control.closing).await?
    {
        let Ok(data) = frame.into_data() else {
            continue;
        };
        if bytes.len().saturating_add(data.len()) > max_request_bytes {
            drop(bytes);
            discard_body(body, control).await;
            return Err(RequestError::body_too_large());
        }
        bytes.extend_from_slice(&data);
    }
    Ok(bytes)
}

/// The most of a refused request's body read and dropped before replying.
const DISCARD_BODY_BYTES: usize = 64 << 20;
/// The longest a refused request's body is read and dropped before replying.
const DISCARD_BODY_TIME: Duration = Duration::from_secs(5);

/// Answer a request without using its body, after reading the body out.
async fn refuse(
    body: HttpBody,
    error: RequestError,
    control: &RuntimeControl,
) -> Response<HttpBody> {
    discard_body(body, control).await;
    error_response(error)
}

/// Read and drop what is left of a request body, within byte and time
/// limits, so a refusal reaches the client.
///
/// A client that sends its whole body before reading the reply (Node's
/// `fetch`, Python's `http.client`) gets a connection reset under its write
/// if the server replies and closes with body bytes unread, and never sees
/// the reply. Past the limits the connection is closed anyway.
async fn discard_body(mut body: HttpBody, control: &RuntimeControl) {
    if body.is_end_stream() {
        return;
    }
    let drain = async {
        let mut read = 0_usize;
        while read < DISCARD_BODY_BYTES {
            match next_request_frame(&mut body, &control.shutdown, &control.closing).await {
                Ok(Some(frame)) => {
                    read = read.saturating_add(frame.data_ref().map_or(0, Bytes::len));
                }
                Ok(None) | Err(_) => return,
            }
        }
    };
    let _ = tokio::time::timeout(DISCARD_BODY_TIME, drain).await;
}

fn parse_route(raw_path: &str) -> Result<Route<'_>, RequestError> {
    let segments = decode_uri_segments(raw_path)?;
    match segments.as_slice() {
        [health] if health == "healthz" => Ok(Route::Health { readiness: false }),
        [ready] if ready == "readyz" => Ok(Route::Health { readiness: true }),
        [version, drives] if version == "v1" && drives == "drives" => Ok(Route::Discovery),
        [version, drives, drive, kind, rest @ ..]
            if version == "v1" && drives == "drives" && kind == "fs" =>
        {
            Ok(Route::File {
                drive: drive.clone(),
                path: path_from_segments(rest),
            })
        }
        [version, drives, drive, kind, rest @ ..]
            if version == "v1" && drives == "drives" && kind == "entries" =>
        {
            Ok(Route::Entries {
                drive: drive.clone(),
                path: path_from_segments(rest),
            })
        }
        [version, drives, drive, kind, rest @ ..]
            if version == "v1"
                && drives == "drives"
                && matches!(kind.as_ref(), "stat" | "lstat" | "statfs" | "readlink") =>
        {
            Ok(Route::Metadata {
                drive: drive.clone(),
                path: path_from_segments(rest),
                kind: kind.to_string(),
            })
        }
        // An operation that does not exist is no route: it answers 404
        // before the token is looked at, as any other unknown path does.
        [version, drives, drive, kind, operation]
            if version == "v1"
                && drives == "drives"
                && kind == "ops"
                && matches!(operation.as_ref(), "mkdir" | "rename" | "truncate" | "sync") =>
        {
            Ok(Route::Operation {
                drive: drive.clone(),
                operation: operation.to_string(),
            })
        }
        _ => Err(RequestError::not_found()),
    }
}

fn decode_uri_segments(raw_path: &str) -> Result<Vec<Cow<'_, str>>, RequestError> {
    let path = raw_path
        .strip_prefix('/')
        .ok_or_else(|| RequestError::bad_request("request path must be absolute"))?;
    // A trailing slash is optional. Keep unescaped segments borrowed for
    // both routing and access logging, including the drive lookup.
    let mut segments = Vec::with_capacity(6);
    for raw_segment in path.split_terminator('/') {
        if raw_segment.is_empty() {
            return Err(RequestError::bad_request(
                "empty path segment is not allowed",
            ));
        }
        let segment = percent_decode_str(raw_segment)
            .decode_utf8()
            .map_err(|_| RequestError::bad_request("request path is not valid UTF-8"))?;
        if segment.starts_with(RESERVED_NAME_PREFIX) {
            return Err(RequestError::reserved_name());
        }
        if segment == "."
            || segment == ".."
            || segment.contains('/')
            || segment.contains('\\')
            || segment.contains('\0')
        {
            return Err(RequestError::bad_request(
                "path traversal and encoded separators are not allowed",
            ));
        }
        segments.push(segment);
    }
    Ok(segments)
}

fn path_from_segments(segments: &[Cow<'_, str>]) -> String {
    if segments.is_empty() {
        return "/".to_owned();
    }
    let mut path = String::with_capacity(segments.iter().map(|segment| 1 + segment.len()).sum());
    for segment in segments {
        path.push('/');
        path.push_str(segment);
    }
    path
}

fn validate_virtual_path(path: &str) -> Result<String, RequestError> {
    if !path.starts_with('/') || path.contains('\0') || path.contains('\\') {
        return Err(RequestError::bad_request(
            "filesystem path must be absolute and use slash separators",
        ));
    }
    for piece in path[1..].split_terminator('/') {
        if piece.is_empty() {
            return Err(RequestError::bad_request(
                "empty path segment is not allowed",
            ));
        }
        if piece == "." || piece == ".." {
            return Err(RequestError::bad_request("path traversal is not allowed"));
        }
        if piece.starts_with(RESERVED_NAME_PREFIX) {
            return Err(RequestError::reserved_name());
        }
    }
    Ok(if path == "/" {
        path
    } else {
        path.trim_end_matches('/')
    }
    .to_owned())
}

// Clients can reconnect just before the runtime observes their old
// sockets closing. Only a multi-loop listener waits for a handover.
// Each loop holds at most its own accepted socket, with no task or
// HTTP parsing until it gets a slot. Reuse the shutdown notification
// registered before accept so closing the server also cancels this wait.
async fn connection_slot(
    permits: &Arc<Semaphore>,
    concurrent: bool,
    request_timeout: Duration,
    shutdown: impl Future<Output = ()>,
) -> Option<OwnedSemaphorePermit> {
    if let Ok(permit) = Arc::clone(permits).try_acquire_owned() {
        return Some(permit);
    }
    if !concurrent {
        return None;
    }
    let wait = Arc::clone(permits).acquire_owned();
    tokio::select! {
        biased;
        _ = shutdown => None,
        permit = tokio::time::timeout(request_timeout.min(CONNECTION_HANDOVER), wait) => {
            permit.ok()?.ok()
        }
    }
}

/// Keep an accept loop runnable even when all the runtime workers are
/// handling requests. It uses the same listener, runtime and semaphore.
/// No blocking pool slot is held through the server's lifetime.
fn independent_accept(
    accept: impl std::future::Future<Output = ()> + Send + 'static,
) -> std::io::Result<impl std::future::Future<Output = ()> + Send + 'static> {
    let runtime = tokio::runtime::Handle::current();
    let (cancel, cancelled) = tokio::sync::oneshot::channel::<()>();
    let (done, stopped) = tokio::sync::oneshot::channel();
    std::thread::Builder::new()
        .name("mount-rs-http-accept".into())
        .spawn(move || {
            runtime.block_on(async move {
                tokio::select! {
                    biased;
                    _ = cancelled => {}
                    _ = accept => {}
                }
            });
            let _ = done.send(());
        })?;
    Ok(async move {
        // Aborting an unadopted listener must also stop this loop.
        let _cancel_on_drop = cancel;
        stopped.await.expect("HTTP accept thread panicked");
    })
}

/// Accept failures that say nothing about the listener: the caller that
/// was being accepted went away. These are retried at once.
fn retry_accept(kind: std::io::ErrorKind) -> bool {
    use std::io::ErrorKind;
    matches!(
        kind,
        ErrorKind::Interrupted | ErrorKind::ConnectionAborted | ErrorKind::ConnectionReset
    )
}

/// Wait for the next connection, outliving failed accepts.
///
/// An accept fails for reasons that pass: the process is briefly out of file
/// descriptors, or a client gave up before it was accepted. Ending the
/// listener on one of those leaves a process that looks alive and never
/// answers again. Each other failure is reported, and the pause (10 ms,
/// doubling to 1 s) keeps a persistent one from spinning.
async fn accept_next<T, F, Fut>(mut accept: F, mut failed: impl FnMut(&std::io::Error)) -> T
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = std::io::Result<T>>,
{
    let mut pause = Duration::from_millis(10);
    loop {
        match accept().await {
            Ok(accepted) => return accepted,
            Err(error) if retry_accept(error.kind()) => {}
            Err(error) => {
                failed(&error);
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(Duration::from_secs(1));
            }
        }
    }
}

fn authorized(headers: &hyper::HeaderMap, drive: &DriveConfig) -> bool {
    bearer_token(headers).is_some_and(|token| drive.token_matches(token))
}

fn bearer_token(headers: &hyper::HeaderMap) -> Option<&str> {
    let value = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    // The scheme name is case-insensitive (RFC 9110 section 11.1).
    let (scheme, token) = value.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return None;
    }
    let token = token.trim_start_matches(' ');
    if token.is_empty() || token.bytes().any(|byte| byte.is_ascii_whitespace()) {
        return None;
    }
    Some(token)
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    let mut difference = left.len() ^ right.len();
    for index in 0..left.len().max(right.len()) {
        difference |= usize::from(left.get(index).copied().unwrap_or(0))
            ^ usize::from(right.get(index).copied().unwrap_or(0));
    }
    difference == 0
}

fn content_length_exceeds(headers: &hyper::HeaderMap, limit: u64) -> bool {
    declared_length(headers).is_some_and(|length| length > limit)
}

fn declared_length(headers: &hyper::HeaderMap) -> Option<u64> {
    headers
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
}

/// Whether a request replaces a file with its body: `PUT /v1/drives/{id}/fs/...`.
pub fn is_file_upload(method: &Method, path: &str) -> bool {
    method == Method::PUT
        && path
            .strip_prefix("/v1/drives/")
            .and_then(|rest| rest.split_once('/'))
            .is_some_and(|(_, rest)| rest == "fs" || rest.starts_with("fs/"))
}

/// Whether a request is a file upload that may be streamed rather than held
/// in memory: one that declares more than `max_request_bytes`, or no length.
pub fn streams_upload<B>(request: &Request<B>, max_request_bytes: usize) -> bool {
    is_file_upload(request.method(), request.uri().path())
        && declared_length(request.headers()).is_none_or(|length| length > max_request_bytes as u64)
}

fn body_limit(method: &Method, path: &str, config: &RequestConfig) -> u64 {
    if is_file_upload(method, path) {
        config.max_upload_bytes
    } else {
        config.max_request_bytes as u64
    }
}

fn positive_duration(duration: Duration) -> Duration {
    if duration.is_zero() {
        Duration::from_millis(1)
    } else {
        duration
    }
}

fn validate_bind_host(host: &str) -> Result<(), HttpServerError> {
    let normalized = unbracket_host(host).ok_or_else(|| HttpServerError::InsecureBind {
        host: host.to_owned(),
    })?;
    let is_loopback = normalized.eq_ignore_ascii_case("localhost")
        || normalized
            .parse::<IpAddr>()
            .is_ok_and(|address| address.is_loopback());
    if is_loopback {
        Ok(())
    } else {
        Err(HttpServerError::InsecureBind {
            host: host.to_owned(),
        })
    }
}

fn parse_range(value: &str, size: u64) -> Result<ByteRange, ()> {
    let Some(spec) = value.strip_prefix("bytes=") else {
        return Err(());
    };
    if spec.contains(',') {
        return Err(());
    }
    let Some((start, end)) = spec.split_once('-') else {
        return Err(());
    };
    if size == 0 {
        return Err(());
    }
    if start.is_empty() {
        let suffix = end.parse::<u64>().map_err(|_| ())?;
        if suffix == 0 {
            return Err(());
        }
        let length = suffix.min(size);
        return Ok(ByteRange {
            start: size - length,
            length,
        });
    }
    let start = start.parse::<u64>().map_err(|_| ())?;
    if start >= size {
        return Err(());
    }
    let end = if end.is_empty() {
        size - 1
    } else {
        end.parse::<u64>().map_err(|_| ())?.min(size - 1)
    };
    if end < start {
        return Err(());
    }
    Ok(ByteRange {
        start,
        length: end - start + 1,
    })
}

fn error_response(error: RequestError) -> Response<HttpBody> {
    let mut retry_after = false;
    let (status, code, message, close, content_range, allow, authenticate) = match error {
        RequestError::Fs(error) => (
            {
                retry_after = matches!(error.code, ErrorCode::Eagain | ErrorCode::Ebusy);
                status_for_error(error.code)
            },
            error.code.as_str(),
            error.code.description().to_owned(),
            false,
            None,
            None,
            false,
        ),
        RequestError::Client {
            status,
            code,
            message,
            close,
            content_range,
            allow,
            authenticate,
        } => (
            status,
            code,
            message,
            close,
            content_range,
            allow,
            authenticate,
        ),
    };
    let body = serde_json::to_vec(&ErrorEnvelope {
        error: ErrorDetail {
            code: code.to_owned(),
            message,
        },
    })
    .unwrap_or_else(|_| b"{\"error\":{\"code\":\"EIO\",\"message\":\"internal error\"}}".to_vec());
    let mut builder = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CONTENT_LENGTH, body.len().to_string());
    if close {
        builder = builder.header(header::CONNECTION, "close");
    }
    if let Some(content_range) = content_range {
        builder = builder.header(header::CONTENT_RANGE, content_range);
    }
    if let Some(allow) = allow {
        builder = builder.header(header::ALLOW, allow);
    }
    if authenticate {
        builder = builder.header(header::WWW_AUTHENTICATE, "Bearer");
    }
    if retry_after {
        builder = builder.header(header::RETRY_AFTER, "1");
    }
    builder
        .body(full_body(Bytes::from(body)))
        .unwrap_or_else(|_| Response::new(full_body(Bytes::new())))
}

/// The HTTP status for a filesystem error. A condition the client caused
/// or can correct is a 4xx; one only the server or its storage can clear is
/// a 5xx, and only an error with no better description is a 500.
fn status_for_error(code: ErrorCode) -> StatusCode {
    match code {
        ErrorCode::Enoent | ErrorCode::Enotdir => StatusCode::NOT_FOUND,
        ErrorCode::Eexist | ErrorCode::Enotempty | ErrorCode::Eisdir => StatusCode::CONFLICT,
        ErrorCode::Einval
        | ErrorCode::Eloop
        | ErrorCode::Exdev
        | ErrorCode::Emlink
        | ErrorCode::Enxio => StatusCode::BAD_REQUEST,
        ErrorCode::Eacces | ErrorCode::Eperm | ErrorCode::Erofs => StatusCode::FORBIDDEN,
        // A drive that failed closed answers ESTALE for everything, and a
        // drive being shut down EBADF: the files are not gone, the drive is
        // unavailable.
        ErrorCode::Estale | ErrorCode::Ebadf | ErrorCode::Eagain | ErrorCode::Ebusy => {
            StatusCode::SERVICE_UNAVAILABLE
        }
        ErrorCode::Enospc | ErrorCode::Edquot => StatusCode::INSUFFICIENT_STORAGE,
        ErrorCode::Efbig | ErrorCode::Eoverflow => StatusCode::PAYLOAD_TOO_LARGE,
        ErrorCode::Enametoolong => StatusCode::URI_TOO_LONG,
        ErrorCode::Enotsup | ErrorCode::Enosys => StatusCode::NOT_IMPLEMENTED,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

fn json_response(status: StatusCode, bytes: Bytes, head: bool) -> Response<HttpBody> {
    let length = bytes.len();
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CONTENT_LENGTH, length.to_string())
        .body(if head {
            head_body(length as u64)
        } else {
            full_body(bytes)
        })
        .unwrap_or_else(|_| Response::new(full_body(Bytes::new())))
}

fn health_json_response(status: StatusCode, bytes: Bytes, head: bool) -> Response<HttpBody> {
    let mut response = json_response(status, bytes, head);
    let headers = response.headers_mut();
    headers.insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        header::HeaderValue::from_static("nosniff"),
    );
    response
}

fn empty_response(status: StatusCode) -> Response<HttpBody> {
    Response::builder()
        .status(status)
        .header(header::CONTENT_LENGTH, "0")
        .body(full_body(Bytes::new()))
        .unwrap_or_else(|_| Response::new(full_body(Bytes::new())))
}

fn full_body(bytes: Bytes) -> HttpBody {
    Full::new(bytes)
        .map_err(|never| -> BoxError { match never {} })
        .boxed_unsync()
}

/// A body which emits no bytes but preserves the representation length for a
/// HEAD response.  Hyper uses the body size hint when constructing the wire
/// headers, while the empty stream keeps HEAD from transferring the payload.
struct HeadBody {
    length: u64,
}

impl HttpBodyTrait for HeadBody {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        Poll::Ready(None)
    }

    fn size_hint(&self) -> SizeHint {
        let mut hint = SizeHint::new();
        hint.set_exact(self.length);
        hint
    }
}

fn head_body(length: u64) -> HttpBody {
    HeadBody { length }.boxed_unsync()
}

// Data, errors and EOF share one ordered queue. A separate error channel can
// close between polling an empty data queue and polling that second channel,
// incorrectly reporting EOF while the final data frame is already queued.
struct OrderedResponseBody {
    receiver: tokio::sync::mpsc::Receiver<Result<Bytes, BoxError>>,
}
impl HttpBodyTrait for OrderedResponseBody {
    type Data = Bytes;
    type Error = BoxError;
    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
        self.get_mut()
            .receiver
            .poll_recv(cx)
            .map(|item| item.map(|result| result.map(Frame::data)))
    }
}

// A ready frame needs no registration on the server-wide shutdown queue.
// Construct Notified before checking the flag: notify_waiters also reaches
// futures created but not yet polled. A send already monitors the receiver,
// while a driver read needs its own disconnect notification.
async fn download_step<F: Future>(
    control: &RuntimeControl,
    watch_receiver: Option<&tokio::sync::mpsc::Sender<Result<Bytes, BoxError>>>,
    work: F,
) -> Option<F::Output> {
    let shutdown = control.shutdown.notified();
    let disconnected = async {
        match watch_receiver {
            Some(sender) => sender.closed().await,
            None => std::future::pending().await,
        }
    };
    tokio::pin!(shutdown, disconnected, work);
    std::future::poll_fn(|cx| {
        if control.closing.load(Ordering::Acquire) != 0
            || watch_receiver.is_some_and(|s| s.is_closed())
        {
            return Poll::Ready(None);
        }
        if let Poll::Ready(output) = work.as_mut().poll(cx) {
            return Poll::Ready(Some(output));
        }
        if shutdown.as_mut().poll(cx).is_ready() || disconnected.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        Poll::Pending
    })
    .await
}

/// Errors go through the same bounded queue as data. A client can stop
/// reading just before an error as easily as before another data frame.
async fn send_response_frame(
    sender: &tokio::sync::mpsc::Sender<Result<Bytes, BoxError>>,
    frame: Result<Bytes, BoxError>,
    control: &RuntimeControl,
    timeout: Duration,
    kill: Option<&ConnectionKill>,
) -> bool {
    let send = tokio::time::timeout(timeout, sender.send(frame));
    match download_step(control, None, send).await {
        None => false,
        Some(Ok(sent)) => sent.is_ok(),
        Some(Err(_)) => {
            if let Some(kill) = kill {
                kill.0.notify_one();
            }
            false
        }
    }
}

fn stream_file(
    mut close_guard: FileCloseGuard,
    start: u64,
    length: u64,
    chunk_size: usize,
    progress_timeout: Duration,
    kill: Option<ConnectionKill>,
    control: RuntimeControl,
) -> HttpBody {
    let (sender, receiver) = tokio::sync::mpsc::channel(2);
    let body = OrderedResponseBody { receiver };
    let task = TaskGuard::new(
        Arc::clone(&control.background_tasks),
        Arc::clone(&control.drained),
    );
    tokio::spawn(async move {
        let _task = task;
        let handle = close_guard.handle();
        let end = start.saturating_add(length);
        let mut position = start;
        // Small ranges should not reserve an entire streaming chunk. Keep the
        // configured bound for large responses and avoid allocating for EOF.
        let buffer_size = chunk_size.max(1) as u64;
        let mut buffer = Vec::new();
        let mut failure: Option<BoxError> = None;
        let mut last = None;
        while position < end {
            if sender.is_closed() || control.closing.load(Ordering::Acquire) != 0 {
                break;
            }
            let wanted = (end - position).min(buffer_size) as usize;
            // Allocate after the previous send. A short tail should
            // retain only its own bytes while we wait for close.
            if buffer.is_empty() || (buffer.len() >= 16 * 1024 && wanted < buffer.len() / 4) {
                buffer = vec![0_u8; wanted];
            }
            let read_result = match download_step(
                &control,
                Some(&sender),
                tokio::time::timeout(
                    progress_timeout,
                    handle.read(&mut buffer[..wanted], Some(position)),
                ),
            )
            .await
            {
                None => break,
                Some(Ok(result)) => result,
                Some(Err(_)) => {
                    // The headers have already gone out. Report a body
                    // error instead of letting a truncated GET look complete.
                    failure = Some(Box::new(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "HTTP file read timed out",
                    )));
                    break;
                }
            };
            match read_result {
                Ok(0) => {
                    failure = Some(Box::new(
                        FsError::new(ErrorCode::Eio)
                            .with_syscall("read")
                            .with_message("short HTTP response body"),
                    ));
                    break;
                }
                Ok(count) if count <= wanted => {
                    position += count as u64;
                    // Hand off the final buffer, including the common
                    // single-read GET, without allocating a second copy.
                    if position == end {
                        buffer.truncate(count);
                        last = Some(Bytes::from(std::mem::take(&mut buffer)));
                        break;
                    }
                    // Pass a full allocation to the socket. A short
                    // driver read must not keep a mostly empty chunk
                    // alive in every queue slot.
                    let frame = if count == buffer.len() {
                        Bytes::from(std::mem::take(&mut buffer))
                    } else {
                        Bytes::copy_from_slice(&buffer[..count])
                    };
                    if !send_response_frame(
                        &sender,
                        Ok(frame),
                        &control,
                        progress_timeout,
                        kill.as_ref(),
                    )
                    .await
                    {
                        break;
                    }
                }
                Ok(_) => {
                    failure = Some(Box::new(
                        FsError::new(ErrorCode::Eio)
                            .with_syscall("read")
                            .with_message("driver returned more bytes than requested"),
                    ));
                    break;
                }
                Err(error) => {
                    failure = Some(Box::new(error));
                    break;
                }
            }
        }
        drop(buffer);
        drop(handle);
        if let Some(chunk) = last {
            // A client may finish as soon as it sees Content-Length bytes.
            // Backpressure a successful GET on its close, including a
            // snapshot save, so that the client cannot outrun the driver.
            let close = close_guard.close();
            tokio::pin!(close);
            let result = tokio::time::timeout(progress_timeout, &mut close).await;
            let timed_out = result.is_err();
            let frame: Result<_, BoxError> = match result {
                Ok(Ok(())) => Ok(chunk),
                Ok(Err(error)) => Err(Box::new(error)),
                Err(_) => {
                    drop(chunk);
                    Err(Box::new(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "HTTP file close timed out",
                    )))
                }
            };
            send_response_frame(&sender, frame, &control, progress_timeout, kill.as_ref()).await;
            drop(sender);
            if timed_out {
                // Cancellation may lose a pending save. Drain the original
                // close under the same slot even after the response fails.
                let _ = close.await;
            }
            return;
        }
        if let Some(error) = failure {
            // A slow close must not hide the read failure from the client.
            send_response_frame(
                &sender,
                Err(error),
                &control,
                progress_timeout,
                kill.as_ref(),
            )
            .await;
        }
        drop(sender);
        let _ = close_guard.close().await;
    });
    body.boxed_unsync()
}

fn bind_listener(address: SocketAddr, capacity: usize) -> std::io::Result<TcpListener> {
    // A burst of reconnects can overflow the default 128 pending sockets
    // long before the server reaches its active connection limit. Ask for
    // room for a burst up to that limit. The OS may cap this further.
    let socket = if address.is_ipv4() {
        TcpSocket::new_v4()?
    } else {
        TcpSocket::new_v6()?
    };
    // Match TcpListener::bind. On Windows SO_REUSEADDR permits another
    // process to bind to a port that is already serving connections.
    #[cfg(not(windows))]
    socket.set_reuseaddr(true)?;
    socket.bind(address)?;
    socket.listen(capacity.clamp(MIN_LISTEN_BACKLOG, MAX_LISTEN_BACKLOG) as u32)
}

async fn socket_address(host: &str, port: u16) -> Result<SocketAddr, std::io::Error> {
    let host = unbracket_host(host).ok_or_else(|| {
        std::io::Error::new(std::io::ErrorKind::InvalidInput, "malformed bracketed host")
    })?;
    if let Ok(address) = host.parse::<IpAddr>() {
        return Ok(SocketAddr::new(address, port));
    }
    if host.eq_ignore_ascii_case("localhost") {
        return Ok(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port));
    }
    if host.is_empty() {
        return Ok(SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), port));
    }
    tokio::net::lookup_host((host, port))
        .await?
        .next()
        .ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::AddrNotAvailable,
                format!("host {host} did not resolve to an address"),
            )
        })
}

fn unbracket_host(host: &str) -> Option<&str> {
    match (host.starts_with('['), host.ends_with(']')) {
        (true, true) if host.len() > 2 => Some(&host[1..host.len() - 1]),
        (false, false) if !host.contains(['[', ']']) => Some(host),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn large_http1_headers_and_body_preserve_a_pipelined_get() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut registry = DriveRegistry::new();
        registry
            .register(
                DriveConfig::new("files", Arc::new(MemoryFs::empty()), "test-secret-value")
                    .unwrap(),
            )
            .unwrap();
        let server = HttpServer::start(registry, HttpServerOptions::default())
            .await
            .unwrap();
        let payload = "0123abc".repeat(19_003);
        let route = "/v1/drives/files/fs/stream";
        let auth = "Host: localhost\r\nAuthorization: Bearer test-secret-value\r\n";
        // The headers alone span several reads, including on a warm connection.
        let field = "z".repeat(24 * 1024);
        for chunked in [false, true] {
            let mut sock = tokio::net::TcpStream::connect(("127.0.0.1", server.port()))
                .await
                .unwrap();
            let body = if chunked {
                let (left, right) = payload.split_at(65_537);
                format!(
                    "Transfer-Encoding: chunked\r\n\r\n{:x}\r\n{left}\r\n{:x}\r\n{right}\r\n0\r\n\r\n",
                    left.len(),
                    right.len()
                )
            } else {
                format!("Content-Length: {}\r\n\r\n{payload}", payload.len())
            };
            let requests = format!(
                "PUT {route} HTTP/1.1\r\n{auth}X-Request-Id: put.id\r\nX-A: {field}\r\nX-B: {field}\r\nX-C: {field}\r\n{body}GET {route} HTTP/1.1\r\n{auth}X-Request-Id: get.id\r\nConnection: close\r\n\r\n"
            );
            let mut reply = String::new();
            tokio::time::timeout(Duration::from_secs(10), async {
                sock.write_all(requests.as_bytes()).await.unwrap();
                sock.read_to_string(&mut reply).await.unwrap();
            })
            .await
            .unwrap();
            assert_eq!(reply.matches("HTTP/1.1 200 ").count(), 2);
            let (put, get) = reply
                .split_once("HTTP/1.1 200 ")
                .unwrap()
                .1
                .split_once("HTTP/1.1 200 ")
                .unwrap();
            assert!(put.contains("x-request-id: put.id\r\n"));
            assert!(get.contains("x-request-id: get.id\r\n"));
            assert_eq!(get.split_once("\r\n\r\n").unwrap().1, payload);
        }
        server.close().await.unwrap();
    }

    #[tokio::test]
    async fn shutdown_during_the_first_body_poll_stops_ready_and_pending_uploads() {
        struct Closing {
            closing: Arc<AtomicUsize>,
            shutdown: Arc<Notify>,
            ready: bool,
        }

        impl HttpBodyTrait for Closing {
            type Data = Bytes;
            type Error = BoxError;

            fn poll_frame(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
                assert_eq!(
                    self.closing.swap(1, Ordering::AcqRel),
                    0,
                    "polled after shutdown"
                );
                self.shutdown.notify_waiters();
                if self.ready {
                    Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(b"last")))))
                } else {
                    Poll::Pending
                }
            }
        }

        for ready in [true, false] {
            let closing = Arc::new(AtomicUsize::new(0));
            let shutdown = Arc::new(Notify::new());
            let mut body = Closing {
                closing: closing.clone(),
                shutdown: shutdown.clone(),
                ready,
            }
            .boxed_unsync();
            let result = tokio::time::timeout(
                Duration::from_secs(2),
                next_request_frame(&mut body, &shutdown, &closing),
            )
            .await
            .expect("shutdown notification lost during first poll");
            assert!(
                matches!(
                    result,
                    Err(RequestError::Client {
                        status: StatusCode::SERVICE_UNAVAILABLE,
                        close: true,
                        ..
                    })
                ),
                "body frame escaped shutdown"
            );
            assert_eq!(closing.load(Ordering::Acquire), 1);
        }
    }

    #[tokio::test]
    async fn pinned_body_disconnect_drops_all_unsent_blocks() {
        let first = Arc::new(vec![1u8; 4]);
        let last = Arc::new(vec![2u8; 3]);
        let body = || {
            let blocks = vec![
                mount_rs_core::storage::SharedBlock(first.clone()),
                mount_rs_core::storage::SharedBlock(last.clone()),
            ];
            CachedBody {
                blocks: blocks.into_iter(),
                remaining: 7,
            }
        };
        drop(body());
        assert_eq!(Arc::strong_count(&first), 1);
        assert_eq!(Arc::strong_count(&last), 1);
        let mut response = body();
        let frame = response
            .frame()
            .await
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap();
        drop(response);
        assert_eq!(Arc::strong_count(&last), 1);
        assert_eq!(Arc::strong_count(&first), 2);
        assert_eq!(frame.as_ptr(), first.as_ptr());
        drop(frame);
        assert_eq!(Arc::strong_count(&first), 1);
    }

    #[tokio::test]
    async fn pinned_body_releases_each_owner_after_its_final_frame() {
        let first = Arc::new(vec![1u8; 4]);
        let last = Arc::new(vec![2u8; 3]);
        let blocks = vec![
            mount_rs_core::storage::SharedBlock(first.clone()),
            mount_rs_core::storage::SharedBlock(last.clone()),
        ];
        let mut response = CachedBody {
            blocks: blocks.into_iter(),
            remaining: 7,
        };
        assert_eq!(response.size_hint().exact(), Some(7));
        let frame = response
            .frame()
            .await
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap();
        assert_eq!(frame.as_ptr(), first.as_ptr());
        assert_eq!(response.size_hint().exact(), Some(3));
        assert_eq!(Arc::strong_count(&first), 2);
        drop(frame);
        assert_eq!(Arc::strong_count(&first), 1);
        let tail = response
            .frame()
            .await
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap();
        assert_eq!(tail.as_ptr(), last.as_ptr());
        assert!(response.is_end_stream());
        assert_eq!(response.size_hint().exact(), Some(0));
        assert!(response.frame().await.is_none());
        drop(response);
        assert_eq!(Arc::strong_count(&last), 2);
        drop(tail);
        assert_eq!(Arc::strong_count(&last), 1);
    }
    use mount_rs_memfs::MemoryFs;

    #[tokio::test]
    async fn overlapping_puts_return_their_own_tags_and_drain_before_a_condition_check() {
        use mount_rs_core::{Capabilities, DirEntry, Result, driver::TaggedFileWriter};
        use std::task::Waker;
        struct Writes {
            base: MemoryFs,
            entered: AtomicUsize,
            published: AtomicUsize,
            lookups: AtomicUsize,
            release: Semaphore,
            overlap: std::sync::atomic::AtomicBool,
        }
        #[async_trait::async_trait]
        impl TaggedFileWriter for Writes {
            fn overlap_replacements(&self) -> bool {
                self.overlap.load(Ordering::SeqCst)
            }
            async fn write_file_tagged(&self, _: &str, data: Vec<u8>) -> Result<String> {
                self.entered.fetch_add(1, Ordering::SeqCst);
                self.release.acquire().await.unwrap().forget();
                self.published.store(usize::from(data[0]), Ordering::SeqCst);
                // Let another publication occur before returning the tag.
                tokio::task::yield_now().await;
                Ok(data[0].to_string())
            }
        }
        #[async_trait::async_trait]
        impl FsDriver for Writes {
            fn capabilities(&self) -> Capabilities {
                self.base.capabilities()
            }
            async fn stat(&self, path: &str) -> Result<Stats> {
                self.base.stat(path).await
            }
            async fn readdir(&self, path: &str) -> Result<Vec<DirEntry>> {
                self.base.readdir(path).await
            }
            async fn open(
                &self,
                path: &str,
                flags: &str,
                mode: u32,
            ) -> Result<Arc<dyn FileHandle>> {
                self.base.open(path, flags, mode).await
            }
            fn write_file_is_atomic(&self) -> bool {
                true
            }
            fn tagged_file_writer(&self) -> Option<&dyn TaggedFileWriter> {
                Some(self)
            }
            async fn stat_with_content_tag(&self, path: &str) -> Result<(Stats, Option<String>)> {
                self.lookups.fetch_add(1, Ordering::SeqCst);
                let value = self.published.load(Ordering::SeqCst);
                Ok((self.stat(path).await?, Some(value.to_string())))
            }
            async fn write_file(&self, _: &str, _: &[u8]) -> Result<()> {
                panic!("an invalidated conditional write was published")
            }
        }
        let server = HttpServer::unbound(DriveRegistry::new(), HttpServerOptions::default());
        let writer = Arc::new(Writes {
            base: MemoryFs::empty(),
            entered: 0.into(),
            published: 0.into(),
            lookups: 0.into(),
            release: Semaphore::new(0),
            overlap: true.into(),
        });
        writer.base.write_file("/file", b"0").await.unwrap();
        let drive = DriveConfig::new("concurrent-tags", writer.clone(), "test-token").unwrap();
        let put = |value: u8, conditional: bool| {
            let mut request = Request::put("/file").header(header::CONTENT_LENGTH, "1");
            if conditional {
                request = request.header(header::IF_MATCH, "\"0\"");
            }
            let (parts, body) = request
                .body(full_body(Bytes::from(vec![value])))
                .unwrap()
                .into_parts();
            let d = &drive;
            let config = &server.state.config;
            Box::pin(async move {
                handle_file(
                    parts,
                    body,
                    d,
                    "/file".into(),
                    config,
                    Some(&Publication::default()),
                )
                .await
            })
        };
        let mut cx = Context::from_waker(Waker::noop());
        let n = REPLACEMENTS_PER_PATH as usize;
        let mut pending: Vec<_> = (1..=n).map(|i| put(i as u8, false)).collect();
        for x in &mut pending {
            assert!(x.as_mut().poll(&mut cx).is_pending());
        }
        assert_eq!(writer.entered.load(Ordering::SeqCst), n);
        let mut check = put(101, true);
        assert!(check.as_mut().poll(&mut cx).is_pending());
        assert_eq!(writer.lookups.load(Ordering::SeqCst), 1);
        let mut later = put(102, false);
        assert!(later.as_mut().poll(&mut cx).is_pending());
        // Let every replacement commit while holding all the replies.
        writer.release.add_permits(n);
        for x in &mut pending {
            assert!(x.as_mut().poll(&mut cx).is_pending());
        }
        assert_eq!(writer.published.load(Ordering::SeqCst), n);
        for (i, mut x) in pending.into_iter().enumerate() {
            assert!(check.as_mut().poll(&mut cx).is_pending());
            assert!(later.as_mut().poll(&mut cx).is_pending());
            let Poll::Ready(Ok(reply)) = x.as_mut().poll(&mut cx) else {
                panic!("expected completed PUT")
            };
            assert_eq!(reply.headers()[header::ETAG], format!("\"{}\"", i + 1));
        }
        assert_eq!(writer.entered.load(Ordering::SeqCst), n);
        assert_eq!(writer.lookups.load(Ordering::SeqCst), 1);
        assert!(matches!(
            check.as_mut().poll(&mut cx),
            Poll::Ready(Err(RequestError::Client {
                status: StatusCode::PRECONDITION_FAILED,
                ..
            }))
        ));
        assert_eq!(writer.lookups.load(Ordering::SeqCst), 2);
        writer.release.add_permits(1);
        assert_eq!(later.await.unwrap().headers()[header::ETAG], "\"102\"");
        // The same writer can report a tag but ask to serialize
        // replacements, for example on a drive with a small quota.
        writer.overlap.store(false, Ordering::SeqCst);
        let mut first = put(103, false);
        assert!(first.as_mut().poll(&mut cx).is_pending());
        let mut abandoned = put(104, false);
        assert!(abandoned.as_mut().poll(&mut cx).is_pending());
        let mut next = put(105, false);
        assert!(next.as_mut().poll(&mut cx).is_pending());
        assert_eq!(writer.entered.load(Ordering::SeqCst), n + 2);
        drop(abandoned);
        writer.release.add_permits(2);
        assert_eq!(first.await.unwrap().headers()[header::ETAG], "\"103\"");
        assert_eq!(next.await.unwrap().headers()[header::ETAG], "\"105\"");
        assert_eq!(writer.entered.load(Ordering::SeqCst), n + 3);
        assert_eq!(writer.lookups.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn colliding_paths_only_share_the_lookup_bucket() {
        let bucket = WriteBucket::default();
        let first = bucket.target("files", "/a");
        let held = first.gate.try_acquire_many(REPLACEMENTS_PER_PATH).unwrap();
        let same = bucket.target("files", "/a");
        assert!(same.gate.try_acquire_many(REPLACEMENTS_PER_PATH).is_err());
        assert!(
            bucket
                .target("files", "/b")
                .gate
                .try_acquire_many(REPLACEMENTS_PER_PATH)
                .is_ok()
        );
        assert!(
            bucket
                .target("other", "/a")
                .gate
                .try_acquire_many(REPLACEMENTS_PER_PATH)
                .is_ok()
        );
        drop(held);
        drop(first);
        assert!(same.gate.try_acquire_many(REPLACEMENTS_PER_PATH).is_ok());
        let weak = Arc::downgrade(&same);
        drop(same);
        assert!(weak.upgrade().is_none());
        let _next = bucket.target("files", "/c");
        assert_eq!(bucket.0.lock_recovered().len(), 1);
    }

    #[tokio::test]
    async fn a_routed_put_releases_the_header_buffer_but_remembers_the_length() {
        // A short header value can share the receive buffer with the
        // URI and body. Check its lifetime inside the first body poll.
        struct EarlyEof(Bytes);
        impl HttpBodyTrait for EarlyEof {
            type Data = Bytes;
            type Error = BoxError;
            fn poll_frame(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
                assert!(self.0.is_unique(), "request still holds the receive buffer");
                Poll::Ready(None)
            }
        }
        let server = HttpServer::unbound(DriveRegistry::new(), HttpServerOptions::default());
        let drive = DriveConfig::new("private", Arc::new(MemoryFs::empty()), "test-token").unwrap();
        let config = &server.state.config;
        for length in [
            Some(3usize),
            Some(16 * 1024 + 1),
            Some(128 * 1024),
            Some(config.max_request_bytes + 1),
            None,
        ] {
            let mut data = vec![b'x'; 64 * 1024];
            data[0] = b'/';
            let data = Bytes::from(data);
            let uri = hyper::Uri::from_maybe_shared(data.slice(..100)).unwrap();
            let extra = header::HeaderValue::from_maybe_shared(data.slice(100..200)).unwrap();
            assert!(!data.is_unique());
            let mut request = Request::put(uri).header("x-extra", extra);
            if let Some(n) = length {
                request = request.header(header::CONTENT_LENGTH, n);
            }
            let (parts, body) = request
                .body(EarlyEof(data).boxed_unsync())
                .unwrap()
                .into_parts();
            let response = handle_file(
                parts,
                body,
                &drive,
                "/file".into(),
                config,
                Some(&Publication::default()),
            )
            .await;
            if length.is_some() {
                assert!(
                    matches!(response,Err(RequestError::Client { status: StatusCode::BAD_REQUEST,ref message,.. }) if message.contains("Content-Length"))
                );
            } else {
                assert_eq!(response.unwrap().status(), StatusCode::OK);
            }
        }
    }

    #[tokio::test]
    async fn complete_upload_frames_reuse_storage_without_holding_a_larger_owner() {
        let server = HttpServer::unbound(
            DriveRegistry::new(),
            HttpServerOptions {
                max_request_bytes: 4096,
                ..HttpServerOptions::default()
            },
        );
        let config = &server.state.config;
        for declared in [None, Some(4096)] {
            let data = Bytes::from(vec![42; 4096]);
            let ptr = data.as_ptr();
            let UploadSource::Whole(bytes) = read_body_or_spill(full_body(data), declared, config)
                .await
                .unwrap()
            else {
                panic!("unexpected spill")
            };
            assert_eq!(bytes.as_ptr(), ptr);
            assert_eq!(bytes.len(), 4096);
        }
        let slice = Bytes::from(vec![9; 64 * 1024]).slice(123..127);
        let UploadSource::Whole(bytes) = read_body_or_spill(full_body(slice), Some(4), config)
            .await
            .unwrap()
        else {
            panic!("unexpected spill")
        };
        assert_eq!(bytes, [9; 4]);
        assert_eq!(bytes.capacity(), 4);

        let (sender, receiver) = tokio::sync::mpsc::channel(2);
        let mut stream = StreamedUpload::new(
            Vec::new(),
            OrderedResponseBody { receiver }.boxed_unsync(),
            Some(4097),
        );
        let first = Bytes::from(vec![21; 4096]);
        let ptr = first.as_ptr();
        sender.try_send(Ok(first)).unwrap();
        sender.try_send(Ok(Bytes::from_static(b"z"))).unwrap();
        drop(sender);
        let piece = stream.next_piece(config).await.unwrap().unwrap();
        assert_eq!(piece.as_ptr(), ptr);
        assert_eq!(piece.len(), 4096);
        assert_eq!(stream.next_piece(config).await.unwrap().unwrap(), b"z");
        assert!(stream.next_piece(config).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn upload_releases_the_frame_before_waiting_for_eof_or_late_error() {
        let server = HttpServer::unbound(DriveRegistry::new(), HttpServerOptions::default());
        let config = &server.state.config;
        let (sender, receiver) = tokio::sync::mpsc::channel(1);
        let backing = Bytes::from(vec![7; 64 * 1024]);
        sender.try_send(Ok(backing.slice(200..204))).unwrap();
        let upload = read_body_or_spill(
            OrderedResponseBody { receiver }.boxed_unsync(),
            Some(4),
            config,
        );
        tokio::pin!(upload);
        assert!(
            std::future::poll_fn(|cx| Poll::Ready(upload.as_mut().poll(cx).is_pending())).await
        );
        assert!(backing.is_unique(), "retained the receive slab until EOF");
        sender
            .try_send(Err(std::io::Error::other("late frame error").into()))
            .unwrap();
        drop(sender);
        assert!(upload.await.is_err());
    }

    #[tokio::test]
    async fn a_buffered_upload_needs_no_streaming_buffer() {
        let server = HttpServer::unbound(DriveRegistry::new(), HttpServerOptions::default());
        let config = &server.state.config;
        let data = b"tiny".to_vec();
        let capacity = data.capacity();
        let mut upload = StreamedUpload::whole(data);
        assert_eq!(upload.next_piece(config).await.unwrap().unwrap(), b"tiny");
        assert!(upload.next_piece(config).await.unwrap().is_none());
        assert_eq!(upload.pending.capacity(), capacity);
    }

    #[tokio::test]
    async fn pending_uploads_wait_for_data_before_allocating_their_write_buffer() {
        let server = HttpServer::unbound(DriveRegistry::new(), HttpServerOptions::default());
        let config = &server.state.config;
        let (sender, receiver) = tokio::sync::mpsc::channel(2);
        let mut upload = StreamedUpload::new(
            Vec::new(),
            OrderedResponseBody { receiver }.boxed_unsync(),
            Some(3),
        );
        async fn pending(upload: &mut StreamedUpload, config: &RequestConfig) {
            let future = upload.next_piece(config);
            tokio::pin!(future);
            assert!(
                std::future::poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx).is_pending())).await
            );
        }
        pending(&mut upload, config).await;
        assert_eq!(upload.pending.capacity(), 0);
        sender.send(Ok(Bytes::new())).await.unwrap();
        pending(&mut upload, config).await;
        assert_eq!(upload.pending.capacity(), 0);
        sender.send(Ok(Bytes::from_static(b"ab"))).await.unwrap();
        pending(&mut upload, config).await;
        assert_eq!(upload.pending, b"ab");
        assert!(upload.pending.capacity() <= 4096);
        sender.send(Ok(Bytes::from_static(b"c"))).await.unwrap();
        drop(sender);
        assert_eq!(upload.next_piece(config).await.unwrap().unwrap(), b"abc");
        assert!(upload.next_piece(config).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn declared_uploads_validate_late_frames_even_after_filling_the_buffer() {
        let server = HttpServer::unbound(DriveRegistry::new(), HttpServerOptions::default());
        let config = &server.state.config;
        for (size, expected) in [
            (0, 0),
            (1, 1),
            (23, 24),
            (24, 23),
            (4095, 4095),
            (4096, 4096),
            (4097, 4097),
            (65536, 65536),
        ] {
            let (sender, receiver) = tokio::sync::mpsc::channel(10);
            sender.try_send(Ok(Bytes::new())).unwrap();
            let original: Vec<_> = (0..size).map(|x| (x % 239) as u8).collect();
            let mut next = 0;
            for n in [1, 127, 257, 3710, 1, 65536] {
                let end = (next + n).min(size);
                sender
                    .try_send(Ok(Bytes::copy_from_slice(&original[next..end])))
                    .unwrap();
                next = end;
            }
            drop(sender);
            let data = read_body_or_spill(
                OrderedResponseBody { receiver }.boxed_unsync(),
                Some(expected),
                config,
            )
            .await;
            if size == expected {
                let UploadSource::Whole(data) = data.unwrap() else {
                    panic!("unexpected spill")
                };
                assert_eq!(data, original);
                assert!(data.capacity() <= expected);
            } else {
                assert!(data.is_err())
            }
        }
        let (sender, receiver) = tokio::sync::mpsc::channel(2);
        sender.try_send(Ok(Bytes::from_static(b"x"))).unwrap();
        sender
            .try_send(Err(std::io::Error::other("late upload error").into()))
            .unwrap();
        drop(sender);
        assert!(
            read_body_or_spill(
                OrderedResponseBody { receiver }.boxed_unsync(),
                Some(1),
                config
            )
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn a_short_final_piece_releases_the_previous_buffer_and_still_checks_eof() {
        const K: usize = 64 * 1024;
        let server = HttpServer::unbound(
            DriveRegistry::new(),
            HttpServerOptions {
                max_request_bytes: K,
                ..HttpServerOptions::default()
            },
        );
        let config = &server.state.config;
        let piece = Bytes::from(vec![21; K]);
        for delta in [0usize, 113, K / 2] {
            let (sender, receiver) = tokio::sync::mpsc::channel(3);
            let mut upload = StreamedUpload::new(
                Vec::new(),
                OrderedResponseBody { receiver }.boxed_unsync(),
                Some((2 * K + delta) as u64),
            );
            for _ in 0..2 {
                sender.try_send(Ok(piece.clone())).unwrap();
                assert_eq!(
                    upload.next_piece(config).await.unwrap().unwrap(),
                    &piece[..]
                );
                assert_eq!(upload.pending.capacity(), K);
            }
            {
                let future = upload.next_piece(config);
                tokio::pin!(future);
                assert!(
                    std::future::poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx).is_pending()))
                        .await
                );
            }
            assert_eq!(upload.pending.capacity(), if delta < K / 4 { 0 } else { K });
            sender.try_send(Ok(piece.slice(..delta))).unwrap();
            drop(sender);
            if delta != 0 {
                assert_eq!(
                    upload.next_piece(config).await.unwrap().unwrap(),
                    &piece[..delta]
                );
                assert_eq!(
                    upload.pending.capacity(),
                    if delta < K / 4 { delta } else { K }
                );
            }
            assert!(upload.next_piece(config).await.unwrap().is_none());
        }
        for delta in [0, 1] {
            for late in [
                Ok(Bytes::from_static(b"z")),
                Err(std::io::Error::other("failed tail").into()),
            ] {
                let (sender, receiver) = tokio::sync::mpsc::channel(3);
                let mut upload = StreamedUpload::new(
                    Vec::new(),
                    OrderedResponseBody { receiver }.boxed_unsync(),
                    Some((K + delta) as u64),
                );
                sender.try_send(Ok(piece.slice(..K / 2))).unwrap();
                // The frame can span the boundary.
                sender.try_send(Ok(piece.slice(..K / 2 + delta))).unwrap();
                sender.try_send(late).unwrap();
                drop(sender);
                assert_eq!(
                    upload.next_piece(config).await.unwrap().unwrap(),
                    &piece[..]
                );
                assert!(upload.next_piece(config).await.is_err());
            }
        }
    }

    #[test]
    fn a_small_prefix_of_a_large_upload_does_not_reserve_the_declared_length() {
        for (length, prefix) in [
            (8192, 1024),
            (16384, 2048),
            (65536, 8192),
            (262144, 32768),
            (8 * 1024 * 1024, 65536),
        ] {
            let mut bytes = Vec::new();
            for i in 0..prefix / 1024 {
                append_upload(&mut bytes, &[i as u8; 1024], length);
                assert!(bytes.capacity() <= prefix);
            }
            assert_eq!(bytes.len(), prefix);
            append_upload(&mut bytes, &[32], length);
            assert_eq!(bytes.capacity(), length);
            assert_eq!(bytes[prefix - 1], (prefix / 1024 - 1) as u8);
            assert_eq!(bytes[prefix], 32);
        }
    }

    #[tokio::test]
    async fn upload_frames_crossing_the_limit_are_split_without_growing_the_buffer() {
        let server = HttpServer::unbound(
            DriveRegistry::new(),
            HttpServerOptions {
                max_request_bytes: 4,
                max_upload_bytes: 10,
                ..Default::default()
            },
        );
        let config = &server.state.config;
        let data = Bytes::from_static(b"abcdefghij");
        let UploadSource::Stream(spilled) =
            read_body_or_spill(full_body(data.clone()), None, config)
                .await
                .unwrap()
        else {
            panic!("the upload should have spilled");
        };
        let declared = StreamedUpload::new(Vec::new(), full_body(data), Some(10));
        for mut upload in [spilled, declared] {
            for piece in [b"abcd".as_slice(), b"efgh", b"ij"] {
                assert_eq!(upload.next_piece(config).await.unwrap().unwrap(), piece);
                assert!(upload.pending.capacity() <= config.stream_buffer());
            }
            assert!(upload.next_piece(config).await.unwrap().is_none());
        }
        for length in [2, 4] {
            assert!(
                read_body_or_spill(full_body(Bytes::from_static(b"abc")), Some(length), config)
                    .await
                    .is_err()
            );
        }
        let mut short =
            StreamedUpload::new(Vec::new(), full_body(Bytes::from_static(b"abcd")), Some(5));
        assert_eq!(short.next_piece(config).await.unwrap().unwrap(), b"abcd");
        assert!(short.next_piece(config).await.is_err());
    }

    #[test]
    fn listing_limit_includes_json_escaping_and_stops_the_encoder_early() {
        let names = ["a\nb", "c\"d"];
        let encoded = serde_json::to_vec(&names).unwrap();
        assert_eq!(listing_json(&names, encoded.len()).unwrap(), encoded);
        assert!(matches!(
            listing_json(&names, encoded.len() - 1),
            Err(RequestError::Client {
                status: StatusCode::PAYLOAD_TOO_LARGE,
                ..
            })
        ));
        struct MustNotEncode;
        impl Serialize for MustNotEncode {
            fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
                panic!("continued encoding past the response limit")
            }
        }
        assert!(listing_json(&("too long", MustNotEncode), 4).is_err());
    }

    #[test]
    fn interrupted_and_aborted_accepts_keep_the_listener_running() {
        use std::io::ErrorKind;
        for kind in [
            ErrorKind::Interrupted,
            ErrorKind::ConnectionAborted,
            ErrorKind::ConnectionReset,
        ] {
            assert!(retry_accept(kind));
        }
        assert!(!retry_accept(ErrorKind::PermissionDenied));
        assert!(!retry_accept(ErrorKind::OutOfMemory));
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_accept_is_reported_and_the_listener_keeps_accepting() {
        let attempts = std::cell::Cell::new(0);
        let reported = std::cell::RefCell::new(Vec::new());
        let started = tokio::time::Instant::now();
        let accepted = accept_next(
            || {
                attempts.set(attempts.get() + 1);
                let attempt = attempts.get();
                async move {
                    match attempt {
                        // The caller went away first: retried at once, and
                        // not worth reporting.
                        1 => Err(std::io::Error::from(std::io::ErrorKind::ConnectionAborted)),
                        // EMFILE, ENFILE: out of file descriptors.
                        2 | 3 => Err(std::io::Error::from_raw_os_error(24)),
                        4 => Err(std::io::Error::from_raw_os_error(23)),
                        _ => Ok(attempt),
                    }
                }
            },
            |error| reported.borrow_mut().push(error.raw_os_error()),
        )
        .await;
        assert_eq!(accepted, 5);
        assert_eq!(*reported.borrow(), vec![Some(24), Some(24), Some(23)]);
        // 10 ms, 20 ms, 40 ms: it backs off instead of spinning.
        assert_eq!(started.elapsed(), Duration::from_millis(70));
    }

    #[tokio::test(start_paused = true)]
    async fn the_pause_after_a_failed_accept_stops_growing_at_one_second() {
        let attempts = std::cell::Cell::new(0);
        let started = tokio::time::Instant::now();
        accept_next(
            || {
                attempts.set(attempts.get() + 1);
                let attempt = attempts.get();
                async move {
                    if attempt <= 10 {
                        Err(std::io::Error::from_raw_os_error(24))
                    } else {
                        Ok(())
                    }
                }
            },
            |_error| {},
        )
        .await;
        // 10+20+40+80+160+320+640 ms, then one second each for the rest.
        assert_eq!(started.elapsed(), Duration::from_millis(1270 + 3000));
    }

    fn entry(name: &str) -> mount_rs_core::DirEntry {
        mount_rs_core::DirEntry {
            name: name.to_owned(),
            parent_path: "/".to_owned(),
            file_type: mount_rs_core::FileType::File,
        }
    }

    fn page_query(query: &str) -> Result<Option<ListingPage>, String> {
        ListingPage::from_query(Some(query), 1000).map_err(|error| match error {
            RequestError::Client {
                status,
                code,
                message,
                ..
            } => {
                assert_eq!((status, code), (StatusCode::BAD_REQUEST, "EINVAL"));
                message
            }
            RequestError::Fs(error) => panic!("unexpected {error:?}"),
        })
    }

    #[test]
    fn a_query_without_limit_asks_for_no_page() {
        assert_eq!(ListingPage::from_query(None, 1000).unwrap(), None);
        for query in [
            "",
            "x=1",
            "cursor=v1.61",
            "cursor=garbage",
            "Limit=5",
            "limit",
        ] {
            // `limit` with no value is a limit, and not a number.
            if query == "limit" {
                assert!(page_query(query).is_err());
                continue;
            }
            assert_eq!(page_query(query).unwrap(), None, "{query}");
        }
    }

    #[test]
    fn limit_and_cursor_are_validated_strictly() {
        assert_eq!(
            page_query("limit=1").unwrap(),
            Some(ListingPage {
                limit: 1,
                after: None
            })
        );
        assert_eq!(
            page_query("other=x&limit=1000&cursor=v1.61c3a9").unwrap(),
            Some(ListingPage {
                limit: 1000,
                after: Some("a\u{e9}".to_owned())
            })
        );
        for limit in [
            "",
            "0",
            "1001",
            "-1",
            "+1",
            "01",
            "1.0",
            "1e2",
            "ten",
            "%31",
            " 1",
            "1 ",
            "99999999999999999999999",
        ] {
            let message = page_query(&format!("limit={limit}")).unwrap_err();
            assert!(message.contains("limit must be"), "{limit:?}: {message}");
        }
        let long = format!("v1.{}", "61".repeat(4097));
        for cursor in [
            "",
            "v1.",
            "61",
            "v2.61",
            "v1.6",
            "v1.6g",
            "v1.6A",
            "v1.ff",
            "V1.61",
            "v1.61%20",
            long.as_str(),
        ] {
            let message = page_query(&format!("limit=5&cursor={cursor}")).unwrap_err();
            assert!(message.contains("cursor is not"), "{cursor:?}: {message}");
        }
        for repeated in ["limit=1&limit=1", "limit=2&cursor=v1.61&cursor=v1.61"] {
            let message = page_query(repeated).unwrap_err();
            assert!(message.contains("more than once"), "{repeated}: {message}");
        }
    }

    #[test]
    fn cursors_round_trip_every_name() {
        let longest = "n".repeat(4096);
        for name in [
            "a",
            "with space",
            "caf\u{e9}",
            "\u{1f600}",
            "%2F",
            longest.as_str(),
        ] {
            let token = encode_cursor(name);
            assert!(token.len() <= MAX_CURSOR_BYTES);
            assert!(
                token
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'.'),
                "a cursor needs no escaping in a URL: {token}"
            );
            assert_eq!(decode_cursor(&token).as_deref(), Some(name));
        }
    }

    #[test]
    fn pages_walk_a_listing_in_name_order_without_gaps_or_repeats() {
        // Enumeration order is the drive's; here it is deliberately not sorted.
        let names = ["m", "b", "zz", "a", "B", "\u{e9}", "z", "10", "9", "c"];
        let listing = || names.iter().map(|name| entry(name)).collect::<Vec<_>>();
        let select = |limit, after| {
            let page = ListingPage { limit, after };
            EntriesPage::new(page.selection().select(listing(), |entry| &entry.name))
        };
        let mut sorted: Vec<&str> = names.to_vec();
        sorted.sort_unstable();
        for limit in 1..=names.len() + 1 {
            let mut walked = Vec::new();
            let mut after = None;
            loop {
                let page = select(limit, after);
                assert!(page.entries.len() <= limit);
                walked.extend(page.entries.iter().map(|entry| entry.name.clone()));
                match page.next_cursor {
                    Some(cursor) => {
                        assert_eq!(page.entries.len(), limit, "a short page is the last");
                        after = Some(decode_cursor(&cursor).expect("cursor"));
                    }
                    None => break,
                }
            }
            assert_eq!(walked, sorted, "limit {limit}");
        }
        // A cursor naming an entry that has since gone still has a place.
        let page = select(2, Some("bb".to_owned()));
        let names: Vec<_> = page
            .entries
            .iter()
            .map(|entry| entry.name.as_str())
            .collect();
        assert_eq!(names, ["c", "m"]);
        // Past the last name there is an empty last page.
        let page = select(2, Some("\u{e9}".to_owned()));
        assert!(page.entries.is_empty() && page.next_cursor.is_none());
    }

    #[test]
    fn listing_encoding_preferences() {
        for (value, expected) in [
            ("", (0, 1000)),
            ("gzip", (1000, 1000)),
            ("GZIP;q=0.5, identity;q=0.2", (500, 200)),
            ("*;q=1, gzip;q=0", (0, 1000)),
            ("*;q=0", (0, 0)),
            ("*;q=0, identity;q=1", (0, 1000)),
            ("gzip;q=1.001", (0, 1000)),
            ("gzip;q=0.0001", (0, 1000)),
            ("gzip;q=NaN", (0, 1000)),
            ("gzip;q=1;q=0", (0, 1000)),
            ("gzip;q=0, gzip", (0, 1000)),
        ] {
            let mut headers = hyper::HeaderMap::new();
            headers.insert(header::ACCEPT_ENCODING, value.parse().unwrap());
            assert_eq!(listing_encodings(&headers), expected, "{value}");
        }
        let mut headers = hyper::HeaderMap::new();
        headers.append(header::ACCEPT_ENCODING, "br".parse().unwrap());
        headers.append(
            header::ACCEPT_ENCODING,
            "gzip, identity;q=0".parse().unwrap(),
        );
        assert_eq!(listing_encodings(&headers), (1000, 0));
        assert_eq!(listing_encodings(&hyper::HeaderMap::new()), (0, 1000));
    }

    #[tokio::test]
    async fn listing_compression_roundtrip_and_head_length() {
        use std::io::Read;
        let payload = vec![b'a'; 67054];
        let mut headers = hyper::HeaderMap::new();
        headers.insert(header::ACCEPT_ENCODING, "gzip".parse().unwrap());
        let get = entries_response(payload.clone(), &headers, false)
            .await
            .unwrap();
        assert_eq!(get.headers()[header::CONTENT_ENCODING], "gzip");
        assert_eq!(get.headers()[header::VARY], "Accept-Encoding");
        let length = get.headers()[header::CONTENT_LENGTH].clone();
        let bytes = get.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(
            length.to_str().unwrap().parse::<usize>().unwrap(),
            bytes.len()
        );
        let mut decoded = Vec::new();
        flate2::read::GzDecoder::new(bytes.as_ref())
            .read_to_end(&mut decoded)
            .unwrap();
        assert_eq!(decoded, payload);
        let head = entries_response(payload.clone(), &headers, true)
            .await
            .unwrap();
        assert_eq!(head.headers()[header::CONTENT_LENGTH], length);
        assert_eq!(head.headers()[header::CONTENT_ENCODING], "gzip");
        assert!(
            head.into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .is_empty()
        );
        headers.insert(header::ACCEPT_ENCODING, "gzip;q=0".parse().unwrap());
        let plain = entries_response(payload.clone(), &headers, false)
            .await
            .unwrap();
        assert!(!plain.headers().contains_key(header::CONTENT_ENCODING));
        assert_eq!(
            plain.into_body().collect().await.unwrap().to_bytes(),
            payload
        );
        headers.insert(header::ACCEPT_ENCODING, "*;q=0".parse().unwrap());
        assert_eq!(
            entries_response(payload, &headers, false)
                .await
                .unwrap()
                .status(),
            StatusCode::NOT_ACCEPTABLE
        );
        headers.insert(
            header::ACCEPT_ENCODING,
            "gzip, identity;q=0".parse().unwrap(),
        );
        assert_eq!(
            entries_response(b"[]".to_vec(), &headers, false)
                .await
                .unwrap()
                .headers()[header::CONTENT_ENCODING],
            "gzip"
        );
    }

    mod handoff_waker {
        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/examples/support/handoff_waker.rs"
        ));
    }

    #[test]
    fn final_response_frame_survives_producer_close_during_poll_registration() {
        let (sender, receiver) = tokio::sync::mpsc::channel(2);
        let mut body = OrderedResponseBody { receiver };
        let waker = handoff_waker::on_clone(1, move || {
            sender
                .try_send(Ok(Bytes::from_static(b"complete")))
                .unwrap();
            drop(sender);
        });
        let mut cx = Context::from_waker(&waker);
        let Poll::Ready(Some(Ok(frame))) = Pin::new(&mut body).poll_frame(&mut cx) else {
            panic!("final data frame must be delivered before EOF");
        };
        assert_eq!(frame.into_data().unwrap(), b"complete".as_slice());
        assert!(matches!(
            Pin::new(&mut body).poll_frame(&mut cx),
            Poll::Ready(None)
        ));
    }

    #[tokio::test]
    async fn response_error_follows_queued_data_and_receiver_drop_releases_sender() {
        let (sender, receiver) = tokio::sync::mpsc::channel(2);
        let mut body = OrderedResponseBody { receiver };
        sender
            .send(Ok(Bytes::from_static(b"prefix")))
            .await
            .unwrap();
        sender
            .send(Err(Box::new(FsError::new(ErrorCode::Eio)) as BoxError))
            .await
            .unwrap();
        drop(sender);
        assert_eq!(
            body.frame().await.unwrap().unwrap().into_data().unwrap(),
            b"prefix".as_slice()
        );
        assert!(body.frame().await.unwrap().is_err());
        assert!(body.frame().await.is_none());
        let (sender, receiver) = tokio::sync::mpsc::channel::<Result<Bytes, BoxError>>(1);
        drop(OrderedResponseBody { receiver });
        assert!(sender.send(Ok(Bytes::new())).await.is_err());
    }

    #[tokio::test]
    async fn ready_downloads_skip_waiter_registration_but_blocked_reads_observe_shutdown() {
        let server = HttpServer::unbound(DriveRegistry::new(), HttpServerOptions::default());
        let control = &server.state.config.control;
        let (sender, _receiver) = tokio::sync::mpsc::channel(1);
        let waker = handoff_waker::on_clone(1, || panic!("registered on a ready download"));
        let mut cx = Context::from_waker(&waker);
        for peer in [None, Some(&sender)] {
            let mut ready = std::pin::pin!(download_step(control, peer, std::future::ready(42)));
            assert_eq!(ready.as_mut().poll(&mut cx), Poll::Ready(Some(42)));
        }

        // This shutdown happens after the initial check but before the
        // first poll of the notification. No other wake is forthcoming.
        let read = std::future::poll_fn(|_| {
            control.closing.store(1, Ordering::Release);
            control.shutdown.notify_waiters();
            Poll::<usize>::Pending
        });
        let mut blocked = std::pin::pin!(download_step(control, Some(&sender), read));
        let mut cx = Context::from_waker(std::task::Waker::noop());
        assert_eq!(blocked.as_mut().poll(&mut cx), Poll::Ready(None));
    }

    #[tokio::test]
    async fn reader_drop_wakes_a_pending_download_and_cancels_before_another_poll() {
        let server = HttpServer::unbound(DriveRegistry::new(), HttpServerOptions::default());
        let control = &server.state.config.control;
        let (sender, receiver) = tokio::sync::mpsc::channel(1);
        let mut first = true;
        let read = std::future::poll_fn(|_| {
            assert!(std::mem::take(&mut first), "polled read after disconnect");
            Poll::<usize>::Pending
        });
        let mut blocked = std::pin::pin!(download_step(control, Some(&sender), read));
        #[derive(Default)]
        struct Wakes(AtomicUsize);
        impl std::task::Wake for Wakes {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
        let wakes = Arc::new(Wakes::default());
        let waker = std::task::Waker::from(wakes.clone());
        let mut cx = Context::from_waker(&waker);
        assert!(blocked.as_mut().poll(&mut cx).is_pending());
        drop(receiver);
        assert!(wakes.0.load(Ordering::Relaxed) > 0);
        assert_eq!(blocked.as_mut().poll(&mut cx), Poll::Ready(None));
    }

    #[tokio::test(start_paused = true)]
    async fn a_full_error_queue_obeys_the_same_deadline_as_data() {
        let server = HttpServer::unbound(DriveRegistry::new(), HttpServerOptions::default());
        let (sender, _receiver) = tokio::sync::mpsc::channel(1);
        sender.send(Ok(Bytes::new())).await.unwrap();
        let kill = ConnectionKill(Arc::new(Notify::new()));
        let sent = send_response_frame(
            &sender,
            Err(Box::new(FsError::new(ErrorCode::Eio))),
            &server.state.config.control,
            DEFAULT_REQUEST_TIMEOUT,
            Some(&kill),
        )
        .await;
        assert!(!sent);
        tokio::time::timeout(Duration::ZERO, kill.0.notified())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn full_error_queue_does_not_prevent_server_shutdown() {
        let control = RuntimeControl {
            background_tasks: Arc::new(AtomicUsize::new(0)),
            drained: Arc::new(Notify::new()),
            shutdown: Arc::new(Notify::new()),
            closing: Arc::new(AtomicUsize::new(0)),
        };
        let (sender, _receiver) = tokio::sync::mpsc::channel(1);
        sender
            .send(Ok(Bytes::from_static(b"queued")))
            .await
            .unwrap();
        let mut error = Box::pin(send_response_frame(
            &sender,
            Err(Box::new(FsError::new(ErrorCode::Eio))),
            &control,
            DEFAULT_REQUEST_TIMEOUT,
            None,
        ));
        assert!(std::future::poll_fn(|cx| Poll::Ready(error.as_mut().poll(cx).is_pending())).await);
        control.closing.store(1, Ordering::Release);
        control.shutdown.notify_waiters();
        tokio::time::timeout(Duration::from_secs(1), error)
            .await
            .unwrap();
        // A shutdown already in progress also bypasses the full queue.
        tokio::time::timeout(
            Duration::from_secs(1),
            send_response_frame(
                &sender,
                Err(Box::new(FsError::new(ErrorCode::Eio))),
                &control,
                DEFAULT_REQUEST_TIMEOUT,
                None,
            ),
        )
        .await
        .unwrap();
    }

    struct PendingCloseHandle {
        release: Arc<Notify>,
        read_limit: usize,
        reads: std::sync::Mutex<Vec<(usize, usize)>>,
    }

    #[async_trait::async_trait]
    impl FileHandle for PendingCloseHandle {
        async fn read(
            &self,
            buffer: &mut [u8],
            position: Option<u64>,
        ) -> mount_rs_core::Result<usize> {
            let pos = position.unwrap_or(0) as usize;
            self.reads
                .lock()
                .unwrap()
                .push((buffer.as_ptr() as usize, buffer.len()));
            let n = buffer.len().min(self.read_limit);
            for (i, b) in buffer.iter_mut().take(n).enumerate() {
                *b = (pos + i) as u8;
            }
            Ok(n)
        }

        async fn write(
            &self,
            _buffer: &[u8],
            _position: Option<u64>,
        ) -> mount_rs_core::Result<usize> {
            Ok(0)
        }

        async fn stat(&self) -> mount_rs_core::Result<Stats> {
            Ok(Stats {
                dev: 0,
                ino: 0,
                mode: mount_rs_core::S_IFREG,
                nlink: 1,
                uid: 0,
                gid: 0,
                rdev: 0,
                size: 0,
                blksize: 0,
                blocks: 0,
                atime_ms: 0,
                mtime_ms: 0,
                ctime_ms: 0,
                birthtime_ms: 0,
            })
        }

        async fn truncate(&self, _length: u64) -> mount_rs_core::Result<()> {
            Ok(())
        }

        async fn close(&self) -> mount_rs_core::Result<()> {
            self.release.notified().await;
            Ok(())
        }
    }

    /// What the access log was told, for the tests below.
    #[derive(Debug, Default)]
    struct Told(std::sync::Mutex<Vec<ToldRecord>>);

    /// Route template, drive, status and whether it came from a peer.
    type ToldRecord = (&'static str, Option<String>, Option<u16>, bool);

    impl AccessLog for Told {
        fn record(&self, record: &AccessRecord<'_>) {
            self.0.lock().unwrap().push((
                record.route,
                record.drive.map(str::to_owned),
                record.status,
                record.from_peer,
            ));
        }
    }

    /// Answers 201 to everything, as the session routes of a cluster do
    /// for a session that was made.
    struct Created;

    impl HttpRequestHandler for Created {
        fn handle(
            &self,
            _request: Request<HttpBody>,
        ) -> Pin<Box<dyn std::future::Future<Output = Response<HttpBody>> + Send + '_>> {
            Box::pin(async {
                let mut response = Response::new(empty_body());
                *response.status_mut() = StatusCode::CREATED;
                response
            })
        }
    }

    /// Gives every request to an application behind it: its session routes
    /// to `Created`, the rest to the application's own routes.
    struct Front(Arc<HttpServer>);

    impl HttpRequestHandler for Front {
        fn handle(
            &self,
            request: Request<HttpBody>,
        ) -> Pin<Box<dyn std::future::Future<Output = Response<HttpBody>> + Send + '_>> {
            Box::pin(async move {
                if request.uri().path().contains("/sessions") {
                    self.0.handle_observed(&Created, request).await
                } else {
                    self.0.handle(request).await
                }
            })
        }
    }

    fn told_application(told: &Arc<Told>) -> HttpServer {
        let mut registry = DriveRegistry::new();
        registry
            .register(DriveConfig::new("d", Arc::new(MemoryFs::empty()), "test-secret").unwrap())
            .unwrap();
        HttpServer::unbound(
            registry,
            HttpServerOptions {
                access_log: Some(Arc::clone(told) as Arc<dyn AccessLog>),
                ..HttpServerOptions::default()
            },
        )
    }

    fn handed(method: &str, path: &str) -> Request<HttpBody> {
        Request::builder()
            .method(method)
            .uri(path)
            .header(header::AUTHORIZATION, "Bearer test-secret")
            .body(empty_body())
            .unwrap()
    }

    /// An application that another transport hands requests to (the owner
    /// of a drive in a forwarding cluster) reports each once, as from a
    /// peer, whether its own routes serve it or a handler beside them, and
    /// the session routes under their own templates.
    #[tokio::test]
    async fn a_request_another_transport_hands_over_is_reported_once_as_from_a_peer() {
        let told = Arc::new(Told::default());
        let application = told_application(&told);

        let stat = application.handle(handed("GET", "/v1/drives/d/stat")).await;
        assert_eq!(stat.status(), StatusCode::OK);
        drop(stat);
        for path in ["/v1/drives/d/sessions", "/v1/drives/d/sessions/handles"] {
            let made = application
                .handle_observed(&Created, handed("POST", path))
                .await;
            assert_eq!(made.status(), StatusCode::CREATED);
            // The id is settled here, as for the application's own routes.
            assert!(made.headers().contains_key(REQUEST_ID_HEADER));
        }
        // Not a session route, though it is beside them.
        drop(
            application
                .handle_observed(&Created, handed("POST", "/v1/drives/d/sessions/other"))
                .await,
        );
        let drive = Some("d".to_owned());
        assert_eq!(
            *told.0.lock().unwrap(),
            [
                (
                    "/v1/drives/{id}/stat/{path}",
                    drive.clone(),
                    Some(200),
                    true
                ),
                ("/v1/drives/{id}/sessions", drive.clone(), Some(201), true),
                ("/v1/drives/{id}/sessions/handles", drive, Some(201), true),
                ("unmatched", None, Some(201), true),
            ]
        );
    }

    /// A request a listener of this process received is reported by that
    /// listener, once, and not as from a peer, however many applications
    /// it passes through behind the listener's handler.
    #[tokio::test]
    async fn a_request_a_listener_received_is_reported_by_it_alone_and_not_as_from_a_peer() {
        let told = Arc::new(Told::default());
        let application = Arc::new(told_application(&told));
        let listener = HttpServer::start_with_handler(
            Arc::new(Front(Arc::clone(&application))),
            HttpServerOptions {
                access_log: Some(Arc::clone(&told) as Arc<dyn AccessLog>),
                ..HttpServerOptions::default()
            },
        )
        .await
        .expect("listener");
        for (method, path, status) in [
            ("GET", "/v1/drives/d/stat", 200),
            ("POST", "/v1/drives/d/sessions", 201),
        ] {
            let response = listener.handle(handed(method, path)).await;
            assert_eq!(response.status().as_u16(), status);
        }
        // The listener holds no drive itself, so it names none.
        assert_eq!(
            *told.0.lock().unwrap(),
            [
                ("/v1/drives/{id}/stat/{path}", None, Some(200), true),
                ("/v1/drives/{id}/sessions", None, Some(201), true),
            ]
        );
        told.0.lock().unwrap().clear();

        // The same two over the listener's socket: received here.
        let address = format!("127.0.0.1:{}", listener.port());
        for (method, path) in [
            ("GET", "/v1/drives/d/stat"),
            ("POST", "/v1/drives/d/sessions"),
        ] {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let mut stream = tokio::net::TcpStream::connect(&address).await.unwrap();
            let head = format!(
                "{method} {path} HTTP/1.1\r\nhost: {address}\r\nauthorization: Bearer test-secret\r\nconnection: close\r\ncontent-length: 0\r\n\r\n"
            );
            stream.write_all(head.as_bytes()).await.unwrap();
            let mut answer = Vec::new();
            stream.read_to_end(&mut answer).await.unwrap();
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        while told.0.lock().unwrap().len() < 2 {
            assert!(Instant::now() < deadline, "{:?}", told.0.lock().unwrap());
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            *told.0.lock().unwrap(),
            [
                ("/v1/drives/{id}/stat/{path}", None, Some(200), false),
                ("/v1/drives/{id}/sessions", None, Some(201), false),
            ]
        );
        listener.close().await.expect("close listener");
        application.close().await.expect("close application");
    }

    /// The session routes are routes only where something may serve them:
    /// a listener with no handler in front has none.
    #[test]
    fn the_session_paths_are_routes_only_behind_a_handler() {
        let registry = DriveRegistry::new();
        for (path, template) in [
            ("/v1/drives/d/sessions", "/v1/drives/{id}/sessions"),
            (
                "/v1/drives/d/sessions/handles",
                "/v1/drives/{id}/sessions/handles",
            ),
        ] {
            assert_eq!(describe_route(path, &registry, true).0, template);
            assert_eq!(describe_route(path, &registry, false).0, "unmatched");
        }
        for path in [
            "/v1/drives/d/sessions/handles/7",
            "/v1/drives/d/sessions/other",
            "/v1/drives/d/session",
        ] {
            assert_eq!(describe_route(path, &registry, true).0, "unmatched");
        }
    }

    #[test]
    fn drive_debug_never_contains_the_bearer_token() {
        let drive = DriveConfig::new("private", Arc::new(MemoryFs::empty()), "test-secret-value")
            .expect("drive config");
        let debug = format!("{drive:?}");
        assert!(debug.contains("<redacted>"));
        assert!(!debug.contains("test-secret-value"));
    }

    #[tokio::test]
    async fn failed_put_condition_reaches_http1_clients_with_and_without_expect() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut registry = DriveRegistry::new();
        let drive = Arc::new(MemoryFs::empty());
        registry
            .register(DriveConfig::new("files", drive.clone(), "test-secret-value").unwrap())
            .unwrap();
        let server = HttpServer::start(registry, HttpServerOptions::default())
            .await
            .unwrap();
        // A missing file fails If-Match before taking the upload permit.
        // A client may wait for 100 Continue or send its entire body first.
        const SIZE: usize = 8 << 20;
        for expect in [true, false] {
            let mut sock = tokio::net::TcpStream::connect(("127.0.0.1", server.port()))
                .await
                .unwrap();
            let expectation = if expect {
                "Expect: 100-continue\r\n"
            } else {
                ""
            };
            let head = format!(
                "PUT /v1/drives/files/fs/missing HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer test-secret-value\r\nIf-Match: *\r\nContent-Length: {SIZE}\r\n{expectation}Connection: close\r\n\r\n"
            );
            sock.write_all(head.as_bytes()).await.unwrap();
            if !expect {
                let part = vec![0_u8; 64 << 10];
                for _ in 0..SIZE / part.len() {
                    sock.write_all(&part)
                        .await
                        .expect("client should finish sending before reading the 412");
                }
            }
            let mut response = String::new();
            tokio::time::timeout(Duration::from_secs(2), sock.read_to_string(&mut response))
                .await
                .unwrap()
                .unwrap();
            assert!(response.starts_with("HTTP/1.1 412"), "{response}");
            assert!(response.contains("EPRECONDITION"), "{response}");
            assert_eq!(
                drive.stat("/missing").await.unwrap_err().code,
                ErrorCode::Enoent
            );
        }
        server.close().await.unwrap();
    }

    #[tokio::test]
    async fn non_loopback_bind_is_rejected_before_socket_bind() {
        let result = HttpServer::start(
            DriveRegistry::new(),
            HttpServerOptions {
                host: "0.0.0.0".to_owned(),
                ..HttpServerOptions::default()
            },
        )
        .await;
        assert!(matches!(
            result,
            Err(HttpServerError::InsecureBind { host }) if host == "0.0.0.0"
        ));
    }

    #[tokio::test]
    async fn non_loopback_bind_is_served_once_allowed() {
        let server = HttpServer::start(
            DriveRegistry::new(),
            HttpServerOptions {
                host: "0.0.0.0".to_owned(),
                allow_non_loopback: true,
                ..HttpServerOptions::default()
            },
        )
        .await
        .expect("an allowed non-loopback bind starts");
        assert_eq!(server.url(), format!("http://0.0.0.0:{}", server.port()));
        // Every interface, loopback among them, reaches it.
        let mut socket = tokio::net::TcpStream::connect(("127.0.0.1", server.port()))
            .await
            .expect("connect");
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        socket
            .write_all(b"GET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            .await
            .expect("request");
        let mut response = String::new();
        socket
            .read_to_string(&mut response)
            .await
            .expect("response");
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        server.close().await.expect("close");
    }

    #[test]
    fn route_segments_borrow_plain_paths_and_validate_escaped_names_once() {
        let decoded = decode_uri_segments("/v1/drives/d1/fs/hello%20world/x/").unwrap();
        assert!(matches!(decoded[2], Cow::Borrowed("d1")));
        assert!(matches!(decoded[4], Cow::Owned(_)));
        let Route::File { drive, path } =
            parse_route("/v1/drives/d%31/fs/hello%20world/%252F/").unwrap()
        else {
            panic!("expected file");
        };
        assert_eq!(drive, "d1");
        assert_eq!(path, "/hello world/%2F");
        for (input, expected) in [
            ("/", "/"),
            ("/a/b", "/a/b"),
            ("/a/b/", "/a/b"),
            ("/%2e", "/%2e"),
        ] {
            assert_eq!(validate_virtual_path(input).unwrap(), expected);
        }
        for path in ["//", "/a//b", "/a//", "/./", "/a/..", "relative"] {
            assert!(decode_uri_segments(path).is_err());
            assert!(validate_virtual_path(path).is_err());
        }
        for path in ["/a/%00", "/a/%5c", "/%2E", "/a/%ff", "/a/%2f"] {
            assert!(decode_uri_segments(path).is_err());
        }
        for path in ["/v1/drives/d1/fs/", "/v1/drives/d1/fs"] {
            assert!(matches!(parse_route(path), Ok(Route::File { path, .. }) if path == "/"));
        }
    }

    #[test]
    fn uri_traversal_and_encoded_separators_fail_closed() {
        assert!(parse_route("/v1/drives/private/fs/%2e%2e/escape").is_err());
        assert!(parse_route("/v1/drives/private/fs/%2fescape").is_err());
        assert!(validate_virtual_path("/../escape").is_err());
    }

    #[test]
    fn ranges_are_single_and_bounded() {
        assert_eq!(parse_range("bytes=2-4", 10).unwrap().start, 2);
        assert_eq!(parse_range("bytes=2-4", 10).unwrap().length, 3);
        assert_eq!(parse_range("bytes=-3", 10).unwrap().start, 7);
        assert_eq!(parse_range("bytes=8-", 10).unwrap().length, 2);
        assert!(parse_range("bytes=0-1,3-4", 10).is_err());
        assert!(parse_range("bytes=10-", 10).is_err());
    }

    #[tokio::test]
    async fn full_download_frames_move_the_read_buffer_and_size_the_tail_to_fit() {
        const CHUNK: usize = 65536;
        let start = 37;
        for (limit, len) in [
            (CHUNK, CHUNK + 1),
            (CHUNK, 2 * CHUNK),
            (CHUNK, 3 * CHUNK + 113),
            (37, 173),
            (1024, CHUNK + 2),
        ] {
            let control = RuntimeControl {
                background_tasks: Arc::new(AtomicUsize::new(0)),
                drained: Arc::new(Notify::new()),
                shutdown: Arc::new(Notify::new()),
                closing: Arc::new(AtomicUsize::new(0)),
            };
            let file = Arc::new(PendingCloseHandle {
                release: Arc::new(Notify::new()),
                read_limit: limit,
                reads: Default::default(),
            });
            let guard = FileCloseGuard::new(file.clone(), &control);
            let mut body = stream_file(
                guard,
                start as u64,
                len as u64,
                CHUNK,
                Duration::from_secs(5),
                None,
                control,
            );
            let mut offset = 0;
            let mut index = 0;
            while offset < len {
                let n = (len - offset).min(limit);
                if offset + n == len {
                    // Bytes that complete Content-Length may be sent
                    // only once close succeeds.
                    let mut last = Box::pin(body.frame());
                    assert!(
                        std::future::poll_fn(|cx| Poll::Ready(last.as_mut().poll(cx).is_pending()))
                            .await
                    );
                    drop(last);
                    file.release.notify_one();
                }
                let frame = body.frame().await.unwrap().unwrap().into_data().unwrap();
                assert_eq!(frame.len(), n);
                assert!(
                    frame
                        .iter()
                        .enumerate()
                        .all(|(i, b)| *b == (start + offset + i) as u8)
                );
                let reads = file.reads.lock().unwrap();
                if limit == CHUNK {
                    assert_eq!(frame.as_ptr() as usize, reads[index].0);
                    // With full reads every frame owns exactly its
                    // data, including the final one-byte range.
                    assert_eq!(frame.try_into_mut().unwrap().capacity(), n);
                } else if limit == 1024 && offset + n == len {
                    assert!(frame.try_into_mut().unwrap().capacity() < 16384);
                }
                assert_eq!(reads[index].1, (len - offset).min(CHUNK));
                index += 1;
                offset += n;
            }
            assert!(body.frame().await.is_none());
            assert_eq!(file.reads.lock().unwrap().len(), index);
        }
    }

    #[tokio::test]
    async fn cancelled_upload_directory_close_remains_tracked_until_drained() {
        let server = HttpServer::unbound(DriveRegistry::new(), HttpServerOptions::default());
        let config = &server.state.config;
        let release = Arc::new(Notify::new());
        let directory = Arc::new(PendingCloseHandle {
            release: Arc::clone(&release),
            read_limit: 0,
            reads: Default::default(),
        });
        {
            let mut sync = std::pin::pin!(sync_upload_directory(directory, config));
            let mut cx = Context::from_waker(std::task::Waker::noop());
            assert!(sync.as_mut().poll(&mut cx).is_pending());
        }
        assert_eq!(config.control.background_tasks.load(Ordering::Acquire), 1);
        release.notify_one();
        tokio::time::timeout(
            Duration::from_secs(1),
            wait_for_drain(
                Arc::new(AtomicUsize::new(0)),
                Arc::clone(&config.control.background_tasks),
                Arc::clone(&config.control.drained),
            ),
        )
        .await
        .expect("upload directory close did not drain");
    }

    #[tokio::test]
    async fn cancelled_handle_cleanup_is_reserved_before_spawn() {
        let background_tasks = Arc::new(AtomicUsize::new(0));
        let drained = Arc::new(Notify::new());
        let control = RuntimeControl {
            background_tasks: Arc::clone(&background_tasks),
            drained: Arc::clone(&drained),
            shutdown: Arc::new(Notify::new()),
            closing: Arc::new(AtomicUsize::new(0)),
        };
        let release = Arc::new(Notify::new());
        let guard = FileCloseGuard::new(
            Arc::new(PendingCloseHandle {
                release: Arc::clone(&release),
                read_limit: 0,
                reads: Default::default(),
            }),
            &control,
        );

        drop(guard);
        assert_eq!(background_tasks.load(Ordering::Acquire), 1);

        release.notify_one();
        tokio::time::timeout(
            Duration::from_secs(1),
            wait_for_drain(Arc::new(AtomicUsize::new(0)), background_tasks, drained),
        )
        .await
        .expect("cancelled handle cleanup did not drain");
    }

    /// Wait until a spawned `close` has announced itself and had turns to
    /// reach its wait for the listener.
    async fn wait_until_close_is_waiting(server: &HttpServer) {
        tokio::time::timeout(Duration::from_secs(1), async {
            while server.closing.load(Ordering::Acquire) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("close did not start");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    /// `listen` calls racing for an ephemeral port each bind one. The ones
    /// that lose are aborted, and their ports must not be the one reported.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_listens_report_the_port_of_the_listener_that_was_kept() {
        const LISTENS: usize = 4;
        // Each iteration must connect to the newly bound listener, even if
        // the OS just handed out the same port again.
        let client = reqwest::Client::builder()
            .tls_built_in_root_certs(false)
            .no_proxy()
            .pool_max_idle_per_host(0)
            .build()
            .unwrap();
        for _ in 0..200 {
            let server = Arc::new(HttpServer::new(
                DriveRegistry::new(),
                HttpServerOptions::default(),
            ));
            let start = Arc::new(tokio::sync::Barrier::new(LISTENS));
            let mut listens = Vec::new();
            for _ in 0..LISTENS {
                let server = Arc::clone(&server);
                let start = Arc::clone(&start);
                listens.push(tokio::spawn(async move {
                    start.wait().await;
                    server.listen().await
                }));
            }
            for listen in listens {
                listen.await.expect("listen task").unwrap();
            }
            // The kept listener is the one behind the reported port: its
            // accept task holds the only socket still bound.
            let kept = server.listener.get().expect("a listener was kept");
            assert_eq!(Some(server.port()), kept.port);
            let stream = tokio::time::timeout(
                Duration::from_secs(5),
                tokio::net::TcpStream::connect(("127.0.0.1", server.port())),
            )
            .await
            .expect("the reported port did not answer")
            .expect("the reported port is not the live listener");
            // A socket of an aborted listener may still accept at the TCP
            // level for a moment; only the live one serves a request.
            drop(stream);
            let response = tokio::time::timeout(
                Duration::from_secs(5),
                client
                    .get(format!("http://127.0.0.1:{}/missing", server.port()))
                    .send(),
            )
            .await
            .expect("the reported port did not serve a request")
            .expect("the reported port is not the live listener");
            assert_eq!(response.status(), reqwest::StatusCode::NOT_FOUND);
            server.close().await.unwrap();
        }
    }

    /// Many closes, some cancelled while waiting, all share the listener's
    /// one result, and the accept task is never detached unjoined.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn racing_and_cancelled_closes_all_see_the_listener_result() {
        for _ in 0..50 {
            let server = Arc::new(HttpServer::new(
                DriveRegistry::new(),
                HttpServerOptions {
                    drain_timeout: Duration::from_secs(5),
                    ..HttpServerOptions::default()
                },
            ));
            let release = Arc::new(Notify::new());
            let wait = Arc::clone(&release);
            server.adopt_listener(
                tokio::spawn(async move {
                    wait.notified().await;
                    panic!("injected listener failure");
                }),
                None,
            );
            let mut cancelled = Vec::new();
            let mut closes = Vec::new();
            for index in 0..12 {
                let closing = Arc::clone(&server);
                let close = tokio::spawn(async move { closing.close().await });
                if index % 3 == 0 {
                    cancelled.push(close);
                } else {
                    closes.push(close);
                }
            }
            wait_until_close_is_waiting(&server).await;
            for close in &cancelled {
                close.abort();
            }
            assert!(!server.listener.get().unwrap().done.borrow().is_some());
            release.notify_one();
            let mut errors = Vec::new();
            for close in closes {
                match close.await.expect("close task") {
                    Err(HttpServerError::Join(error)) => errors.push(error),
                    other => panic!("unexpected close result: {other:?}"),
                }
            }
            assert!(errors.iter().all(|error| Arc::ptr_eq(error, &errors[0])));
            assert!(errors[0].is_panic());
            match server.close().await {
                Err(HttpServerError::Join(error)) => assert!(Arc::ptr_eq(&error, &errors[0])),
                other => panic!("unexpected repeat close result: {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn an_unbound_server_closes_without_a_listener() {
        let options = HttpServerOptions {
            port: 4321,
            ..HttpServerOptions::default()
        };
        let server = HttpServer::unbound(DriveRegistry::new(), options);
        server.listen().await.unwrap();
        assert_eq!(server.port(), 4321, "no listener was bound");
        assert!(!server.listener_failed());
        tokio::time::timeout(Duration::from_secs(1), server.close())
            .await
            .expect("close waited for a listener that does not exist")
            .unwrap();
        server.close().await.unwrap();
    }

    #[tokio::test]
    async fn dropping_a_listener_monitor_cancels_its_pending_accept() {
        let (active, started) = tokio::sync::oneshot::channel();
        let (alive, stopped) = tokio::sync::oneshot::channel::<()>();
        let monitor = independent_accept(async move {
            let _alive = alive;
            active.send(std::thread::current().id()).unwrap();
            std::future::pending::<()>().await;
        })
        .unwrap();
        let worker = tokio::time::timeout(Duration::from_secs(5), started)
            .await
            .unwrap()
            .unwrap();
        assert_ne!(worker, std::thread::current().id());

        // A competing listen can lose before its monitor is even polled.
        // The server remains open, so it cannot rely on server shutdown.
        drop(monitor);
        tokio::time::timeout(Duration::from_secs(5), stopped)
            .await
            .expect("the independent accept loop was left running")
            .expect_err("the pending accept should have been dropped");
    }

    #[tokio::test(start_paused = true)]
    async fn one_shutdown_registration_survives_repeated_handover_timeouts() {
        let permits = Arc::new(Semaphore::new(1));
        let held = permits.acquire().await.unwrap();
        let shutdown = Notify::new();
        let mut notified = std::pin::pin!(shutdown.notified());
        notified.as_mut().enable();
        let budget = Duration::from_millis(3);
        for _ in 0..16 {
            let before = tokio::time::Instant::now();
            assert!(
                connection_slot(&permits, true, budget, notified.as_mut())
                    .await
                    .is_none()
            );
            assert!(before.elapsed() >= budget);
        }
        shutdown.notify_waiters();
        let before = tokio::time::Instant::now();
        assert!(
            connection_slot(&permits, true, budget, notified.as_mut())
                .await
                .is_none()
        );
        assert!(before.elapsed().is_zero());
        drop(held);
    }

    #[tokio::test]
    async fn shutdown_cancels_a_pending_connection_even_if_a_slot_opens() {
        let permits = Arc::new(Semaphore::new(1));
        let held = permits.acquire().await.unwrap();
        let shutdown = Notify::new();
        let pending = connection_slot(&permits, true, Duration::from_secs(1), shutdown.notified());
        tokio::pin!(pending);
        tokio::select! {
            biased;
            _ = &mut pending => panic!("admission did not wait for a slot"),
            _ = std::future::ready(()) => {}
        }
        shutdown.notify_waiters();
        drop(held);
        assert!(pending.await.is_none());
        assert_eq!(permits.available_permits(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn only_large_listeners_wait_briefly_for_a_connection_slot() {
        let permits = Arc::new(Semaphore::new(1));
        let held = permits.acquire().await.unwrap();
        let start = tokio::time::Instant::now();
        let attempt = |concurrent, budget| {
            connection_slot(&permits, concurrent, budget, std::future::pending())
        };
        let normal = Duration::from_secs(30);
        assert!(attempt(false, normal).await.is_none());
        assert!(start.elapsed().is_zero());

        for budget in [Duration::from_millis(2), normal] {
            let start = tokio::time::Instant::now();
            assert!(attempt(true, budget).await.is_none());
            let limit = budget.min(CONNECTION_HANDOVER);
            assert!(start.elapsed() >= limit);
            assert!(start.elapsed() <= limit + Duration::from_millis(1));
        }
        let (slot, ()) = tokio::join!(attempt(true, normal), async {
            tokio::time::sleep(Duration::from_millis(5)).await;
            drop(held);
        });
        let slot = slot.expect("replacement should get the vacated slot");
        assert_eq!(permits.available_permits(), 0);
        drop(slot);
        assert_eq!(permits.available_permits(), 1);
    }

    #[tokio::test]
    async fn concurrent_accepts_share_one_limit_and_stop_with_the_listener() {
        const CAPACITY: usize = 1024;
        let server = HttpServer::new(
            DriveRegistry::new(),
            HttpServerOptions {
                max_connections: CAPACITY,
                ..HttpServerOptions::default()
            },
        );
        server.listen().await.unwrap();
        let address = (Ipv4Addr::LOCALHOST, server.port());
        // Leave room for two sockets without opening a thousand FDs in CI.
        let reserved = server
            .connection_permits
            .acquire_many(CAPACITY as u32 - 2)
            .await
            .unwrap();
        let mut sockets = Vec::new();
        for _ in 0..32 {
            sockets.push(tokio::net::TcpStream::connect(address).await.unwrap());
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            while server.connections() + (server.connection_rejections() as usize) < sockets.len() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("listener did not account for every connection");
        assert_eq!(server.connections(), 2);
        assert_eq!(server.connection_rejections(), 30);
        assert_eq!(server.accept_failures(), 0);
        drop(reserved);
        drop(sockets);
        tokio::time::timeout(Duration::from_secs(5), server.close())
            .await
            .expect("accept tasks should all stop")
            .unwrap();
        assert_eq!(server.connections(), 0);
        assert_eq!(server.connection_permits.available_permits(), CAPACITY);
        // Closing also joins the independent accept loops. A detached
        // accept still waiting for a socket would retain its own handle.
        assert_eq!(Arc::strong_count(&server.connection_permits), 1);
        assert!(!server.listener_failed());
    }

    #[tokio::test]
    async fn unexpected_listener_exit_is_visible_before_close() {
        let server = HttpServer::new(DriveRegistry::new(), HttpServerOptions::default());
        let (release, wait) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move { wait.await.unwrap() });
        server.adopt_listener(task, None);
        assert!(!server.listener_failed());
        release.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while !server.listener_failed() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        server.close().await.unwrap();
        assert!(!server.listener_failed());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelled_close_keeps_listener_for_a_retry() {
        let server = Arc::new(HttpServer::new(
            DriveRegistry::new(),
            HttpServerOptions {
                drain_timeout: Duration::from_millis(25),
                ..HttpServerOptions::default()
            },
        ));
        let listener_started = Arc::new(Notify::new());
        let listener_release = Arc::new(Notify::new());
        let started = listener_started.notified();
        tokio::pin!(started);
        started.as_mut().enable();
        let task_started = Arc::clone(&listener_started);
        let task_release = Arc::clone(&listener_release);
        let task = tokio::spawn(async move {
            task_started.notify_waiters();
            task_release.notified().await;
        });
        server.adopt_listener(task, None);

        let drain_guard = TaskGuard::new(
            Arc::clone(&server.state.config.control.background_tasks),
            Arc::clone(&server.state.config.control.drained),
        );
        let first_server = Arc::clone(&server);
        let first_close = tokio::spawn(async move { first_server.close().await });
        tokio::time::timeout(Duration::from_secs(1), &mut started)
            .await
            .expect("listener task did not start");
        wait_until_close_is_waiting(&server).await;

        first_close.abort();
        assert!(
            first_close
                .await
                .expect_err("close was not cancelled")
                .is_cancelled()
        );

        let second = tokio::time::timeout(Duration::from_secs(1), server.close())
            .await
            .expect("retry close hung after first close cancellation");
        assert!(matches!(second, Err(HttpServerError::Timeout)));

        listener_release.notify_one();
        let drain_retry = tokio::time::timeout(Duration::from_secs(1), server.close())
            .await
            .expect("drain retry hung after listener completion");
        assert!(matches!(drain_retry, Err(HttpServerError::Timeout)));

        drop(drain_guard);
        server
            .close()
            .await
            .expect("final close after drain release");
    }

    #[tokio::test]
    async fn only_h1_needs_a_connection_kill_both_obey_the_server_stop() {
        for h2 in [true, false] {
            let kill = ConnectionKill::for_protocol(h2);
            assert_eq!(kill.is_none(), h2);
            let (stop, mut receiver) = watch::channel(false);
            let mut waiting = std::pin::pin!(connection_stop(kill.as_ref(), &mut receiver));
            tokio::select! {
                biased;
                () = &mut waiting => panic!("stopped before the drain deadline"),
                () = std::future::ready(()) => {}
            }
            stop.send_replace(true);
            tokio::time::timeout(Duration::from_secs(1), waiting)
                .await
                .unwrap();
        }
        let kill = ConnectionKill::for_protocol(false).unwrap();
        let (stop, mut receiver) = watch::channel(false);
        drop(stop);
        let mut waiting = std::pin::pin!(connection_stop(Some(&kill), &mut receiver));
        tokio::select! {
            biased;
            () = &mut waiting => panic!("dropping a sender alone stopped the connection"),
            () = std::future::ready(()) => {}
        }
        kill.0.notify_one();
        tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn prior_knowledge_http2_roundtrip_and_drain() {
        let server = HttpServer::new(
            DriveRegistry::new(),
            HttpServerOptions {
                http2_prior_knowledge: true,
                ..HttpServerOptions::default()
            },
        );
        server.listen().await.unwrap();
        let client = reqwest::Client::builder()
            .tls_built_in_root_certs(false)
            .no_proxy()
            .http2_prior_knowledge()
            .build()
            .unwrap();
        let response = client
            .get(format!("http://127.0.0.1:{}/missing", server.port()))
            .send()
            .await
            .unwrap();
        assert_eq!(response.version(), hyper::Version::HTTP_2);
        assert!(!response.status().is_success());
        let _ = response.bytes().await.unwrap();
        server.close().await.unwrap();
        assert_eq!(server.connections(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelled_close_after_listener_join_keeps_finished_state() {
        let server = Arc::new(HttpServer::new(
            DriveRegistry::new(),
            HttpServerOptions {
                drain_timeout: Duration::from_secs(10),
                ..HttpServerOptions::default()
            },
        ));
        let listener_release = Arc::new(Notify::new());
        let task_release = Arc::clone(&listener_release);
        let task = tokio::spawn(async move {
            task_release.notified().await;
        });
        server.adopt_listener(task, None);
        let drain_guard = TaskGuard::new(
            Arc::clone(&server.state.config.control.background_tasks),
            Arc::clone(&server.state.config.control.drained),
        );

        let first_server = Arc::clone(&server);
        let first_close = tokio::spawn(async move { first_server.close().await });
        wait_until_close_is_waiting(&server).await;

        let mut published = server.listener.get().expect("listener").done.clone();
        listener_release.notify_one();
        let outcome =
            tokio::time::timeout(Duration::from_secs(1), published.wait_for(Option::is_some))
                .await
                .expect("completed listener result was not published")
                .expect("listener supervisor went away")
                .clone();
        assert!(matches!(outcome, Some(CloseOutcome::Success)));

        assert!(
            !first_close.is_finished(),
            "close completed before cancellation"
        );
        first_close.abort();
        assert!(
            first_close
                .await
                .expect_err("close was not cancelled after publication")
                .is_cancelled()
        );
        drop(drain_guard);
        server
            .close()
            .await
            .expect("retry after published-listener cancellation");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_close_callers_share_listener_failure() {
        let server = Arc::new(HttpServer::new(
            DriveRegistry::new(),
            HttpServerOptions {
                drain_timeout: Duration::from_secs(1),
                ..HttpServerOptions::default()
            },
        ));
        let task = tokio::spawn(async {
            panic!("injected listener failure");
        });
        server.adopt_listener(task, None);

        let first_server = Arc::clone(&server);
        let second_server = Arc::clone(&server);
        let (first, second) = tokio::join!(
            tokio::spawn(async move { first_server.close().await }),
            tokio::spawn(async move { second_server.close().await }),
        );
        let first = first
            .expect("first close task panicked")
            .expect_err("first close unexpectedly succeeded");
        let second = second
            .expect("second close task panicked")
            .expect_err("second close unexpectedly succeeded");
        let first = match first {
            HttpServerError::Join(error) => error,
            other => panic!("unexpected first close result: {other:?}"),
        };
        let second = match second {
            HttpServerError::Join(error) => error,
            other => panic!("unexpected second close result: {other:?}"),
        };
        assert!(Arc::ptr_eq(&first, &second));

        let repeat = server
            .close()
            .await
            .expect_err("repeat close unexpectedly succeeded");
        let repeat = match repeat {
            HttpServerError::Join(error) => error,
            other => panic!("unexpected repeat close result: {other:?}"),
        };
        assert!(Arc::ptr_eq(&first, &repeat));
    }
}
