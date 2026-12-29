//! Bounded TLS acceptor and Axum connection supervisor.

use std::{sync::Arc, time::Duration};

use axum::{Extension, Router};
use hyper_util::{
    rt::{TokioExecutor, TokioIo, TokioTimer},
    server::conn::auto,
    service::TowerToHyperService,
};
pub use mesh_transport::{
    ACCEPT_ERROR_BACKOFF, AcceptedSocketDiagnostics, CONNECTION_LIMIT_BODY,
    CONNECTION_LIMIT_RETRY_AFTER_MS, DEFAULT_HANDSHAKE_TIMEOUT, DEFAULT_HTTP1_HEADER_READ_TIMEOUT,
    DEFAULT_MAX_CONCURRENT_HANDSHAKES, DEFAULT_MAX_HTTP1_HEADERS,
    DEFAULT_MAX_HTTP2_HEADER_LIST_BYTES, DEFAULT_MAX_HTTP2_STREAMS, DEFAULT_PRE_REQUEST_TIMEOUT,
    DEFAULT_REFUSAL_MARGIN, DEFAULT_REFUSAL_TIMEOUT, ListenerCapacity, ListenerTimeouts,
    MAX_LISTENER_CONNECTIONS, MAX_REFUSAL_BODY_BYTES, MAX_REFUSAL_MARGIN, TransportError,
    accept_error_backoff, transient_accept_error,
};
use mesh_transport::{RecordSocketDiagnostics, validate_send_buffer};
use socket2::SockRef;
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinSet,
    time::timeout,
};
use tokio_rustls::{TlsAcceptor, server::TlsStream};
use tokio_util::sync::CancellationToken;

use crate::tls::{TlsIdentity, TlsIdentityError, parse_leaf_identity};

/// Optional configuration for accepted public TCP sockets.
///
/// The default is empty and preserves the platform's normal socket defaults.
/// A requested send buffer is applied only after `accept`, so it does not rely
/// on listener-option inheritance, which differs across supported platforms.
#[derive(Clone, Debug, Default)]
pub struct AcceptedSocketOptions {
    /// Requested accepted-socket send buffer size in bytes.
    pub send_buffer_bytes: Option<u32>,
    /// Optional bounded sample of the actual accepted-socket buffer size.
    pub diagnostics: Option<AcceptedSocketDiagnostics>,
    /// A fixed name for this listener (`consumer`, `device`) carried by its
    /// TLS refusal log lines (M6-C52); `None` logs `unnamed`.
    pub listener: Option<&'static str>,
    /// The connection limit and its over-capacity refusal (M6-C153).
    pub capacity: ListenerCapacity,
    /// Connection turnover while the listener is full (M6-C193).  `None`,
    /// the default, never recycles a connection; the relay sets it on the
    /// public consumer listener only.
    pub turnover: Option<crate::ListenerTurnover>,
}

/// Serve an Axum router over TLS 1.3 on a TCP listener.
///
/// The supplied [`rustls::ServerConfig`] must be constructed by
/// [`crate::load_server_config_from_pem`] or an equivalent TLS-1.3-only
/// configuration.  The helper enables HTTP/1.1 and HTTP/2 through ALPN and
/// verifies device/peer client certificates when a client CA is configured.
///
/// Every successful TLS handshake extracts the peer certificate chain from
/// the rustls connection itself.  A [`TlsIdentity`] is placed in request
/// extensions for mTLS listeners; no request header can create or replace it.
/// Consumer configs without client authentication receive no identity
/// extension and remain responsible for HTTP-layer authentication.
///
/// Handshake work is bounded by [`DEFAULT_MAX_CONCURRENT_HANDSHAKES`], and
/// cancellation stops accepting sockets then asks active HTTP/1.1 and HTTP/2
/// connections to drain before their task groups are joined.
///
/// Every connection permit is additionally bounded in time by the default
/// [`ListenerTimeouts`], so a peer that completes the TLS handshake and never
/// sends a complete request is closed and releases its permit.
pub async fn serve(
    listener: TcpListener,
    router: Router,
    config: Arc<rustls::ServerConfig>,
    cancel: CancellationToken,
) -> Result<(), TransportError> {
    serve_with_socket_options(
        listener,
        router,
        config,
        cancel,
        AcceptedSocketOptions::default(),
    )
    .await
}

/// Serve an Axum router while applying bounded options to each accepted TCP
/// socket before its TLS task starts.
///
/// The ordinary [`serve`] entry point leaves platform socket defaults
/// unchanged.  This optioned entry point exists for narrowly scoped transport
/// fixtures and deployments that explicitly need a deterministic accepted
/// socket setting; it never changes the listener's handshake or HTTP limits.
pub async fn serve_with_socket_options(
    listener: TcpListener,
    router: Router,
    config: Arc<rustls::ServerConfig>,
    cancel: CancellationToken,
    socket_options: AcceptedSocketOptions,
) -> Result<(), TransportError> {
    serve_with_listener_options(
        listener,
        router,
        config,
        cancel,
        socket_options,
        ListenerTimeouts::default(),
    )
    .await
}

/// Serve an Axum router with explicit accepted-socket options and explicit
/// bounded listener deadlines.
///
/// Deployments and fixtures that need a tighter or looser pre-request bound use
/// this entry point; [`serve`] and [`serve_with_socket_options`] apply the
/// documented [`ListenerTimeouts`] defaults.  The deadlines are validated
/// before the listener accepts a socket, so an invalid value returns an error
/// and releases the listener instead of serving with an unbounded permit.
pub async fn serve_with_listener_options(
    listener: TcpListener,
    router: Router,
    config: Arc<rustls::ServerConfig>,
    cancel: CancellationToken,
    socket_options: AcceptedSocketOptions,
    timeouts: ListenerTimeouts,
) -> Result<(), TransportError> {
    validate_send_buffer(socket_options.send_buffer_bytes)?;
    timeouts.validate()?;
    let capacity = socket_options.capacity;
    capacity.validate()?;
    let turnover = socket_options.turnover;
    if let Some(turnover) = &turnover {
        turnover.validate()?;
    }
    let acceptor = TlsAcceptor::from(config);
    let permits = Arc::new(tokio::sync::Semaphore::new(capacity.max_connections));
    let refusals = Arc::new(tokio::sync::Semaphore::new(capacity.refusal_margin));
    let mut tasks = JoinSet::new();
    let child_cancel = cancel.child_token();
    let mut first_error = None;
    let listener_name = socket_options.listener.unwrap_or("unnamed");
    // M6-C193: refusals mark the listener under pressure, which is what lets
    // served connections turn their permits over.
    let pressure =
        crate::fairness::ListenerPressure::new(listener_name, socket_options.diagnostics.clone());

    loop {
        // M6-C153: take a slot before accepting.  While neither a connection
        // permit nor a refusal slot is free the listener does not accept, so
        // the kernel listen backlog holds the connection; an accepted socket
        // is never dropped unanswered.
        let slot = tokio::select! {
            biased;
            _ = cancel.cancelled() => break,
            Some(result) = tasks.join_next() => {
                if let Err(error) = joined_result(result) {
                    first_error = Some(error);
                    break;
                }
                continue;
            }
            slot = next_slot(&permits, &refusals) => slot,
        };
        let Some(slot) = slot else { break };
        let (stream, remote_addr) = tokio::select! {
            biased;
            _ = cancel.cancelled() => break,
            Some(result) = tasks.join_next() => {
                // The slot is released and taken again on the next pass.
                if let Err(error) = joined_result(result) {
                    first_error = Some(error);
                    break;
                }
                continue;
            }
            result = listener.accept() => match result {
                Ok(accepted) => accepted,
                Err(error) => match transient_accept_error(&error) {
                    // M6-C155: descriptor or buffer exhaustion, or a peer that
                    // aborted before accept, is not the listener's failure.
                    // Release the slot, back off so a pending connection
                    // cannot spin the loop, and keep serving.
                    Some(class) => {
                        drop(slot);
                        let backoff = accept_error_backoff(class);
                        if backoff.is_zero() {
                            // Peer-caused: retry at once, as axum does, so a
                            // client that connects and resets cannot throttle
                            // the listener.
                            tracing::debug!(listener = listener_name, class, "accept failed; peer went away");
                            continue;
                        }
                        log_accept_error(&ACCEPT_ERROR_LOG, listener_name, class);
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => break,
                            _ = tokio::time::sleep(backoff) => {}
                        }
                        continue;
                    }
                    None => {
                        first_error = Some(TransportError::Accept(error));
                        break;
                    }
                },
            },
        };
        // A permit may have been released while this slot waited in accept.
        let slot = match slot {
            Slot::Refuse(refusal) => match permits.clone().try_acquire_owned() {
                Ok(permit) => {
                    drop(refusal);
                    Slot::Serve(permit)
                }
                Err(_) => Slot::Refuse(refusal),
            },
            serve => serve,
        };
        if let Err(error) = configure_accepted_socket(&stream, &socket_options, remote_addr) {
            first_error = Some(error);
            break;
        }
        let acceptor = acceptor.clone();
        let connection_cancel = child_cancel.child_token();
        match slot {
            Slot::Serve(permit) => {
                let router = router.clone();
                let turnover = turnover.map(|policy| {
                    crate::fairness::ConnectionTurnover::new(policy, pressure.clone())
                });
                tasks.spawn(async move {
                    let _permit = permit;
                    if let Err(error) = serve_connection(
                        stream,
                        acceptor,
                        router,
                        connection_cancel,
                        timeouts,
                        listener_name,
                        turnover,
                    )
                    .await
                    {
                        tracing::debug!(%remote_addr, ?error, "TLS/HTTP connection closed");
                    }
                    Ok::<(), TransportError>(())
                });
            }
            Slot::Refuse(refusal) => {
                pressure.record_full();
                // M6-C193 hand-off: on a listener with turnover, wait briefly
                // (before any TLS work) in the permit queue, so a permit freed
                // by turnover reaches a connection that was already waiting.
                let handoff = turnover.map(|policy| (policy, permits.clone()));
                let router = router.clone();
                let pressure = pressure.clone();
                let diagnostics = socket_options.diagnostics.clone();
                tasks.spawn(async move {
                    if let Some((policy, permits)) = handoff {
                        let permit = tokio::select! {
                            biased;
                            _ = connection_cancel.cancelled() => return Ok(()),
                            permit = timeout(crate::HANDOFF_WAIT, permits.acquire_owned()) => permit,
                        };
                        if let Ok(Ok(permit)) = permit {
                            // The refusal slot is not needed any more.
                            drop(refusal);
                            pressure.record_handoff();
                            let turnover =
                                crate::fairness::ConnectionTurnover::new(policy, pressure);
                            let _permit = permit;
                            if let Err(error) = serve_connection(
                                stream,
                                acceptor,
                                router,
                                connection_cancel,
                                timeouts,
                                listener_name,
                                Some(turnover),
                            )
                            .await
                            {
                                tracing::debug!(%remote_addr, ?error, "TLS/HTTP connection closed");
                            }
                            return Ok(());
                        }
                    }
                    let _refusal = refusal;
                    if let Some(diagnostics) = &diagnostics {
                        diagnostics.record_capacity_refusal();
                    }
                    pressure.record_refusal();
                    if let Some(suppressed) = CAPACITY_REFUSAL_LOG.admit(listener_name) {
                        tracing::info!(
                            phase = "listener_capacity",
                            listener = listener_name,
                            max_connections = capacity.max_connections,
                            suppressed,
                            "refusing connection over the listener connection limit"
                        );
                    }
                    refuse_connection(
                        stream,
                        acceptor,
                        connection_cancel,
                        capacity.refusal_timeout,
                        timeouts,
                        listener_name,
                        &TLS_REFUSAL_LOG,
                    )
                    .await;
                    Ok::<(), TransportError>(())
                });
            }
        }
    }

    if first_error.is_some() {
        cancel.cancel();
    }
    child_cancel.cancel();
    while let Some(result) = tasks.join_next().await {
        let result = match result {
            Ok(result) => result,
            Err(error) => Err(TransportError::Task(error)),
        };
        if let Err(error) = result {
            first_error.get_or_insert(error);
        }
    }
    first_error.map_or(Ok(()), Err)
}

/// A connection permit, or a slot to answer one connection over the limit.
enum Slot {
    Serve(tokio::sync::OwnedSemaphorePermit),
    Refuse(tokio::sync::OwnedSemaphorePermit),
}

/// Wait for a connection permit, or failing that a refusal slot, preferring a
/// permit.  `None` only if a semaphore was closed, which this module never
/// does.
async fn next_slot(
    permits: &Arc<tokio::sync::Semaphore>,
    refusals: &Arc<tokio::sync::Semaphore>,
) -> Option<Slot> {
    if let Ok(permit) = permits.clone().try_acquire_owned() {
        return Some(Slot::Serve(permit));
    }
    if let Ok(refusal) = refusals.clone().try_acquire_owned() {
        return Some(Slot::Refuse(refusal));
    }
    tokio::select! {
        biased;
        permit = permits.clone().acquire_owned() => permit.ok().map(Slot::Serve),
        refusal = refusals.clone().acquire_owned() => refusal.ok().map(Slot::Refuse),
    }
}

fn joined_result(
    result: Result<Result<(), TransportError>, tokio::task::JoinError>,
) -> Result<(), TransportError> {
    match result {
        Ok(result) => result,
        Err(error) => Err(TransportError::Task(error)),
    }
}

/// The process-wide limit on over-capacity refusal lines, keyed by listener.
static CAPACITY_REFUSAL_LOG: std::sync::LazyLock<crate::log_limit::RefusalLogLimiter> =
    std::sync::LazyLock::new(crate::log_limit::RefusalLogLimiter::with_defaults);

/// The `503 CONNECTION_LIMIT` answer.  It is built from constants only: no
/// request data reaches it.
fn connection_limit_response(version: http::Version) -> axum::response::Response {
    let retry_after_seconds = CONNECTION_LIMIT_RETRY_AFTER_MS.div_ceil(1_000);
    let mut response = axum::response::Response::new(axum::body::Body::from(CONNECTION_LIMIT_BODY));
    *response.status_mut() = http::StatusCode::SERVICE_UNAVAILABLE;
    let headers = response.headers_mut();
    headers.insert(
        http::header::CONTENT_TYPE,
        http::HeaderValue::from_static("application/json"),
    );
    headers.insert(
        http::header::RETRY_AFTER,
        http::HeaderValue::from(retry_after_seconds),
    );
    // HTTP/2 forbids connection-specific headers; it closes with GOAWAY.
    if version < http::Version::HTTP_2 {
        headers.insert(
            http::header::CONNECTION,
            http::HeaderValue::from_static("close"),
        );
    }
    response
}

/// Answer every request on an over-capacity connection with
/// [`connection_limit_response`], after reading at most
/// [`MAX_REFUSAL_BODY_BYTES`] of its body.
fn connection_limit_router() -> Router {
    Router::new().fallback(|request: axum::extract::Request| async move {
        let version = request.version();
        // The outcome is ignored: an oversized or broken body still gets the
        // refusal.  Only a body read to its end avoids a reset on close.
        let _ = axum::body::to_bytes(request.into_body(), MAX_REFUSAL_BODY_BYTES).await;
        connection_limit_response(version)
    })
}

/// Serve one over-capacity connection: TLS, one `503 CONNECTION_LIMIT`
/// answer, then a graceful close (`Connection: close` on HTTP/1, GOAWAY on
/// HTTP/2).  The whole life is bounded by `refusal_timeout`; a peer that has
/// not finished by then is dropped, which releases the refusal slot.
async fn refuse_connection(
    stream: TcpStream,
    acceptor: TlsAcceptor,
    cancel: CancellationToken,
    refusal_timeout: Duration,
    timeouts: ListenerTimeouts,
    listener: &'static str,
    tls_refusal_log: &crate::log_limit::RefusalLogLimiter,
) {
    let refusal = async {
        let tls_stream = match acceptor.accept(stream).await {
            Ok(tls_stream) => tls_stream,
            Err(error) => {
                // M6-C156: the same level, label and rate limit as a TLS
                // refusal on a served connection.
                log_handshake_failure(tls_refusal_log, listener, &error);
                return;
            }
        };
        let first_request = CancellationToken::new();
        let service = ObserveFirstRequest {
            inner: TowerToHyperService::new(connection_limit_router().into_service()),
            first_request: first_request.clone(),
        };
        let mut builder = auto::Builder::new(TokioExecutor::new());
        builder
            .http1()
            .timer(TokioTimer::new())
            .keep_alive(false)
            .max_headers(DEFAULT_MAX_HTTP1_HEADERS)
            .header_read_timeout(Some(timeouts.http1_header_read_timeout));
        builder
            .http2()
            .timer(TokioTimer::new())
            .max_concurrent_streams(1)
            .max_header_list_size(DEFAULT_MAX_HTTP2_HEADER_LIST_BYTES);
        let connection = builder.serve_connection(TokioIo::new(tls_stream), service);
        tokio::pin!(connection);
        let mut closing = false;
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled(), if !closing => {
                    connection.as_mut().graceful_shutdown();
                    closing = true;
                }
                _ = &mut connection => return,
                _ = first_request.cancelled(), if !closing => {
                    // One answer per connection: stop accepting further
                    // requests and close once the refusal is written.
                    connection.as_mut().graceful_shutdown();
                    closing = true;
                }
            }
        }
    };
    if timeout(refusal_timeout, refusal).await.is_err() {
        tracing::debug!("over-capacity connection did not finish within the refusal bound");
    }
}

/// Disable Nagle's algorithm on an accepted socket (task row M6-C124).
///
/// Both listeners carry request/reply traffic in small TLS records: a
/// WebSocket frame to a device and the device's reply, or an HTTP response
/// head and body to a consumer.  With Nagle on, a small write that follows an
/// unacknowledged one waits for the peer's delayed ACK (40 ms on Linux).
/// Bulk transfers are unaffected in kind: they fill whole segments, which
/// Nagle never held back.  Listener-option inheritance differs across
/// platforms, so the option is set on each accepted socket.  A failure is
/// connection-local (a peer that already reset makes some platforms refuse
/// the option) and the connection is still served; the diagnostics count it.
fn set_accepted_nodelay(
    stream: &TcpStream,
    diagnostics: Option<&AcceptedSocketDiagnostics>,
    remote_addr: std::net::SocketAddr,
) {
    if let Err(error) = stream.set_nodelay(true) {
        tracing::debug!(%remote_addr, %error, "TCP_NODELAY could not be set on an accepted socket");
    }
    if let Some(diagnostics) = diagnostics {
        diagnostics.record_nodelay(stream.nodelay().unwrap_or(false));
    }
}

fn configure_accepted_socket(
    stream: &TcpStream,
    options: &AcceptedSocketOptions,
    remote_addr: std::net::SocketAddr,
) -> Result<(), TransportError> {
    set_accepted_nodelay(stream, options.diagnostics.as_ref(), remote_addr);
    if options.send_buffer_bytes.is_none() && options.diagnostics.is_none() {
        return Ok(());
    }

    let socket = SockRef::from(stream);
    if let Some(requested_bytes) = options.send_buffer_bytes {
        socket
            .set_send_buffer_size(requested_bytes as usize)
            .map_err(|source| TransportError::SocketConfiguration {
                requested_bytes,
                source,
            })?;
    }
    let actual_bytes =
        socket
            .send_buffer_size()
            .map_err(|source| TransportError::SocketConfiguration {
                requested_bytes: options.send_buffer_bytes.unwrap_or_default(),
                source,
            })?;
    if let Some(diagnostics) = &options.diagnostics {
        diagnostics.record_send_buffer_bytes(actual_bytes);
    }
    tracing::debug!(
        %remote_addr,
        requested_send_buffer_bytes = options.send_buffer_bytes,
        accepted_send_buffer_bytes = actual_bytes,
        "configured accepted TCP socket"
    );
    Ok(())
}

/// Hyper service wrapper that records the first dispatched request.
///
/// Hyper calls the service only after it has parsed a complete request head, so
/// the first call is the exact boundary between the bounded pre-request phase
/// and an established connection.  The wrapper adds no per-request state and
/// retains no request data.
#[derive(Clone)]
struct ObserveFirstRequest<S> {
    inner: S,
    first_request: CancellationToken,
}

impl<S, R> hyper::service::Service<R> for ObserveFirstRequest<S>
where
    S: hyper::service::Service<R>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    fn call(&self, request: R) -> Self::Future {
        self.first_request.cancel();
        self.inner.call(request)
    }
}

/// Hyper service wrapper that applies connection turnover (task row
/// M6-C193) to each response.
///
/// It counts each dispatched request and, when the listener is under pressure
/// and this connection has used its budget, closes the connection after the
/// response it is returning: `Connection: close` on HTTP/1, a GOAWAY on
/// HTTP/2 (via [`crate::fairness::ConnectionTurnover::goaway`]).  A
/// `101 Switching Protocols` response is never marked, so an upgraded
/// connection (a device or consumer WebSocket) is never recycled, and a
/// response body is never cut: HTTP/1 closes after the body ends, and HTTP/2
/// GOAWAY lets accepted streams finish.
#[derive(Clone)]
struct TurnoverService<S> {
    inner: S,
    turnover: Option<Arc<crate::fairness::ConnectionTurnover>>,
}

impl<S, B, ResBody> hyper::service::Service<http::Request<B>> for TurnoverService<S>
where
    S: hyper::service::Service<http::Request<B>, Response = http::Response<ResBody>>,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
    ResBody: Send + 'static,
{
    type Response = http::Response<ResBody>;
    type Error = S::Error;
    type Future = std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Self::Response, Self::Error>> + Send>,
    >;

    fn call(&self, request: http::Request<B>) -> Self::Future {
        let Some(turnover) = self.turnover.clone() else {
            return Box::pin(self.inner.call(request));
        };
        turnover.on_request();
        let version = request.version();
        let response = self.inner.call(request);
        Box::pin(async move {
            let mut response = response.await?;
            if response.status() != http::StatusCode::SWITCHING_PROTOCOLS && turnover.recycle_now()
            {
                if version < http::Version::HTTP_2 {
                    response.headers_mut().insert(
                        http::header::CONNECTION,
                        http::HeaderValue::from_static("close"),
                    );
                } else {
                    turnover.goaway.cancel();
                }
            }
            Ok(response)
        })
    }
}

async fn serve_connection(
    stream: TcpStream,
    acceptor: TlsAcceptor,
    router: Router,
    cancel: CancellationToken,
    timeouts: ListenerTimeouts,
    listener: &'static str,
    turnover: Option<Arc<crate::fairness::ConnectionTurnover>>,
) -> Result<(), TransportError> {
    let handshake = timeout(timeouts.handshake_timeout, acceptor.accept(stream));
    let tls_stream = match tokio::select! {
        _ = cancel.cancelled() => return Ok(()),
        result = handshake => result,
    } {
        Ok(Ok(stream)) => stream,
        Ok(Err(error)) => {
            // Certificate failures, protocol mismatches, and missing client
            // certificates are expected per-connection authentication failures.
            // Task row M6-C52: a certificate refusal is the answer to "why is
            // my device refused", so it is logged at the default level with a
            // fixed label; anything else (a scanner, a health check's bare
            // TCP close) stays at debug.
            // Any peer that can reach the listener can trigger it, so the
            // line is rate limited per label (review of M6-C52).
            log_handshake_failure(&TLS_REFUSAL_LOG, listener, &error);
            return Ok(());
        }
        Err(_) => {
            tracing::debug!("TLS handshake timed out");
            return Ok(());
        }
    };

    let identity = verified_identity(&tls_stream)?;
    let io = TokioIo::new(tls_stream);
    let router = match identity {
        Some(identity) => router.layer(Extension(identity)),
        None => router,
    };
    let first_request = CancellationToken::new();
    // M6-C193: an HTTP/2 connection chosen for turnover sends GOAWAY; one
    // that has none never does.
    let goaway = turnover
        .as_ref()
        .map_or_else(CancellationToken::new, |turnover| turnover.goaway.clone());
    let service = TurnoverService {
        inner: ObserveFirstRequest {
            inner: TowerToHyperService::new(router.into_service()),
            first_request: first_request.clone(),
        },
        turnover,
    };
    let mut builder = auto::Builder::new(TokioExecutor::new());
    // Hyper discards its header-read deadline and logs a warning when no timer
    // is installed, so install one before configuring that deadline.
    builder
        .http1()
        .timer(TokioTimer::new())
        .max_headers(DEFAULT_MAX_HTTP1_HEADERS)
        .header_read_timeout(Some(timeouts.http1_header_read_timeout));
    builder
        .http2()
        .timer(TokioTimer::new())
        .max_concurrent_streams(DEFAULT_MAX_HTTP2_STREAMS)
        .max_header_list_size(DEFAULT_MAX_HTTP2_HEADER_LIST_BYTES);
    let mut connection = Box::pin(builder.serve_connection_with_upgrades(io, service));

    // The pre-request deadline is armed from the completed handshake and
    // disarmed for good by the first dispatched request.  Returning on the
    // deadline drops the connection future and its TLS stream, which closes the
    // socket and releases this task's listener permit.
    let pre_request_deadline = tokio::time::sleep(timeouts.pre_request_timeout);
    tokio::pin!(pre_request_deadline);
    let mut pre_request_phase = true;
    let mut going_away = false;

    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                connection.as_mut().graceful_shutdown();
                return connection.await.map_err(|error| TransportError::Http(error.to_string()));
            }
            result = &mut connection => {
                return result.map_err(|error| TransportError::Http(error.to_string()));
            }
            _ = goaway.cancelled(), if !going_away => {
                // HTTP/2 turnover (M6-C193): GOAWAY, then every stream
                // already accepted runs to its end before the connection
                // future completes and releases the permit.
                going_away = true;
                connection.as_mut().graceful_shutdown();
            }
            _ = first_request.cancelled(), if pre_request_phase => {
                pre_request_phase = false;
            }
            _ = &mut pre_request_deadline, if pre_request_phase => {
                tracing::debug!(
                    pre_request_timeout_ms = timeouts.pre_request_timeout.as_millis(),
                    "closing connection that dispatched no request before the pre-request deadline"
                );
                return Ok(());
            }
        }
    }
}

/// Log a failed TLS handshake: a certificate refusal at `info` with its fixed
/// label, rate limited per label; anything else at `debug`.  Served and
/// over-capacity connections share it (M6-C156).  Returns the refusal label,
/// if the failure had one.
fn log_handshake_failure(
    limiter: &crate::log_limit::RefusalLogLimiter,
    listener: &'static str,
    error: &std::io::Error,
) -> Option<&'static str> {
    match tls_refusal_label(error) {
        Some(refusal) => {
            log_tls_refusal(limiter, listener, refusal);
            Some(refusal)
        }
        None => {
            tracing::debug!(?error, "TLS handshake rejected");
            None
        }
    }
}

/// The process-wide limit on `accept failed` lines, keyed by error class.
static ACCEPT_ERROR_LOG: std::sync::LazyLock<crate::log_limit::RefusalLogLimiter> =
    std::sync::LazyLock::new(crate::log_limit::RefusalLogLimiter::with_defaults);

/// Write one `accept failed` line for `class` unless `limiter` suppresses it.
fn log_accept_error(
    limiter: &crate::log_limit::RefusalLogLimiter,
    listener: &'static str,
    class: &'static str,
) -> bool {
    match limiter.admit(class) {
        Some(suppressed) => {
            tracing::warn!(
                phase = "accept_error",
                listener,
                class,
                suppressed,
                backoff_ms = ACCEPT_ERROR_BACKOFF.as_millis() as u64,
                "accept failed; backing off and continuing to serve"
            );
            true
        }
        None => false,
    }
}

/// The process-wide limit on `TLS handshake refused` lines.
static TLS_REFUSAL_LOG: std::sync::LazyLock<crate::log_limit::RefusalLogLimiter> =
    std::sync::LazyLock::new(crate::log_limit::RefusalLogLimiter::with_defaults);

/// Write one `TLS handshake refused` line for `refusal` on `listener` unless
/// `limiter` suppresses it; returns whether it was written.  An admitted line
/// carries `suppressed`, the number of lines for this label the limiter
/// dropped since the previous one.
pub fn log_tls_refusal(
    limiter: &crate::log_limit::RefusalLogLimiter,
    listener: &'static str,
    refusal: &'static str,
) -> bool {
    match limiter.admit(refusal) {
        Some(suppressed) => {
            tracing::info!(
                phase = "tls_refused",
                listener,
                refusal,
                suppressed,
                "TLS handshake refused"
            );
            true
        }
        None => false,
    }
}

/// A fixed, payload-free label for a TLS handshake that failed over a
/// certificate, on either side (task row M6-C52), or `None` for any other
/// handshake failure.  The labels name the rustls error class only: no
/// certificate content, subject, address or alert detail beyond its fixed
/// name reaches the log.
pub(crate) fn tls_refusal_label(error: &std::io::Error) -> Option<&'static str> {
    use rustls::{AlertDescription, CertificateError, Error};
    let error = error.get_ref()?.downcast_ref::<Error>()?;
    Some(match error {
        Error::NoCertificatesPresented => "client_certificate_missing",
        Error::InvalidCertificate(certificate) => match certificate {
            CertificateError::Expired | CertificateError::ExpiredContext { .. } => {
                "client_certificate_expired"
            }
            CertificateError::NotValidYet | CertificateError::NotValidYetContext { .. } => {
                "client_certificate_not_yet_valid"
            }
            CertificateError::UnknownIssuer => "client_certificate_unknown_issuer",
            CertificateError::BadSignature => "client_certificate_bad_signature",
            CertificateError::Revoked => "client_certificate_revoked",
            CertificateError::InvalidPurpose | CertificateError::InvalidPurposeContext { .. } => {
                "client_certificate_wrong_purpose"
            }
            _ => "client_certificate_invalid",
        },
        // The peer refused this listener's own certificate.
        Error::AlertReceived(alert) => match alert {
            AlertDescription::UnknownCA => "peer_refused_server_certificate_unknown_ca",
            AlertDescription::CertificateExpired => "peer_refused_server_certificate_expired",
            AlertDescription::BadCertificate
            | AlertDescription::UnsupportedCertificate
            | AlertDescription::CertificateUnknown
            | AlertDescription::CertificateRevoked
            | AlertDescription::BadCertificateStatusResponse => "peer_refused_server_certificate",
            _ => return None,
        },
        _ => return None,
    })
}

fn verified_identity<S>(stream: &TlsStream<S>) -> Result<Option<TlsIdentity>, TransportError> {
    let certificates = stream.get_ref().1.peer_certificates();
    certificates
        .map(parse_leaf_identity)
        .transpose()
        .map_err(|error: TlsIdentityError| TransportError::Http(error.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEST_SEND_BUFFER_BYTES: u32 = 16 * 1024;

    fn test_server_config() -> Arc<rustls::ServerConfig> {
        let builder =
            rustls::ServerConfig::builder_with_provider(mount_rs_core::aws_lc_provider().into())
                .with_protocol_versions(&[&rustls::version::TLS13])
                .expect("TLS 1.3 is supported by the test provider")
                .with_no_client_auth();
        Arc::new(
            builder.with_cert_resolver(Arc::new(rustls::server::ResolvesServerCertUsingSni::new())),
        )
    }

    /// M6-C52: certificate refusals on either side get a fixed label that is
    /// logged at the default level; every other handshake failure -- a
    /// scanner, a load balancer's bare TCP close -- gets none and stays at
    /// debug.  The labels are the only thing logged, so no certificate
    /// content can reach the line.
    /// Review of M6-C52: a peer that presents no client certificate, as fast
    /// as it likes, gets at most the limiter's burst of lines per window.
    #[test]
    fn tls_refusal_lines_are_rate_limited() {
        let limiter = crate::log_limit::RefusalLogLimiter::new(5, Duration::from_secs(60));
        let written = (0..500)
            .filter(|_| log_tls_refusal(&limiter, "device", "client_certificate_missing"))
            .count();
        assert_eq!(written, 5);
    }

    #[test]
    fn only_certificate_refusals_are_labelled_for_the_default_log() {
        use rustls::{AlertDescription, CertificateError, Error};
        let io = |error: Error| std::io::Error::new(std::io::ErrorKind::InvalidData, error);
        for (error, label) in [
            (Error::NoCertificatesPresented, "client_certificate_missing"),
            (
                Error::InvalidCertificate(CertificateError::Expired),
                "client_certificate_expired",
            ),
            (
                Error::InvalidCertificate(CertificateError::NotValidYet),
                "client_certificate_not_yet_valid",
            ),
            (
                Error::InvalidCertificate(CertificateError::UnknownIssuer),
                "client_certificate_unknown_issuer",
            ),
            (
                Error::AlertReceived(AlertDescription::UnknownCA),
                "peer_refused_server_certificate_unknown_ca",
            ),
            (
                Error::AlertReceived(AlertDescription::BadCertificate),
                "peer_refused_server_certificate",
            ),
        ] {
            assert_eq!(tls_refusal_label(&io(error)), Some(label), "{label}");
        }
        for unlabelled in [
            io(Error::AlertReceived(AlertDescription::ProtocolVersion)),
            io(Error::DecryptError),
            std::io::Error::from(std::io::ErrorKind::UnexpectedEof),
            std::io::Error::other("not a rustls error"),
        ] {
            assert_eq!(tls_refusal_label(&unlabelled), None, "{unlabelled:?}");
        }
    }

    #[tokio::test]
    async fn invalid_listener_timeouts_return_and_release_listener() {
        let listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("bind invalid-timeout test listener");
        let address = listener.local_addr().expect("listener address");
        let server = tokio::spawn(serve_with_listener_options(
            listener,
            Router::new(),
            test_server_config(),
            CancellationToken::new(),
            AcceptedSocketOptions::default(),
            ListenerTimeouts {
                pre_request_timeout: Duration::ZERO,
                ..ListenerTimeouts::default()
            },
        ));

        let error = timeout(Duration::from_secs(1), server)
            .await
            .expect("invalid timeout did not fail before the deadline")
            .expect("invalid-timeout supervisor task panicked")
            .expect_err("invalid timeout unexpectedly started the listener");
        assert!(matches!(
            error,
            TransportError::InvalidListenerTimeouts {
                field: "pre_request_timeout",
                ..
            }
        ));

        // Five seconds, not one: Windows answers a connect to a closed
        // loopback port only after retrying the refused SYN (about two
        // seconds), where Unix refuses at once. The assertion below is what
        // can fail; this bound only keeps the check from hanging.
        let connection = timeout(Duration::from_secs(5), TcpStream::connect(address))
            .await
            .expect("released listener connection check timed out");
        assert!(
            connection.is_err(),
            "listener remained reachable after timeout validation failure"
        );
    }

    #[tokio::test]
    async fn accepted_socket_send_buffer_option_is_observed_after_accept() {
        let listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("bind transport test listener");
        let address = listener.local_addr().expect("listener address");
        let cancel = CancellationToken::new();
        let diagnostics = AcceptedSocketDiagnostics::new();
        let server = tokio::spawn(serve_with_socket_options(
            listener,
            Router::new(),
            test_server_config(),
            cancel.clone(),
            AcceptedSocketOptions {
                send_buffer_bytes: Some(TEST_SEND_BUFFER_BYTES),
                diagnostics: Some(diagnostics.clone()),
                listener: None,
                capacity: ListenerCapacity::default(),
                turnover: None,
            },
        ));

        let client = TcpStream::connect(address)
            .await
            .expect("connect accepted-socket test client");
        let effective = timeout(Duration::from_secs(1), async {
            loop {
                if let Some(bytes) = diagnostics.last_send_buffer_bytes() {
                    break bytes;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("accepted socket was not configured before the deadline");
        assert!(
            effective > 0,
            "platform returned an empty effective send-buffer sample"
        );

        cancel.cancel();
        drop(client);
        let result = timeout(Duration::from_secs(1), server)
            .await
            .expect("transport supervisor did not join after cancellation")
            .expect("transport supervisor task panicked");
        assert!(result.is_ok(), "cancellation returned an error: {result:?}");
    }

    /// Task row M6-C124: every accepted socket has `TCP_NODELAY` set, with no
    /// socket option requested — the listener default, which is what the
    /// relay's consumer and device listeners use.
    #[tokio::test]
    async fn accepted_sockets_have_nodelay_set_by_default() {
        let listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("bind nodelay test listener");
        let address = listener.local_addr().expect("listener address");
        let cancel = CancellationToken::new();
        let diagnostics = AcceptedSocketDiagnostics::new();
        let server = tokio::spawn(serve_with_socket_options(
            listener,
            Router::new(),
            test_server_config(),
            cancel.clone(),
            AcceptedSocketOptions {
                send_buffer_bytes: None,
                diagnostics: Some(diagnostics.clone()),
                listener: None,
                capacity: ListenerCapacity::default(),
                turnover: None,
            },
        ));

        let mut clients = Vec::new();
        for _ in 0..3 {
            clients.push(
                TcpStream::connect(address)
                    .await
                    .expect("connect nodelay test client"),
            );
        }
        let counts = timeout(Duration::from_secs(5), async {
            loop {
                let (set, unset) = diagnostics.nodelay_counts();
                if set + unset >= 3 {
                    break (set, unset);
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("accepted sockets were not observed before the deadline");
        assert_eq!(
            counts,
            (3, 0),
            "every accepted socket must have TCP_NODELAY set (set, unset)"
        );

        cancel.cancel();
        drop(clients);
        let result = timeout(Duration::from_secs(1), server)
            .await
            .expect("transport supervisor did not join after cancellation")
            .expect("transport supervisor task panicked");
        assert!(result.is_ok(), "cancellation returned an error: {result:?}");
    }

    /// M6-C124 with M6-C153: a connection accepted into the over-capacity
    /// refusal margin (answered `503 CONNECTION_LIMIT`, not served) gets
    /// `TCP_NODELAY` too.  With a limit of one, the second connection is
    /// refused; both must be counted as set.
    #[tokio::test]
    async fn a_connection_refused_for_capacity_has_nodelay_set() {
        let listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("bind refused-nodelay test listener");
        let address = listener.local_addr().expect("listener address");
        let cancel = CancellationToken::new();
        let diagnostics = AcceptedSocketDiagnostics::new();
        let server = tokio::spawn(serve_with_socket_options(
            listener,
            Router::new(),
            test_server_config(),
            cancel.clone(),
            AcceptedSocketOptions {
                send_buffer_bytes: None,
                diagnostics: Some(diagnostics.clone()),
                listener: None,
                capacity: ListenerCapacity {
                    max_connections: 1,
                    refusal_margin: 1,
                    ..ListenerCapacity::default()
                },
                turnover: None,
            },
        ));

        let served = TcpStream::connect(address)
            .await
            .expect("connect the served client");
        // The served connection holds the only permit before the next arrives.
        timeout(Duration::from_secs(5), async {
            while diagnostics.nodelay_counts().0 + diagnostics.nodelay_counts().1 < 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the served connection was not accepted before the deadline");
        let refused = TcpStream::connect(address)
            .await
            .expect("connect the over-capacity client");
        let counts = timeout(Duration::from_secs(5), async {
            loop {
                let (set, unset) = diagnostics.nodelay_counts();
                if diagnostics.capacity_refusals() >= 1 && set + unset >= 2 {
                    break (set, unset);
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the over-capacity connection was not accepted before the deadline");
        assert_eq!(
            diagnostics.capacity_refusals(),
            1,
            "the second connection is refused"
        );
        assert_eq!(
            counts,
            (2, 0),
            "the served and the refused socket must both have TCP_NODELAY set (set, unset)"
        );

        cancel.cancel();
        drop((served, refused));
        let result = timeout(Duration::from_secs(5), server)
            .await
            .expect("transport supervisor did not join after cancellation")
            .expect("transport supervisor task panicked");
        assert!(result.is_ok(), "cancellation returned an error: {result:?}");
    }

    #[tokio::test]
    async fn invalid_accepted_socket_option_returns_and_releases_listener() {
        let listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("bind invalid-option test listener");
        let address = listener.local_addr().expect("listener address");
        let server = tokio::spawn(serve_with_socket_options(
            listener,
            Router::new(),
            test_server_config(),
            CancellationToken::new(),
            AcceptedSocketOptions {
                send_buffer_bytes: Some(0),
                diagnostics: None,
                listener: None,
                capacity: ListenerCapacity::default(),
                turnover: None,
            },
        ));

        let error = timeout(Duration::from_secs(1), server)
            .await
            .expect("invalid option did not fail before the deadline")
            .expect("invalid-option supervisor task panicked")
            .expect_err("invalid option unexpectedly started the listener");
        assert!(matches!(
            error,
            TransportError::InvalidSocketConfiguration { requested_bytes: 0 }
        ));

        // Five seconds, not one: Windows answers a connect to a closed
        // loopback port only after retrying the refused SYN (about two
        // seconds), where Unix refuses at once. The assertion below is what
        // can fail; this bound only keeps the check from hanging.
        let connection = timeout(Duration::from_secs(5), TcpStream::connect(address))
            .await
            .expect("released listener connection check timed out");
        assert!(
            connection.is_err(),
            "listener remained reachable after configuration failure"
        );
    }
}

#[cfg(test)]
mod accept_error_tests {
    use super::*;

    /// The accept-error line is rate limited per class like the TLS lines.
    #[test]
    fn accept_error_lines_are_rate_limited() {
        let limiter = crate::log_limit::RefusalLogLimiter::new(3, Duration::from_secs(60));
        let written = (0..100)
            .filter(|_| {
                log_accept_error(&limiter, "consumer", "process_file_descriptors_exhausted")
            })
            .count();
        assert_eq!(written, 3);
    }

    /// M6-C156: a certificate refusal on an over-capacity connection is logged
    /// through the same labelled, rate-limited path as on a served one.  The
    /// limiter admits one line, so the refusal consuming it is observable: a
    /// further admit for the same label is suppressed.  Red before the fix,
    /// which returned without logging.
    #[tokio::test]
    async fn refused_connection_tls_failure_uses_the_tls_refusal_log() {
        use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair, SanType};

        let server_key = KeyPair::generate().expect("server key");
        let mut server_params = CertificateParams::default();
        server_params
            .subject_alt_names
            .push(SanType::DnsName("localhost".try_into().expect("name")));
        let server_cert = server_params.self_signed(&server_key).expect("server cert");
        let ca_key = KeyPair::generate().expect("ca key");
        let mut ca_params = CertificateParams::default();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca_cert = ca_params.self_signed(&ca_key).expect("client ca");
        let server_config = crate::load_server_config_from_pem(
            server_cert.pem().as_bytes(),
            server_key.serialize_pem().as_bytes(),
            Some(ca_cert.pem().as_bytes()),
        )
        .expect("mTLS server config");
        let roots = crate::require_root_certificates(server_cert.pem().as_bytes()).expect("roots");
        let client_config =
            rustls::ClientConfig::builder_with_provider(mount_rs_core::aws_lc_provider().into())
                .with_protocol_versions(&[&rustls::version::TLS13])
                .expect("TLS 1.3")
                .with_root_certificates(roots)
                .with_no_client_auth();

        let listener = TcpListener::bind(("127.0.0.1", 0)).await.expect("bind");
        let address = listener.local_addr().expect("address");
        let client = tokio::spawn(async move {
            let tcp = TcpStream::connect(address).await?;
            let mut tls = tokio_rustls::TlsConnector::from(Arc::new(client_config))
                .connect("localhost".try_into().expect("name"), tcp)
                .await?;
            // TLS 1.3 completes on the client first; reading surfaces the
            // server's refusal of the missing certificate.
            let _ = tokio::io::AsyncReadExt::read(&mut tls, &mut [0_u8; 1]).await;
            Ok::<(), std::io::Error>(())
        });
        let (stream, _) = listener.accept().await.expect("accept");

        let limiter = crate::log_limit::RefusalLogLimiter::new(1, Duration::from_secs(60));
        refuse_connection(
            stream,
            TlsAcceptor::from(server_config),
            CancellationToken::new(),
            Duration::from_secs(5),
            ListenerTimeouts::default(),
            "device",
            &limiter,
        )
        .await;
        let _ = client.await;

        assert_eq!(
            limiter.admit("client_certificate_missing"),
            None,
            "the over-capacity certificate refusal did not reach the TLS refusal log"
        );
    }
}
