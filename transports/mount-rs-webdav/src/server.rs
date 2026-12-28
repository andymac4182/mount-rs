//! Portable HTTP/1.1 adapter for [`crate::session::WebdavSession`].
//!
//! This is deliberately a small Tokio/Hyper server rather than a native mount
//! wrapper.  It binds a TCP socket on macOS and Linux, streams `PUT` bodies
//! through an explicit limit, buffers only bounded XML bodies, and hands the
//! normalized request to the same session used by unit tests.

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU16, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full, channel::Channel, combinators::UnsyncBoxBody};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use mount_rs_core::FsDriver;
use mount_rs_core::turn_gate::{TurnLock, TurnLockGuard};
use tokio::net::TcpListener;
use tokio::sync::{Notify, watch};

use crate::constants::{DEFAULT_HOST, DEFAULT_MAX_REQUEST_BYTES};
use crate::protocol::{DavFault, WebdavError, WebdavRequestHead, WebdavResponse};
use crate::session::{WebdavRequestBody, WebdavSession, WebdavSessionHooks, WebdavSessionOptions};

pub const DEFAULT_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

type BoxError = Box<dyn std::error::Error + Send + Sync>;
type HttpBody = UnsyncBoxBody<Bytes, BoxError>;

/// A bind rejected before a socket is opened.
#[derive(Debug, Clone)]
pub struct WebdavBindError {
    pub host: String,
    pub message: String,
}

impl fmt::Display for WebdavBindError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for WebdavBindError {}

/// The transport phase that terminated a WebDAV listener or connection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WebdavTransportErrorKind {
    Accept,
    Connection,
}

/// A transport failure reported to an embedding server.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WebdavTransportError {
    pub kind: WebdavTransportErrorKind,
    pub peer: Option<String>,
    pub message: String,
}

/// Synchronous callback used by the transport task to report one terminal
/// listener or connection failure.
pub type WebdavTransportErrorHook = Arc<dyn Fn(WebdavTransportError) + Send + Sync + 'static>;

/// Optional hooks for a [`WebdavServer`]. Kept separate from
/// [`WebdavServerOptions`] so existing option literals remain compatible.
#[derive(Clone, Default)]
pub struct WebdavServerHooks {
    pub on_transport_error: Option<WebdavTransportErrorHook>,
}

#[derive(Debug)]
pub enum WebdavServerError {
    Bind(std::io::Error),
    Io(std::io::Error),
    Join(tokio::task::JoinError),
}

impl fmt::Display for WebdavServerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bind(error) | Self::Io(error) => error.fmt(f),
            Self::Join(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for WebdavServerError {}

/// Server configuration.  Session settings are kept together so the request
/// layer remains reusable without a socket.
#[derive(Debug, Clone)]
pub struct WebdavServerOptions {
    pub host: String,
    pub port: u16,
    pub drain_timeout: Duration,
    pub max_request_bytes: usize,
    pub session: WebdavSessionOptions,
}

impl Default for WebdavServerOptions {
    fn default() -> Self {
        Self {
            host: DEFAULT_HOST.to_owned(),
            port: 0,
            drain_timeout: DEFAULT_DRAIN_TIMEOUT,
            max_request_bytes: DEFAULT_MAX_REQUEST_BYTES,
            session: WebdavSessionOptions::default(),
        }
    }
}

impl WebdavServerOptions {
    pub fn with_credentials(
        mut self,
        username: impl Into<String>,
        password: impl Into<String>,
    ) -> Self {
        self.session.credentials = Some(crate::session::WebdavCredentials {
            username: username.into(),
            password: password.into(),
        });
        self
    }

    pub fn with_host(mut self, host: impl Into<String>) -> Self {
        self.host = host.into();
        self
    }

    pub fn with_port(mut self, port: u16) -> Self {
        self.port = port;
        self
    }

    pub fn with_session_options(mut self, options: WebdavSessionOptions) -> Self {
        self.session = options;
        self
    }
}

/// Accept a concrete driver or the requested `Arc<dyn FsDriver>` form without
/// putting an `Arc` wrapper inside another `Arc`.
struct ServerState {
    task: Option<tokio::task::JoinHandle<()>>,
    /// Set by [`WebdavServer::shutdown`] and never cleared: `listen` reads
    /// it under the same lock, so a server shut down stays down.
    closed: bool,
}

#[derive(Clone)]
struct StreamControl {
    background_tasks: Arc<AtomicUsize>,
    drained: Arc<Notify>,
    shutdown: Arc<Notify>,
    closing: Arc<AtomicUsize>,
}

struct ConnectionRegistry {
    active: AtomicUsize,
    /// Bumped to abort every connection task spawned so far. Each task
    /// watches the generation it was spawned under, so nothing is registered
    /// per connection and nothing is removed when one ends.
    abort: watch::Sender<u64>,
}

impl Default for ConnectionRegistry {
    fn default() -> Self {
        Self {
            active: AtomicUsize::new(0),
            abort: watch::Sender::new(0),
        }
    }
}

impl ConnectionRegistry {
    fn active(&self) -> usize {
        self.active.load(Ordering::Acquire)
    }

    /// Spawn a connection task that `abort_all` can stop. The receiver is
    /// taken before the task exists, so an abort that follows this call is
    /// seen even if the task has not been polled yet. A connection guard is
    /// moved into the future before it is spawned, so stopping a task before
    /// its first poll still decrements the active count on future drop.
    fn spawn<F>(&self, future: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let mut aborted = self.abort.subscribe();
        tokio::spawn(async move {
            tokio::select! {
                biased;
                // The sender lives in the registry the future's guard holds,
                // so this only resolves for a new generation.
                _ = aborted.changed() => {}
                _ = future => {}
            }
        });
    }

    fn abort_all(&self) {
        self.abort.send_modify(|generation| *generation += 1);
    }
}

/// A running or runnable WebDAV HTTP server.
pub struct WebdavServer {
    pub session: Arc<WebdavSession>,
    host: String,
    requested_port: u16,
    actual_port: AtomicU16,
    max_request_bytes: usize,
    drain_timeout: Duration,
    shutdown: Arc<Notify>,
    closing: Arc<AtomicUsize>,
    drained: Arc<Notify>,
    background_tasks: Arc<AtomicUsize>,
    /// Held across `listen` and `close`, which are the only users of the
    /// accept task it guards.
    lifecycle: TurnLock<ServerState>,
    connections: Arc<ConnectionRegistry>,
    hooks: WebdavServerHooks,
}

impl fmt::Debug for WebdavServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebdavServer")
            .field("host", &self.host)
            .field("port", &self.port())
            .field("connections", &self.connections())
            .finish()
    }
}

impl WebdavServer {
    fn new(
        driver: Arc<dyn FsDriver>,
        options: WebdavServerOptions,
        hooks: WebdavServerHooks,
        session_hooks: WebdavSessionHooks,
    ) -> Self {
        let mut session = WebdavSession::new_with_hooks(driver, options.session, session_hooks);
        let background_tasks = Arc::new(AtomicUsize::new(0));
        let drained = Arc::new(Notify::new());
        session.transfer_tasks = Some(TransferTasks {
            counter: background_tasks.clone(),
            drained: drained.clone(),
        });
        Self {
            session: Arc::new(session),
            host: options.host,
            requested_port: options.port,
            actual_port: AtomicU16::new(options.port),
            max_request_bytes: options.max_request_bytes,
            drain_timeout: options.drain_timeout,
            shutdown: Arc::new(Notify::new()),
            closing: Arc::new(AtomicUsize::new(0)),
            drained,
            background_tasks,
            lifecycle: TurnLock::new(ServerState {
                task: None,
                closed: false,
            }),
            connections: Arc::new(ConnectionRegistry::default()),
            hooks,
        }
    }

    pub fn host(&self) -> &str {
        &self.host
    }

    pub fn port(&self) -> u16 {
        self.actual_port.load(Ordering::Acquire)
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
        self.connections.active()
    }

    pub async fn listen(&self) -> Result<(), WebdavServerError> {
        let mut lifecycle = self.lifecycle.lock().await;
        if lifecycle.closed {
            return Err(WebdavServerError::Io(std::io::Error::other(
                "server is closed",
            )));
        }
        let running = task_is_running(lifecycle.task.as_ref());
        let closing = self.closing.load(Ordering::Acquire) != 0;
        if closing {
            return Err(WebdavServerError::Io(std::io::Error::other(if running {
                "WebDAV server is closing"
            } else {
                "WebDAV server is still draining connections"
            })));
        }
        if running {
            return Ok(());
        }
        let address = socket_address(&self.host, self.requested_port)
            .await
            .map_err(WebdavServerError::Bind)?;
        self.closing.store(0, Ordering::Release);
        let listener = TcpListener::bind(address)
            .await
            .map_err(WebdavServerError::Bind)?;
        let port = listener.local_addr().map_err(WebdavServerError::Io)?.port();
        self.actual_port.store(port, Ordering::Release);
        let session = Arc::clone(&self.session);
        let shutdown = Arc::clone(&self.shutdown);
        let max_request_bytes = self.max_request_bytes;
        let counter_for_task = Arc::clone(&self.connections);
        let drained_for_task = Arc::clone(&self.drained);
        let closing_for_task = Arc::clone(&self.closing);
        let stream_control_for_task = StreamControl {
            background_tasks: Arc::clone(&self.background_tasks),
            drained: Arc::clone(&self.drained),
            shutdown: Arc::clone(&self.shutdown),
            closing: Arc::clone(&self.closing),
        };
        let hooks_for_task = self.hooks.clone();
        let task = tokio::spawn(async move {
            loop {
                let shutdown_notified = shutdown.notified();
                tokio::pin!(shutdown_notified);
                shutdown_notified.as_mut().enable();
                if closing_for_task.load(Ordering::Acquire) != 0 {
                    break;
                }
                tokio::select! {
                    _ = shutdown_notified => break,
                    (stream, peer) = accept_next(|| listener.accept(), |error| {
                        report(&hooks_for_task, WebdavTransportError {
                            kind: WebdavTransportErrorKind::Accept,
                            peer: None,
                            message: error.to_string(),
                        });
                    }) => {
                        let session = Arc::clone(&session);
                        let connections = Arc::clone(&counter_for_task);
                        let drained = Arc::clone(&drained_for_task);
                        let shutdown = Arc::clone(&shutdown);
                        let closing = Arc::clone(&closing_for_task);
                        let hooks = hooks_for_task.clone();
                        let stream_control = stream_control_for_task.clone();
                        let peer = peer.to_string();
                        connections.active.fetch_add(1, Ordering::AcqRel);
                        let guard = ConnectionGuard {
                            connections: Arc::clone(&connections),
                            drained,
                        };
                        connections.spawn(async move {
                            let _guard = guard;
                            let service = service_fn(move |request| {
                                handle_request(
                                    request,
                                    Arc::clone(&session),
                                    max_request_bytes,
                                    stream_control.clone(),
                                )
                            });
                            let io = TokioIo::new(stream);
                            let connection = hyper::server::conn::http1::Builder::new()
                                .keep_alive(true)
                                .serve_connection(io, service);
                            tokio::pin!(connection);
                            let shutdown_notified = shutdown.notified();
                            tokio::pin!(shutdown_notified);
                            shutdown_notified.as_mut().enable();
                            if closing.load(Ordering::Acquire) != 0 {
                                return;
                            }
                            tokio::select! {
                                _ = shutdown_notified => {
                                    connection.as_mut().graceful_shutdown();
                                    if let Err(error) = connection.await {
                                        report(&hooks, WebdavTransportError {
                                            kind: WebdavTransportErrorKind::Connection,
                                            peer: Some(peer),
                                            message: error.to_string(),
                                        });
                                    }
                                }
                                result = &mut connection => {
                                    if let Err(error) = result {
                                        report(&hooks, WebdavTransportError {
                                            kind: WebdavTransportErrorKind::Connection,
                                            peer: Some(peer),
                                            message: error.to_string(),
                                        });
                                    }
                                }
                            }
                        });
                    }
                }
            }
        });
        lifecycle.task = Some(task);
        Ok(())
    }

    pub async fn close(&self) -> Result<(), WebdavServerError> {
        let mut lifecycle = self.lifecycle.lock().await;
        self.close_locked(&mut lifecycle).await
    }

    /// Close the server for good: a `listen` that has not started fails with
    /// "server is closed" from here on, whether or not the close succeeds.
    ///
    /// The mark is made under the lock `listen` and `close` already hold, so
    /// no listener can come up once this has returned. `on_closed` runs under
    /// that lock too, after the mark and before the listener stops, for an
    /// embedder that must stop its own reporting at exactly that point.
    pub async fn shutdown<F>(&self, on_closed: F) -> Result<(), WebdavServerError>
    where
        F: FnOnce(),
    {
        let mut lifecycle = self.lifecycle.lock().await;
        lifecycle.closed = true;
        on_closed();
        self.close_locked(&mut lifecycle).await
    }

    async fn close_locked(
        &self,
        lifecycle: &mut TurnLockGuard<'_, ServerState>,
    ) -> Result<(), WebdavServerError> {
        if lifecycle.task.is_none()
            && self.closing.load(Ordering::Acquire) == 0
            && self.background_tasks.load(Ordering::Acquire) == 0
        {
            return Ok(());
        }
        self.closing.store(1, Ordering::Release);
        self.shutdown.notify_waiters();
        let connections = Arc::clone(&self.connections);
        let drained = Arc::clone(&self.drained);
        let background_tasks = Arc::clone(&self.background_tasks);
        let result = tokio::time::timeout(self.drain_timeout, async {
            // A cancelled close or drain timeout must leave the accept
            // task available for the next close to join.
            if let Some(task_handle) = lifecycle.task.as_mut() {
                let join_result = task_handle.await;
                lifecycle.task = None;
                join_result.map_err(WebdavServerError::Join)?;
            }
            while connections.active() != 0 || background_tasks.load(Ordering::Acquire) != 0 {
                let notified = drained.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if connections.active() == 0 && background_tasks.load(Ordering::Acquire) == 0 {
                    break;
                }
                notified.await;
            }
            Ok(())
        })
        .await;
        match result {
            Ok(result) => {
                if result.is_ok() {
                    self.closing.store(0, Ordering::Release);
                }
                result
            }
            Err(_) => {
                connections.abort_all();
                Err(WebdavServerError::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "WebDAV server close timed out",
                )))
            }
        }
    }
}

impl Drop for WebdavServer {
    fn drop(&mut self) {
        self.closing.store(1, Ordering::Release);
        self.shutdown.notify_waiters();
        self.connections.abort_all();
    }
}

struct ConnectionGuard {
    connections: Arc<ConnectionRegistry>,
    drained: Arc<Notify>,
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        self.connections.active.fetch_sub(1, Ordering::AcqRel);
        self.drained.notify_waiters();
    }
}

async fn handle_request(
    request: Request<Incoming>,
    session: Arc<WebdavSession>,
    max_request_bytes: usize,
    stream_control: StreamControl,
) -> Result<Response<HttpBody>, std::convert::Infallible> {
    let (parts, body) = request.into_parts();
    let mut headers: BTreeMap<String, String> = BTreeMap::new();
    for (name, value) in &parts.headers {
        if let Ok(value) = value.to_str() {
            let name = name.as_str().to_owned();
            if let Some(existing) = headers.get_mut(&name) {
                let separator = if name == "if" { " " } else { "," };
                existing.push_str(separator);
                existing.push_str(value);
            } else {
                headers.insert(name, value.to_owned());
            }
        }
    }
    let head = WebdavRequestHead {
        method: parts.method.as_str().to_owned(),
        target: parts.uri.to_string(),
        headers,
    };
    let is_head = head.method.eq_ignore_ascii_case("HEAD");
    if head
        .headers
        .get("content-length")
        .and_then(|value| value.parse::<usize>().ok())
        .is_some_and(|length| length > max_request_bytes)
    {
        let mut response = session.reject_request(
            &head,
            WebdavError::Fault(
                DavFault::new(413).with_message("the request body exceeds the configured limit"),
            ),
        );
        response
            .headers
            .insert("connection".to_owned(), "close".to_owned());
        return Ok(to_http_response(response, is_head, &stream_control));
    }
    let body = LimitedRequestBody {
        inner: IncomingRequestBody { body },
        limit: max_request_bytes,
        total: 0,
        exceeded: false,
    };
    let response = session.handle_request_stream(head, body).await;
    Ok(to_http_response(response, is_head, &stream_control))
}

struct IncomingRequestBody {
    body: Incoming,
}

impl WebdavRequestBody for IncomingRequestBody {
    fn poll_next_chunk(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Bytes, WebdavError>>> {
        loop {
            let this = self.as_mut().get_mut();
            let mut frame = std::pin::pin!(this.body.frame());
            match Future::poll(frame.as_mut(), cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Ready(Some(Err(error))) => {
                    return Poll::Ready(Some(Err(WebdavError::Body(error.to_string()))));
                }
                Poll::Ready(Some(Ok(frame))) => match frame.into_data() {
                    Ok(data) => return Poll::Ready(Some(Ok(data))),
                    Err(_trailers) => continue,
                },
            }
        }
    }
}

struct LimitedRequestBody<B> {
    inner: B,
    limit: usize,
    total: usize,
    exceeded: bool,
}

impl<B> WebdavRequestBody for LimitedRequestBody<B>
where
    B: WebdavRequestBody + Unpin,
{
    fn poll_next_chunk(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Bytes, WebdavError>>> {
        loop {
            let this = self.as_mut().get_mut();
            if this.exceeded {
                match Pin::new(&mut this.inner).poll_next_chunk(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(None) => return Poll::Ready(None),
                    Poll::Ready(Some(Ok(_))) | Poll::Ready(Some(Err(_))) => continue,
                }
            }
            match Pin::new(&mut this.inner).poll_next_chunk(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Ready(Some(Err(error))) => return Poll::Ready(Some(Err(error))),
                Poll::Ready(Some(Ok(data))) => {
                    if this.total.saturating_add(data.len()) > this.limit {
                        this.exceeded = true;
                        return Poll::Ready(Some(Err(WebdavError::Fault(
                            DavFault::new(413)
                                .with_message("the request body exceeds the configured limit"),
                        ))));
                    }
                    this.total += data.len();
                    return Poll::Ready(Some(Ok(data)));
                }
            }
        }
    }
}

fn to_http_response(
    response: WebdavResponse,
    head: bool,
    stream_control: &StreamControl,
) -> Response<HttpBody> {
    let status = StatusCode::from_u16(response.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let headers = response.headers;
    let body = if head {
        full_body(Bytes::new())
    } else {
        match response.body {
            None => full_body(Bytes::new()),
            Some(crate::protocol::WebdavBody::Bytes(bytes)) => full_body(Bytes::from(bytes)),
            Some(crate::protocol::WebdavBody::File(file)) => {
                stream_file(file, stream_control.clone())
            }
        }
    };
    let mut builder = Response::builder().status(status);
    for (name, value) in headers {
        builder = builder.header(name, value);
    }
    builder
        .body(body)
        .unwrap_or_else(|_| Response::new(full_body(Bytes::new())))
}

fn full_body(bytes: Bytes) -> HttpBody {
    Full::new(bytes)
        .map_err(|never| -> BoxError { match never {} })
        .boxed_unsync()
}

// Channel observes a disconnected client on the next send. A stalled read
// may never reach that send, so also signal when Hyper drops the body.
struct DownloadBody {
    frames: Channel<Bytes, BoxError>,
    _connected: tokio::sync::oneshot::Sender<()>,
}

impl hyper::body::Body for DownloadBody {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<hyper::body::Frame<Bytes>, BoxError>>> {
        Pin::new(&mut self.frames).poll_frame(cx)
    }
}

fn stream_file(file: crate::protocol::FileBody, control: StreamControl) -> HttpBody {
    let (mut sender, body) = Channel::<Bytes, BoxError>::new(2);
    let (connected, mut disconnected) = tokio::sync::oneshot::channel();
    let task = StreamTaskGuard::new(&control);
    tokio::spawn(async move {
        let _task = task;
        let crate::protocol::FileBody {
            handle,
            start,
            length,
            chunk_size,
        } = file;
        let end = start.saturating_add(length);
        let mut position = start;
        let mut buffer = vec![0_u8; length.min(chunk_size.max(1) as u64) as usize];
        let mut failure: Option<BoxError> = None;

        let mut close_guard = ResponseFileCloseGuard::new(handle, &control);
        let handle = close_guard.handle();

        while position < end {
            let wanted = (end - position).min(buffer.len() as u64) as usize;
            if control.closing.load(Ordering::Acquire) != 0 {
                break;
            }
            let notified = control.shutdown.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if control.closing.load(Ordering::Acquire) != 0 {
                break;
            }
            let read_result = tokio::select! {
                _ = &mut disconnected => break,
                _ = notified => break,
                result = handle.read(&mut buffer[..wanted], Some(position)) => result,
            };
            match read_result {
                Ok(0) => {
                    failure = Some(Box::new(
                        mount_rs_core::FsError::new(mount_rs_core::ErrorCode::Eio)
                            .with_syscall("read")
                            .with_message("short WebDAV response body"),
                    ));
                    break;
                }
                Ok(count) if count <= wanted => {
                    let notified = control.shutdown.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if control.closing.load(Ordering::Acquire) != 0 {
                        break;
                    }
                    position += count as u64;
                    let data = if position == end {
                        buffer.truncate(count);
                        Bytes::from(std::mem::take(&mut buffer))
                    } else {
                        Bytes::copy_from_slice(&buffer[..count])
                    };
                    let send_result = tokio::select! {
                        _ = notified => break,
                        result = sender.send_data(data) => result,
                    };
                    if send_result.is_err() {
                        break;
                    }
                }
                Ok(_) => {
                    failure = Some(Box::new(
                        mount_rs_core::FsError::new(mount_rs_core::ErrorCode::Eio)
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

        if let Err(error) = close_guard.close().await
            && failure.is_none()
        {
            failure = Some(Box::new(error));
        }
        if let Some(error) = failure {
            sender.abort(error);
        }
    });
    DownloadBody {
        frames: body,
        _connected: connected,
    }
    .boxed_unsync()
}

/// A transfer can outlive the connection that started it. Count it until
/// the last owner finishes, including a close followed by scratch cleanup.
pub(crate) struct TransferTasks {
    counter: Arc<AtomicUsize>,
    drained: Arc<Notify>,
}

impl TransferTasks {
    pub(crate) fn begin(&self) -> StreamTaskGuard {
        self.counter.fetch_add(1, Ordering::AcqRel);
        StreamTaskGuard::from_parts(self.counter.clone(), self.drained.clone())
    }
}

pub(crate) struct StreamTaskGuard {
    counter: Arc<AtomicUsize>,
    drained: Arc<Notify>,
}

impl StreamTaskGuard {
    fn new(control: &StreamControl) -> Self {
        control.background_tasks.fetch_add(1, Ordering::AcqRel);
        Self::from_parts(
            Arc::clone(&control.background_tasks),
            Arc::clone(&control.drained),
        )
    }

    fn from_parts(counter: Arc<AtomicUsize>, drained: Arc<Notify>) -> Self {
        Self { counter, drained }
    }
}

impl Drop for StreamTaskGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::AcqRel);
        self.drained.notify_waiters();
    }
}

/// Ensures that a provider file handle is closed when a streamed response is
/// cancelled by a client disconnect or server shutdown.  A fallback close is
/// tracked separately so the server drain cannot race the cleanup task.
struct ResponseFileCloseGuard {
    handle: Option<Arc<dyn mount_rs_core::FileHandle>>,
    background_tasks: Arc<AtomicUsize>,
    drained: Arc<Notify>,
}

impl ResponseFileCloseGuard {
    fn new(handle: Arc<dyn mount_rs_core::FileHandle>, control: &StreamControl) -> Self {
        Self {
            handle: Some(handle),
            background_tasks: Arc::clone(&control.background_tasks),
            drained: Arc::clone(&control.drained),
        }
    }

    fn handle(&self) -> Arc<dyn mount_rs_core::FileHandle> {
        Arc::clone(
            self.handle
                .as_ref()
                .expect("response file close guard handle"),
        )
    }

    async fn close(&mut self) -> mount_rs_core::Result<()> {
        let Some(handle) = self.handle.as_ref() else {
            return Ok(());
        };
        let result = handle.close().await;
        if result.is_ok() {
            self.handle = None;
        }
        result
    }
}

impl Drop for ResponseFileCloseGuard {
    fn drop(&mut self) {
        let Some(handle) = self.handle.take() else {
            return;
        };
        let background_tasks = Arc::clone(&self.background_tasks);
        let drained = Arc::clone(&self.drained);
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        background_tasks.fetch_add(1, Ordering::AcqRel);
        let task = StreamTaskGuard::from_parts(background_tasks, drained);
        runtime.spawn(async move {
            let _task = task;
            let _ = handle.close().await;
        });
    }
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

pub fn is_loopback_host(host: &str) -> bool {
    let Some(host) = unbracket_host(host) else {
        return false;
    };
    let host = host.to_ascii_lowercase();
    if host == "localhost" || host == "::1" {
        return true;
    }
    if let Some(mapped) = host.strip_prefix("::ffff:") {
        return mapped
            .parse::<Ipv4Addr>()
            .is_ok_and(|address| address.is_loopback());
    }
    host.parse::<IpAddr>()
        .is_ok_and(|address| address.is_loopback())
}

fn unbracket_host(host: &str) -> Option<&str> {
    match (host.starts_with('['), host.ends_with(']')) {
        (true, true) if host.len() > 2 => Some(&host[1..host.len() - 1]),
        (false, false) if !host.contains(['[', ']']) => Some(host),
        _ => None,
    }
}

fn task_is_running(task: Option<&tokio::task::JoinHandle<()>>) -> bool {
    task.is_some_and(|task| !task.is_finished())
}

pub fn bind_refusal(host: &str, credentials: bool) -> Option<WebdavBindError> {
    if credentials || is_loopback_host(host) {
        return None;
    }
    let message = if host.is_empty() || host == "0.0.0.0" || host == "::" || host == "[::]" {
        format!(
            "refusing unauthenticated WebDAV bind to {host}; that address binds every interface"
        )
    } else {
        format!(
            "refusing unauthenticated WebDAV bind to {host}; the address is reachable from outside the machine"
        )
    };
    Some(WebdavBindError {
        host: host.to_owned(),
        message,
    })
}

pub fn create_webdav_server(
    driver: Arc<dyn FsDriver>,
    options: WebdavServerOptions,
) -> Result<WebdavServer, WebdavBindError> {
    create_webdav_server_with_hooks(driver, options, WebdavServerHooks::default())
}

pub fn create_webdav_server_with_hooks(
    driver: Arc<dyn FsDriver>,
    options: WebdavServerOptions,
    hooks: WebdavServerHooks,
) -> Result<WebdavServer, WebdavBindError> {
    create_webdav_server_with_session_hooks(driver, options, hooks, WebdavSessionHooks::default())
}

/// Create a WebDAV server with both transport- and request-level hooks.
pub fn create_webdav_server_with_session_hooks(
    driver: Arc<dyn FsDriver>,
    options: WebdavServerOptions,
    hooks: WebdavServerHooks,
    session_hooks: WebdavSessionHooks,
) -> Result<WebdavServer, WebdavBindError> {
    if let Some(error) = bind_refusal(&options.host, options.session.credentials.is_some()) {
        return Err(error);
    }
    Ok(WebdavServer::new(driver, options, hooks, session_hooks))
}

/// Wait for the next connection, outliving failed accepts.
///
/// An accept fails for reasons that pass: the process is briefly out of file
/// descriptors, or a client gave up before it was accepted. Ending the
/// listener on one of those leaves a mount whose server looks alive but
/// never answers the client's next reconnect. Each failure is reported, and
/// the pause keeps a persistent one from spinning.
async fn accept_next<T, F, Fut>(mut accept: F, mut failed: impl FnMut(&std::io::Error)) -> T
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = std::io::Result<T>>,
{
    let mut pause = std::time::Duration::from_millis(10);
    loop {
        match accept().await {
            Ok(accepted) => return accepted,
            Err(error) => {
                failed(&error);
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(std::time::Duration::from_secs(1));
            }
        }
    }
}

fn report(hooks: &WebdavServerHooks, error: WebdavTransportError) {
    if let Some(hook) = &hooks.on_transport_error {
        hook(error);
    }
}

#[cfg(test)]
mod tests {
    use super::task_is_running;
    use super::{Arc, AtomicUsize, ConnectionGuard, ConnectionRegistry, Notify, Ordering};

    /// `abort_all` stops every connection spawned before it, polled or not,
    /// while connections are still being spawned and ending; one spawned
    /// after it runs to completion.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn abort_all_stops_every_connection_spawned_before_it() {
        const SPAWNERS: usize = 4;
        const EACH: usize = 200;

        for _ in 0..20 {
            let registry = Arc::new(ConnectionRegistry::default());
            let drained = Arc::new(Notify::new());
            let finished = Arc::new(AtomicUsize::new(0));
            let mut spawners = Vec::new();
            for _ in 0..SPAWNERS {
                let registry = Arc::clone(&registry);
                let drained = Arc::clone(&drained);
                let finished = Arc::clone(&finished);
                spawners.push(tokio::spawn(async move {
                    for index in 0..EACH {
                        registry.active.fetch_add(1, Ordering::AcqRel);
                        let guard = ConnectionGuard {
                            connections: Arc::clone(&registry),
                            drained: Arc::clone(&drained),
                        };
                        let finished = Arc::clone(&finished);
                        registry.spawn(async move {
                            let _guard = guard;
                            if index % 2 == 0 {
                                // Ends by itself, like a closed connection.
                                tokio::task::yield_now().await;
                                finished.fetch_add(1, Ordering::SeqCst);
                            } else {
                                std::future::pending::<()>().await;
                            }
                        });
                        if index % 16 == 0 {
                            tokio::task::yield_now().await;
                        }
                    }
                }));
            }
            for spawner in spawners {
                spawner.await.expect("spawner");
            }
            // Half of them never end by themselves.
            registry.abort_all();
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                while registry.active() != 0 {
                    let notified = drained.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if registry.active() == 0 {
                        break;
                    }
                    notified.await;
                }
            })
            .await
            .expect("every aborted connection released its guard");
            assert!(finished.load(Ordering::SeqCst) <= SPAWNERS * EACH / 2);

            // An earlier abort does not reach a later connection.
            let (done, wait) = tokio::sync::oneshot::channel();
            registry.active.fetch_add(1, Ordering::AcqRel);
            let guard = ConnectionGuard {
                connections: Arc::clone(&registry),
                drained: Arc::clone(&drained),
            };
            registry.spawn(async move {
                let _guard = guard;
                tokio::task::yield_now().await;
                let _ = done.send(());
            });
            wait.await
                .expect("a connection spawned after an abort runs");
        }
    }

    /// An abort racing the spawns still stops everything spawned before it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_abort_racing_spawns_leaves_no_connection_from_before_it() {
        for _ in 0..200 {
            let registry = Arc::new(ConnectionRegistry::default());
            let drained = Arc::new(Notify::new());
            let spawning = Arc::clone(&registry);
            let spawn_drained = Arc::clone(&drained);
            let spawner = tokio::spawn(async move {
                for _ in 0..64 {
                    spawning.active.fetch_add(1, Ordering::AcqRel);
                    let guard = ConnectionGuard {
                        connections: Arc::clone(&spawning),
                        drained: Arc::clone(&spawn_drained),
                    };
                    spawning.spawn(async move {
                        let _guard = guard;
                        std::future::pending::<()>().await;
                    });
                }
            });
            registry.abort_all();
            spawner.await.expect("spawner");
            // Whatever the first abort missed was spawned after it.
            registry.abort_all();
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                while registry.active() != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("no connection outlives the abort that follows its spawn");
        }
    }

    #[tokio::test]
    async fn a_failed_accept_is_reported_and_the_listener_keeps_accepting() {
        let attempts = std::cell::Cell::new(0);
        let reported = std::cell::RefCell::new(Vec::new());
        let accepted = super::accept_next(
            || {
                attempts.set(attempts.get() + 1);
                let attempt = attempts.get();
                async move {
                    if attempt < 4 {
                        // EMFILE: the process is out of file descriptors.
                        Err(std::io::Error::from_raw_os_error(24))
                    } else {
                        Ok(attempt)
                    }
                }
            },
            |error| reported.borrow_mut().push(error.raw_os_error()),
        )
        .await;
        assert_eq!(accepted, 4);
        assert_eq!(*reported.borrow(), vec![Some(24); 3]);
    }

    #[tokio::test]
    async fn a_finished_listener_task_is_not_considered_running() {
        let task = tokio::spawn(async {});
        while !task.is_finished() {
            tokio::task::yield_now().await;
        }

        assert!(!task_is_running(Some(&task)));
        assert!(!task_is_running(None));
    }

    #[tokio::test]
    async fn a_pending_listener_task_is_considered_running() {
        let task = tokio::spawn(std::future::pending::<()>());
        tokio::task::yield_now().await;

        assert!(task_is_running(Some(&task)));

        task.abort();
    }

    #[tokio::test]
    async fn cancelled_close_keeps_the_pending_listener_for_the_next_close() {
        use std::future::{Future, poll_fn};
        use std::task::Poll;

        let server = super::WebdavServer::new(
            Arc::new(mount_rs_memfs::MemoryFs::empty()),
            super::WebdavServerOptions::default(),
            super::WebdavServerHooks::default(),
            super::WebdavSessionHooks::default(),
        );
        let (finish, wait) = tokio::sync::oneshot::channel::<()>();
        server.lifecycle.lock().await.task = Some(tokio::spawn(async move {
            let _ = wait.await;
        }));
        {
            let mut abandoned = std::pin::pin!(server.close());
            assert!(
                poll_fn(|cx| Poll::Ready(abandoned.as_mut().poll(cx)))
                    .await
                    .is_pending()
            );
        }
        let mut resumed = std::pin::pin!(server.close());
        assert!(
            poll_fn(|cx| Poll::Ready(resumed.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        finish.send(()).expect("listener");
        resumed.await.expect("join");
        assert!(server.lifecycle.lock().await.task.is_none());
    }

    /// A `close` that arrives while `listen` has passed its checks but not
    /// yet stored its accept task waits for it, and then stops the listener
    /// it started. Without the lifecycle lock the close would find no task,
    /// return Ok, and leave the server accepting.
    ///
    /// `listen` only waits in one place: resolving a host name. `localhost.`
    /// is not the literal `localhost`, so it goes to the resolver, which
    /// answers from another thread. Where that name gives no address the
    /// host can bind, or resolves before the first poll returns, there is no
    /// interleaving to check and the test says so.
    #[tokio::test]
    async fn close_waits_for_a_listen_that_has_not_stored_its_task() {
        use std::future::Future;
        use std::task::Poll;

        let server = super::WebdavServer::new(
            Arc::new(mount_rs_memfs::MemoryFs::empty()),
            super::WebdavServerOptions {
                host: "localhost.".to_owned(),
                ..super::WebdavServerOptions::default()
            },
            super::WebdavServerHooks::default(),
            super::WebdavSessionHooks::default(),
        );
        let mut listen = std::pin::pin!(server.listen());
        if std::future::poll_fn(|cx| Poll::Ready(listen.as_mut().poll(cx)))
            .await
            .is_ready()
        {
            eprintln!("skipped: listen did not wait for the resolver");
            let _ = server.close().await;
            return;
        }
        let mut close = std::pin::pin!(server.close());
        let early = std::future::poll_fn(|cx| Poll::Ready(close.as_mut().poll(cx))).await;
        if listen.await.is_err() {
            eprintln!("skipped: `localhost.` gave no address this host can bind");
            return;
        }
        let closed = match early {
            Poll::Ready(closed) => closed,
            Poll::Pending => close.await,
        };
        closed.expect("close");
        let lifecycle = server.lifecycle.try_lock().expect("nothing holds the lock");
        assert!(
            !task_is_running(lifecycle.task.as_ref()),
            "close returned Ok and the server is still accepting"
        );
    }
}
