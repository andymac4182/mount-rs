//! One authenticated QUIC connection for a single Partition.

use std::fmt;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use base64::Engine;
use mount_rs_core::turn_gate::TurnGate;
use mount_rs_remote_protocol::binary::{self, IoRequest};
use mount_rs_remote_protocol::{
    Message, Operation, OperationName, PROTOCOL_VERSION, read_frame, write_frame,
};
use quinn::crypto::rustls::QuicClientConfig;
use serde_json::Value;

use crate::credentials::{CredentialSource, SecretToken};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const RENEW_MARGIN_SECONDS: i64 = 60;
// Stay below the server's data allowance. Leave room for a dropped
// speculative read that has not yet finished on the other end. Token
// renewals have independent transport credit and never take a permit.
const REQUEST_SLOTS: usize = mount_rs_remote_protocol::MAX_DATA_STREAMS * 3 / 4;

fn request_weight(operation: &Operation) -> u32 {
    let units = match operation.name {
        // These operations can each produce a full generic JSON response.
        OperationName::Readlink
        | OperationName::ReaddirBounded
        | OperationName::GuardedRead
        | OperationName::ReleaseSession
        | OperationName::BranchControl => REQUEST_SLOTS,
        OperationName::BranchWorker => match operation.body["op"].as_str() {
            Some("get") => 2,
            Some("put") => operation.body["blocks"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(str::len)
                .sum::<usize>()
                .div_ceil(256 * 1024),
            Some("publish") => operation.body["data"]
                .as_str()
                .map_or(0, str::len)
                .div_ceil(256 * 1024),
            _ => 1,
        },
        _ => 1,
    };
    units.clamp(1, REQUEST_SLOTS) as u32
}

#[derive(Clone, PartialEq, Eq)]
pub enum ClientError {
    Transport,
    Protocol,
    Authentication,
    Credential,
    Remote(String),
}

impl fmt::Debug for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Transport => f.write_str("Transport"),
            Self::Protocol => f.write_str("Protocol"),
            Self::Authentication => f.write_str("Authentication"),
            Self::Credential => f.write_str("Credential"),
            Self::Remote(_) => f.write_str("Remote([redacted])"),
        }
    }
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Transport => f.write_str("remote transport failed"),
            Self::Protocol => f.write_str("remote protocol error"),
            Self::Authentication => f.write_str("remote authentication failed"),
            Self::Credential => f.write_str("credential retrieval failed"),
            Self::Remote(_) => f.write_str("remote filesystem error"),
        }
    }
}

impl std::error::Error for ClientError {}

#[async_trait]
pub trait Transport: Send + Sync {
    fn version(&self) -> u16 {
        PROTOCOL_VERSION
    }
    async fn exchange(&self, message: Message) -> Result<Message, ClientError>;
    async fn read(
        &self,
        _id: u64,
        _request: &IoRequest<&str>,
        _buffer: &mut [u8],
    ) -> Result<usize, ClientError> {
        Err(ClientError::Protocol)
    }
    async fn write(
        &self,
        _id: u64,
        _request: &IoRequest<&str>,
        _data: &[u8],
    ) -> Result<usize, ClientError> {
        Err(ClientError::Protocol)
    }
    fn close(&self) {}
}

struct QuicTransport {
    _endpoint: quinn::Endpoint,
    connection: quinn::Connection,
    version: u16,
}

#[async_trait]
impl Transport for QuicTransport {
    fn version(&self) -> u16 {
        self.version
    }
    async fn exchange(&self, message: Message) -> Result<Message, ClientError> {
        let (mut send, mut recv) = self
            .connection
            .open_bi()
            .await
            .map_err(|_| ClientError::Transport)?;
        write_frame(&mut send, &message)
            .await
            .map_err(|_| ClientError::Transport)?;
        send.finish().map_err(|_| ClientError::Transport)?;
        let response = read_frame(&mut recv)
            .await
            .map_err(|_| ClientError::Protocol)?;
        recv.read_to_end(0)
            .await
            .map_err(|_| ClientError::Protocol)?;
        Ok(response)
    }

    async fn read(
        &self,
        id: u64,
        request: &IoRequest<&str>,
        buffer: &mut [u8],
    ) -> Result<usize, ClientError> {
        let (mut send, mut recv) = self
            .connection
            .open_bi()
            .await
            .map_err(|_| ClientError::Transport)?;
        binary::write_request(&mut send, id, request, buffer.len(), None)
            .await
            .map_err(|_| ClientError::Protocol)?;
        send.finish().map_err(|_| ClientError::Transport)?;
        let result = binary::read_result(&mut recv, id, true, buffer, 0)
            .await
            .map_err(|_| ClientError::Protocol)?;
        recv.read_to_end(0)
            .await
            .map_err(|_| ClientError::Protocol)?;
        result.map_err(|e| ClientError::Remote(e.code))
    }
    async fn write(
        &self,
        id: u64,
        request: &IoRequest<&str>,
        data: &[u8],
    ) -> Result<usize, ClientError> {
        let (mut send, mut recv) = self
            .connection
            .open_bi()
            .await
            .map_err(|_| ClientError::Transport)?;
        binary::write_request(&mut send, id, request, 0, Some(data))
            .await
            .map_err(|_| ClientError::Protocol)?;
        send.finish().map_err(|_| ClientError::Transport)?;
        let result = binary::read_result(&mut recv, id, false, &mut [], data.len())
            .await
            .map_err(|_| ClientError::Protocol)?;
        recv.read_to_end(0)
            .await
            .map_err(|_| ClientError::Protocol)?;
        result.map_err(|e| ClientError::Remote(e.code))
    }

    fn close(&self) {
        self.connection.close(0_u32.into(), b"client shutdown");
        self._endpoint.close(0_u32.into(), b"client shutdown");
    }
}

pub struct RemoteConnection {
    transport: Arc<dyn Transport>,
    credentials: Option<CredentialSource>,
    expires_at: AtomicI64,
    // A valid token can have a lifetime shorter than our refresh margin.
    // Share one successful refresh across concurrent foreground operations.
    refresh_after: AtomicI64,
    renew_lock: TurnGate,
    renewal: OnceLock<tokio::task::AbortHandle>,
    slots: tokio::sync::Semaphore,
    next_id: AtomicU64,
    cleanup_runtime: tokio::runtime::Handle,
    dropped_handles: OnceLock<HandleCleanup>,
    closed: AtomicBool,
}

struct HandleCleanup {
    sender: tokio::sync::mpsc::Sender<(Arc<str>, u64)>,
    worker: tokio::task::AbortHandle,
}

// The runtime can drop the worker after try_send succeeds, even before
// its first poll. The session must then rely on the disconnect sweep.
struct CleanupSession(std::sync::Weak<RemoteConnection>);

impl Drop for CleanupSession {
    fn drop(&mut self) {
        if let Some(connection) = self.0.upgrade() {
            connection.close();
        }
    }
}

impl Drop for RemoteConnection {
    fn drop(&mut self) {
        self.close();
    }
}

/// A cancelled exchange may already have changed storage, a handle, or the
/// server's credentials. Dropping its future bypasses normal error handling.
struct PendingExchange<'a> {
    connection: &'a RemoteConnection,
    close_on_drop: bool,
}

impl Drop for PendingExchange<'_> {
    fn drop(&mut self) {
        if self.close_on_drop {
            self.connection.close();
        }
    }
}

impl RemoteConnection {
    pub fn protocol_version(&self) -> u16 {
        self.transport.version()
    }
    pub fn close(&self) {
        if !self.closed.swap(true, Ordering::AcqRel) {
            if let Some(renewal) = self.renewal.get() {
                renewal.abort();
            }
            if let Some(cleanup) = self.dropped_handles.get() {
                // No close can be sent on a terminal session. Release queued
                // drive names and any outstanding wait on the old connection.
                cleanup.worker.abort();
            }
            self.slots.close();
            self.transport.close();
        }
    }

    pub(crate) async fn close_handle(&self, drive: &str, id: u64) -> Result<(), ClientError> {
        // A local handle becomes unavailable before starting this call.
        // Cover cancellation during credential refresh as well as on wire.
        let mut pending = PendingExchange {
            connection: self,
            close_on_drop: true,
        };
        let reply = self
            .request(
                drive,
                Operation {
                    name: OperationName::HandleClose,
                    body: serde_json::json!({"handle":id}),
                },
            )
            .await;
        match reply {
            Ok(Value::Null) => {
                pending.close_on_drop = false;
                Ok(())
            }
            Ok(_) => Err(ClientError::Protocol),
            Err(ClientError::Remote(code)) => {
                // Authorization and drive checks can reject a close before
                // slot lookup, even if the catalog revision did not change.
                // The local handle is already gone, so only disconnect can
                // reclaim that slot. Preserve the original errno.
                pending.close_on_drop = matches!(code.as_str(), "EACCES" | "ESTALE");
                Err(ClientError::Remote(code))
            }
            Err(error) => Err(error),
        }
    }

    /// A positioned read can be cancelled without invalidating the session,
    /// but dropping its last handle still needs to free the server slot.
    /// Only one task per affected connection drains this bounded queue.
    pub(crate) fn abandon_handle(self: &Arc<Self>, drive: Arc<str>, id: u64) {
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        let cleanup = self.dropped_handles.get_or_init(|| {
            let (sender, mut receiver) = tokio::sync::mpsc::channel::<(Arc<str>, u64)>(
                mount_rs_remote_protocol::MAX_SESSION_HANDLES,
            );
            // The last handle can drop on a synchronous mount thread or a
            // different runtime. Drain on the connection's own executor.
            let session = CleanupSession(Arc::downgrade(self));
            let worker = self.cleanup_runtime.spawn(async move {
                while let Some((drive, id)) = receiver.recv().await {
                    let Some(connection) = session.0.upgrade() else {
                        break;
                    };
                    match connection.close_handle(&drive, id).await {
                        Ok(()) => {}
                        Err(ClientError::Remote(code)) if code == "EBADF" => {}
                        Err(_) => break,
                    }
                }
            });
            HandleCleanup {
                sender,
                worker: worker.abort_handle(),
            }
        });
        // A closed executor or a full queue cannot guarantee cleanup. Let
        // the service's disconnect sweep reclaim the entire session.
        if self.closed.load(Ordering::Acquire) {
            // A concurrent close may have missed a still-initializing worker.
            cleanup.worker.abort();
        } else if cleanup.sender.try_send((drive, id)).is_err() {
            self.close();
        }
    }

    pub async fn connect(
        address: SocketAddr,
        server_name: &str,
        roots: rustls::RootCertStore,
        partition_id: String,
        credentials: CredentialSource,
    ) -> Result<Arc<Self>, ClientError> {
        Self::connect_with_loopback_window(
            address,
            server_name,
            roots,
            partition_id,
            credentials,
            false,
        )
        .await
    }

    /// Use the block workspace send window on loopback when selected by the caller.
    pub async fn connect_with_loopback_window(
        address: SocketAddr,
        server_name: &str,
        roots: rustls::RootCertStore,
        partition_id: String,
        credentials: CredentialSource,
        block_workspace: bool,
    ) -> Result<Arc<Self>, ClientError> {
        let mut tls =
            rustls::ClientConfig::builder_with_provider(Arc::new(mount_rs_core::aws_lc_provider()))
                .with_safe_default_protocol_versions()
                .map_err(|_| ClientError::Transport)?
                .with_root_certificates(roots)
                .with_no_client_auth();
        tls.alpn_protocols = vec![b"mount-rs/2".to_vec()];
        let mut config = quinn::ClientConfig::new(Arc::new(
            QuicClientConfig::try_from(tls).map_err(|_| ClientError::Transport)?,
        ));
        // Modest per-connection queues still stream the full 8MiB generic
        // control cap; application admission independently bounds allocations.
        let mut windows = quinn::TransportConfig::default();
        if address.ip().is_loopback()
            && std::env::var_os("MOUNT_RS_EXPERIMENT_LOOPBACK_SEND_WINDOW")
                .map_or(block_workspace, |value| value == "1")
        {
            // Send a compact publication without waiting for window growth.
            let mut controller = quinn::congestion::CubicConfig::default();
            controller.initial_window(128 * 1024);
            windows.congestion_controller_factory(Arc::new(controller));
        }
        windows.stream_receive_window((512 * 1024_u32).into());
        windows.receive_window((4 * 1024 * 1024_u32).into());
        windows.send_window(1024 * 1024);
        windows.keep_alive_interval(Some(Duration::from_secs(10)));
        windows.max_concurrent_bidi_streams(0_u32.into());
        windows.max_concurrent_uni_streams(0_u32.into());
        config.transport_config(Arc::new(windows));
        let bind: SocketAddr = if address.is_ipv4() {
            "0.0.0.0:0"
        } else {
            "[::]:0"
        }
        .parse()
        .map_err(|_| ClientError::Transport)?;
        let mut endpoint = quinn::Endpoint::client(bind).map_err(|_| ClientError::Transport)?;
        endpoint.set_default_client_config(config);
        let connection = tokio::time::timeout(
            REQUEST_TIMEOUT,
            endpoint
                .connect(address, server_name)
                .map_err(|_| ClientError::Transport)?,
        )
        .await
        .map_err(|_| ClientError::Transport)?
        .map_err(|_| ClientError::Transport)?;
        let handshake = connection
            .handshake_data()
            .ok_or(ClientError::Protocol)?
            .downcast::<quinn::crypto::rustls::HandshakeData>()
            .map_err(|_| ClientError::Protocol)?;
        if handshake.protocol.as_deref() != Some(b"mount-rs/2") {
            return Err(ClientError::Protocol);
        }
        let transport: Arc<dyn Transport> = Arc::new(QuicTransport {
            _endpoint: endpoint,
            connection,
            version: PROTOCOL_VERSION,
        });
        let token = credentials
            .token()
            .await
            .map_err(|_| ClientError::Credential)?;
        let hello = Message::ClientHello {
            version: PROTOCOL_VERSION,
            partition_id,
            bearer: token.expose().to_owned(),
        };
        match tokio::time::timeout(REQUEST_TIMEOUT, transport.exchange(hello)).await {
            Ok(Ok(Message::ServerHello { version, .. })) if version == transport.version() => {}
            _ => return Err(ClientError::Authentication),
        }
        let client = Arc::new(Self {
            transport,
            credentials: Some(credentials),
            expires_at: AtomicI64::new(token_exp(&token)),
            refresh_after: AtomicI64::new(0),
            renew_lock: TurnGate::new(),
            renewal: OnceLock::new(),
            slots: tokio::sync::Semaphore::new(REQUEST_SLOTS),
            next_id: AtomicU64::new(0),
            cleanup_runtime: tokio::runtime::Handle::current(),
            dropped_handles: OnceLock::new(),
            closed: AtomicBool::new(false),
        });
        client.start_renewal();
        Ok(client)
    }

    // An idle kernel mount can outlive many short-lived credentials. Check
    // for rotation even without file requests. The timer must neither keep
    // that session alive nor accumulate tasks after unmount.
    fn start_renewal(self: &Arc<Self>) {
        let session = Arc::downgrade(self);
        self.renewal.get_or_init(|| {
            self.cleanup_runtime
                .spawn(async move {
                    loop {
                        let Some(client) = session.upgrade() else {
                            break;
                        };
                        if client.closed.load(Ordering::Acquire) {
                            break;
                        }
                        let expires = client.expires_at.load(Ordering::Acquire);
                        // A pluggable authenticator may issue tokens without
                        // a scheduling hint. Keep foreground renewal in that
                        // case and leave expiry enforcement to the server.
                        if expires == 0 {
                            break;
                        }
                        let remaining = expires.saturating_sub(now_seconds());
                        if remaining <= 0 {
                            client.close();
                            break;
                        }
                        // Retry promptly if the issuer has not rotated the file yet.
                        // A deadline change is also observed by foreground renewals.
                        let delay = if remaining <= RENEW_MARGIN_SECONDS {
                            renewal_retry(remaining)
                        } else {
                            (remaining - RENEW_MARGIN_SECONDS).min(30)
                        };
                        drop(client);
                        tokio::time::sleep(Duration::from_secs(delay as u64)).await;
                        let Some(client) = session.upgrade() else {
                            break;
                        };
                        let _ = client.renew_if_needed().await;
                    }
                })
                .abort_handle()
        });
    }

    #[cfg(test)]
    pub(crate) fn from_transport(transport: Arc<dyn Transport>) -> Arc<Self> {
        Arc::new(Self {
            transport,
            credentials: None,
            expires_at: AtomicI64::new(i64::MAX),
            refresh_after: AtomicI64::new(0),
            renew_lock: TurnGate::new(),
            renewal: OnceLock::new(),
            slots: tokio::sync::Semaphore::new(REQUEST_SLOTS),
            next_id: AtomicU64::new(0),
            cleanup_runtime: tokio::runtime::Handle::current(),
            dropped_handles: OnceLock::new(),
            closed: AtomicBool::new(false),
        })
    }

    async fn exchange<T>(
        &self,
        call: impl Future<Output = Result<T, ClientError>>,
        close_on_cancel: bool,
    ) -> Result<T, ClientError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(ClientError::Transport);
        }
        let mut pending = PendingExchange {
            connection: self,
            close_on_drop: close_on_cancel,
        };
        let result = tokio::time::timeout(REQUEST_TIMEOUT, call)
            .await
            .unwrap_or(Err(ClientError::Transport));
        // A well-framed remote errno is a known outcome.
        pending.close_on_drop = !matches!(result, Ok(_) | Err(ClientError::Remote(_)));
        result
    }

    /// Run a command on a dedicated branch control Drive. The coordinator
    /// authenticates this connection and checks grants for every operand.
    /// A missing reply has unknown outcome. Inspect the head before retrying.
    pub async fn branch_command(&self, control: &str, body: Value) -> Result<Value, ClientError> {
        self.request(
            control,
            Operation {
                name: OperationName::BranchControl,
                body,
            },
        )
        .await
    }

    /// Call after unmounting all exclusive Drives on this connection.
    /// Success acknowledges the server-side barrier and release of all
    /// claims. A lost answer is ambiguous and must never be replayed.
    pub async fn release_session(&self, drive: &str) -> Result<(), ClientError> {
        // Finish any active renewal before stopping the idle timer. The
        // terminal request still performs its own foreground renewal.
        {
            let _guard = self.renew_lock.lock().await;
            if let Some(timer) = self.renewal.get() {
                timer.abort();
            }
        }
        let result = self
            .request(
                drive,
                Operation {
                    name: OperationName::ReleaseSession,
                    body: Value::Null,
                },
            )
            .await;
        self.close();
        match result? {
            Value::Bool(true) => Ok(()),
            _ => Err(ClientError::Protocol),
        }
    }

    pub async fn request(
        &self,
        drive_id: &str,
        operation: Operation,
    ) -> Result<Value, ClientError> {
        let _permit = self.admit(request_weight(&operation)).await?;
        let request_id = self.request_id().await?;
        // Even read-only opens allocate a handle, and sequential reads
        // advance its cursor. Only stateless operations can be abandoned.
        let close_on_cancel = match operation.name {
            OperationName::Capabilities
            | OperationName::Stat
            | OperationName::Lstat
            | OperationName::Statfs
            | OperationName::ReaddirBounded
            | OperationName::Readlink
            | OperationName::GuardedRead
            | OperationName::HandleStat => false,
            OperationName::HandleRead => operation.body["position"].as_u64().is_none(),
            // Cache hits can cancel hedged reads without abandoning a writer.
            OperationName::BranchWorker => !matches!(
                operation.body.get("op").and_then(Value::as_str),
                Some("get" | "describe")
            ),
            _ => true,
        };
        let message = Message::Request {
            request_id,
            drive_id: drive_id.to_owned(),
            operation,
        };
        let response = self
            .exchange(self.transport.exchange(message), close_on_cancel)
            .await
            .map_err(|_| ClientError::Transport)?;
        match response {
            Message::Response {
                request_id: response_id,
                result,
            } if response_id == request_id => {
                result.map_err(|error| ClientError::Remote(error.code))
            }
            _ => {
                self.close();
                Err(ClientError::Protocol)
            }
        }
    }

    // Queue before opening a stream or creating the cancellation guard.
    // A caller cancelled here has sent nothing and cannot retire the owner.
    async fn admit(&self, weight: u32) -> Result<tokio::sync::SemaphorePermit<'_>, ClientError> {
        tokio::time::timeout(REQUEST_TIMEOUT, self.slots.acquire_many(weight))
            .await
            .map_err(|_| ClientError::Remote("EAGAIN".into()))?
            .map_err(|_| ClientError::Transport)
    }

    async fn request_id(&self) -> Result<u64, ClientError> {
        self.renew_if_needed().await?;
        self.next_id
            .fetch_add(1, Ordering::Relaxed)
            .checked_add(1)
            .ok_or(ClientError::Protocol)
    }
    pub async fn read(
        &self,
        drive_id: &str,
        handle: u64,
        position: Option<u64>,
        buffer: &mut [u8],
    ) -> Result<usize, ClientError> {
        if buffer.len() > binary::MAX_IO_BYTES {
            return Err(ClientError::Protocol);
        }
        let _permit = self.admit(1).await?;
        let id = self.request_id().await?;
        let request = IoRequest {
            drive_id,
            handle,
            position,
        };
        let count = self
            .exchange(
                self.transport.read(id, &request, buffer),
                position.is_none(),
            )
            .await?;
        self.finish_io(count, buffer.len())
    }
    pub async fn write(
        &self,
        drive_id: &str,
        handle: u64,
        position: Option<u64>,
        data: &[u8],
    ) -> Result<usize, ClientError> {
        if data.len() > binary::MAX_IO_BYTES {
            return Err(ClientError::Protocol);
        }
        let _permit = self.admit(1).await?;
        let id = self.request_id().await?;
        let request = IoRequest {
            drive_id,
            handle,
            position,
        };
        let count = self
            .exchange(self.transport.write(id, &request, data), true)
            .await?;
        self.finish_io(count, data.len())
    }
    fn finish_io(&self, count: usize, limit: usize) -> Result<usize, ClientError> {
        if count > limit {
            self.close();
            return Err(ClientError::Protocol);
        }
        Ok(count)
    }

    fn renewal_due(&self) -> bool {
        let now = now_seconds();
        let expires = self.expires_at.load(Ordering::Acquire);
        expires <= now
            || (expires <= now + RENEW_MARGIN_SECONDS
                && self.refresh_after.load(Ordering::Acquire) <= now)
    }

    async fn renew_if_needed(&self) -> Result<(), ClientError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(ClientError::Transport);
        }
        let Some(credentials) = &self.credentials else {
            return Ok(());
        };
        if !self.renewal_due() {
            return Ok(());
        }
        let _guard = self.renew_lock.lock().await;
        if self.closed.load(Ordering::Acquire) {
            return Err(ClientError::Transport);
        }
        if !self.renewal_due() {
            return Ok(());
        }
        let token = credentials
            .token()
            .await
            .map_err(|_| ClientError::Credential)?;
        let response = self
            .exchange(
                self.transport.exchange(Message::Renew {
                    bearer: token.expose().to_owned(),
                }),
                true,
            )
            .await
            .map_err(|_| ClientError::Transport)?;
        match response {
            Message::ServerHello { version, .. } if version == self.transport.version() => {
                let expires = token_exp(&token);
                let now = now_seconds();
                let retry = now + renewal_retry(expires.saturating_sub(now));
                self.refresh_after
                    .store(retry.min(expires), Ordering::Release);
                self.expires_at.store(expires, Ordering::Release);
                Ok(())
            }
            _ => {
                self.close();
                Err(ClientError::Authentication)
            }
        }
    }
}

fn renewal_retry(remaining: i64) -> i64 {
    (remaining / 3).clamp(1, 5)
}

fn now_seconds() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

// This claim only schedules renewal. The server verifies every token.
fn token_exp(token: &SecretToken) -> i64 {
    let Some(payload) = token.expose().split('.').nth(1) else {
        return 0;
    };
    let Ok(bytes) = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(payload) else {
        return 0;
    };
    serde_json::from_slice::<Value>(&bytes)
        .ok()
        .and_then(|value| value.get("exp")?.as_i64())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    struct FakeTransport {
        calls: AtomicUsize,
        closed: AtomicBool,
        response: Message,
    }

    #[async_trait]
    impl Transport for FakeTransport {
        async fn exchange(&self, _: Message) -> Result<Message, ClientError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(self.response.clone())
        }
        fn close(&self) {
            self.closed.store(true, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn cancelling_a_queued_write_does_not_send_or_retire_the_session() {
        let transport = Arc::new(FakeTransport {
            calls: AtomicUsize::new(0),
            closed: AtomicBool::new(false),
            response: Message::Response {
                request_id: 1,
                result: Ok(Value::Null),
            },
        });
        let connection = RemoteConnection::from_transport(transport.clone());
        let all = connection.admit(REQUEST_SLOTS as u32).await.unwrap();
        {
            let queued = connection.write("data", 1, Some(0), b"queued");
            tokio::pin!(queued);
            tokio::select! {
                biased;
                result=&mut queued=>panic!("overcommitted request slots: {result:?}"),
                _=tokio::task::yield_now()=>{}
            }
        }
        assert_eq!(connection.next_id.load(Ordering::Relaxed), 0);
        assert_eq!(transport.calls.load(Ordering::Relaxed), 0);
        assert!(!transport.closed.load(Ordering::Acquire));
        drop(all);
        connection
            .request(
                "data",
                Operation {
                    name: OperationName::Syncfs,
                    body: Value::Null,
                },
            )
            .await
            .unwrap();
        assert_eq!(transport.calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn a_drop_on_a_synchronous_thread_uses_the_connections_executor() {
        let transport = Arc::new(FakeTransport {
            calls: AtomicUsize::new(0),
            closed: AtomicBool::new(false),
            response: Message::Response {
                request_id: 1,
                result: Ok(Value::Null),
            },
        });
        let connection = RemoteConnection::from_transport(transport.clone());
        std::thread::scope(|threads| {
            threads.spawn(|| connection.abandon_handle("d".into(), 7));
        });
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while transport.calls.load(Ordering::Acquire) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(transport.calls.load(Ordering::Acquire), 1);
        assert!(!transport.closed.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn dropped_handle_cleanup_is_bounded_even_when_the_worker_cannot_run() {
        let transport = Arc::new(FakeTransport {
            calls: AtomicUsize::new(0),
            closed: AtomicBool::new(false),
            response: Message::Response {
                request_id: 1,
                result: Ok(Value::Null),
            },
        });
        let connection = RemoteConnection::from_transport(transport.clone());
        // Current-thread runtime, no await between sends.
        for id in 1..=mount_rs_remote_protocol::MAX_SESSION_HANDLES {
            connection.abandon_handle("d".into(), id as u64);
        }
        assert!(!transport.closed.load(Ordering::Acquire));
        connection.abandon_handle("d".into(), u64::MAX);
        assert!(transport.closed.load(Ordering::Acquire));
        tokio::task::yield_now().await;
        assert_eq!(transport.calls.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn denied_close_discards_the_session_without_replaying_the_request() {
        for (code, terminal) in [
            ("EACCES", true),
            ("ESTALE", true),
            ("EBADF", false),
            ("EIO", false),
        ] {
            let transport = Arc::new(FakeTransport {
                calls: AtomicUsize::new(0),
                closed: AtomicBool::new(false),
                response: Message::Response {
                    request_id: 1,
                    result: Err(mount_rs_remote_protocol::WireError { code: code.into() }),
                },
            });
            let connection = RemoteConnection::from_transport(transport.clone());
            assert_eq!(
                connection.close_handle("d", 7).await,
                Err(ClientError::Remote(code.into()))
            );
            assert_eq!(transport.closed.load(Ordering::Acquire), terminal, "{code}");
            assert_eq!(transport.calls.load(Ordering::Acquire), 1);
        }
    }

    #[test]
    fn losing_the_cleanup_runtime_before_first_poll_closes_the_session() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let transport = Arc::new(FakeTransport {
            calls: AtomicUsize::new(0),
            closed: AtomicBool::new(false),
            response: Message::Response {
                request_id: 1,
                result: Ok(Value::Null),
            },
        });
        let connection = {
            let _entered = runtime.enter();
            RemoteConnection::from_transport(transport.clone())
        };
        connection.abandon_handle("d".into(), 7);
        assert!(!transport.closed.load(Ordering::Acquire));
        // This runtime never runs a task. The send succeeded, but there
        // will be no later send to discover that the receiver was dropped.
        drop(runtime);
        assert!(transport.closed.load(Ordering::Acquire));
        assert_eq!(transport.calls.load(Ordering::Acquire), 0);
        assert!(connection.closed.load(Ordering::Acquire));
    }

    #[tokio::test(start_paused = true)]
    async fn lost_write_reply_releases_pending_cleanup_before_its_own_deadline() {
        #[derive(Default)]
        struct LostReplies {
            writes: AtomicUsize,
            closes: AtomicUsize,
            disconnects: AtomicUsize,
            closing: tokio::sync::Notify,
        }
        #[async_trait]
        impl Transport for LostReplies {
            async fn exchange(&self, message: Message) -> Result<Message, ClientError> {
                let Message::Request { operation, .. } = message else {
                    panic!("expected handle close")
                };
                assert_eq!(operation.name, OperationName::HandleClose);
                assert_eq!(operation.body["handle"], 7);
                self.closes.fetch_add(1, Ordering::SeqCst);
                self.closing.notify_one();
                std::future::pending().await
            }

            async fn write(
                &self,
                _: u64,
                _: &IoRequest<&str>,
                _: &[u8],
            ) -> Result<usize, ClientError> {
                self.writes.fetch_add(1, Ordering::SeqCst);
                std::future::pending().await
            }

            fn close(&self) {
                self.disconnects.fetch_add(1, Ordering::SeqCst);
            }
        }

        let transport = Arc::new(LostReplies::default());
        let connection = RemoteConnection::from_transport(transport.clone());
        let write = connection.write("d", 1, None, b"once");
        tokio::pin!(write);
        tokio::select! {
            biased;
            _ = &mut write => panic!("write completed without a reply"),
            () = std::future::ready(()) => {}
        }
        // Stagger deadlines. One close has reached the server and the
        // next is still queued when the foreground mutation times out.
        tokio::time::advance(Duration::from_secs(5)).await;
        connection.abandon_handle("d".into(), 7);
        let queued: Arc<str> = "d".into();
        let held = Arc::downgrade(&queued);
        connection.abandon_handle(queued, 8);
        tokio::time::timeout(Duration::from_secs(1), transport.closing.notified())
            .await
            .unwrap();
        assert!(held.upgrade().is_some());
        assert_eq!(write.await, Err(ClientError::Transport));
        let cleanup = connection.dropped_handles.get().unwrap();
        tokio::time::timeout(Duration::from_secs(1), cleanup.sender.closed())
            .await
            .expect("cleanup waited for the later deadline");
        assert!(held.upgrade().is_none());
        assert_eq!(
            connection.write("d", 1, None, b"again").await,
            Err(ClientError::Transport)
        );
        assert_eq!(transport.writes.load(Ordering::Acquire), 1);
        assert_eq!(transport.closes.load(Ordering::Acquire), 1);
        assert_eq!(transport.disconnects.load(Ordering::Acquire), 1);
    }

    #[tokio::test]
    async fn cancelling_a_positioned_read_keeps_the_session_but_a_cursor_read_closes_it() {
        struct Waiting;
        #[async_trait]
        impl Transport for Waiting {
            async fn exchange(&self, _: Message) -> Result<Message, ClientError> {
                std::future::pending().await
            }

            async fn read(
                &self,
                _: u64,
                _: &IoRequest<&str>,
                _: &mut [u8],
            ) -> Result<usize, ClientError> {
                std::future::pending().await
            }
        }
        let connection = RemoteConnection::from_transport(Arc::new(Waiting));
        for position in [Some(0), None] {
            let mut buffer = [0];
            tokio::select! {
                biased;
                _ = connection.read("drive", 1, position, &mut buffer) => panic!("read completed"),
                _ = std::future::ready(()) => {}
            }
            assert_eq!(
                connection.closed.load(Ordering::Acquire),
                position.is_none()
            );
        }
    }

    #[tokio::test]
    async fn rejects_mismatched_response_without_retry() {
        let transport = Arc::new(FakeTransport {
            calls: AtomicUsize::new(0),
            closed: AtomicBool::new(false),
            response: Message::Response {
                request_id: 999,
                result: Ok(Value::Null),
            },
        });
        let connection = RemoteConnection::from_transport(transport.clone());
        let result = connection
            .request(
                "drive",
                Operation {
                    name: OperationName::Stat,
                    body: serde_json::json!({"path":"/"}),
                },
            )
            .await;
        assert!(matches!(result, Err(ClientError::Protocol)));
        assert_eq!(transport.calls.load(Ordering::SeqCst), 1);
        assert!(transport.closed.load(Ordering::SeqCst));
        let second = connection
            .request(
                "drive",
                Operation {
                    name: OperationName::Stat,
                    body: serde_json::json!({"path":"/"}),
                },
            )
            .await;
        assert!(matches!(second, Err(ClientError::Transport)));
        assert_eq!(transport.calls.load(Ordering::SeqCst), 1);
    }

    /// Stands in for the server: it believes the token of the last renewal
    /// to reach it, and holds its answer to the first one until told.
    struct RenewingServer {
        believes: AtomicI64,
        renewals: AtomicUsize,
        first_arrived: tokio::sync::Semaphore,
        answer_first: tokio::sync::Semaphore,
    }

    #[async_trait]
    impl Transport for RenewingServer {
        async fn exchange(&self, message: Message) -> Result<Message, ClientError> {
            let Message::Renew { bearer } = message else {
                return Err(ClientError::Protocol);
            };
            let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
                .decode(bearer.split('.').nth(1).unwrap())
                .unwrap();
            let expires = serde_json::from_slice::<Value>(&payload).unwrap()["exp"]
                .as_i64()
                .unwrap();
            self.believes.store(expires, Ordering::SeqCst);
            if self.renewals.fetch_add(1, Ordering::SeqCst) == 0 {
                self.first_arrived.add_permits(1);
                self.answer_first.acquire().await.unwrap().forget();
            }
            Ok(Message::ServerHello {
                version: PROTOCOL_VERSION,
                session_id: String::new(),
            })
        }
        fn close(&self) {}
    }

    fn token_expiring(at: i64) -> String {
        let encode = |bytes: &[u8]| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
        format!(
            "{}.{}.{}",
            encode(b"{}"),
            encode(serde_json::json!({ "exp": at }).to_string().as_bytes()),
            encode(b"signature")
        )
    }

    #[tokio::test]
    async fn short_lived_credentials_do_not_require_a_renewal_per_block() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("token");
        let expires = now_seconds() + 45;
        tokio::fs::write(&path, token_expiring(expires))
            .await
            .unwrap();
        let server = Arc::new(RenewingServer {
            believes: AtomicI64::new(0),
            renewals: AtomicUsize::new(0),
            first_arrived: tokio::sync::Semaphore::new(0),
            answer_first: tokio::sync::Semaphore::new(1),
        });
        let mut connection = RemoteConnection::from_transport(server.clone());
        Arc::get_mut(&mut connection).unwrap().credentials =
            Some(CredentialSource::File(path.clone()));
        connection.expires_at.store(expires, Ordering::Release);
        for _ in 0..256 {
            connection.renew_if_needed().await.unwrap();
        }
        assert_eq!(server.renewals.load(Ordering::SeqCst), 1);
        // A retry deadline can never override expiry.
        connection
            .expires_at
            .store(now_seconds(), Ordering::Release);
        tokio::fs::write(&path, token_expiring(expires + 60))
            .await
            .unwrap();
        connection.renew_if_needed().await.unwrap();
        assert_eq!(server.renewals.load(Ordering::SeqCst), 2);
        assert_eq!(server.believes.load(Ordering::SeqCst), expires + 60);
    }

    #[tokio::test]
    async fn idle_mount_renews_from_rotated_file_without_pinning_a_session() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("token");
        let later = now_seconds() + 7200;
        tokio::fs::write(&path, token_expiring(later))
            .await
            .unwrap();
        let server = Arc::new(RenewingServer {
            believes: AtomicI64::new(0),
            renewals: AtomicUsize::new(0),
            first_arrived: tokio::sync::Semaphore::new(0),
            answer_first: tokio::sync::Semaphore::new(1),
        });
        let mut connection = RemoteConnection::from_transport(server.clone());
        Arc::get_mut(&mut connection).unwrap().credentials = Some(CredentialSource::File(path));
        connection
            .expires_at
            .store(now_seconds() + 5, Ordering::Release);
        connection.start_renewal();
        let timer = connection.renewal.get().unwrap().clone();
        tokio::time::timeout(Duration::from_secs(8), async {
            while connection.expires_at.load(Ordering::Acquire) != later {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(server.believes.load(Ordering::SeqCst), later);
        assert_eq!(server.renewals.load(Ordering::SeqCst), 1);
        let weak = Arc::downgrade(&connection);
        drop(connection);
        tokio::time::timeout(Duration::from_secs(1), async {
            while !timer.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(weak.upgrade().is_none());
    }

    /// Two callers find the token due. The first one's renewal reaches the
    /// server and its answer is slow; meanwhile the credential source hands
    /// out a token that expires sooner. A second renewal sent now would
    /// reach the server after the first and be answered before it, leaving
    /// the client holding the first token's later expiry while the server
    /// holds the second's.
    #[tokio::test]
    async fn a_renewal_waits_for_the_one_in_flight_and_agrees_with_the_server() {
        overlapping_renewals(false).await;
    }

    #[tokio::test]
    async fn cancelling_an_in_flight_renewal_stops_queued_renewals() {
        overlapping_renewals(true).await;
    }

    async fn overlapping_renewals(cancel: bool) {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("token");
        let later = now_seconds() + 7200;
        let sooner = now_seconds() + 3600;
        tokio::fs::write(&path, token_expiring(later))
            .await
            .unwrap();
        let server = Arc::new(RenewingServer {
            believes: AtomicI64::new(0),
            renewals: AtomicUsize::new(0),
            first_arrived: tokio::sync::Semaphore::new(0),
            answer_first: tokio::sync::Semaphore::new(0),
        });
        let connection = Arc::new(RemoteConnection {
            transport: server.clone(),
            credentials: Some(CredentialSource::File(path.clone())),
            expires_at: AtomicI64::new(0),
            refresh_after: AtomicI64::new(0),
            renew_lock: TurnGate::new(),
            renewal: OnceLock::new(),
            slots: tokio::sync::Semaphore::new(REQUEST_SLOTS),
            next_id: AtomicU64::new(0),
            cleanup_runtime: tokio::runtime::Handle::current(),
            dropped_handles: OnceLock::new(),
            closed: AtomicBool::new(false),
        });
        let renew = |connection: Arc<RemoteConnection>| {
            tokio::spawn(async move { connection.renew_if_needed().await })
        };
        let first = renew(connection.clone());
        server.first_arrived.acquire().await.unwrap().forget();
        tokio::fs::write(&path, token_expiring(sooner))
            .await
            .unwrap();
        let mut second = renew(connection.clone());
        if cancel {
            tokio::task::yield_now().await;
            first.abort();
            assert!(first.await.unwrap_err().is_cancelled());
            assert_eq!(second.await.unwrap(), Err(ClientError::Transport));
            assert_eq!(server.renewals.load(Ordering::SeqCst), 1);
            return;
        }
        // With the first renewal unanswered, the second caller either waits
        // for it or sends its own, which this server answers at once.
        let overtook = tokio::time::timeout(Duration::from_millis(100), &mut second)
            .await
            .is_ok();
        server.answer_first.add_permits(1);
        first.await.unwrap().unwrap();
        if !overtook {
            second.await.unwrap().unwrap();
        }
        assert_eq!(
            connection.expires_at.load(Ordering::SeqCst),
            server.believes.load(Ordering::SeqCst),
            "the client schedules renewal by a token the server has replaced"
        );
        assert_eq!(server.renewals.load(Ordering::SeqCst), 1);
        assert!(!overtook);
    }
}
