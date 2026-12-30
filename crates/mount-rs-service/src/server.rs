//! TLS-authenticated QUIC sessions for one Partition per connection.

use std::net::SocketAddr;
use std::sync::Arc;

use async_trait::async_trait;
use mesh_cache::budget::Capacity;
use mount_rs_remote_protocol::binary::{self, Incoming, InlineDriveId, IoRequest};
use mount_rs_remote_protocol::{Message, PROTOCOL_VERSION, WireError};
use quinn::crypto::rustls::QuicServerConfig;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};

use crate::dispatch::{DriveDispatcher, SessionHandles, SessionIdentity};
pub use crate::transfer::RemoteTransferLimits;
use crate::transfer::{Admission, Budgets, ResponseBuffer, ResponseReservation, charged_bytes};

const OPERATION_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

fn unix_seconds() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(i64::MAX, |time| time.as_secs() as i64)
}

const ALPN: &[u8] = b"mount-rs/2";
use mount_rs_remote_protocol::MAX_DATA_STREAMS;
// Quinn batches MAX_STREAMS updates after more than 1/8 of the window is
// freed. Eight extra credits leave control room even with five pending credits.
const TRANSPORT_STREAMS: u32 = 40;

#[derive(Clone, Copy, Debug)]
pub struct RemoteServerOptions {
    pub max_connections: usize,
}

impl Default for RemoteServerOptions {
    fn default() -> Self {
        Self {
            max_connections: 128,
        }
    }
}

impl RemoteServerOptions {
    pub fn validate(self) -> Result<(), &'static str> {
        if !(1..=16_384).contains(&self.max_connections) {
            return Err("max_connections must be in 1..=16384");
        }
        Ok(())
    }
}

#[async_trait]
pub trait Authenticator: Send + Sync {
    async fn authenticate(&self, token: &str, partition_id: &str) -> Result<SessionIdentity, ()>;
}

pub struct RemoteServer {
    endpoint: quinn::Endpoint,
    task: tokio::task::JoinHandle<()>,
}

impl RemoteServer {
    pub async fn bind(
        address: SocketAddr,
        certs: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
        dispatcher: Arc<DriveDispatcher>,
        authenticator: Arc<dyn Authenticator>,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Self::bind_with_options(
            address,
            certs,
            key,
            dispatcher,
            authenticator,
            RemoteServerOptions::default(),
        )
        .await
    }

    /// Bound brief bursts across independent clients by waiting for a
    /// global operation slot. Byte and per-connection limits are immediate.
    pub async fn bind_with_options(
        address: SocketAddr,
        certs: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
        dispatcher: Arc<DriveDispatcher>,
        authenticator: Arc<dyn Authenticator>,
        options: RemoteServerOptions,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Self::bind_with_budgets(
            address,
            certs,
            key,
            dispatcher,
            authenticator,
            options,
            Budgets::new(RemoteTransferLimits::default()),
        )
        .await
    }

    /// Bind with explicit server-wide transfer capacities. This entry point
    /// preserves immediate rejection on operation or byte saturation.
    #[allow(clippy::too_many_arguments)]
    pub async fn bind_with_transfer_limits(
        address: SocketAddr,
        certs: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
        dispatcher: Arc<DriveDispatcher>,
        authenticator: Arc<dyn Authenticator>,
        options: RemoteServerOptions,
        limits: RemoteTransferLimits,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        limits.validate()?;
        Self::bind_with_budgets(
            address,
            certs,
            key,
            dispatcher,
            authenticator,
            options,
            Budgets::new(limits).fail_fast(),
        )
        .await
    }

    async fn bind_with_budgets(
        address: SocketAddr,
        certs: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
        dispatcher: Arc<DriveDispatcher>,
        authenticator: Arc<dyn Authenticator>,
        options: RemoteServerOptions,
        budgets: Budgets,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let budgets = Arc::new(budgets);
        options.validate()?;
        let mut tls =
            rustls::ServerConfig::builder_with_provider(Arc::new(mount_rs_core::aws_lc_provider()))
                .with_safe_default_protocol_versions()?
                .with_no_client_auth()
                .with_single_cert(certs, key)?;
        tls.alpn_protocols = vec![ALPN.to_vec()];
        let mut server_config =
            quinn::ServerConfig::with_crypto(Arc::new(QuicServerConfig::try_from(tls)?));
        let transport = Arc::get_mut(&mut server_config.transport).expect("new transport config");
        // Reserve streams for small control RPCs. They never queue behind
        // data permits. Global byte and operation limits are separate.
        transport.stream_receive_window((256 * 1024_u32).into());
        transport.receive_window((2 * 1024 * 1024_u32).into());
        transport.send_window(2 * 1024 * 1024);
        transport.max_concurrent_bidi_streams(TRANSPORT_STREAMS.into());
        transport.max_concurrent_uni_streams(0_u32.into());
        transport.max_idle_timeout(Some(std::time::Duration::from_secs(60).try_into()?));
        transport.keep_alive_interval(Some(std::time::Duration::from_secs(15)));
        // One UDP socket receives every client's datagrams, before the
        // per-stream flow control and application admission limits apply.
        // Allow a burst of 4 KiB writes plus packet overhead. The OS may
        // cap or reject the hint, in which case keep serving on this socket.
        let socket = std::net::UdpSocket::bind(address)?;
        let buffer = options.max_connections.min(1024) * 8192;
        let sock = socket2::SockRef::from(&socket);
        if sock
            .recv_buffer_size()
            .is_ok_and(|current| current < buffer)
        {
            let _ = sock.set_recv_buffer_size(buffer);
        }
        let endpoint = quinn::Endpoint::new(
            Default::default(),
            Some(server_config),
            socket,
            quinn::default_runtime().ok_or("no async runtime found")?,
        )?;
        let accept_endpoint = endpoint.clone();
        let connections = Arc::new(Capacity::new(options.max_connections));
        let task = tokio::spawn(async move {
            let mut sessions = tokio::task::JoinSet::new();
            while let Some(incoming) = accept_endpoint.accept().await {
                let Some(permit) = connections.try_charge(1) else {
                    incoming.refuse();
                    continue;
                };
                let dispatcher = Arc::clone(&dispatcher);
                let authenticator = Arc::clone(&authenticator);
                let budgets = Arc::clone(&budgets);
                while sessions.try_join_next().is_some() {}
                sessions.spawn(async move {
                    let _permit = permit;
                    if let Ok(Ok(connection)) =
                        tokio::time::timeout(std::time::Duration::from_secs(10), incoming).await
                    {
                        serve_connection(connection, dispatcher, authenticator, budgets).await;
                    }
                });
            }
            while sessions.join_next().await.is_some() {}
        });
        Ok(Self { endpoint, task })
    }

    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.endpoint.local_addr().expect("bound QUIC endpoint")
    }

    pub async fn close(self) {
        self.endpoint.close(0_u32.into(), b"server shutdown");
        let _ = self.task.await;
        self.endpoint.wait_idle().await;
    }
}

async fn serve_connection(
    connection: quinn::Connection,
    dispatcher: Arc<DriveDispatcher>,
    authenticator: Arc<dyn Authenticator>,
    budgets: Arc<Budgets>,
) {
    let connection_operations = Arc::new(Capacity::new(MAX_DATA_STREAMS));
    let Some(handshake) = connection.handshake_data() else {
        return;
    };
    let Ok(handshake) = handshake.downcast::<quinn::crypto::rustls::HandshakeData>() else {
        return;
    };
    if handshake.protocol.as_deref() != Some(ALPN) {
        return;
    }
    let Ok(Ok((mut send, mut recv))) =
        tokio::time::timeout(std::time::Duration::from_secs(10), connection.accept_bi()).await
    else {
        return;
    };
    let Ok(Ok((
        Incoming::Control(Message::ClientHello {
            version,
            partition_id,
            bearer,
        }),
        _hello_admission,
    ))) = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        read_incoming(&mut recv, &budgets, &connection_operations),
    )
    .await
    else {
        connection.close(1_u32.into(), b"invalid handshake");
        return;
    };
    if version != PROTOCOL_VERSION {
        connection.close(1_u32.into(), b"unsupported protocol");
        return;
    }
    let Ok(Ok(identity)) = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        authenticator.authenticate(&bearer, &partition_id),
    )
    .await
    else {
        eprintln!("remote authentication denied");
        connection.close(1_u32.into(), b"authentication failed");
        return;
    };
    if identity.partition_id != partition_id {
        connection.close(1_u32.into(), b"authentication failed");
        return;
    }
    drop(bearer);
    drop(partition_id);
    // A hello occupies one complete stream: consume FIN so transport credit
    // is returned, and reject any bytes after the framed message.
    if !matches!(
        tokio::time::timeout(std::time::Duration::from_secs(10), recv.read_to_end(0)).await,
        Ok(Ok(_))
    ) {
        connection.close(1_u32.into(), b"invalid handshake stream");
        return;
    }
    let response = Message::ServerHello {
        version: PROTOCOL_VERSION,
        session_id: session_id(),
    };
    let reservation = ResponseReservation::message(&response);
    let Ok(permit) = budgets.egress(reservation.control, reservation.charge) else {
        return;
    };
    let mut buffer = ResponseBuffer::new(reservation.wire_limit);
    if binary::write_control(&mut buffer, &response).await.is_err() {
        return;
    }
    drop(response);
    // Even this small reply can block indefinitely on stream credit.
    // Bound the time it can occupy a shared control slot and a session.
    let payload = charged_bytes(buffer.bytes, permit);
    if !matches!(
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            send.write_chunk(payload)
        )
        .await,
        Ok(Ok(()))
    ) || send.finish().is_err()
    {
        connection.close(1_u32.into(), b"handshake response failed");
        return;
    }
    drop(_hello_admission);
    // Release the hello stream's transport credit before admitting requests.
    drop(send);
    drop(recv);
    // Requests read the identity with one atomic load; a renewal swaps it.
    let identity = Arc::new(arc_swap::ArcSwap::from_pointee(identity));
    let handles = Arc::new(SessionHandles::default());
    let mut tasks = tokio::task::JoinSet::new();
    let mut expired_deadline = None;
    loop {
        // Transport keepalives do not renew the authenticated identity. An
        // idle client must not hold a database checkout past its credential
        // lifetime. Re-read the identity after a renewal or clock change.
        let lifetime = identity.load().expires_at.saturating_sub(unix_seconds());
        let now = tokio::time::Instant::now();
        let check = if lifetime <= 0 {
            // Permit a final denial to reach a caller racing expiry. No
            // operation or renewal can extend this delivery interval.
            *expired_deadline.get_or_insert(now + std::time::Duration::from_secs(1))
        } else {
            now + std::time::Duration::from_secs(lifetime.min(30) as u64)
        };
        if now >= check {
            connection.close(1_u32.into(), b"identity expired");
            break;
        }
        let (send, recv) = match tokio::time::timeout_at(check, connection.accept_bi()).await {
            Ok(Ok(stream)) => stream,
            Ok(Err(_)) => break,
            Err(_) => continue,
        };
        let identity = Arc::clone(&identity);
        let dispatcher = Arc::clone(&dispatcher);
        let authenticator = Arc::clone(&authenticator);
        let handles = Arc::clone(&handles);
        let stream_connection = connection.clone();
        let budgets = Arc::clone(&budgets);
        let connection_operations = Arc::clone(&connection_operations);
        while tasks.try_join_next().is_some() {}
        tasks.spawn(async move {
            serve_stream(
                send,
                recv,
                identity,
                dispatcher,
                authenticator,
                handles,
                stream_connection,
                budgets,
                connection_operations,
            )
            .await;
        });
    }
    // Dropping a database mutation midway can leave provider work running.
    // Stop new admissions, let accepted operations finish, then close handles
    // and flush before another client can acquire this same checkout. Keep
    // the immediate disconnect path for ordinary sessions.
    if handles.disconnect() {
        let _ = tokio::time::timeout(OPERATION_TIMEOUT, async {
            while tasks.join_next().await.is_some() {}
        })
        .await;
    }
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
    if drain_session(&handles).await.is_err() {
        eprintln!(r#"{{"event":"remote_close","outcome":"timeout"}}"#);
    }
}

// The connection permit lives until this returns. A wedged backend must
// neither consume that slot forever nor keep shutdown waiting indefinitely.
pub(super) async fn drain_session(
    handles: &SessionHandles,
) -> Result<(), tokio::time::error::Elapsed> {
    tokio::time::timeout(OPERATION_TIMEOUT, handles.close_all()).await
}

#[allow(clippy::too_many_arguments)]
async fn serve_stream(
    mut send: quinn::SendStream,
    mut recv: quinn::RecvStream,
    identity: Arc<arc_swap::ArcSwap<SessionIdentity>>,
    dispatcher: Arc<DriveDispatcher>,
    authenticator: Arc<dyn Authenticator>,
    handles: Arc<SessionHandles>,
    connection: quinn::Connection,
    budgets: Arc<Budgets>,
    connection_operations: Arc<Capacity>,
) {
    let Ok(Ok((incoming, admission))) = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        read_incoming(&mut recv, &budgets, &connection_operations),
    )
    .await
    else {
        return;
    };
    // Admit one complete RPC before any mutating operation can start.
    if !matches!(
        tokio::time::timeout(std::time::Duration::from_secs(10), recv.read_to_end(0)).await,
        Ok(Ok(_))
    ) {
        connection.close(1_u32.into(), b"invalid request stream");
        return;
    }
    let message = match incoming {
        Incoming::Control(message) => message,
        Incoming::Read {
            request_id,
            request,
            length,
        } => {
            serve_io(
                &mut send,
                &connection,
                &identity,
                &dispatcher,
                &handles,
                &budgets,
                request_id,
                &request,
                length,
                None,
            )
            .await;
            return;
        }
        Incoming::Write {
            request_id,
            request,
            data,
        } => {
            serve_io(
                &mut send,
                &connection,
                &identity,
                &dispatcher,
                &handles,
                &budgets,
                request_id,
                &request,
                0,
                Some(&data),
            )
            .await;
            return;
        }
    };
    let _admission = if matches!(message, Message::Request { .. }) {
        let Ok(data) = budgets
            .request_operation(admission, &connection_operations)
            .await
        else {
            return;
        };
        data
    } else {
        admission
    };
    // Reserve output before reads or authoritative mutations. Raw reads use
    // their validated declared size; fixed scalar metadata has a small cap.
    let reservation = ResponseReservation::message(&message);
    let Ok(egress_permit) = budgets.egress(reservation.control, reservation.charge) else {
        return;
    };
    if handles.is_closed().await {
        connection.close(1_u32.into(), b"session invalidated");
        return;
    }
    let response = match message {
        Message::Request {
            request_id,
            drive_id,
            operation,
        } => {
            if request_id == 0 {
                connection.close(1_u32.into(), b"invalid request id");
                return;
            }
            let current = identity.load_full();
            let result = match tokio::time::timeout(OPERATION_TIMEOUT, async {
                dispatcher
                    .dispatch_request(&current, &drive_id, &operation, &handles, request_id)
                    .await
            })
            .await
            {
                Ok(result) => result,
                Err(_) => {
                    eprintln!(
                        "{}",
                        serde_json::json!({"event":"remote_denial","request_id":request_id,"outcome":"timeout"})
                    );
                    connection.close(1_u32.into(), b"operation timed out");
                    return;
                }
            };
            if let Err(error) = &result {
                eprintln!(
                    "{}",
                    serde_json::json!({"event":"remote_denial","partition_id":current.partition_id,"drive_id":drive_id,"policy_id":current.policy_id,"operation":operation.name,"request_id":request_id,"outcome":error.code})
                );
            }
            Message::Response { request_id, result }
        }
        Message::Renew { bearer } => {
            let partition = identity.load().partition_id.clone();
            let Ok(Ok(next)) = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                authenticator.authenticate(&bearer, &partition),
            )
            .await
            else {
                expire_identity(&identity);
                connection.close(1_u32.into(), b"authentication failed");
                return;
            };
            let current = identity.load_full();

            if next.partition_id != current.partition_id
                || next.policy_id != current.policy_id
                || next.issuer != current.issuer
                || next.subject != current.subject
                || !dispatcher.renewal_matches(&current, &next).await
            {
                expire_identity(&identity);
                connection.close(1_u32.into(), b"identity changed");
                denied()
            } else {
                if handles.is_closed().await
                    || current.expires_at <= unix_seconds()
                    || next.expires_at <= unix_seconds()
                {
                    connection.close(1_u32.into(), b"session invalidated");
                    return;
                }
                identity.store(Arc::new(next));
                Message::ServerHello {
                    version: PROTOCOL_VERSION,
                    session_id: "renewed".into(),
                }
            }
        }
        _ => denied(),
    };
    let mut buffer = ResponseBuffer::new(reservation.wire_limit);
    let encoded = binary::write_control(&mut buffer, &response).await;
    drop(response);
    if encoded.is_err() {
        return;
    }
    let payload = charged_bytes(buffer.bytes, egress_permit);
    let _ = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        send.write_chunk(payload),
    )
    .await;
    let _ = send.finish();
}

/// Marks the session's identity expired, whichever identity is current.
fn expire_identity(identity: &arc_swap::ArcSwap<SessionIdentity>) {
    identity.rcu(|current| {
        let mut expired = SessionIdentity::clone(current);
        expired.expires_at = 0;
        expired
    });
}

// The typed lane retains inline/borrowed metadata through authoritative dispatch.
#[allow(clippy::too_many_arguments)]
async fn serve_io(
    send: &mut quinn::SendStream,
    connection: &quinn::Connection,
    identity: &arc_swap::ArcSwap<SessionIdentity>,
    dispatcher: &DriveDispatcher,
    handles: &SessionHandles,
    budgets: &Budgets,
    request_id: u64,
    request: &IoRequest<InlineDriveId>,
    length: usize,
    data: Option<&[u8]>,
) {
    let reservation = ResponseReservation::io(length);
    let Ok(permit) = budgets.egress(reservation.control, reservation.charge) else {
        return;
    };
    if handles.is_closed().await {
        connection.close(1_u32.into(), b"session invalidated");
        return;
    }
    let current = identity.load_full();
    let result = match tokio::time::timeout(
        OPERATION_TIMEOUT,
        dispatcher.dispatch_io(&current, request, handles, request_id, length, data),
    )
    .await
    {
        Ok(result) => result,
        Err(_) => {
            eprintln!(
                "{}",
                serde_json::json!({"event":"remote_denial","request_id":request_id,"outcome":"timeout"})
            );
            connection.close(1_u32.into(), b"operation timed out");
            return;
        }
    };
    if let Err(error) = &result {
        eprintln!(
            "{}",
            serde_json::json!({"event":"remote_denial","partition_id":current.partition_id,"drive_id":request.drive_id.as_ref(),"policy_id":current.policy_id,"operation":if data.is_some(){"handle_write"}else{"handle_read"},"request_id":request_id,"outcome":error.code})
        );
    }
    let mut buffer = ResponseBuffer::new(reservation.wire_limit);
    if binary::write_result(&mut buffer, request_id, result)
        .await
        .is_err()
    {
        return;
    }
    let payload = charged_bytes(buffer.bytes, permit);
    let _ = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        send.write_chunk(payload),
    )
    .await;
    let _ = send.finish();
}

async fn read_incoming(
    recv: &mut quinn::RecvStream,
    budgets: &Budgets,
    connection_operations: &Arc<Capacity>,
) -> Result<(Incoming, Admission), mount_rs_remote_protocol::FrameError> {
    let header = binary::Header::read(recv).await?;
    let admission = budgets.ingress(header, connection_operations).await?;
    let incoming = binary::read_body(recv, header).await?;
    Ok((incoming, admission))
}

fn denied() -> Message {
    Message::Response {
        request_id: 0,
        result: Err(WireError {
            code: "EACCES".into(),
        }),
    }
}

fn session_id() -> String {
    use aws_lc_rs::rand::SecureRandom;
    let mut bytes = [0_u8; 16];
    if aws_lc_rs::rand::SystemRandom::new()
        .fill(&mut bytes)
        .is_err()
    {
        return String::new();
    }
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::RemoteServerOptions;

    #[test]
    fn connection_admission_options_preserve_default_and_bound_capacity() {
        assert_eq!(RemoteServerOptions::default().max_connections, 128);
        assert!(
            RemoteServerOptions {
                max_connections: 1_024
            }
            .validate()
            .is_ok()
        );
        assert!(
            RemoteServerOptions { max_connections: 0 }
                .validate()
                .is_err()
        );
        assert!(
            RemoteServerOptions {
                max_connections: 16_385
            }
            .validate()
            .is_err()
        );
    }
}
