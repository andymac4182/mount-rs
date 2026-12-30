use crate::*;
use arc_swap::ArcSwapOption;
use async_trait::async_trait;
use bytes::Bytes;
use mount_rs_core::turn_gate::TurnLock;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
    sync::Arc,
    time::Duration,
};
use tokio::{
    sync::Semaphore,
    time::{Instant, timeout},
};
const RETRY_DELAY: Duration = Duration::from_secs(2);
const PEER_CLOSE_GRACE: Duration = Duration::from_secs(1);
const MAX_HEADER_BYTES: usize = 25 + 4 * 1024;
fn peer_transfer_charge(max: usize) -> Result<u32> {
    max.checked_add(MAX_HEADER_BYTES)
        .and_then(|n| n.checked_mul(2))
        .and_then(|n| u32::try_from(n).ok())
        .ok_or_else(error)
}
struct ChargedPayload {
    bytes: Bytes,
    _charge: Arc<tokio::sync::OwnedSemaphorePermit>,
}
impl AsRef<[u8]> for ChargedPayload {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
enum PeerPayload<'a> {
    Borrowed(&'a [u8]),
    Shared(Bytes),
}
impl PeerPayload<'_> {
    fn len(&self) -> usize {
        match self {
            Self::Borrowed(b) => b.len(),
            Self::Shared(b) => b.len(),
        }
    }
    fn owned(self) -> Bytes {
        match self {
            Self::Borrowed(b) => Bytes::copy_from_slice(b),
            Self::Shared(b) => b,
        }
    }
}

// QUIC can retain a partial header or payload past cancellation. Each
// real chunk carries the transfer charge. A GET sends just its header.
fn request_chunks(
    header: Vec<u8>,
    bytes: Option<PeerPayload<'_>>,
    charge: &Arc<tokio::sync::OwnedSemaphorePermit>,
) -> [Bytes; 2] {
    let charged = |bytes| {
        Bytes::from_owner(ChargedPayload {
            bytes,
            _charge: charge.clone(),
        })
    };
    [
        charged(Bytes::from(header)),
        bytes.map_or_else(Bytes::new, |body| charged(body.owned())),
    ]
}

#[derive(Clone, Debug)]
pub struct PeerEndpoint {
    pub address: SocketAddr,
    pub server_name: String,
    pub certificate_sha256: [u8; 32],
    pub partitions: BTreeSet<String>,
}
pub struct QuicPeerConfig {
    pub local: PeerId,
    pub bind: SocketAddr,
    pub certificates: Vec<CertificateDer<'static>>,
    pub private_key: PrivateKeyDer<'static>,
    pub roots: rustls::RootCertStore,
    pub trusted: BTreeMap<PeerId, PeerEndpoint>,
    pub max_blob_bytes: usize,
    pub max_inflight: usize,
    /// Total byte admission shared across peers, split between serving and requesting.
    pub transfer_bytes: usize,
    pub deadline: Duration,
}
/// The connection to one trusted peer. A request on a live connection reads
/// `live` and takes no lock; `dial` only keeps callers that find it missing
/// or closed from each opening their own.
struct PeerLink {
    live: ArcSwapOption<LivePeer>,
    // A failed or timed out handshake must not stall every subsequent
    // block on a sequential scan. Only cold dials take this turn.
    dial: TurnLock<Option<Instant>>,
}
impl PeerLink {
    fn open(&self) -> Option<Arc<LivePeer>> {
        self.live
            .load_full()
            .filter(|peer| peer.quic.close_reason().is_none())
    }
}

// An established QUIC connection can remain live well past the cache
// lookup deadline if the peer is suspended. Keep the retry window on
// this specific connection so an old stream cannot suppress a new dial.
struct LivePeer {
    quic: quinn::Connection,
    retry: ArcSwapOption<Instant>,
}

struct PeerAttempt<'a> {
    peer: &'a LivePeer,
    slow_after: Option<Instant>,
}

impl LivePeer {
    fn attempt(&self, budget: Duration) -> Option<PeerAttempt<'_>> {
        let now = Instant::now();
        if self
            .retry
            .load()
            .as_deref()
            .is_some_and(|until| now < *until)
        {
            return None;
        }
        Some(PeerAttempt {
            peer: self,
            // Discovery can cancel this stream just before our timeout.
            // Losing an early hedge must not penalize a responsive peer.
            slow_after: Some(now + budget * 3 / 4),
        })
    }
}

impl PeerAttempt<'_> {
    fn answered(mut self) {
        self.slow_after = None;
        if self.peer.retry.load().is_some() {
            self.peer.retry.store(None);
        }
    }
}

impl Drop for PeerAttempt<'_> {
    fn drop(&mut self) {
        if let Some(slow_after) = self.slow_after
            && Instant::now() >= slow_after
        {
            self.peer
                .retry
                .store(Some(Arc::new(Instant::now() + RETRY_DELAY)));
        }
    }
}
pub struct QuicPeerTransport {
    endpoint: quinn::Endpoint,
    config: QuicPeerConfig,
    cache: Arc<LocalCache>,
    connections: BTreeMap<PeerId, PeerLink>,
    permits: Arc<Semaphore>,
    inbound: Arc<Semaphore>,
    streams: Arc<Semaphore>,
    receive_bytes: Arc<Semaphore>,
    request_bytes: Arc<Semaphore>,
    transfer_charge: u32,
    stop: tokio::sync::watch::Sender<bool>,
}
impl QuicPeerTransport {
    pub fn bind(config: QuicPeerConfig, cache: Arc<LocalCache>) -> Result<Arc<Self>> {
        if config.deadline.is_zero()
            || config.deadline > Duration::from_secs(60)
            || config.max_blob_bytes > 256 * 1024 * 1024
            || config.max_inflight == 0
            || config.max_inflight > 65535
            || config.max_blob_bytes == 0
            || config.max_blob_bytes > usize::MAX - 8192
            || config.trusted.len() > 1024
        {
            return Err(error());
        }
        let transfer_charge = peer_transfer_charge(config.max_blob_bytes)?;
        if config.transfer_bytes > 1024 * 1024 * 1024
            || config.transfer_bytes / 2 < transfer_charge as usize
        {
            return Err(error());
        }
        let mut pins = BTreeSet::new();
        if config.trusted.iter().any(|(id, p)| {
            id.0.is_empty()
                || id.0.len() > 1024
                || !pins.insert(p.certificate_sha256)
                || p.partitions.is_empty()
        }) {
            return Err(error());
        }
        let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
            Arc::new(config.roots.clone()),
            Arc::new(mount_rs_core::aws_lc_provider()),
        )
        .build()
        .map_err(|_| error())?;
        let mut server =
            rustls::ServerConfig::builder_with_provider(Arc::new(mount_rs_core::aws_lc_provider()))
                .with_safe_default_protocol_versions()
                .map_err(|_| error())?
                .with_client_cert_verifier(verifier)
                .with_single_cert(config.certificates.clone(), config.private_key.clone_key())
                .map_err(|_| error())?;
        server.alpn_protocols = vec![b"mount-rs-blob-cache/1".to_vec()];
        let mut server = quinn::ServerConfig::with_crypto(Arc::new(
            quinn::crypto::rustls::QuicServerConfig::try_from(server).map_err(|_| error())?,
        ));
        let mut limits = quinn::TransportConfig::default();
        limits.max_concurrent_bidi_streams((config.max_inflight as u32).into());
        limits.max_concurrent_uni_streams(0u32.into());
        limits.max_idle_timeout(Some(
            Duration::from_secs(30).try_into().map_err(|_| error())?,
        ));
        limits.stream_receive_window(((config.max_blob_bytes + MAX_HEADER_BYTES) as u32).into());
        limits.receive_window(
            (u32::try_from(config.transfer_bytes / 2).map_err(|_| error())?).into(),
        );
        limits.send_window((config.transfer_bytes / 2).min(8 * 1024 * 1024) as u64);
        let limits = Arc::new(limits);
        let outbound_limits = limits.clone();
        server.transport_config(limits);
        let mut endpoint = quinn::Endpoint::server(server, config.bind).map_err(|_| error())?;
        let mut client =
            rustls::ClientConfig::builder_with_provider(Arc::new(mount_rs_core::aws_lc_provider()))
                .with_safe_default_protocol_versions()
                .map_err(|_| error())?
                .with_root_certificates(config.roots.clone())
                .with_client_auth_cert(config.certificates.clone(), config.private_key.clone_key())
                .map_err(|_| error())?;
        client.alpn_protocols = vec![b"mount-rs-blob-cache/1".to_vec()];
        let mut client_config = quinn::ClientConfig::new(Arc::new(
            quinn::crypto::rustls::QuicClientConfig::try_from(client).map_err(|_| error())?,
        ));
        client_config.transport_config(outbound_limits);
        endpoint.set_default_client_config(client_config);
        let (stop, _) = tokio::sync::watch::channel(false);
        let connections = config
            .trusted
            .keys()
            .map(|peer| {
                (
                    peer.clone(),
                    PeerLink {
                        live: ArcSwapOption::empty(),
                        dial: TurnLock::default(),
                    },
                )
            })
            .collect();
        let result = Arc::new(Self {
            endpoint,
            permits: Arc::new(Semaphore::new(config.max_inflight)),
            inbound: Arc::new(Semaphore::new(config.max_inflight)),
            streams: Arc::new(Semaphore::new(config.max_inflight)),
            receive_bytes: Arc::new(Semaphore::new(config.transfer_bytes / 2)),
            request_bytes: Arc::new(Semaphore::new(config.transfer_bytes / 2)),
            transfer_charge,
            config,
            cache,
            connections,
            stop,
        });
        let weak = Arc::downgrade(&result);
        let endpoint = result.endpoint.clone();
        let mut stopping = result.stop.subscribe();
        tokio::spawn(async move {
            loop {
                let incoming = tokio::select! {
                    biased;
                    _ = stopping.changed() => break,
                    incoming = endpoint.accept() => incoming,
                };
                let Some(incoming) = incoming else { break };
                let Some(service) = weak.upgrade() else { break };
                let Ok(permit) = service.inbound.clone().try_acquire_owned() else {
                    incoming.refuse();
                    continue;
                };
                // Clone the listener's observed version before spawning. A
                // shutdown racing an accepted handshake must wake it too.
                let mut closing = stopping.clone();
                tokio::spawn(async move {
                    let _permit = permit;
                    tokio::select! {
                        biased;
                        _ = closing.changed() => {},
                        _ = service.accept(incoming) => {},
                    }
                });
            }
        });
        Ok(result)
    }
    pub fn local_addr(&self) -> Result<SocketAddr> {
        self.endpoint.local_addr().map_err(|_| error())
    }
    pub async fn shutdown(&self) {
        let _ = self.shutdown_and_check_idle().await;
    }

    /// Close the peer endpoint and report whether every listener and QUIC
    /// connection retired within the grace period. This concerns optional
    /// cache traffic only. It provides no backing store flush guarantee.
    pub async fn shutdown_and_check_idle(&self) -> bool {
        self.stop.send_replace(true);
        self.endpoint.close(0u32.into(), b"shutdown");
        // A placement handshake can race a rejected writer's startup. The
        // peer endpoint carries only disposable copies. Do not make writer
        // admission wait for the QUIC idle timeout of an unreachable peer.
        timeout(PEER_CLOSE_GRACE, async {
            self.stop.closed().await;
            self.endpoint.wait_idle().await;
        })
        .await
        .is_ok()
    }
    fn authenticated(&self, c: &quinn::Connection) -> Result<PeerId> {
        let certs = c
            .peer_identity()
            .ok_or_else(error)?
            .downcast::<Vec<CertificateDer<'static>>>()
            .map_err(|_| error())?;
        let leaf = certs.first().ok_or_else(error)?;
        let pin: [u8; 32] = Sha256::digest(leaf.as_ref()).into();
        self.config
            .trusted
            .iter()
            .find(|(_, p)| p.certificate_sha256 == pin)
            .map(|(id, _)| id.clone())
            .ok_or_else(error)
    }
    async fn connection(&self, id: &PeerId) -> Result<Option<Arc<LivePeer>>> {
        let peer = self.config.trusted.get(id).ok_or_else(error)?;
        let link = self.connections.get(id).ok_or_else(error)?;
        if let Some(connection) = link.open() {
            return Ok(Some(connection));
        }
        // Only the holder of the dial turn stores a connection, so whoever
        // waited here finds the one the previous holder opened.
        let mut retry = link.dial.lock().await;
        if let Some(connection) = link.open() {
            return Ok(Some(connection));
        }
        let now = tokio::time::Instant::now();
        if retry.is_some_and(|until| now < until) {
            // No bytes to serve, and a placement must not be advertised.
            return Ok(None);
        }
        // Arm before awaiting. The outer read budget can cancel a handshake
        // before Quinn reports its timeout. The timer is per peer, bounded
        // and never changes trust or the result of a backing operation.
        *retry = Some(now + self.config.deadline + RETRY_DELAY);
        let connection = self
            .endpoint
            .connect(peer.address, &peer.server_name)
            .map_err(|_| error())?
            .await
            .map_err(|_| error())?;
        if &self.authenticated(&connection)? != id {
            connection.close(1u32.into(), b"untrusted peer");
            return Err(error());
        }
        let connection = Arc::new(LivePeer {
            quic: connection,
            retry: ArcSwapOption::empty(),
        });
        link.live.store(Some(connection.clone()));
        *retry = None;
        Ok(Some(connection))
    }
    async fn accept(self: Arc<Self>, incoming: quinn::Incoming) -> Result<()> {
        let connection = timeout(self.config.deadline, incoming)
            .await
            .map_err(|_| error())?
            .map_err(|_| error())?;
        let id = match self.authenticated(&connection) {
            Ok(id) => id,
            Err(error) => {
                connection.close(1u32.into(), b"untrusted peer");
                return Err(error);
            }
        };
        // A previously absent peer is online. Allow its next independent
        // outbound handshake immediately, including during host handoff.
        if let Some(link) = self.connections.get(&id)
            && let Some(mut retry) = link.dial.try_lock()
        {
            *retry = None;
        }
        let mut workers = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                completed=workers.join_next(),if !workers.is_empty()=>{let _=completed;},
                stream=timeout(Duration::from_secs(30),connection.accept_bi())=>{
                    let (mut send,mut recv)=match stream{Ok(Ok(stream))=>stream,_=>break};
                    let permit=match self.streams.clone().try_acquire_owned(){Ok(permit) if workers.len()<self.config.max_inflight=>permit,_=>{let _=send.reset(1u32.into());let _=recv.stop(1u32.into());continue;}};
                    let service=self.clone();let id=id.clone();workers.spawn(async move{let _stream=permit;let result=timeout(service.config.deadline,service.process_stream(&id,&mut send,&mut recv)).await;if !matches!(result,Ok(Ok(()))){let _=send.reset(1u32.into());let _=recv.stop(1u32.into());}});
                }
            }
        }
        workers.abort_all();
        while workers.join_next().await.is_some() {}
        Ok(())
    }
    async fn process_stream(
        &self,
        id: &PeerId,
        send: &mut quinn::SendStream,
        recv: &mut quinn::RecvStream,
    ) -> Result<()> {
        let charge = Arc::new(
            self.receive_bytes
                .clone()
                .acquire_many_owned(self.transfer_charge)
                .await
                .map_err(|_| error())?,
        );
        let data = recv
            .read_to_end(self.config.max_blob_bytes + MAX_HEADER_BYTES)
            .await
            .map_err(|_| error())?;
        let (op, scope, block, bytes) = decode(&data, self.config.max_blob_bytes)?;
        let peer = self.config.trusted.get(id).ok_or_else(error)?;
        if !peer.partitions.contains(&scope.identity.partition) {
            return Err(error());
        }
        let policy = self.cache.scope_policy(&scope).ok_or_else(error)?;
        let response = if op == 0 {
            let key = LocalCache::key_hashed(&LocalCache::scope_hash(&scope), &block);
            if let Some(bytes) = self.cache.get_memory_shared_hashed(&key) {
                Some(Bytes::from_owner(bytes))
            } else if let Some(read) = self.cache.disk_read(key) {
                let disk_charge = charge.clone();
                bounded_cache_work(self.cache.clone(), move |cache| {
                    let _charge = disk_charge;
                    cache.read_indexed(read, &block, policy).map(Bytes::from)
                })
                .await?
            } else {
                None
            }
        } else {
            let shared: Arc<[u8]> = Arc::from(bytes);
            let disk_charge = charge.clone();
            bounded_cache_work(self.cache.clone(), move |cache| {
                let _charge = disk_charge;
                cache.insert_shared(&scope, &block, shared, policy)
            })
            .await??;
            Some(Bytes::new())
        };
        let status = if response.is_some() {
            Bytes::from_static(&[1])
        } else {
            Bytes::from_static(&[0])
        };
        let status = Bytes::from_owner(ChargedPayload {
            bytes: status,
            _charge: charge.clone(),
        });
        let payload = Bytes::from_owner(ChargedPayload {
            bytes: response.unwrap_or_default(),
            _charge: charge,
        });
        let mut chunks = [status, payload];
        send.write_all_chunks(&mut chunks)
            .await
            .map_err(|_| error())?;
        send.finish().map_err(|_| error())?;
        Ok(())
    }
    async fn request(
        &self,
        peer: &PeerId,
        scope: &CacheScope,
        id: &BlockId,
        bytes: Option<PeerPayload<'_>>,
    ) -> Result<Option<Bytes>> {
        if *self.stop.borrow() {
            return Err(error());
        }
        let p = self.config.trusted.get(peer).ok_or_else(error)?;
        if !p.partitions.contains(&scope.identity.partition) {
            return Err(error());
        }
        let _permit = self
            .permits
            .clone()
            .try_acquire_owned()
            .map_err(|_| error())?;
        if bytes
            .as_ref()
            .is_some_and(|b| b.len() > self.config.max_blob_bytes)
        {
            return Err(error());
        }
        timeout(self.config.deadline, async {
            let charge = Arc::new(
                self.request_bytes
                    .clone()
                    .acquire_many_owned(self.transfer_charge)
                    .await
                    .map_err(|_| error())?,
            );
            let Some(connection) = self.connection(peer).await? else {
                return Ok(None);
            };
            let Some(attempt) = connection.attempt(self.config.deadline) else {
                return Ok(None);
            };
            let (mut send, mut recv) = connection.quic.open_bi().await.map_err(|_| error())?;
            let header = encode_header(
                scope,
                id,
                bytes.as_ref().map(PeerPayload::len),
                self.config.max_blob_bytes,
            )?;
            let put = bytes.is_some();
            let mut chunks = request_chunks(header, bytes, &charge);
            send.write_all_chunks(&mut chunks[..=usize::from(put)])
                .await
                .map_err(|_| error())?;
            send.finish().map_err(|_| error())?;
            let mut status = [0];
            recv.read_exact(&mut status).await.map_err(|_| error())?;
            let body = recv
                .read_to_end(if put || status[0] == 0 {
                    0
                } else {
                    self.config.max_blob_bytes
                })
                .await
                .map_err(|_| error())?;
            attempt.answered();
            match status[0] {
                0 => Ok(None),
                1 => Ok(Some(Bytes::from_owner(ChargedPayload {
                    bytes: Bytes::from(body),
                    _charge: charge,
                }))),
                _ => Err(error()),
            }
        })
        .await
        .map_err(|_| error())?
    }
}
async fn bounded_cache_work<R: Send + 'static>(
    cache: Arc<LocalCache>,
    work: impl FnOnce(Arc<LocalCache>) -> R + Send + 'static,
) -> Result<R> {
    let io = cache.io_permit().await?;
    tokio::task::spawn_blocking(move || {
        let _io = io;
        work(cache)
    })
    .await
    .map_err(|_| error())
}
impl Drop for QuicPeerTransport {
    fn drop(&mut self) {
        let _ = self.stop.send(true);
        self.endpoint.close(0u32.into(), b"shutdown");
    }
}
#[async_trait]
impl PeerTransport for QuicPeerTransport {
    async fn get(&self, p: &PeerId, s: &CacheScope, id: &BlockId) -> Result<Option<Vec<u8>>> {
        Ok(self
            .request(p, s, id, None)
            .await?
            .map(|bytes| bytes.to_vec()))
    }
    async fn get_shared(&self, p: &PeerId, s: &CacheScope, id: &BlockId) -> Result<Option<Bytes>> {
        self.request(p, s, id, None).await
    }
    async fn put_shared(
        &self,
        p: &PeerId,
        s: &CacheScope,
        id: &BlockId,
        b: Arc<[u8]>,
    ) -> Result<()> {
        if self
            .request(p, s, id, Some(PeerPayload::Shared(Bytes::from_owner(b))))
            .await?
            .is_some()
        {
            Ok(())
        } else {
            Err(error())
        }
    }
    async fn put(&self, p: &PeerId, s: &CacheScope, id: &BlockId, b: &[u8]) -> Result<()> {
        if self
            .request(p, s, id, Some(PeerPayload::Borrowed(b)))
            .await?
            .is_some()
        {
            Ok(())
        } else {
            Err(error())
        }
    }
}
fn encode_header(
    s: &CacheScope,
    id: &BlockId,
    payload: Option<usize>,
    max: usize,
) -> Result<Vec<u8>> {
    if payload.is_some_and(|length| length > max) {
        return Err(error());
    }
    let texts = [
        &s.identity.cluster,
        &s.identity.partition,
        &s.identity.drive,
        &id.0,
    ];
    if texts
        .iter()
        .any(|text| text.is_empty() || text.len() > 1024)
    {
        return Err(error());
    }
    let length = 25 + texts.iter().map(|t| t.len()).sum::<usize>();
    let mut out = Vec::with_capacity(length);
    out.push(u8::from(payload.is_some()));
    for text in texts {
        out.extend_from_slice(&(text.len() as u16).to_be_bytes());
        out.extend_from_slice(text.as_bytes());
    }
    out.extend_from_slice(&s.backing.as_bytes());
    Ok(out)
}
#[cfg(all(test, unix))]
fn encode(s: &CacheScope, id: &BlockId, payload: Option<&[u8]>, max: usize) -> Result<Vec<u8>> {
    let mut out = encode_header(s, id, payload.map(<[u8]>::len), max)?;
    if let Some(bytes) = payload {
        out.extend_from_slice(bytes);
    }
    Ok(out)
}
fn decode(data: &[u8], max: usize) -> Result<(u8, CacheScope, BlockId, &[u8])> {
    let mut cursor = 0;
    fn take<'a>(d: &'a [u8], c: &mut usize, n: usize) -> Result<&'a [u8]> {
        let end = c.checked_add(n).ok_or_else(error)?;
        let v = d.get(*c..end).ok_or_else(error)?;
        *c = end;
        Ok(v)
    }
    let op = take(data, &mut cursor, 1)?[0];
    if op > 1 {
        return Err(error());
    }
    let mut texts = [""; 4];
    for text in &mut texts {
        let n = u16::from_be_bytes(
            take(data, &mut cursor, 2)?
                .try_into()
                .map_err(|_| error())?,
        ) as usize;
        if n == 0 || n > 1024 {
            return Err(error());
        }
        *text = std::str::from_utf8(take(data, &mut cursor, n)?).map_err(|_| error())?;
    }
    let backing = ConcurrentBackingId::from_bytes(
        take(data, &mut cursor, 16)?
            .try_into()
            .map_err(|_| error())?,
    )?;
    let bytes = &data[cursor..];
    if bytes.len() > max || (op == 0 && !bytes.is_empty()) {
        return Err(error());
    }
    let mut t = texts.into_iter().map(str::to_owned);
    Ok((
        op,
        CacheScope {
            identity: ScopeIdentity {
                cluster: t.next().unwrap(),
                partition: t.next().unwrap(),
                drive: t.next().unwrap(),
            },
            backing,
        },
        BlockId(t.next().unwrap()),
        bytes,
    ))
}
#[cfg(all(test, unix))]
mod tests {
    use super::*;
    #[tokio::test]
    async fn cancelled_disk_work_holds_global_permit_until_the_worker_exits() {
        let dir = tempfile::tempdir().unwrap();
        let cache = LocalCache::new(LocalCacheConfig {
            directory: dir.path().into(),
            memory_bytes: 16,
            disk_bytes: 64,
            max_entries: 4,
            max_blob_bytes: 16,
        })
        .unwrap();
        let (started, ready) = tokio::sync::oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let c = cache.clone();
        let task = tokio::spawn(bounded_cache_work(c, move |_| {
            started.send(()).unwrap();
            blocked.recv().unwrap();
        }));
        ready.await.unwrap();
        task.abort();
        let _ = task.await;
        let available = cache.io_permits.available_permits();
        release.send(()).unwrap();
        timeout(Duration::from_secs(1), async {
            while cache.io_permits.available_permits() != 8 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            available, 7,
            "noncancellable disk work must retain its global slot after async cancellation"
        );
    }

    #[tokio::test]
    async fn cancelled_peer_send_retains_the_charge_on_each_buffered_fragment() {
        for body in [
            None,
            Some(PeerPayload::Borrowed(b"payload")),
            Some(PeerPayload::Shared(Bytes::from_static(b"payload"))),
            Some(PeerPayload::Borrowed(b"")),
        ] {
            let budget = Arc::new(Semaphore::new(8));
            let charge = Arc::new(budget.clone().try_acquire_many_owned(8).unwrap());
            let put = body.is_some();
            let payload = body.as_ref().is_some_and(|b| b.len() > 0);
            let mut queued = Bytes::new();
            tokio::select! {
                biased;
                () = async {
                    let mut chunks = request_chunks(b"header".to_vec(), body, &charge);
                    assert_eq!(Arc::strong_count(&charge), 2 + usize::from(put));
                    assert_eq!(chunks[0].as_ref(), b"header");
                    let expected = if payload { b"payload".as_slice() } else { b"" };
                    assert_eq!(chunks[1].as_ref(), expected);
                    // Model partial acceptance by Quinn, then drop the
                    // pending send while the accepted prefix remains queued.
                    queued = chunks[usize::from(payload)].split_to(3);
                    std::future::pending::<()>().await;
                    drop(chunks);
                } => unreachable!(),
                () = std::future::ready(()) => {}
            }
            drop(charge);
            assert_eq!(queued.as_ref(), if payload { b"pay" } else { b"hea" });
            assert!(budget.clone().try_acquire_owned().is_err());
            drop(queued);
            assert_eq!(budget.available_permits(), 8);
        }
    }

    #[tokio::test]
    async fn queued_payload_ownership_retains_its_transfer_charge() {
        let budget = Arc::new(Semaphore::new(16));
        let charge = Arc::new(budget.clone().acquire_many_owned(8).await.unwrap());
        let bytes = Bytes::from_owner(ChargedPayload {
            bytes: Bytes::from_static(b"payload"),
            _charge: charge.clone(),
        });
        drop(charge);
        let retained = bytes.clone();
        drop(bytes);
        assert_eq!(
            budget.available_permits(),
            8,
            "queued QUIC ownership must retain byte charge"
        );
        drop(retained);
        assert_eq!(budget.available_permits(), 16);
        assert!(peer_transfer_charge(usize::MAX).is_err());
    }
    #[test]
    fn peer_headers_keep_v1_bytes_and_decode_borrows_payload() {
        let scope = CacheScope {
            identity: ScopeIdentity {
                cluster: "c".into(),
                partition: "p".into(),
                drive: "d".into(),
            },
            backing: ConcurrentBackingId::from_bytes([2; 16]).unwrap(),
        };
        let id = BlockId("opaque".into());
        let frame = encode(&scope, &id, Some(b"payload"), 8).unwrap();
        let header = encode_header(&scope, &id, Some(7), 8).unwrap();
        assert_eq!(header.len(), 25 + 1 + 1 + 1 + 6);
        assert_eq!(header.capacity(), header.len());
        assert_eq!(&frame[..header.len()], header);
        let decoded = decode(&frame, 8).unwrap();
        assert_eq!(decoded.3.as_ptr(), frame[header.len()..].as_ptr());
        let dir = tempfile::tempdir().unwrap();
        let cache = LocalCache::new(LocalCacheConfig {
            directory: dir.path().into(),
            memory_bytes: 16,
            disk_bytes: 0,
            max_entries: 4,
            max_blob_bytes: 16,
        })
        .unwrap();
        let shared: Arc<[u8]> = Arc::from(b"payload".as_slice());
        cache
            .insert_memory_shared(&scope, &id, shared.clone(), IntegrityPolicy::Opaque)
            .unwrap();
        let first = cache
            .get_memory_shared_hashed(&LocalCache::key_hashed(
                &LocalCache::scope_hash(&scope),
                &id,
            ))
            .unwrap();
        assert!(Arc::ptr_eq(&first, &shared));
    }
    #[test]
    fn binary_frames_reject_oversize_truncation_and_unknown_operation() {
        let s = CacheScope {
            identity: ScopeIdentity {
                cluster: "c".into(),
                partition: "p".into(),
                drive: "d".into(),
            },
            backing: ConcurrentBackingId::from_bytes([2; 16]).unwrap(),
        };
        let id = BlockId("opaque".into());
        let f = encode(&s, &id, Some(b"bytes"), 8).unwrap();
        assert_eq!(decode(&f, 8).unwrap().3, b"bytes");
        assert!(decode(&f, 4).is_err());
        for n in 0..f.len() - 5 {
            assert!(decode(&f[..n], 8).is_err());
        }
        let mut bad = f;
        bad[0] = 2;
        assert!(decode(&bad, 8).is_err());
    }
    fn cert(
        ca: &rcgen::CertifiedIssuer<'static, rcgen::KeyPair>,
    ) -> (CertificateDer<'static>, PrivateKeyDer<'static>) {
        let key = rcgen::KeyPair::generate().unwrap();
        let mut params = rcgen::CertificateParams::new(vec!["localhost".into()]).unwrap();
        params.extended_key_usages = vec![
            rcgen::ExtendedKeyUsagePurpose::ServerAuth,
            rcgen::ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let cert = params.signed_by(&key, ca).unwrap();
        (
            cert.der().clone(),
            rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
        )
    }
    #[tokio::test]
    async fn actual_mtls_quic_cache_only_roundtrip_and_partition_denial() {
        let mut params = rcgen::CertificateParams::new(vec!["cache-ca".into()]).unwrap();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca = rcgen::CertifiedIssuer::self_signed(params, rcgen::KeyPair::generate().unwrap())
            .unwrap();
        let (ac, ak) = cert(&ca);
        let (bc, bk) = cert(&ca);
        let mut roots = rustls::RootCertStore::empty();
        roots.add(ca.der().clone()).unwrap();
        let ad = tempfile::tempdir().unwrap();
        let bd = tempfile::tempdir().unwrap();
        let cache = |d: &std::path::Path| {
            LocalCache::new(LocalCacheConfig {
                directory: d.to_owned(),
                memory_bytes: 1024,
                disk_bytes: 2048,
                max_entries: 10,
                max_blob_bytes: 1024,
            })
            .unwrap()
        };
        let a_cache = cache(ad.path());
        let b_cache = cache(bd.path());
        let s = CacheScope {
            identity: ScopeIdentity {
                cluster: "c".into(),
                partition: "p".into(),
                drive: "d".into(),
            },
            backing: ConcurrentBackingId::from_bytes([2; 16]).unwrap(),
        };
        a_cache
            .register_scope(s.clone(), IntegrityPolicy::Opaque)
            .unwrap();
        b_cache
            .register_scope(s.clone(), IntegrityPolicy::Opaque)
            .unwrap();
        let addr = || {
            let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
            socket.local_addr().unwrap()
        };
        let aa = addr();
        let ba = addr();
        let ep = |address, cert: &CertificateDer<'static>| PeerEndpoint {
            address,
            server_name: "localhost".into(),
            certificate_sha256: Sha256::digest(cert.as_ref()).into(),
            partitions: BTreeSet::from(["p".into()]),
        };
        let config = |local, bind, cert, key, trusted| QuicPeerConfig {
            local: PeerId(local),
            bind,
            certificates: vec![cert],
            private_key: key,
            roots: roots.clone(),
            trusted,
            max_blob_bytes: 1024,
            max_inflight: 128,
            transfer_bytes: 128 * 1024 * 1024,
            deadline: Duration::from_secs(2),
        };
        let blackhole = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let failed_peer = PeerId("blackhole".into());
        let a = QuicPeerTransport::bind(
            config(
                "a".into(),
                aa,
                ac.clone(),
                ak,
                BTreeMap::from([
                    (PeerId("b".into()), ep(ba, &bc)),
                    (
                        failed_peer.clone(),
                        PeerEndpoint {
                            address: blackhole.local_addr().unwrap(),
                            server_name: "localhost".into(),
                            certificate_sha256: [77; 32],
                            partitions: BTreeSet::from(["p".into()]),
                        },
                    ),
                ]),
            ),
            a_cache,
        )
        .unwrap();
        let b = QuicPeerTransport::bind(
            config(
                "b".into(),
                ba,
                bc,
                bk,
                BTreeMap::from([(PeerId("a".into()), ep(aa, &ac))]),
            ),
            b_cache,
        )
        .unwrap();
        let peer = PeerId("b".into());
        let id = BlockId("opaque".into());
        assert!(a.get(&peer, &s, &id).await.unwrap().is_none());
        a.put(&peer, &s, &id, b"binary\0bytes").await.unwrap();
        assert_eq!(
            a.get(&peer, &s, &id).await.unwrap(),
            Some(b"binary\0bytes".to_vec())
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            a.get(&peer, &s, &id).await.unwrap(),
            Some(b"binary\0bytes".to_vec())
        );
        let mut readers = tokio::task::JoinSet::new();
        for _ in 0..100 {
            let a = a.clone();
            let peer = peer.clone();
            let s = s.clone();
            let id = id.clone();
            readers.spawn(async move { a.get(&peer, &s, &id).await });
        }
        while let Some(result) = readers.join_next().await {
            assert_eq!(result.unwrap().unwrap(), Some(b"binary\0bytes".to_vec()));
        }
        let connection = a.connection(&peer).await.unwrap().unwrap();
        // Cancellation of a losing hedge is different from giving up on
        // a request that has used its budget. A response already in flight
        // restores availability without waiting for the timer.
        drop(connection.attempt(Duration::from_secs(60)).unwrap());
        let responsive = connection.attempt(Duration::from_secs(60)).unwrap();
        drop(connection.attempt(Duration::ZERO).unwrap());
        assert!(a.get(&peer, &s, &id).await.unwrap().is_none());
        assert!(a.put(&peer, &s, &id, b"not sent").await.is_err());
        responsive.answered();
        assert_eq!(
            a.get(&peer, &s, &id).await.unwrap(),
            Some(b"binary\0bytes".to_vec())
        );
        let (mut stalled_send, mut stalled_recv) = connection.quic.open_bi().await.unwrap();
        stalled_send
            .write_all(&encode(&s, &id, None, 1024).unwrap())
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        let start = std::time::Instant::now();
        let concurrent = a.get(&peer, &s, &id).await;
        let latency = start.elapsed();
        let _ = stalled_send.reset(0u32.into());
        let _ = stalled_recv.stop(0u32.into());
        assert_eq!(concurrent.unwrap(), Some(b"binary\0bytes".to_vec()));
        assert!(
            latency < Duration::from_millis(200),
            "one unfinished stream stalled unrelated reads: {latency:?}"
        );
        let transport = a.clone();
        let failed_scope = s.clone();
        let failed_id = id.clone();
        let target = failed_peer.clone();
        let failed =
            tokio::spawn(async move { transport.get(&target, &failed_scope, &failed_id).await });
        let link = &a.connections[&failed_peer];
        timeout(Duration::from_secs(1), async {
            while link.dial.try_lock().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("failed dial did not start");
        let start = std::time::Instant::now();
        let healthy = a.get(&peer, &s, &id).await;
        let latency = start.elapsed();
        failed.abort();
        let _ = failed.await;
        // A cancelled dial must not cause a new dial and a full timeout on
        // each subsequent miss, or a false positive placement receipt.
        let retry = link.dial.lock().await.expect("failed peer backoff");
        assert!(retry > tokio::time::Instant::now());
        for _ in 0..8 {
            assert!(a.get(&failed_peer, &s, &id).await.unwrap().is_none());
        }
        assert!(a.put(&failed_peer, &s, &id, b"data").await.is_err());
        assert_eq!(*link.dial.lock().await, Some(retry));
        assert_eq!(healthy.unwrap(), Some(b"binary\0bytes".to_vec()));
        assert!(
            latency < Duration::from_millis(200),
            "failed peer handshake blocked a healthy persistent connection: {latency:?}"
        );
        let mut denied = s.clone();
        denied.identity.partition = "other".into();
        assert!(a.get(&peer, &denied, &id).await.is_err());
        // Keep a receiver alive to model a connection still closing. A peer
        // that has not retired must not delay the next owner indefinitely.
        let mut delayed = a.stop.subscribe();
        let idle = timeout(PEER_CLOSE_GRACE * 3, a.shutdown_and_check_idle())
            .await
            .expect("peer shutdown exceeded the close grace");
        assert!(!idle, "the delayed receiver is still active");
        assert!(*delayed.borrow_and_update());
        assert!(a.get(&peer, &s, &id).await.is_err());
        drop(delayed);
        b.shutdown().await;
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_requests_dial_a_peer_once_and_replace_a_closed_connection_once() {
        let mut params = rcgen::CertificateParams::new(vec!["cache-ca".into()]).unwrap();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca = rcgen::CertifiedIssuer::self_signed(params, rcgen::KeyPair::generate().unwrap())
            .unwrap();
        let (ac, ak) = cert(&ca);
        let (bc, bk) = cert(&ca);
        let mut roots = rustls::RootCertStore::empty();
        roots.add(ca.der().clone()).unwrap();
        let ad = tempfile::tempdir().unwrap();
        let bd = tempfile::tempdir().unwrap();
        let scope = CacheScope {
            identity: ScopeIdentity {
                cluster: "c".into(),
                partition: "p".into(),
                drive: "d".into(),
            },
            backing: ConcurrentBackingId::from_bytes([2; 16]).unwrap(),
        };
        let cache = |d: &std::path::Path| {
            let cache = LocalCache::new(LocalCacheConfig {
                directory: d.to_owned(),
                memory_bytes: 1024,
                disk_bytes: 2048,
                max_entries: 10,
                max_blob_bytes: 1024,
            })
            .unwrap();
            cache
                .register_scope(scope.clone(), IntegrityPolicy::Opaque)
                .unwrap();
            cache
        };
        let addr = || {
            let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
            socket.local_addr().unwrap()
        };
        let aa = addr();
        let ba = addr();
        let ep = |address, cert: &CertificateDer<'static>| PeerEndpoint {
            address,
            server_name: "localhost".into(),
            certificate_sha256: Sha256::digest(cert.as_ref()).into(),
            partitions: BTreeSet::from(["p".into()]),
        };
        let config = |local: &str, bind, cert, key, trusted| QuicPeerConfig {
            local: PeerId(local.into()),
            bind,
            certificates: vec![cert],
            private_key: key,
            roots: roots.clone(),
            trusted,
            max_blob_bytes: 1024,
            max_inflight: 128,
            transfer_bytes: 128 * 1024 * 1024,
            deadline: Duration::from_secs(5),
        };
        let peer = PeerId("b".into());
        let a = QuicPeerTransport::bind(
            config(
                "a",
                aa,
                ac.clone(),
                ak,
                BTreeMap::from([(peer.clone(), ep(ba, &bc))]),
            ),
            cache(ad.path()),
        )
        .unwrap();
        let b = QuicPeerTransport::bind(
            config(
                "b",
                ba,
                bc,
                bk,
                BTreeMap::from([(PeerId("a".into()), ep(aa, &ac))]),
            ),
            cache(bd.path()),
        )
        .unwrap();
        let id = BlockId("opaque".into());
        // Every caller of one round must come back holding the same
        // connection: a second dial would hand its caller a different one.
        let round = || async {
            let barrier = Arc::new(tokio::sync::Barrier::new(64));
            let mut callers = tokio::task::JoinSet::new();
            for _ in 0..64 {
                let a = a.clone();
                let peer = peer.clone();
                let scope = scope.clone();
                let id = id.clone();
                let barrier = barrier.clone();
                callers.spawn(async move {
                    barrier.wait().await;
                    let connection = a.connection(&peer).await.unwrap().unwrap();
                    assert!(a.get(&peer, &scope, &id).await.unwrap().is_none());
                    connection.quic.stable_id()
                });
            }
            let mut ids = BTreeSet::new();
            while let Some(id) = callers.join_next().await {
                ids.insert(id.unwrap());
            }
            ids
        };
        let first = round().await;
        assert_eq!(first.len(), 1, "concurrent callers dialled more than once");
        let again = round().await;
        assert_eq!(again, first, "a live connection was replaced");
        a.connection(&peer)
            .await
            .unwrap()
            .unwrap()
            .quic
            .close(0u32.into(), b"test");
        let replaced = round().await;
        assert_eq!(replaced.len(), 1, "a closed connection was replaced twice");
        assert_ne!(replaced, first, "a closed connection was handed out");
        assert_eq!(
            a.connections[&peer].open().map(|c| c.quic.stable_id()),
            replaced.first().copied()
        );
        a.shutdown().await;
        b.shutdown().await;
    }
    #[tokio::test]
    async fn actual_quic_rejects_mismatched_pin_and_unknown_client_ca() {
        for unknown_ca in [false, true] {
            let make_ca = || {
                let mut p = rcgen::CertificateParams::new(vec!["cache-ca".into()]).unwrap();
                p.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
                rcgen::CertifiedIssuer::self_signed(p, rcgen::KeyPair::generate().unwrap()).unwrap()
            };
            let ca = make_ca();
            let foreign = make_ca();
            let (ac, ak) = cert(if unknown_ca { &foreign } else { &ca });
            let (bc, bk) = cert(&ca);
            let mut roots = rustls::RootCertStore::empty();
            roots.add(ca.der().clone()).unwrap();
            let ad = tempfile::tempdir().unwrap();
            let bd = tempfile::tempdir().unwrap();
            let cache = |d: &std::path::Path| {
                LocalCache::new(LocalCacheConfig {
                    directory: d.into(),
                    memory_bytes: 1024,
                    disk_bytes: 2048,
                    max_entries: 10,
                    max_blob_bytes: 1024,
                })
                .unwrap()
            };
            let a_cache = cache(ad.path());
            let b_cache = cache(bd.path());
            let scope = CacheScope {
                identity: ScopeIdentity {
                    cluster: "c".into(),
                    partition: "p".into(),
                    drive: "d".into(),
                },
                backing: ConcurrentBackingId::from_bytes([1; 16]).unwrap(),
            };
            a_cache
                .register_scope(scope.clone(), IntegrityPolicy::Opaque)
                .unwrap();
            b_cache
                .register_scope(scope.clone(), IntegrityPolicy::Opaque)
                .unwrap();
            let addr = || {
                std::net::UdpSocket::bind("127.0.0.1:0")
                    .unwrap()
                    .local_addr()
                    .unwrap()
            };
            let aa = addr();
            let ba = addr();
            let endpoint = |address, cert: &CertificateDer<'static>, wrong| PeerEndpoint {
                address,
                server_name: "localhost".into(),
                certificate_sha256: if wrong {
                    [99; 32]
                } else {
                    Sha256::digest(cert.as_ref()).into()
                },
                partitions: BTreeSet::from(["p".into()]),
            };
            let cfg = |local, bind, cert, key, trusted| QuicPeerConfig {
                local: PeerId(local),
                bind,
                certificates: vec![cert],
                private_key: key,
                roots: roots.clone(),
                trusted,
                max_blob_bytes: 1024,
                max_inflight: 4,
                transfer_bytes: 128 * 1024 * 1024,
                deadline: Duration::from_millis(500),
            };
            let a = QuicPeerTransport::bind(
                cfg(
                    "a".into(),
                    aa,
                    ac.clone(),
                    ak,
                    BTreeMap::from([(PeerId("b".into()), endpoint(ba, &bc, !unknown_ca))]),
                ),
                a_cache,
            )
            .unwrap();
            let b = QuicPeerTransport::bind(
                cfg(
                    "b".into(),
                    ba,
                    bc,
                    bk,
                    BTreeMap::from([(PeerId("a".into()), endpoint(aa, &ac, false))]),
                ),
                b_cache.clone(),
            )
            .unwrap();
            let id = BlockId("opaque".into());
            assert!(
                a.put(&PeerId("b".into()), &scope, &id, b"untrusted")
                    .await
                    .is_err()
            );
            assert!(b_cache.get(&scope, &id, IntegrityPolicy::Opaque).is_none());
            a.shutdown().await;
            b.shutdown().await;
        }
    }
}
