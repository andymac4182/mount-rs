use crate::blob::*;
use arc_swap::ArcSwapOption;
use async_trait::async_trait;
use std::{collections::VecDeque, sync::Arc, time::Duration};
use tokio::{
    io::{
        AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt,
        BufReader,
    },
    net::TcpStream,
    sync::{mpsc, oneshot},
    time::{Instant, timeout_at},
};
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PeerId(pub String);
#[async_trait]
pub trait Discovery: Send + Sync {
    /// An optional read path for providers with immutable membership.
    /// Dynamic discovery continues to use locate for every block.
    #[doc(hidden)]
    fn read_source(self: Arc<Self>) -> Option<ReadSource> {
        None
    }
    fn advertisement_refresh_interval(&self) -> Option<Duration> {
        None
    }
    fn heartbeat_interval(&self) -> Duration {
        Duration::from_secs(5)
    }
    async fn locate(&self, scope: &CacheScope, id: &BlockId) -> Result<Vec<PeerId>>;
    fn placement(&self, scope: &CacheScope, id: &BlockId) -> Vec<PeerId>;
    async fn advertise(&self, scope: &CacheScope, id: &BlockId, peer: &PeerId) -> Result<()>;
    /// Best-effort placement only. Redis can group these once each peer PUT
    /// has succeeded. Direct advertisements keep independent outcomes.
    fn advertise_placement<'a>(
        &'a self,
        scope: &'a CacheScope,
        id: &'a BlockId,
        peer: &'a PeerId,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        self.advertise(scope, id, peer)
    }
    /// Maximum number of already queued local hints to refresh together.
    fn advertisement_batch_size(&self) -> usize {
        1
    }
    /// One caller can also group a batch of ready local refreshes.
    async fn advertise_batch(
        &self,
        hints: &[(Arc<CacheScope>, BlockId)],
        peer: &PeerId,
    ) -> Result<()> {
        for (scope, id) in hints {
            self.advertise(scope, id, peer).await?;
        }
        Ok(())
    }
    async fn withdraw(&self, scope: &CacheScope, id: &BlockId, peer: &PeerId) -> Result<()>;
    async fn heartbeat(&self, peer: &PeerId) -> Result<()>;
}
#[async_trait]
pub trait PeerTransport: Send + Sync {
    async fn get(&self, peer: &PeerId, scope: &CacheScope, id: &BlockId)
    -> Result<Option<Vec<u8>>>;
    async fn get_shared(
        &self,
        peer: &PeerId,
        scope: &CacheScope,
        id: &BlockId,
    ) -> Result<Option<bytes::Bytes>> {
        Ok(self.get(peer, scope, id).await?.map(bytes::Bytes::from))
    }
    async fn put_shared(
        &self,
        peer: &PeerId,
        scope: &CacheScope,
        id: &BlockId,
        bytes: Arc<[u8]>,
    ) -> Result<()> {
        self.put(peer, scope, id, &bytes).await
    }
    async fn put(
        &self,
        peer: &PeerId,
        scope: &CacheScope,
        id: &BlockId,
        bytes: &[u8],
    ) -> Result<()>;
}
#[derive(Clone, Debug)]
pub struct DistributedConfig {
    pub max_peer_queries: usize,
    pub deadline: Duration,
    pub maintenance_capacity: usize,
    pub placement_concurrency: usize,
    pub hedge_delay: Duration,
    pub max_inflight_misses: usize,
}
impl Default for DistributedConfig {
    fn default() -> Self {
        Self {
            max_peer_queries: 3,
            deadline: Duration::from_millis(500),
            maintenance_capacity: 64,
            placement_concurrency: 4,
            hedge_delay: Duration::from_millis(25),
            max_inflight_misses: 64,
        }
    }
}
#[derive(Clone, Copy, Debug)]
pub enum DiscoveryMode {
    Directory,
    Deterministic,
    PeerQuery,
}
pub struct FixedDiscovery {
    peers: Vec<PeerId>,
    max_queries: usize,
    mode: DiscoveryMode,
}
impl FixedDiscovery {
    pub fn new(peers: Vec<PeerId>, max_queries: usize) -> Result<Arc<Self>> {
        Self::new_with_mode(peers, max_queries, DiscoveryMode::Deterministic)
    }
    pub fn new_with_mode(
        peers: Vec<PeerId>,
        max_queries: usize,
        mode: DiscoveryMode,
    ) -> Result<Arc<Self>> {
        let mut peers = peers;
        peers.sort();
        peers.dedup();
        if peers.len() > 1024
            || max_queries == 0
            || max_queries > 1024
            || peers.iter().any(|p| p.0.is_empty() || p.0.len() > 1024)
        {
            return Err(error());
        }
        Ok(Arc::new(Self {
            peers,
            max_queries,
            mode,
        }))
    }

    fn candidates(&self, scope: &CacheScope, id: &BlockId, limit: usize) -> Vec<PeerId> {
        let count = limit.min(self.peers.len());
        if self.peers.len() < 2 {
            return self.peers[..count].to_vec();
        }
        let hash = crate::blob::local::hex_key_bytes(&LocalCache::scope_hash(scope));
        let mut peers = Vec::with_capacity(count);
        peers.extend(self.ordered(&hash, id).take(count).cloned());
        peers
    }

    fn preferred(&self, scope_hash: &[u8], id: &BlockId) -> [Option<&PeerId>; 2] {
        // Match digest's length prefixes. Comparing the raw bytes gives
        // the same order as lowercase hex. Peer IDs are sorted and unique,
        // so tie-breaking by peer ID preserves the original index order.
        let mut prefix = Sha256::new();
        for part in [scope_hash, id.0.as_bytes()] {
            prefix.update((part.len() as u64).to_be_bytes());
            prefix.update(part);
        }
        mesh_cache_distributed::read::preferred_pair(&self.peers, |peer| {
            let mut hash = prefix.clone();
            hash.update((peer.0.len() as u64).to_be_bytes());
            hash.update(peer.0.as_bytes());
            <[u8; 32]>::from(hash.finalize())
        })
    }

    /// The same ordering as sorting by digest and taking two, followed
    /// by the other peers in their original (sorted) order.
    fn ordered(&self, scope_hash: &[u8], id: &BlockId) -> impl Iterator<Item = &PeerId> {
        let owners = self.preferred(scope_hash, id);
        // Both owners borrow this slice. Compare addresses to skip them
        // in the remaining sorted tail without re-reading peer names.
        owners
            .into_iter()
            .flatten()
            .chain(self.peers.iter().filter(move |peer| {
                !owners
                    .iter()
                    .flatten()
                    .any(|owner| std::ptr::eq(*owner, *peer))
            }))
    }
}
#[async_trait]
impl Discovery for FixedDiscovery {
    fn read_source(self: Arc<Self>) -> Option<ReadSource> {
        self.can_share_table()
            .then(|| ReadSource(Source::Fixed(self)))
    }
    async fn locate(&self, scope: &CacheScope, id: &BlockId) -> Result<Vec<PeerId>> {
        Ok(self.candidates(scope, id, self.query_limit()))
    }
    fn placement(&self, scope: &CacheScope, id: &BlockId) -> Vec<PeerId> {
        self.candidates(scope, id, 2)
    }
    async fn advertise(&self, _: &CacheScope, _: &BlockId, peer: &PeerId) -> Result<()> {
        if self.peers.contains(peer) {
            Ok(())
        } else {
            Err(error())
        }
    }
    async fn withdraw(&self, s: &CacheScope, i: &BlockId, p: &PeerId) -> Result<()> {
        self.advertise(s, i, p).await
    }
    async fn heartbeat(&self, p: &PeerId) -> Result<()> {
        if self.peers.contains(p) {
            Ok(())
        } else {
            Err(error())
        }
    }
}
/// Bounded RESP hints over a persistent authenticated connection. Credentials are redacted.
#[derive(Clone, Debug)]
pub struct RedisTlsConfig {
    pub roots: rustls::RootCertStore,
    pub server_name: String,
}
#[derive(Clone)]
pub struct RedisConfig {
    pub address: String,
    pub username: Option<String>,
    pub password: Option<String>,
    pub namespace: String,
    pub ttl: Duration,
    pub deadline: Duration,
    pub max_reply_bytes: usize,
    pub tls: Option<RedisTlsConfig>,
}
impl std::fmt::Debug for RedisConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisConfig")
            .field("address", &self.address)
            .field("namespace", &self.namespace)
            .field("credentials", &"[redacted]")
            .finish()
    }
}
pub struct RedisDiscovery {
    config: Arc<RedisConfig>,
    fallback: Arc<FixedDiscovery>,
    mode: DiscoveryMode,
    /// The way to the task that owns the connection. Empty until the first
    /// command, which starts the task on the runtime it is called from; the
    /// task ends, and closes the connection, when this sender is dropped.
    owner: ArcSwapOption<mpsc::Sender<Exchange>>,
    direct_peer: ArcSwapOption<DirectPeer>,
}
trait RedisStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> RedisStream for T {}
// The longest key is 1,224 bytes and a peer id is at most 1,024.
// Including RESP framing and TTL this caps a pipeline below 40 KiB.
const REDIS_HINT_BATCH: usize = 16;
// Room for all 1,024 in-flight misses plus placement and maintenance.
// Direct users and cancelled exchanges must not grow the queue forever.
const REDIS_QUEUE_LIMIT: usize = 2048;
// Only adjacent, already queued MGETs may overlap. Larger requests or
// reply budgets reduce the window, down to a single ordinary exchange.
const LOOKUP_WINDOW: usize = 16;
const LOOKUP_SEND_LIMIT: usize = 1024 * 1024;
// Even a full window may not exceed the largest allowed single reply.
// The decoder only keeps one scalar at a time, regardless of the window.
const LOOKUP_REPLY_LIMIT: usize = 16 * 1024 * 1024;

// Queue only the two fixed-size digests that vary by hint. The owner
// already has the namespace and the immutable list of peers.
type KeyDigest = sha2::digest::Output<Sha256>;
type HintKey = (KeyDigest, KeyDigest);

fn hint_key(scope: &CacheScope, id: &BlockId) -> HintKey {
    (scope.raw_digest(), raw_digest(&[id.0.as_bytes()]))
}

type LookupPair = [[u8; 64]; 2];

enum Request {
    #[cfg(test)]
    Command(Vec<String>),
    // Direct writes are pre-encoded FIFO barriers. The owner borrows
    // their complete frames and keeps one response per caller.
    Direct(Prepared),
    Lookup(Box<LookupPair>),
    // Same query and deadline. Return a mask over this owner's stable table.
    Indexed(Box<LookupPair>),
    Placement {
        key: Box<HintKey>,
        peer_index: usize,
    },
    Hints {
        keys: Box<[HintKey]>,
        peer_index: usize,
    },
}
// The wire layer reports one cache I/O failure. Build its owned syscall
// only when returning an error to a caller. Directory reads can fall back
// without constructing an error. Keep this conversion one-way.
#[derive(Debug)]
struct WireError;
type WireResult<T> = std::result::Result<T, WireError>;

impl From<WireError> for FsError {
    fn from(_: WireError) -> Self {
        error()
    }
}

/// A single caller waits on each exchange.
struct Exchange {
    request: Request,
    /// When the caller stops waiting, counted from when it asked.
    deadline: Instant,
    reply: oneshot::Sender<WireResult<Reply>>,
}
// The owner keeps one encoded MGET for its immutable peer set. Only
// the two 64-byte digests between ":blob:" and the peer hash change.
// Every request still reads both live Redis values for every peer.
struct Directory {
    fallback: Arc<FixedDiscovery>,
    bytes: Vec<u8>,
    first_pair: usize,
    peer_len: usize,
    holder_len: usize,
    reply_bytes: Vec<u8>,
}
impl Directory {
    fn new(fallback: Arc<FixedDiscovery>) -> Self {
        Self {
            fallback,
            bytes: Vec::new(),
            first_pair: 0,
            peer_len: 0,
            holder_len: 0,
            reply_bytes: Vec::new(),
        }
    }

    fn lookup_pair(scope: &CacheScope, id: &BlockId) -> (Box<LookupPair>, [u8; 64]) {
        let (pair, _) = Self::lookup_key(scope, id);
        let hash = pair[0];
        (pair, hash)
    }

    #[inline]
    fn lookup_key(scope: &CacheScope, id: &BlockId) -> (Box<LookupPair>, [u8; 32]) {
        // Render before queueing. The lazy ranking cursor retains only the
        // raw scope digest and reuses it even if the first holder misses.
        let (scope, block) = hint_key(scope, id);
        let hash = scope.into();
        (
            Box::new([
                crate::blob::local::hex_key_bytes(&hash),
                crate::blob::local::hex_key_bytes(&block.into()),
            ]),
            hash,
        )
    }

    fn frame_bound(&self, namespace: &str) -> usize {
        // Two namespace prefixes, digests, separators and RESP framing
        // per peer. Namespace and peer count are each capped at 1,024.
        17 + self.fallback.peers.len() * (2 * namespace.len() + 288)
    }

    fn window(&self, config: &RedisConfig) -> usize {
        (LOOKUP_SEND_LIMIT / self.frame_bound(&config.namespace))
            .min(LOOKUP_REPLY_LIMIT / config.max_reply_bytes)
            .clamp(1, LOOKUP_WINDOW)
    }

    fn frame(&mut self, namespace: &str, pair: &LookupPair) -> WireResult<&[u8]> {
        let [scope, block] = pair;
        use crate::blob::local::hex_key_bytes;
        use std::io::Write;

        if self.bytes.is_empty() {
            let peers = &self.fallback.peers;
            self.bytes.reserve_exact(self.frame_bound(namespace));
            write!(self.bytes, "*{}\r\n$4\r\nMGET\r\n", 1 + 2 * peers.len())
                .map_err(|_| WireError)?;

            let mut holder_digits = [0; 20];
            let mut lease_digits = [0; 20];
            let holder = mesh_redis::decimal_bytes(
                namespace.len() + b":blob:".len() + 3 * 64 + 2,
                &mut holder_digits,
            );
            let lease = mesh_redis::decimal_bytes(
                namespace.len() + b":node:".len() + 64,
                &mut lease_digits,
            );
            for peer in peers {
                let start = self.bytes.len();
                let hash = hex_key_bytes(&raw_digest(&[peer.0.as_bytes()]).into());
                self.bytes.push(b'$');
                self.bytes.extend_from_slice(holder);
                self.bytes.extend_from_slice(b"\r\n");
                self.bytes.extend_from_slice(namespace.as_bytes());
                self.bytes.extend_from_slice(b":blob:");
                let pair_at = self.bytes.len();
                self.bytes.extend_from_slice(scope);
                self.bytes.push(b':');
                self.bytes.extend_from_slice(block);
                self.bytes.push(b':');
                self.bytes.extend_from_slice(&hash);
                self.bytes.extend_from_slice(b"\r\n");
                let holder_len = self.bytes.len() - start;
                self.bytes.push(b'$');
                self.bytes.extend_from_slice(lease);
                self.bytes.extend_from_slice(b"\r\n");
                self.bytes.extend_from_slice(namespace.as_bytes());
                self.bytes.extend_from_slice(b":node:");
                self.bytes.extend_from_slice(&hash);
                self.bytes.extend_from_slice(b"\r\n");
                if self.peer_len == 0 {
                    self.first_pair = pair_at;
                    self.holder_len = holder_len;
                    self.peer_len = self.bytes.len() - start;
                }
                debug_assert_eq!(self.bytes.len() - start, self.peer_len);
            }
        } else if self.peer_len != 0 {
            // Peer IDs always occupy 64 hex bytes. Both keys have the
            // same widths for every peer, regardless of the original IDs.
            // Only the request template is reused. Redis is still queried.
            Self::replace_pairs(&mut self.bytes[self.first_pair..], self.peer_len, pair);
        }
        Ok(&self.bytes)
    }
    fn replace_pairs(slots: &mut [u8], stride: usize, [scope, block]: &LookupPair) {
        let new_scope = slots[..64] != *scope;
        let new_block = slots[65..129] != *block;
        if new_scope || new_block {
            for slot in slots.chunks_mut(stride) {
                if new_scope {
                    slot[..64].copy_from_slice(scope);
                }
                if new_block {
                    slot[65..129].copy_from_slice(block);
                }
            }
        }
    }
}

type Connection = BufReader<Box<dyn RedisStream>>;

/// A sent request occupies a reply slot even if its caller stops waiting.
/// Abandon the connection early only when no caller still needs a reply.
async fn abandoned(reads: &mut VecDeque<Exchange>) {
    std::future::poll_fn(|cx| {
        for job in reads.iter_mut() {
            std::task::ready!(job.reply.poll_closed(cx));
        }
        std::task::Poll::Ready(())
    })
    .await
}

/// Once an earlier command has been flushed, avoid waiting on a blocked
/// write. The other end may be waiting for us to consume that earlier
/// reply before reading again. Preserve a partially written frame across
/// the read. Flushing matters for buffered transports even after write_all.
async fn write_lookup(
    stream: &mut Connection,
    frame: &[u8],
    offset: &mut usize,
    can_read: bool,
) -> std::io::Result<bool> {
    use mesh_redis::io::{WriteStep, poll_write_frame};
    use std::{future::poll_fn, task::Poll};
    poll_fn(|cx| {
        loop {
            match poll_write_frame(stream, cx, frame, offset) {
                Poll::Ready(Ok(WriteStep::Advanced)) => continue,
                Poll::Ready(Ok(WriteStep::Flushed)) => return Poll::Ready(Ok(true)),
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Pending if can_read => return Poll::Ready(Ok(false)),
                Poll::Pending => return Poll::Pending,
            }
        }
    })
    .await
}

/// Each slot is one complete MGET, with its own original deadline and
/// reply budget. Remove a failed slot and discard its stream. Any remaining
/// reads go back through the ordinary single-exchange path once, in order.
async fn lookup_pipeline(
    config: &RedisConfig,
    mut stream: Connection,
    directory: &mut Directory,
    reads: &mut VecDeque<Exchange>,
) -> Option<Connection> {
    let mut sent = 0;
    let mut offset = 0;
    while !reads.is_empty() {
        while sent < reads.len() {
            let job = &reads[sent];
            let pair = lookup_pair_for(job);
            // No later lookup can reuse the outgoing frame until this one
            // finishes. Reading an earlier reply has separate scratch space.
            let frame = if offset == 0 {
                directory.frame(&config.namespace, pair).ok()?
            } else {
                directory.bytes.as_slice()
            };
            if offset == 0 && (job.reply.is_closed() || job.deadline <= Instant::now()) {
                reads.remove(sent);
                continue;
            }
            // A stalled write must not extend the wait for an earlier reply.
            let deadline = reads.range(..=sent).map(|r| r.deadline).min().unwrap();
            if Instant::now() >= deadline {
                return None;
            }
            let result = tokio::select! {
                biased;
                _ = abandoned(reads) => return None,
                result = timeout_at(deadline, write_lookup(&mut stream, frame, &mut offset, sent > 0)) => result,
            };
            match result {
                Ok(Ok(true)) => {
                    sent += 1;
                    offset = 0;
                }
                Ok(Ok(false)) => break,
                _ => {
                    reads.remove(sent);
                    return None;
                }
            }
        }
        let Some(job) = reads.front() else { break };
        debug_assert!(sent > 0);
        let deadline = job.deadline;
        let indexed = matches!(job.request, Request::Indexed(_));
        let result = tokio::select! {
            biased;
            _ = abandoned(reads) => return None,
            result = timeout_at(deadline, read_holders(&mut stream, config.max_reply_bytes, directory, indexed)) => result,
        };
        let job = reads.pop_front().unwrap();
        sent -= 1;
        let Ok(Ok(answer)) = result else { return None };
        if Instant::now() < job.deadline {
            let _ = job.reply.send(Ok(answer));
        }
    }
    Some(stream)
}

// A single ordinary frame is a safe upper bound for one pair of rows.
// The larger MGET count can take two additional decimal digits.
const SHARED_COMMAND_LIMIT: usize = 64 * 1024;

impl Directory {
    fn group_width(&mut self, namespace: &str, reads: &VecDeque<Exchange>) -> WireResult<usize> {
        let peers = self.fallback.peers.len();
        if !(2..=u64::BITS as usize).contains(&peers) || reads.len() < 4 {
            return Ok(1);
        }
        if self.bytes.is_empty() {
            self.frame(namespace, lookup_pair_for(&reads[0]))?;
        }
        let spare = SHARED_COMMAND_LIMIT.saturating_sub(self.bytes.len() + 2);
        let limit = 1 + spare / (self.holder_len * peers);
        if limit < 4 {
            return Ok(1);
        }
        // Balance the groups instead of leaving a small trailing command.
        let groups = reads.len().div_ceil(limit);
        Ok(reads.len().div_ceil(groups))
    }

    // One atomic MGET per group. Lay out the leases once and replicate a
    // contiguous row of holders. Rewrite only the changing digest fields.
    fn encode_group<'a>(
        &self,
        jobs: impl ExactSizeIterator<Item = &'a Exchange>,
        out: &mut Vec<u8>,
    ) -> WireResult<()> {
        if self.peer_len == 0 || jobs.len() == 0 {
            return Err(WireError);
        }
        let peers = self.fallback.peers.len();
        let offset = self.bytes.len() - peers * self.peer_len;
        let slots = self.bytes[offset..].chunks_exact(self.peer_len);
        let row = self.holder_len * peers;
        out.clear();
        out.reserve_exact(self.bytes.len() + 2 + (jobs.len() - 1) * row);
        out.push(b'*');
        append_number(out, 1 + peers * (1 + jobs.len()));
        out.extend_from_slice(b"\r\n$4\r\nMGET\r\n");
        for slot in slots.clone() {
            out.extend_from_slice(&slot[self.holder_len..]);
        }
        let first = out.len();
        for slot in slots {
            out.extend_from_slice(&slot[..self.holder_len]);
        }
        for (i, job) in jobs.enumerate() {
            if i > 0 {
                out.extend_from_within(first..first + row);
            }
            let from = first + i * row + (self.first_pair - offset);
            Self::replace_pairs(&mut out[from..], self.holder_len, lookup_pair_for(job));
        }
        debug_assert!(out.len() <= SHARED_COMMAND_LIMIT);
        Ok(())
    }
}

fn lookup_pair_for(job: &Exchange) -> &LookupPair {
    match &job.request {
        Request::Lookup(pair) | Request::Indexed(pair) => pair,
        _ => unreachable!("adjacent lookups"),
    }
}

// The complete command is on the wire and this lookup cannot be replayed.
// Move its allocation into the first name only. Additional and oversized
// names still use exact-sized clones.
fn first_holder(pair: Box<LookupPair>, peer: &PeerId) -> PeerId {
    if peer.0.len() > size_of::<LookupPair>() {
        return peer.clone();
    }
    let pair: Box<[[u8; 64]]> = pair;
    let mut bytes = pair.into_vec().into_flattened();
    bytes.clear();
    let mut name = String::from_utf8(bytes).expect("empty buffer");
    name.push_str(&peer.0);
    PeerId(name)
}

// Consume each full sequence from the existing buffer. Fall back to
// streaming only where a value crosses a buffer boundary or is unusual.
async fn peer_mask<S: AsyncBufRead + Unpin + ?Sized>(
    stream: &mut S,
    peers: &[PeerId],
    mut remaining: usize,
    bytes: &mut Vec<u8>,
) -> WireResult<(u64, usize)> {
    let mut mask = 0;
    let mut i = 0;
    while i < peers.len() {
        if remaining == 0 {
            return Err(WireError);
        }
        let chunk = stream.fill_buf().await.map_err(|_| WireError)?;
        let allowed = remaining.min(chunk.len());
        if allowed == 0 {
            return Err(WireError);
        }
        let mut tail = &chunk[..allowed];
        while let Some(peer) = peers.get(i)
            && let Some((matched, rest)) = buffered_peer(tail, peer)
        {
            mask |= u64::from(matched) << i;
            i += 1;
            tail = rest;
        }
        let used = allowed - tail.len();
        if used != 0 {
            stream.consume(used);
            remaining -= used;
            continue;
        }
        if scalar(stream, &mut remaining, bytes, true).await? == Some(peers[i].0.as_str()) {
            mask |= 1u64 << i;
        }
        i += 1;
    }
    Ok((mask, remaining))
}

/// Only queued reads share a snapshot. The ordinary lookup window still
/// bounds total reply bytes. Retire completed slots in order and discard the
/// stream on failure so the owner can retry leftover reads before a write.
async fn lookup_window(
    config: &RedisConfig,
    mut stream: Connection,
    directory: &mut Directory,
    reads: &mut VecDeque<Exchange>,
    frame: &mut Vec<u8>,
) -> Option<Connection> {
    let now = Instant::now();
    reads.retain(|job| job.deadline > now && !job.reply.is_closed());
    let width = directory.group_width(&config.namespace, reads).ok()?;
    if width == 1 {
        return lookup_pipeline(config, stream, directory, reads).await;
    }
    let peer_count = directory.fallback.peers.len();
    let mut bytes = std::mem::take(&mut directory.reply_bytes);
    let mut sent = 0usize;
    let mut offset = 0;
    while !reads.is_empty() {
        while sent < reads.len() {
            // Keep a partially written command intact until flush. Only
            // unsent commands can skip abandoned slots.
            if offset == 0 {
                let now = Instant::now();
                for i in (sent..reads.len()).rev() {
                    if reads[i].deadline <= now || reads[i].reply.is_closed() {
                        reads.remove(i);
                    }
                }
                if sent == reads.len() {
                    break;
                }
            }
            let end = (sent + width).min(reads.len());
            if offset == 0 {
                directory.encode_group(reads.range(sent..end), frame).ok()?;
            }
            let deadline = reads.range(..end).map(|job| job.deadline).min()?;
            if Instant::now() >= deadline {
                return None;
            }
            let flushed = tokio::select! {
                biased;
                _ = abandoned(reads) => return None,
                result = timeout_at(deadline, write_lookup(&mut stream, frame, &mut offset, sent > 0)) => result.ok()?.ok()?,
            };
            if !flushed {
                break;
            }
            offset = 0;
            sent = end;
        }
        if sent == 0 {
            break;
        }
        let group = sent.min(width);
        let peers = &directory.fallback.peers;
        let count = peer_count * (group + 1);
        let deadline = reads.front()?.deadline;
        let first = async {
            // Charge each original reply its own header and all leases.
            let extra = count.ilog10() - (peer_count * 2).ilog10();
            let mut budget = config.max_reply_bytes + extra as usize;
            read_line(&mut stream, &mut budget, &mut bytes).await?;
            if array_count(&bytes)? != count {
                return Err(WireError);
            }
            peer_mask(&mut stream, peers, budget, &mut bytes).await
        };
        let prefix = tokio::select! {
            biased;
            _ = abandoned(reads) => return None,
            result = timeout_at(deadline, first) => result.ok()?,
        };
        let Ok((live, budget)) = prefix else {
            reads.pop_front();
            return None;
        };
        for _ in 0..group {
            let deadline = reads.front()?.deadline;
            let answer = tokio::select! {
                biased;
                _ = abandoned(reads) => return None,
                result = timeout_at(deadline, peer_mask(&mut stream, peers, budget, &mut bytes)) => result,
            };
            let job = reads.pop_front().unwrap();
            let Ok(Ok((held, _))) = answer else {
                return None;
            };
            if !job.reply.is_closed() && Instant::now() < deadline {
                if matches!(job.request, Request::Indexed(_)) {
                    let _ = job.reply.send(Ok(Reply::Indexed(live & held)));
                    continue;
                }
                let limit = directory.fallback.max_queries.min(peer_count);
                let mut found = Vec::with_capacity(limit);
                let mut available = live & held;
                if available != 0 && limit != 0 {
                    let Request::Lookup(pair) = job.request else {
                        unreachable!("adjacent lookups")
                    };
                    found.push(first_holder(
                        pair,
                        &peers[available.trailing_zeros() as usize],
                    ));
                    available &= available - 1;
                }
                while available != 0 && found.len() < limit {
                    found.push(peers[available.trailing_zeros() as usize].clone());
                    available &= available - 1;
                }
                let _ = job.reply.send(Ok(Reply::Holders(found)));
            }
        }
        sent -= group;
    }
    recycle_reply_bytes(directory, bytes);
    Some(stream)
}

/// Only maintenance hints can share this exchange. A failed batch is
/// discarded, never retried. The caller keeps any following barrier.
async fn placement_pipeline(
    config: &RedisConfig,
    stream: Option<Connection>,
    peers: &[PeerId],
    writes: &mut VecDeque<Exchange>,
    bytes: &mut Vec<u8>,
) -> Option<Connection> {
    let keep_live = |writes: &mut VecDeque<Exchange>| {
        let now = Instant::now();
        writes.retain(|job| !job.reply.is_closed() && job.deadline > now);
    };
    keep_live(writes);
    let Some(deadline) = writes.iter().map(|job| job.deadline).min() else {
        return stream;
    };
    let mut stream = match stream {
        Some(stream) => stream,
        None => {
            let stream = tokio::select! {
                biased;
                _ = abandoned(writes) => return None,
                result = timeout_at(deadline, connect(config)) => result.ok()?.ok()?,
            };
            // A dial may outlive one placement while the others still need it.
            keep_live(writes);
            if writes.is_empty() {
                return Some(stream);
            }
            stream
        }
    };
    encode_placements(bytes, config, writes, peers).ok()?;
    let count = writes.len();
    tokio::select! {
        biased;
        _ = abandoned(writes) => return None,
        result = timeout_at(deadline, send_hints(&mut stream, bytes, count, config, deadline)) => result.ok()?.ok()?,
    }
    for job in writes.drain(..) {
        let _ = job.reply.send(Ok(Reply::Acknowledged));
    }
    Some(stream)
}

/// One stream owner, preserving FIFO. Only adjacent reads or adjacent
/// best-effort placements may overlap. Never replay a failed write.
async fn own_connection(
    config: Arc<RedisConfig>,
    fallback: Arc<FixedDiscovery>,
    mut jobs: mpsc::Receiver<Exchange>,
) {
    let mut directory = Directory::new(fallback);
    let window = directory.window(&config);
    let mut kept: Option<Connection> = None;
    let mut hint_bytes = Vec::new();
    let mut pending = VecDeque::new();
    // The next job of a different kind starts a fresh window, even if we
    // discovered it while draining ready jobs of the previous kind.
    let mut barrier: Option<Exchange> = None;
    loop {
        let job = if let Some(job) = pending.pop_front() {
            // Serve any remaining reads from an interrupted batch
            // individually before the following barrier.
            job
        } else {
            let mut first = if let Some(first) = barrier.take() {
                first
            } else if let Some(first) = jobs.recv().await {
                first
            } else {
                break;
            };
            if first.reply.is_closed() || first.deadline <= Instant::now() {
                continue;
            }
            let may_pipeline =
                window > 1 && matches!(first.request, Request::Lookup(_) | Request::Indexed(_));
            if may_pipeline && kept.is_none() {
                // Dial on the first caller's deadline before draining the queue.
                // A failed dial affects only that caller. A successful one can
                // include adjacent lookups that arrived during the handshake.
                let result = tokio::select! {
                    biased;
                    _ = first.reply.closed() => continue,
                    result = timeout_at(first.deadline, connect(&config)) => {
                        result.unwrap_or(Err(WireError))
                    }
                };
                match result {
                    Ok(stream) => kept = Some(stream),
                    Err(cause) => {
                        let _ = first.reply.send(Err(cause));
                        continue;
                    }
                }
            }
            if may_pipeline
                && !jobs.is_empty()
                && let Some(stream) = kept.take()
            {
                pending.push_back(first);
                for _ in 1..window {
                    let Ok(next) = jobs.try_recv() else { break };
                    if !matches!(next.request, Request::Lookup(_) | Request::Indexed(_)) {
                        barrier = Some(next);
                        break;
                    }
                    pending.push_back(next);
                }
                kept = if pending.len() >= 4 {
                    lookup_window(
                        &config,
                        stream,
                        &mut directory,
                        &mut pending,
                        &mut hint_bytes,
                    )
                    .await
                } else if pending.len() > 1 {
                    lookup_pipeline(&config, stream, &mut directory, &mut pending).await
                } else {
                    Some(stream)
                };
                continue;
            }
            first
        };
        if matches!(job.request, Request::Placement { .. }) && !jobs.is_empty() {
            debug_assert!(pending.is_empty() && barrier.is_none());
            for _ in 1..REDIS_HINT_BATCH {
                let Ok(next) = jobs.try_recv() else { break };
                if !matches!(next.request, Request::Placement { .. }) {
                    barrier = Some(next);
                    break;
                }
                pending.push_back(next);
            }
            // Do not allocate a ready queue or wait for a batch when the
            // next job is a barrier. Send one ready placement immediately.
            if !pending.is_empty() {
                pending.push_front(job);
                kept = placement_pipeline(
                    &config,
                    kept.take(),
                    &directory.fallback.peers,
                    &mut pending,
                    &mut hint_bytes,
                )
                .await;
                pending.clear();
                continue;
            }
        }
        let Exchange {
            request,
            deadline,
            mut reply,
        } = job;
        if reply.is_closed() || deadline <= Instant::now() {
            continue;
        }
        let outcome = tokio::select! {
            biased;
            _ = reply.closed() => None,
            outcome = timeout_at(deadline, exchange(&config, kept.take(), &request, &mut hint_bytes, &mut directory, deadline)) => {
                Some(outcome.unwrap_or(Err(WireError)))
            }
        };
        let Some(outcome) = outcome else { continue };
        let _ = reply.send(outcome.map(|(response, stream)| {
            kept = Some(stream);
            response
        }));
    }
}
async fn connect(config: &RedisConfig) -> WireResult<Connection> {
    let tcp = TcpStream::connect(&config.address)
        .await
        .map_err(|_| WireError)?;
    tcp.set_nodelay(true).map_err(|_| WireError)?;
    let stream: Box<dyn RedisStream> = if let Some(tls) = &config.tls {
        let client =
            rustls::ClientConfig::builder_with_provider(Arc::new(mount_rs_core::aws_lc_provider()))
                .with_safe_default_protocol_versions()
                .map_err(|_| WireError)?
                .with_root_certificates(tls.roots.clone())
                .with_no_client_auth();
        let name = rustls::pki_types::ServerName::try_from(tls.server_name.clone())
            .map_err(|_| WireError)?;
        Box::new(
            tokio_rustls::TlsConnector::from(Arc::new(client))
                .connect(name, tcp)
                .await
                .map_err(|_| WireError)?,
        )
    } else {
        if !tcp.peer_addr().map_err(|_| WireError)?.ip().is_loopback() {
            return Err(WireError);
        }
        Box::new(tcp)
    };
    let mut stream = BufReader::new(stream);
    if let Some(password) = &config.password {
        let mut auth = vec!["AUTH".to_owned()];
        if let Some(user) = &config.username {
            auth.push(user.clone());
        }
        auth.push(password.clone());
        send(&mut stream, &auth, &mut Vec::new()).await?;
        if !matches!(reply(&mut stream,config.max_reply_bytes).await?,Reply::Text(v) if v=="OK") {
            return Err(WireError);
        }
    }
    Ok(stream)
}
/// Reuse the stream only after consuming every reply to this caller.
async fn exchange(
    config: &RedisConfig,
    stream: Option<Connection>,
    request: &Request,
    hint_bytes: &mut Vec<u8>,
    directory: &mut Directory,
    deadline: Instant,
) -> WireResult<(Reply, Connection)> {
    let mut stream = match stream {
        Some(stream) => stream,
        None => connect(config).await?,
    };
    let response = match request {
        Request::Direct(bytes) => {
            if Instant::now() >= deadline {
                return Err(WireError);
            }
            stream
                .write_all(bytes.bytes())
                .await
                .map_err(|_| WireError)?;
            stream.flush().await.map_err(|_| WireError)?;
            direct_reply(&mut stream, config.max_reply_bytes, directory).await?
        }
        #[cfg(test)]
        Request::Command(args) => {
            // Commands and hint batches are FIFO barriers and can share
            // storage. The connection handshake uses its own temporary.
            send(&mut stream, args, hint_bytes).await?;
            reply(&mut stream, config.max_reply_bytes).await?
        }
        Request::Lookup(pair) | Request::Indexed(pair) => {
            let frame = directory.frame(&config.namespace, pair)?;
            // Building the first frame is synchronous. A very short deadline
            // can expire during that work before timeout_at next runs.
            if Instant::now() >= deadline {
                return Err(WireError);
            }
            stream.write_all(frame).await.map_err(|_| WireError)?;
            stream.flush().await.map_err(|_| WireError)?;
            read_holders(
                &mut stream,
                config.max_reply_bytes,
                directory,
                matches!(request, Request::Indexed(_)),
            )
            .await?
        }
        Request::Hints { keys, peer_index } => {
            let peer = &directory.fallback.peers[*peer_index];
            encode_hints(hint_bytes, config, keys, peer)?;
            send_hints(&mut stream, hint_bytes, keys.len(), config, deadline).await?;
            Reply::Acknowledged
        }
        Request::Placement { key, peer_index } => {
            let peer = &directory.fallback.peers[*peer_index];
            encode_hints(hint_bytes, config, std::slice::from_ref(key.as_ref()), peer)?;
            send_hints(&mut stream, hint_bytes, 1, config, deadline).await?;
            Reply::Acknowledged
        }
    };
    Ok((response, stream))
}

async fn send_hints(
    stream: &mut Connection,
    bytes: &[u8],
    count: usize,
    config: &RedisConfig,
    deadline: Instant,
) -> WireResult<()> {
    debug_assert!((1..=REDIS_HINT_BATCH).contains(&count));
    // Only plain SET PX is sent here. Every reply must be exactly +OK.
    const OK: &[u8] = b"+OK\r\n";
    if config.max_reply_bytes < OK.len() {
        return Err(WireError);
    }
    if Instant::now() >= deadline {
        return Err(WireError);
    }
    stream.write_all(bytes).await.map_err(|_| WireError)?;
    stream.flush().await.map_err(|_| WireError)?;
    let mut replies = [0; REDIS_HINT_BATCH * OK.len()];
    let end = count * OK.len();
    let mut offset = 0;
    while offset < end {
        let n = stream
            .read(&mut replies[offset..end])
            .await
            .map_err(|_| WireError)?;
        if n == 0
            || replies[offset..offset + n]
                .iter()
                .enumerate()
                .any(|(i, &byte)| byte != OK[(offset + i) % OK.len()])
        {
            return Err(WireError);
        }
        offset += n;
    }
    Ok(())
}
impl RedisDiscovery {
    pub fn new(
        config: RedisConfig,
        peers: Vec<PeerId>,
        max_queries: usize,
        mode: DiscoveryMode,
    ) -> Result<Arc<Self>> {
        if config.deadline.is_zero()
            || config.deadline > Duration::from_secs(60)
            || config.ttl > Duration::from_secs(86400)
            || config.namespace.is_empty()
            || config.ttl < Duration::from_millis(30)
            || config.max_reply_bytes == 0
            || config.max_reply_bytes > 16 * 1024 * 1024
            || config.namespace.len() > MAX_NAMESPACE
            || config.address.len() > 1024
            || config.username.as_ref().is_some_and(|v| v.len() > 1024)
            || config.password.as_ref().is_some_and(|v| v.len() > 16384)
        {
            return Err(error());
        }
        Ok(Arc::new(Self {
            config: Arc::new(config),
            fallback: FixedDiscovery::new_with_mode(peers, max_queries, DiscoveryMode::PeerQuery)?,
            mode,
            owner: ArcSwapOption::empty(),
            direct_peer: ArcSwapOption::empty(),
        }))
    }
    #[cfg(all(test, unix))]
    pub(crate) fn has_owner(&self) -> bool {
        self.owner.load().is_some()
    }
    #[cfg(test)]
    fn key(&self, scope: &CacheScope, id: &BlockId, peer: &PeerId) -> String {
        let (scope_hash, block_hash) = hint_key(scope, id);
        format!(
            "{}:blob:{}:{}:{}",
            self.config.namespace,
            hex::encode(scope_hash),
            hex::encode(block_hash),
            hex::encode(raw_digest(&[peer.0.as_bytes()]))
        )
    }
    fn hint_request(&self, hints: &[(Arc<CacheScope>, BlockId)], peer: &PeerId) -> Result<Request> {
        if hints.is_empty() || hints.len() > REDIS_HINT_BATCH {
            return Err(error());
        }
        let peer_index = self
            .fallback
            .peers
            .binary_search(peer)
            .map_err(|_| error())?;
        let keys = hints
            .iter()
            .map(|(scope, id)| hint_key(scope, id))
            .collect();
        Ok(Request::Hints { keys, peer_index })
    }
    #[cfg(test)]
    fn lease(&self, p: &PeerId) -> String {
        format!(
            "{}:node:{}",
            self.config.namespace,
            digest(&[p.0.as_bytes()])
        )
    }
    #[cfg(test)]
    async fn command(&self, args: Vec<String>) -> Result<Reply> {
        self.request(
            Request::Command(args),
            Instant::now() + self.config.deadline,
        )
        .await
        .map_err(Into::into)
    }
    async fn request(&self, request: Request, deadline: Instant) -> WireResult<Reply> {
        let (reply, answer) = oneshot::channel();
        self.submit(Exchange {
            request,
            deadline,
            reply,
        });
        // Dropping `answer`, here or with this future, signals cancellation.
        // A pipelined read may still need draining for a later caller.
        match timeout_at(deadline, answer).await {
            Ok(Ok(outcome)) => outcome,
            _ => Err(WireError),
        }
    }
    /// Hands the exchange to the owner task, starting one if there is none
    /// or if the last one went away with the runtime it ran on. An exchange
    /// that cannot be handed over is dropped, which its caller sees as an
    /// error.
    fn submit(&self, mut job: Exchange) {
        for _ in 0..2 {
            let current = self.owner.load();
            if let Some(owner) = &*current {
                match owner.try_send(job) {
                    Ok(()) | Err(mpsc::error::TrySendError::Full(_)) => return,
                    Err(mpsc::error::TrySendError::Closed(refused)) => job = refused,
                }
            }
            let (sender, jobs) = mpsc::channel(REDIS_QUEUE_LIMIT);
            let previous = self
                .owner
                .compare_and_swap(&*current, Some(Arc::new(sender)));
            // Losing the exchange means another caller installed an owner;
            // `jobs` is dropped and no second task starts.
            if previous.as_ref().map(Arc::as_ptr) == current.as_ref().map(Arc::as_ptr) {
                tokio::spawn(own_connection(
                    self.config.clone(),
                    self.fallback.clone(),
                    jobs,
                ));
            }
        }
        if let Some(owner) = &*self.owner.load() {
            let _ = owner.try_send(job);
        }
    }
    async fn direct(&self, peer: &PeerId, op: Mutation<'_>) -> Result<()> {
        // Validate before hashing the scope or allocating a frame.
        let index = self
            .fallback
            .peers
            .binary_search(peer)
            .map_err(|_| error())?;
        let bytes = prepare_direct(&self.direct_peer, index, &self.config, peer, op)?;
        self.request(
            Request::Direct(bytes),
            Instant::now() + self.config.deadline,
        )
        .await?;
        Ok(())
    }
}
/// An optional stable source of candidates. It owns the immutable membership,
/// never the result of a directory query.
#[doc(hidden)]
pub struct ReadSource(Source);

enum Source {
    Fixed(Arc<FixedDiscovery>),
    Directory(Arc<RedisDiscovery>),
}

// Only a launched task owns a reference. Unused and local candidates need
// neither a name copy nor a reference count increment.
pub(crate) struct SharedPeer(Arc<FixedDiscovery>, usize);
impl std::borrow::Borrow<PeerId> for SharedPeer {
    fn borrow(&self) -> &PeerId {
        &self.0.peers[self.1]
    }
}

impl ReadSource {
    // Once discovery includes both members, filtering out the local
    // peer leaves the same sole remote for every possible holder order.
    // A clipped list may contain only the local member, so never widen it.
    pub(crate) fn only_remote(&self, local: &PeerId) -> Option<SharedPeer> {
        let table = match &self.0 {
            Source::Fixed(table) => table,
            Source::Directory(redis) => &redis.fallback,
        };
        if table.peers.len() != 2 || table.query_limit() < 2 {
            return None;
        }
        let local = table.peers.iter().position(|p| p == local)?;
        Some(SharedPeer(table.clone(), 1 - local))
    }

    pub(crate) async fn for_read<'a>(
        &'a self,
        keys: impl Fn() -> (&'a CacheScope, &'a BlockId, &'a PeerId) + 'a,
    ) -> impl Iterator<Item = SharedPeer> + 'a {
        let (scope, id, _) = keys();
        let (table, holders, limit, hash) = match &self.0 {
            Source::Fixed(table) => (table, 0, table.query_limit(), LocalCache::scope_hash(scope)),
            Source::Directory(redis) => {
                let (pair, hash) = Directory::lookup_key(scope, id);
                let deadline = Instant::now() + redis.config.deadline;
                let holders = match redis.request(Request::Indexed(pair), deadline).await {
                    Ok(Reply::Indexed(mask)) => mask,
                    _ => 0,
                };
                (&redis.fallback, holders, redis.fallback.max_queries, hash)
            }
        };
        table.select(keys, holders, limit, hash)
    }
}

impl FixedDiscovery {
    // A cancelled transport may keep this table until it next yields.
    // Oversized spare capacity can survive deduplication and name truncation.
    // Keep such tables on the ordinary path that copies launched peer names.
    fn can_share_table(&self) -> bool {
        (2..=64).contains(&self.peers.len())
            && self.peers.capacity() <= 128
            && self.peers.iter().all(|peer| peer.0.capacity() <= 1024)
    }

    fn query_limit(&self) -> usize {
        match self.mode {
            DiscoveryMode::Deterministic => self.max_queries.min(2),
            _ => self.max_queries,
        }
    }

    // Membership is sorted and unique. Visit the matching holders in order,
    // then the two preferred peers, then the remaining sorted peers. Keep
    // the discovery limit before filtering out the local peer, just as
    // locate followed by unique does. Rank only when a fallback is needed.
    fn select<'a>(
        self: &'a Arc<Self>,
        keys: impl Fn() -> (&'a CacheScope, &'a BlockId, &'a PeerId) + 'a,
        mut holders: u64,
        limit: usize,
        hash: [u8; 32],
    ) -> impl Iterator<Item = SharedPeer> + 'a {
        let count = self.peers.len();
        debug_assert!((2..=64).contains(&count));
        let mut others = (u64::MAX >> (64 - count)) & !holders;
        let mut priority = None;
        (0..limit.min(count) as u8).filter_map(move |_| {
            let (_, id, local) = keys();
            let index = if holders != 0 {
                let i = holders.trailing_zeros() as usize;
                holders &= holders - 1;
                i
            } else {
                let owners = priority.get_or_insert_with(|| {
                    let hash = crate::blob::local::hex_key_bytes(&hash);
                    self.preferred(&hash, id).map(|peer| {
                        let peer = peer.expect("at least two peers");
                        self.peers.binary_search(peer).expect("preferred member") as u8
                    })
                });
                let i = owners
                    .iter()
                    .copied()
                    .find(|i| others & (1_u64 << *i) != 0)
                    .map(usize::from)
                    .unwrap_or_else(|| others.trailing_zeros() as usize);
                others &= !(1_u64 << i);
                i
            };
            (&self.peers[index] != local).then(|| SharedPeer(self.clone(), index))
        })
    }
}

#[async_trait]
impl Discovery for RedisDiscovery {
    fn read_source(self: Arc<Self>) -> Option<ReadSource> {
        (matches!(self.mode, DiscoveryMode::Directory) && self.fallback.can_share_table())
            .then(|| ReadSource(Source::Directory(self)))
    }
    fn advertisement_refresh_interval(&self) -> Option<Duration> {
        Some(self.heartbeat_interval())
    }
    fn heartbeat_interval(&self) -> Duration {
        (self.config.ttl / 3).max(Duration::from_millis(10))
    }
    async fn locate(&self, s: &CacheScope, i: &BlockId) -> Result<Vec<PeerId>> {
        let count = self.fallback.max_queries.min(self.fallback.peers.len());
        if !matches!(self.mode, DiscoveryMode::Directory) || self.fallback.peers.len() < 2 {
            return Ok(self.fallback.candidates(s, i, count));
        }
        let (pair, hash) = Directory::lookup_pair(s, i);
        let mut found = match self
            .request(Request::Lookup(pair), Instant::now() + self.config.deadline)
            .await
        {
            Ok(Reply::Holders(peers)) => peers,
            _ => Vec::with_capacity(count),
        };
        let holders = found.len();
        if holders < count {
            // Matching holders arrive in sorted peer order. The fallback has
            // no duplicates, so only the original prefix can already contain one.
            for peer in self.fallback.ordered(&hash, i) {
                if found[..holders].binary_search(peer).is_err() {
                    found.push(peer.clone());
                    if found.len() == count {
                        break;
                    }
                }
            }
        }
        Ok(found)
    }
    fn placement(&self, s: &CacheScope, i: &BlockId) -> Vec<PeerId> {
        self.fallback.placement(s, i)
    }
    async fn advertise(&self, s: &CacheScope, i: &BlockId, p: &PeerId) -> Result<()> {
        self.direct(p, Mutation::Advertise(s, i)).await
    }
    fn advertise_placement<'a>(
        &'a self,
        scope: &'a CacheScope,
        id: &'a BlockId,
        peer: &'a PeerId,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            let peer_index = self
                .fallback
                .peers
                .binary_search(peer)
                .map_err(|_| error())?;
            let deadline = Instant::now() + self.config.deadline;
            self.request(
                Request::Placement {
                    key: Box::new(hint_key(scope, id)),
                    peer_index,
                },
                deadline,
            )
            .await?;
            Ok(())
        })
    }
    fn advertisement_batch_size(&self) -> usize {
        REDIS_HINT_BATCH
    }
    async fn advertise_batch(
        &self,
        hints: &[(Arc<CacheScope>, BlockId)],
        peer: &PeerId,
    ) -> Result<()> {
        // Bound the whole exchange, including queue time, to one heartbeat interval.
        let deadline = Instant::now() + self.config.deadline.min(self.heartbeat_interval());
        self.request(self.hint_request(hints, peer)?, deadline)
            .await?;
        Ok(())
    }
    async fn withdraw(&self, s: &CacheScope, i: &BlockId, p: &PeerId) -> Result<()> {
        self.direct(p, Mutation::Withdraw(s, i)).await
    }
    async fn heartbeat(&self, p: &PeerId) -> Result<()> {
        self.direct(p, Mutation::Heartbeat).await
    }
}

const MAX_NAMESPACE: usize = 1024;
// ":blob:" and three 64-byte hex digests separated by colons.
const KEY_SUFFIX: usize = 6 + 3 * 64 + 2;

#[derive(Clone, Copy)]
enum Mutation<'a> {
    Advertise(&'a CacheScope, &'a BlockId),
    Withdraw(&'a CacheScope, &'a BlockId),
    Heartbeat,
}

fn peer_hex(peer: &PeerId) -> [u8; 64] {
    crate::blob::local::hex_key_bytes(&raw_digest(&[peer.0.as_bytes()]).into())
}

impl Mutation<'_> {
    // This scratch lives only in the synchronous producer. The queue and
    // the asynchronous writer hold just the exact-sized RESP frame.
    fn prepare(self, config: &RedisConfig, peer: &PeerId, hash: &[u8; 64]) -> Result<Box<[u8]>> {
        use crate::blob::local::hex_key_bytes;
        use mesh_redis::Command;
        let mut full = [0; MAX_NAMESPACE + KEY_SUFFIX];
        let (namespace, tail) = full.split_at_mut(config.namespace.len());
        namespace.copy_from_slice(config.namespace.as_bytes());
        let end = match self {
            Self::Heartbeat => {
                tail[..6].copy_from_slice(b":node:");
                6
            }
            Self::Advertise(scope, id) | Self::Withdraw(scope, id) => {
                let (scope, block) = hint_key(scope, id);
                tail[..6].copy_from_slice(b":blob:");
                tail[6..70].copy_from_slice(&hex_key_bytes(&scope.into()));
                tail[70] = b':';
                tail[71..135].copy_from_slice(&hex_key_bytes(&block.into()));
                tail[135] = b':';
                KEY_SUFFIX - 64
            }
        };
        tail[end..end + 64].copy_from_slice(hash);
        let key = &full[..config.namespace.len() + end + 64];
        let mut digits = [0; 20];
        let del: [&[u8]; 2];
        let set: [&[u8]; 5];
        let args: &[&[u8]] = match self {
            Self::Withdraw(..) => {
                del = [b"DEL", key];
                &del
            }
            _ => {
                set = [
                    b"SET",
                    key,
                    peer.0.as_bytes(),
                    b"PX",
                    // RedisConfig caps this at 86,400,000 milliseconds.
                    mesh_redis::decimal_bytes(config.ttl.as_millis() as usize, &mut digits),
                ];
                &set
            }
        };
        let size = args
            .packed_len(hint_bound(config, peer))
            .ok_or_else(error)?;
        let mut bytes = Vec::new();
        bytes.try_reserve_exact(size).map_err(|_| error())?;
        args.encode(&mut bytes);
        debug_assert_eq!(size, bytes.len());
        Ok(bytes.into_boxed_slice())
    }
}

// A discovery normally advertises its local peer. Cache just that first
// peer's immutable hash and lease bytes, at most one frame per discovery.
// A different peer still sends its own independently prepared command.
struct DirectPeer {
    index: usize,
    hash: [u8; 64],
    heartbeat: Box<[u8]>,
}

enum Prepared {
    Ready(Box<[u8]>),
    Lease(Arc<DirectPeer>),
}

impl Prepared {
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Ready(bytes) => bytes,
            Self::Lease(peer) => &peer.heartbeat,
        }
    }
}

fn prepare_direct(
    slot: &ArcSwapOption<DirectPeer>,
    index: usize,
    config: &RedisConfig,
    peer: &PeerId,
    op: Mutation<'_>,
) -> Result<Prepared> {
    let current = slot.load();
    if let Some(active) = current.as_ref() {
        if active.index != index {
            return op
                .prepare(config, peer, &peer_hex(peer))
                .map(Prepared::Ready);
        }
        return match op {
            Mutation::Heartbeat => Ok(Prepared::Lease(active.clone())),
            _ => op.prepare(config, peer, &active.hash).map(Prepared::Ready),
        };
    }
    let hash = peer_hex(peer);
    let active = Arc::new(DirectPeer {
        index,
        hash,
        heartbeat: Mutation::Heartbeat.prepare(config, peer, &hash)?,
    });
    // Losing the initial race is harmless. This request owns its bytes
    // even if another caller installed a different peer in the slot.
    let _ = slot.compare_and_swap(&*current, Some(active.clone()));
    match op {
        Mutation::Heartbeat => Ok(Prepared::Lease(active)),
        _ => op.prepare(config, peer, &hash).map(Prepared::Ready),
    }
}

// Only the 129-byte scope and block pair varies for this peer in a batch.
// Keep offsets into this batch's own buffer, never a cache across calls.
struct HintTemplate {
    prefix: std::ops::Range<usize>,
    suffix: std::ops::Range<usize>,
}

impl HintTemplate {
    fn append(&self, bytes: &mut Vec<u8>, (scope, block): &HintKey) {
        bytes.extend_from_within(self.prefix.clone());
        append_pair(bytes, scope, block);
        bytes.extend_from_within(self.suffix.clone());
    }
}

fn hint_key_len(config: &RedisConfig) -> usize {
    config.namespace.len() + ":blob:".len() + 3 * 64 + 2
}

fn hint_bound(config: &RedisConfig, peer: &PeerId) -> usize {
    // SET + PX, RESP framing, two four-digit bulk lengths and up to eight
    // TTL digits add at most 53 bytes to the key and peer per command.
    hint_key_len(config) + peer.0.len() + 53
}

const SET_KEY: &[u8] = b"*5\r\n$3\r\nSET\r\n$";

fn append_number(bytes: &mut Vec<u8>, number: usize) {
    bytes.extend_from_slice(mesh_redis::decimal_bytes(number, &mut [0; 20]));
}

fn append_digest(bytes: &mut Vec<u8>, digest: &KeyDigest) {
    bytes.extend_from_slice(&crate::blob::local::hex_key_bytes(&(*digest).into()));
}

fn append_pair(bytes: &mut Vec<u8>, scope: &KeyDigest, block: &KeyDigest) {
    append_digest(bytes, scope);
    bytes.push(b':');
    append_digest(bytes, block);
}

// The varying part can be replaced as a unit when reusing a SET frame
// in a batch. Neither the namespace nor the completed key is copied out.
fn append_blob_key(
    bytes: &mut Vec<u8>,
    config: &RedisConfig,
    (scope, block): &HintKey,
    peer: &PeerId,
) -> std::ops::Range<usize> {
    append_number(bytes, hint_key_len(config));
    bytes.extend_from_slice(b"\r\n");
    bytes.extend_from_slice(config.namespace.as_bytes());
    bytes.extend_from_slice(b":blob:");
    let start = bytes.len();
    append_pair(bytes, scope, block);
    let end = bytes.len();
    bytes.push(b':');
    append_digest(bytes, &raw_digest(&[peer.0.as_bytes()]));
    start..end
}

fn append_value(bytes: &mut Vec<u8>, config: &RedisConfig, peer: &PeerId) {
    // RedisConfig limits this value to 86,400,000 milliseconds.
    let mut digits = [0; 20];
    let ttl = mesh_redis::decimal_bytes(config.ttl.as_millis() as usize, &mut digits);
    bytes.extend_from_slice(b"\r\n$");
    append_number(bytes, peer.0.len());
    bytes.extend_from_slice(b"\r\n");
    bytes.extend_from_slice(peer.0.as_bytes());
    bytes.extend_from_slice(b"\r\n$2\r\nPX\r\n$");
    append_number(bytes, ttl.len());
    bytes.extend_from_slice(b"\r\n");
    bytes.extend_from_slice(ttl);
    bytes.extend_from_slice(b"\r\n");
}

fn append_hint(
    bytes: &mut Vec<u8>,
    config: &RedisConfig,
    key: &HintKey,
    peer: &PeerId,
) -> HintTemplate {
    let start = bytes.len();
    bytes.extend_from_slice(SET_KEY);
    let pair = append_blob_key(bytes, config, key, peer);
    append_value(bytes, config, peer);
    HintTemplate {
        prefix: start..pair.start,
        suffix: pair.end..bytes.len(),
    }
}

fn encode_placements(
    bytes: &mut Vec<u8>,
    config: &RedisConfig,
    writes: &VecDeque<Exchange>,
    peers: &[PeerId],
) -> WireResult<()> {
    if !(1..=REDIS_HINT_BATCH).contains(&writes.len()) {
        return Err(WireError);
    }
    let hints = writes.iter().map(|job| match &job.request {
        Request::Placement { key, peer_index } => (key.as_ref(), *peer_index),
        _ => unreachable!("only ready placements share this exchange"),
    });
    bytes.clear();
    bytes.reserve_exact(
        hints
            .clone()
            .map(|(_, i)| hint_bound(config, &peers[i]))
            .sum(),
    );

    // Preserve FIFO even when the same peer reappears after other peers.
    // At most 16 distinct templates can occur. No extra heap storage.
    let mut templates: [Option<(usize, HintTemplate)>; REDIS_HINT_BATCH] =
        [const { None }; REDIS_HINT_BATCH];
    let mut used = 0;
    for (key, index) in hints {
        if let Some((_, template)) = templates[..used]
            .iter()
            .flatten()
            .find(|(i, _)| *i == index)
        {
            template.append(bytes, key);
        } else {
            let template = append_hint(bytes, config, key, &peers[index]);
            templates[used] = Some((index, template));
            used += 1;
        }
    }
    Ok(())
}

fn encode_hints(
    bytes: &mut Vec<u8>,
    config: &RedisConfig,
    keys: &[HintKey],
    peer: &PeerId,
) -> WireResult<()> {
    if keys.len() > REDIS_HINT_BATCH {
        return Err(WireError);
    }
    let (first, rest) = keys.split_first().ok_or(WireError)?;
    bytes.clear();
    bytes.reserve_exact(keys.len() * hint_bound(config, peer));
    let template = append_hint(bytes, config, first, peer);
    for key in rest {
        template.append(bytes, key);
    }
    Ok(())
}

// Keep an independent reference encoder for the command template tests.
#[cfg(test)]
fn encode(bytes: &mut Vec<u8>, args: &[impl AsRef<str>]) -> Result<()> {
    use std::io::Write;
    write!(bytes, "*{}\r\n", args.len()).map_err(|_| error())?;
    for a in args {
        let a = a.as_ref();
        write!(bytes, "${}\r\n", a.len()).map_err(|_| error())?;
        bytes.extend_from_slice(a.as_bytes());
        bytes.extend_from_slice(b"\r\n");
    }
    Ok(())
}

async fn send<S: AsyncWrite + Unpin + ?Sized>(
    s: &mut S,
    args: &[String],
    bytes: &mut Vec<u8>,
) -> WireResult<()> {
    use mesh_redis::Command;
    let size = args.packed_len(isize::MAX as usize).ok_or(WireError)?;
    bytes.clear();
    bytes.reserve_exact(size);
    args.encode(bytes);
    s.write_all(bytes).await.map_err(|_| WireError)?;
    s.flush().await.map_err(|_| WireError)
}
#[derive(Debug)]
enum Reply {
    Acknowledged,
    Text(String),
    Nil,
    Holders(Vec<PeerId>),
    Indexed(u64),
}

// Bound the read before scanning for a delimiter. The same buffered
// connection retains any bytes following this response.
async fn read_line<S: AsyncBufRead + Unpin + ?Sized>(
    s: &mut S,
    remaining: &mut usize,
    bytes: &mut Vec<u8>,
) -> WireResult<()> {
    bytes.clear();
    let count = s
        .take(*remaining as u64)
        .read_until(b'\n', bytes)
        .await
        .map_err(|_| WireError)?;
    if !bytes.ends_with(b"\r\n") {
        return Err(WireError);
    }
    *remaining -= count;
    bytes.truncate(count - 2);
    Ok(())
}

async fn scalar<'a, S: AsyncBufRead + Unpin + ?Sized>(
    s: &mut S,
    remaining: &mut usize,
    bytes: &'a mut Vec<u8>,
    bulk_only: bool,
) -> WireResult<Option<&'a str>> {
    read_line(s, remaining, bytes).await?;
    let value = match bytes.first() {
        Some(b'+') | Some(b':') if !bulk_only => &bytes[1..],
        Some(b'$') => {
            let n = std::str::from_utf8(&bytes[1..])
                .map_err(|_| WireError)?
                .parse::<i64>()
                .map_err(|_| WireError)?;
            if n == -1 {
                return Ok(None);
            }
            let n = usize::try_from(n).map_err(|_| WireError)?;
            if n.checked_add(2).is_none_or(|size| size > *remaining) {
                return Err(WireError);
            }
            *remaining -= n + 2;
            bytes.resize(n + 2, 0);
            s.read_exact(bytes).await.map_err(|_| WireError)?;
            if &bytes[n..] != b"\r\n" {
                return Err(WireError);
            }
            &bytes[..n]
        }
        _ => return Err(WireError),
    };
    std::str::from_utf8(value).map(Some).map_err(|_| WireError)
}

async fn reply<S: AsyncBufRead + Unpin + ?Sized>(
    s: &mut S,
    mut remaining: usize,
) -> WireResult<Reply> {
    let mut bytes = Vec::new();
    Ok(match scalar(s, &mut remaining, &mut bytes, false).await? {
        Some(text) => Reply::Text(text.to_owned()),
        None => Reply::Nil,
    })
}

fn recycle_reply_bytes(directory: &mut Directory, mut bytes: Vec<u8>) {
    // Peer IDs are at most 1,024 bytes. Don't retain a large bulk value.
    if bytes.capacity() <= 2 * (1024 + 2) {
        bytes.clear();
        directory.reply_bytes = bytes;
    }
}

async fn direct_reply<S: AsyncBufRead + Unpin + ?Sized>(
    stream: &mut S,
    mut remaining: usize,
    directory: &mut Directory,
) -> WireResult<Reply> {
    // All three direct operations discard the scalar. Keep the same
    // parser, budget and accepted replies without allocating a String.
    // Error or cancellation drops the scratch with this future.
    let mut bytes = std::mem::take(&mut directory.reply_bytes);
    let _ = scalar(stream, &mut remaining, &mut bytes, false).await?;
    recycle_reply_bytes(directory, bytes);
    Ok(Reply::Acknowledged)
}

// Inspect one already-buffered short bulk. On a miss the streaming
// parser handles partial input, other length spellings and errors.
#[inline]
fn buffered_peer<'a>(input: &'a [u8], peer: &PeerId) -> Option<(bool, &'a [u8])> {
    let (header, size) = mesh_redis::short_bulk_header(input)?;
    let Some(size) = size else {
        return Some((false, &input[header..]));
    };
    let end = header + size;
    if input.get(end..end + 2)? != b"\r\n" {
        return None;
    }
    let id = &input[header..end];
    let matched = id == peer.0.as_bytes();
    if !matched {
        // An exact match is already known to be valid UTF-8. Validate
        // mismatches too, including those beyond the result limit.
        std::str::from_utf8(id).ok()?;
    }
    Some((matched, &input[end + 2..]))
}

fn array_count(bytes: &[u8]) -> WireResult<usize> {
    std::str::from_utf8(bytes)
        .map_err(|_| WireError)?
        .strip_prefix('*')
        .ok_or(WireError)?
        .parse::<usize>()
        .map_err(|_| WireError)
}

async fn read_holders<S: AsyncBufRead + Unpin + ?Sized>(
    s: &mut S,
    mut remaining: usize,
    directory: &mut Directory,
    indexed: bool,
) -> WireResult<Reply> {
    // Returning the scratch only on success drops it with the future if
    // this read is cancelled, times out or encounters malformed RESP.
    let mut bytes = std::mem::take(&mut directory.reply_bytes);
    let fallback = &directory.fallback;
    read_line(s, &mut remaining, &mut bytes).await?;
    let count = array_count(&bytes)?;
    if count != fallback.peers.len() * 2 || count > remaining {
        return Err(WireError);
    }
    // The caller fills every vacant slot from this same fixed peer set.
    let total = fallback.peers.len();
    if indexed && total > 64 {
        return Err(WireError);
    }
    let limit = fallback.max_queries.min(total);
    let mut answer = if indexed {
        Reply::Indexed(0)
    } else {
        Reply::Holders(Vec::with_capacity(limit))
    };
    // Accumulate directly in the result. No closure borrows the output
    // or directory across a pending read.
    fn remember(answer: &mut Reply, peer: &PeerId, index: usize, limit: usize) {
        match answer {
            Reply::Indexed(mask) => *mask |= 1_u64 << index,
            Reply::Holders(peers) => {
                if peers.len() < limit {
                    peers.push(peer.clone());
                }
            }
            _ => unreachable!("directory response"),
        }
    }
    let mut peers = fallback.peers.as_slice();
    while !peers.is_empty() {
        if remaining == 0 {
            return Err(WireError);
        }
        // Project complete pairs directly from the current read. Clip the
        // view to this frame's budget and leave the next response untouched.
        let chunk = s.fill_buf().await.map_err(|_| WireError)?;
        let available = chunk.len().min(remaining);
        if available == 0 {
            return Err(WireError);
        }
        let mut tail = &chunk[..available];
        while let Some((peer, rest)) = peers.split_first()
            && let Some((holder, after_holder)) = buffered_peer(tail, peer)
            && let Some((lease, after_pair)) = buffered_peer(after_holder, peer)
        {
            if holder && lease {
                remember(&mut answer, peer, total - rest.len() - 1, limit);
            }
            tail = after_pair;
            peers = rest;
        }
        let used = available - tail.len();
        if used > 0 {
            s.consume(used);
            remaining -= used;
            continue;
        }
        // Always consume both elements, even after a mismatch or a full result.
        let peer = &peers[0];
        peers = &peers[1..];
        let expected = Some(peer.0.as_str());
        let holder = scalar(s, &mut remaining, &mut bytes, true).await? == expected;
        let lease = scalar(s, &mut remaining, &mut bytes, true).await? == expected;
        if holder && lease {
            remember(&mut answer, peer, total - peers.len() - 1, limit);
        }
    }
    recycle_reply_bytes(directory, bytes);
    Ok(answer)
}

#[cfg(test)]
mod tests {
    mod indexed_reads;

    use super::*;
    use mesh_cache_distributed::read::unique;
    use std::collections::BTreeSet;
    use tokio::time::timeout;
    #[test]
    fn peer_shortlists_preserve_the_first_distinct_remote_ids() {
        let local = PeerId("self".into());
        let source = ["self", "b", "b", "a", "self", "c", "b", "d", "e"];
        for n in 0..=source.len() {
            for limit in 0..=n + 1 {
                let peers: Vec<_> = source[..n].iter().map(|s| PeerId((*s).into())).collect();
                let original = peers.as_ptr();
                let mut seen = BTreeSet::new();
                let expected: Vec<_> = peers
                    .iter()
                    .filter(|p| **p != local && seen.insert(*p))
                    .take(limit)
                    .cloned()
                    .collect();
                let result = unique(peers, &local, limit);
                assert_eq!(result, expected);
                if n <= 8 {
                    assert_eq!(result.as_ptr(), original);
                }
            }
        }
    }

    async fn directory_reply<S: AsyncBufRead + Unpin + ?Sized>(
        s: &mut S,
        remaining: usize,
        directory: &mut Directory,
    ) -> WireResult<Reply> {
        read_holders(s, remaining, directory, false).await
    }

    async fn line<S: AsyncBufRead + Unpin + ?Sized>(
        s: &mut S,
        remaining: &mut usize,
    ) -> Result<String> {
        let mut bytes = Vec::new();
        read_line(s, remaining, &mut bytes).await?;
        String::from_utf8(bytes).map_err(|_| error())
    }
    fn scope() -> CacheScope {
        CacheScope {
            identity: ScopeIdentity {
                cluster: "cluster".into(),
                partition: "partition".into(),
                drive: "drive".into(),
            },
            backing: ConcurrentBackingId::from_bytes([3; 16]).unwrap(),
        }
    }
    #[tokio::test]
    async fn cancelled_redis_command_reconnects_instead_of_reusing_partial_reply() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let (seen, ready) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut first, _) = listener.accept().await.unwrap();
            let mut buffer = [0; 1024];
            assert!(first.read(&mut buffer).await.unwrap() > 0);
            seen.send(()).unwrap();
            match timeout(Duration::from_millis(200), listener.accept()).await {
                Ok(Ok((mut second, _))) => {
                    assert!(second.read(&mut buffer).await.unwrap() > 0);
                    second.write_all(b"+OK\r\n").await.unwrap();
                    2
                }
                _ => {
                    first.write_all(b"+OK\r\n").await.unwrap();
                    1
                }
            }
        });
        let cfg = RedisConfig {
            address,
            username: None,
            password: None,
            namespace: "cancel".into(),
            ttl: Duration::from_secs(1),
            deadline: Duration::from_secs(1),
            max_reply_bytes: 1024,
            tls: None,
        };
        let peer = PeerId("peer".into());
        let d = RedisDiscovery::new(cfg, vec![peer.clone()], 1, DiscoveryMode::Directory).unwrap();
        let first = d.clone();
        let p = peer.clone();
        let command = tokio::spawn(async move { first.heartbeat(&p).await });
        ready.await.unwrap();
        command.abort();
        let _ = command.await;
        d.heartbeat(&peer).await.unwrap();
        assert_eq!(
            server.await.unwrap(),
            2,
            "cancelled stream must be dropped before another command"
        );
    }
    fn loopback(address: String, deadline: Duration) -> RedisConfig {
        RedisConfig {
            address,
            username: None,
            password: None,
            namespace: "owner".into(),
            ttl: Duration::from_secs(1),
            deadline,
            max_reply_bytes: 1024,
            tls: None,
        }
    }
    #[test]
    fn queued_hints_keep_only_the_two_digests_and_encode_exact_set_frames() {
        // A larger request would increase the cost of every queued lookup.
        const {
            assert!(size_of::<HintKey>() == 64);
            assert!(size_of::<Request>() <= 4 * size_of::<usize>());
            type Envelope = ([usize; 4], Instant, oneshot::Sender<WireResult<Reply>>);
            assert!(size_of::<Exchange>() <= size_of::<Envelope>());
        }
        let mut bytes = Vec::new();
        for (count, namespace, name, ttl) in [
            (
                REDIS_HINT_BATCH,
                "β".repeat(512),
                "γ".repeat(512),
                86_400_000,
            ),
            (1, "x".into(), "b".into(), 30),
            (3, "a:\r\nβ".into(), "b\r\nc".into(), 1_000),
        ] {
            let mut config = loopback("127.0.0.1:1".into(), Duration::from_secs(1));
            config.namespace = namespace;
            config.ttl = Duration::from_millis(ttl);
            let peer = PeerId(name);
            let d = RedisDiscovery::new(
                config,
                vec![peer.clone(), PeerId("a".into()), peer.clone()],
                1,
                DiscoveryMode::Directory,
            )
            .unwrap();
            let hints: Vec<_> = (0..count)
                .map(|i| {
                    let mut s = scope();
                    s.identity.drive = format!("drive-{i}");
                    (Arc::new(s), BlockId(format!("block-{i}")))
                })
                .collect();
            assert!(d.hint_request(&[], &peer).is_err());
            let Request::Hints { keys, peer_index } = d.hint_request(&hints, &peer).unwrap() else {
                panic!("expected hints");
            };
            assert_eq!(size_of_val(&*keys), count * 64);
            let holder = &d.fallback.peers[peer_index];
            assert_eq!(holder, &peer);
            encode_hints(&mut bytes, &d.config, &keys, holder).unwrap();
            let mut expected = Vec::new();
            for (s, id) in &hints {
                let key = format!(
                    "{}:blob:{}:{}:{}",
                    d.config.namespace,
                    s.digest(),
                    digest(&[id.0.as_bytes()]),
                    digest(&[peer.0.as_bytes()])
                );
                encode(
                    &mut expected,
                    &["SET", &key, &peer.0, "PX", &ttl.to_string()],
                )
                .unwrap();
            }
            assert_eq!(bytes, expected);
            assert!(bytes.len() < 40 * 1024);
            if count == REDIS_HINT_BATCH {
                assert_eq!(bytes.len(), 36_816);
            }
        }
    }

    #[tokio::test]
    async fn an_incomplete_hint_batch_does_not_lose_or_replay_the_next_command() {
        timeout(Duration::from_secs(6), async {
            for failure in ["error", "wrong-reply", "truncated", "cancel", "timeout"] {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let peer = PeerId("local".into());
                let d = RedisDiscovery::new(
                    loopback(
                        listener.local_addr().unwrap().to_string(),
                        Duration::from_secs(2),
                    ),
                    vec![peer.clone()],
                    1,
                    DiscoveryMode::Directory,
                )
                .unwrap();
                let hints = vec![(Arc::new(scope()), BlockId("a".into())); 2];
                let oversized = vec![hints[0].clone(); REDIS_HINT_BATCH + 1];
                assert!(d.advertise_batch(&oversized, &peer).await.is_err());
                assert!(
                    d.advertise_batch(&hints, &PeerId("other".into()))
                        .await
                        .is_err()
                );
                let mut sent = Vec::new();
                for (scope, id) in &hints {
                    let key = d.key(scope, id, &peer);
                    encode(&mut sent, &["SET", &key, "local", "PX", "1000"]).unwrap();
                }
                let batch = {
                    let d = d.clone();
                    tokio::spawn(async move { d.advertise_batch(&hints, &peer).await })
                };
                let (mut first, _) = listener.accept().await.unwrap();
                let mut actual = vec![0; sent.len()];
                first.read_exact(&mut actual).await.unwrap();
                assert_eq!(actual, sent);
                // Queue another caller before the failed batch finishes.
                let next = tokio::spawn(async move { d.command(vec!["PING".into()]).await });
                tokio::task::yield_now().await;
                first.write_all(b"+OK\r\n").await.unwrap();
                match failure {
                    "error" => first.write_all(b"-ERR failed\r\n").await.unwrap(),
                    "wrong-reply" => first.write_all(b"+NO\r\n").await.unwrap(),
                    "truncated" => first.shutdown().await.unwrap(),
                    "cancel" | "timeout" => {
                        first.write_all(b"+O").await.unwrap();
                        if failure == "cancel" {
                            batch.abort();
                        }
                    }
                    _ => unreachable!(),
                }
                if failure == "cancel" {
                    assert!(batch.await.unwrap_err().is_cancelled());
                } else {
                    assert!(batch.await.unwrap().is_err(), "{failure}");
                }
                let (mut second, _) = listener.accept().await.unwrap();
                const PING: &[u8; 14] = b"*1\r\n$4\r\nPING\r\n";
                let mut received = [0; PING.len()];
                second.read_exact(&mut received).await.unwrap();
                assert_eq!(&received, PING, "{failure}");
                second.write_all(b"+PONG\r\n").await.unwrap();
                assert!(matches!(next.await.unwrap(), Ok(Reply::Text(text)) if text == "PONG"));
            }
        })
        .await
        .unwrap();
    }
    /// A loopback server that answers each command with its last argument,
    /// after a pause when the argument starts with `slow`, and that hangs up
    /// instead when it starts with `drop`. Counts connections accepted and
    /// connections that ended.
    async fn echo_server() -> (String, Arc<[std::sync::atomic::AtomicUsize; 2]>) {
        use std::sync::atomic::Ordering::SeqCst;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let counts = Arc::new([const { std::sync::atomic::AtomicUsize::new(0) }; 2]);
        let counted = counts.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                // Send the two reply fragments independently. Otherwise the
                // delayed ACK timer can dominate the entire test on Linux.
                stream.set_nodelay(true).unwrap();
                counted[0].fetch_add(1, SeqCst);
                let counted = counted.clone();
                tokio::spawn(async move {
                    let mut stream = tokio::io::BufReader::new(stream);
                    let mut budget = usize::MAX;
                    while let Ok(head) = line(&mut stream, &mut budget).await {
                        let count: usize = head[1..].parse().unwrap();
                        let mut last = Vec::new();
                        for _ in 0..count {
                            let size: usize = line(&mut stream, &mut budget).await.unwrap()[1..]
                                .parse()
                                .unwrap();
                            last = vec![0; size + 2];
                            stream.read_exact(&mut last).await.unwrap();
                        }
                        if last.starts_with(b"drop") {
                            break;
                        }
                        if last.starts_with(b"slow") {
                            tokio::time::sleep(Duration::from_millis(2)).await;
                        }
                        let mut answer = format!("${}\r\n", last.len() - 2).into_bytes();
                        answer.extend_from_slice(&last);
                        // In two writes, so a reader can be caught between them.
                        let (first, second) = answer.split_at(answer.len() / 2);
                        if stream.get_mut().write_all(first).await.is_err() {
                            break;
                        }
                        tokio::task::yield_now().await;
                        if stream.get_mut().write_all(second).await.is_err() {
                            break;
                        }
                    }
                    counted[1].fetch_add(1, SeqCst);
                });
            }
        });
        (address, counts)
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_redis_commands_each_read_their_own_reply() {
        let (address, _) = echo_server().await;
        let d = RedisDiscovery::new(
            loopback(address, Duration::from_secs(10)),
            vec![PeerId("peer".into())],
            1,
            DiscoveryMode::Directory,
        )
        .unwrap();
        // Callers that are cancelled part way, that run out of time, and
        // whose connection is closed under them, among callers that must
        // each still get the answer to their own question.
        let mut callers = Vec::new();
        for task in 0..16_usize {
            let d = d.clone();
            callers.push(tokio::spawn(async move {
                let mut answered = 0_usize;
                for n in 0..300_usize {
                    let asked = match (task + n) % 23 {
                        0 => format!("drop-{task}-{n}"),
                        7 | 15 => format!("slow-{task}-{n}"),
                        _ => format!("echo-{task}-{n}"),
                    };
                    let command = d.command(vec!["ECHO".into(), asked.clone()]);
                    let outcome = if (task + n) % 11 == 3 {
                        // Dropped after a moment: often mid-exchange.
                        match timeout(Duration::from_micros(((task * n) % 400) as u64), command)
                            .await
                        {
                            Ok(outcome) => outcome,
                            Err(_) => continue,
                        }
                    } else {
                        command.await
                    };
                    match outcome {
                        Ok(Reply::Text(got)) => {
                            assert_eq!(got, asked, "a command read another command's reply");
                            answered += 1;
                        }
                        Ok(other) => panic!("unexpected reply {other:?}"),
                        // A closed connection fails that command, and may
                        // fail none other: the next one connects again.
                        Err(_) => assert!(asked.starts_with("drop"), "{asked} failed"),
                    }
                }
                answered
            }));
        }
        let mut answered = 0;
        for caller in callers {
            answered += caller.await.unwrap();
        }
        assert!(answered > 16 * 300 * 3 / 4, "only {answered} answered");
    }
    #[tokio::test]
    async fn deferred_errors_keep_public_failures_and_lookup_fallback() {
        const {
            assert!(size_of::<WireError>() == 0);
            assert!(size_of::<Option<WireResult<Reply>>>() <= size_of::<Reply>());
        }
        let config = loopback("127.0.0.1:1".into(), Duration::from_secs(2));
        let peer = PeerId("a".into());
        let discovery = RedisDiscovery::new(
            config,
            vec![peer.clone(), PeerId("b".into())],
            1,
            DiscoveryMode::Directory,
        )
        .unwrap();
        let (owner, mut jobs) = mpsc::channel(5);
        discovery.owner.store(Some(Arc::new(owner)));
        let s = Arc::new(scope());
        let id = BlockId("block".into());
        let hints = [(s.clone(), id.clone())];
        let (direct, placement, refresh, lookup, closed, ()) = tokio::join!(biased;
            discovery.heartbeat(&peer),
            discovery.advertise_placement(&s, &id, &peer),
            discovery.advertise_batch(&hints, &peer),
            discovery.locate(&s, &id),
            discovery.withdraw(&s, &id, &peer),
            async {
                for _ in 0..4 {
                    jobs.try_recv().unwrap().reply.send(Err(WireError)).unwrap();
                }
                drop(jobs.try_recv().unwrap());
            }
        );
        for result in [direct, placement, refresh, closed] {
            let failure = result.unwrap_err();
            assert_eq!(failure.code, ErrorCode::Eio);
            assert_eq!(failure.syscall.as_deref(), Some("blob cache"));
            assert!(failure.path.is_none() && failure.dest.is_none());
            assert_eq!(failure.to_string(), error().to_string());
        }
        assert_eq!(lookup.unwrap(), discovery.fallback.candidates(&s, &id, 1));
        assert!(jobs.is_empty());
    }

    #[tokio::test]
    async fn a_full_queue_drops_only_the_excess_request_without_replacing_the_owner() {
        let cfg = loopback("127.0.0.1:1".into(), Duration::from_secs(2));
        let d = RedisDiscovery::new(cfg, vec![], 1, DiscoveryMode::Directory).unwrap();
        let (sender, mut jobs) = mpsc::channel(1);
        let sender = Arc::new(sender);
        d.owner.store(Some(sender.clone()));
        let (reply, _first) = oneshot::channel();
        d.submit(Exchange {
            request: Request::Command(vec!["PING".into()]),
            deadline: Instant::now() + d.config.deadline,
            reply,
        });
        assert!(
            d.command(vec!["ECHO".into(), "second".into()])
                .await
                .is_err()
        );
        assert!(Arc::ptr_eq(&sender, &d.owner.load_full().unwrap()));
        let job = jobs.try_recv().unwrap();
        assert!(matches!(job.request, Request::Command(args) if args == ["PING"]));
        assert!(!job.reply.is_closed());
        assert!(jobs.is_empty());
    }

    #[tokio::test]
    async fn redis_command_deadline_counts_the_wait_behind_other_commands() {
        let (address, _) = echo_server().await;
        // Each slow command takes 2 ms; 100 of them queue for 200 ms, which
        // the last ones do not have.
        let d = RedisDiscovery::new(
            loopback(address, Duration::from_millis(60)),
            vec![PeerId("peer".into())],
            1,
            DiscoveryMode::Directory,
        )
        .unwrap();
        let started = std::time::Instant::now();
        let commands: Vec<_> = (0..100)
            .map(|n| {
                let d = d.clone();
                tokio::spawn(async move {
                    let asked = format!("slow-{n}");
                    match d.command(vec!["ECHO".into(), asked.clone()]).await {
                        Ok(Reply::Text(got)) => {
                            assert_eq!(got, asked);
                            true
                        }
                        Ok(other) => panic!("unexpected reply {other:?}"),
                        Err(_) => false,
                    }
                })
            })
            .collect();
        let mut answered = 0;
        for command in commands {
            answered += usize::from(command.await.unwrap());
        }
        assert!(
            started.elapsed() < Duration::from_millis(150),
            "every caller is released by its own deadline"
        );
        assert!((1..100).contains(&answered), "{answered} answered");
        // What timed out left nothing behind for the next command to read.
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(
            matches!(d.command(vec!["ECHO".into(), "after".into()]).await, Ok(Reply::Text(got)) if got == "after")
        );
    }
    #[test]
    fn redis_owner_task_ends_with_the_discovery_and_restarts_on_a_new_runtime() {
        use std::sync::atomic::Ordering::SeqCst;
        // The server outlives the runtimes that the discovery is used from.
        let server = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let (address, counts) = server.block_on(echo_server());
        // Built with no runtime around it.
        let d = RedisDiscovery::new(
            loopback(address, Duration::from_secs(5)),
            vec![PeerId("peer".into())],
            1,
            DiscoveryMode::Directory,
        )
        .unwrap();
        let ask = |d: Arc<RedisDiscovery>, text: &'static str| async move {
            matches!(d.command(vec!["ECHO".into(), text.into()]).await, Ok(Reply::Text(got)) if got == text)
        };
        let closed = |n: usize| {
            let began = std::time::Instant::now();
            while counts[1].load(SeqCst) != n {
                assert!(
                    began.elapsed() < Duration::from_secs(5),
                    "connection {n} stayed open"
                );
                std::thread::sleep(Duration::from_millis(1));
            }
        };
        let first = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        assert!(first.block_on(ask(d.clone(), "one")));
        assert!(first.block_on(ask(d.clone(), "two")));
        assert_eq!(counts[0].load(SeqCst), 1, "one connection is reused");
        // The runtime takes the owner task with it; the next command, on
        // another runtime, starts a new one.
        drop(first);
        closed(1);
        let second = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        assert!(second.block_on(ask(d.clone(), "three")));
        assert!(second.block_on(ask(d.clone(), "four")));
        assert_eq!(counts[0].load(SeqCst), 2);
        // Dropping the discovery ends the task and closes its connection
        // while the runtime it ran on is still alive.
        drop(d);
        second.block_on(async {
            for _ in 0..1000 {
                if counts[1].load(SeqCst) == 2 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        });
        closed(2);
    }
    /// A loopback server that answers every complete RESP command with `+OK`.
    async fn ok_server() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    stream.set_nodelay(true).unwrap();
                    let mut stream = tokio::io::BufReader::new(stream);
                    let mut budget = usize::MAX;
                    loop {
                        let Ok(head) = line(&mut stream, &mut budget).await else {
                            return;
                        };
                        let count: usize = head[1..].parse().unwrap();
                        for _ in 0..count {
                            let size: usize = line(&mut stream, &mut budget).await.unwrap()[1..]
                                .parse()
                                .unwrap();
                            let mut body = vec![0; size + 2];
                            stream.read_exact(&mut body).await.unwrap();
                        }
                        if stream.get_mut().write_all(b"+OK\r\n").await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        address
    }
    /// Not a test: heartbeats over one loopback connection, from one task
    /// and then from 8.
    /// `./scripts/cargo-shared test -p mount-rs-block-cache --features blob --release profile_redis_commands -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn profile_redis_commands() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let cfg = RedisConfig {
                address: ok_server().await,
                username: None,
                password: None,
                namespace: "profile".into(),
                ttl: Duration::from_secs(1),
                deadline: Duration::from_secs(5),
                max_reply_bytes: 1024,
                tls: None,
            };
            let peer = PeerId("peer".into());
            let d =
                RedisDiscovery::new(cfg, vec![peer.clone()], 1, DiscoveryMode::Directory).unwrap();
            d.heartbeat(&peer).await.unwrap();
            for tasks in [1_usize, 8] {
                let each = 40_000 / tasks;
                let started = std::time::Instant::now();
                let handles: Vec<_> = (0..tasks)
                    .map(|_| {
                        let (d, peer) = (d.clone(), peer.clone());
                        tokio::spawn(async move {
                            let mut waits = Vec::with_capacity(each);
                            for _ in 0..each {
                                let began = std::time::Instant::now();
                                d.heartbeat(&peer).await.unwrap();
                                waits.push(began.elapsed().as_nanos() as u64);
                            }
                            waits
                        })
                    })
                    .collect();
                let mut waits = Vec::new();
                for handle in handles {
                    waits.extend(handle.await.unwrap());
                }
                let seconds = started.elapsed().as_secs_f64();
                waits.sort_unstable();
                let at = |q: f64| waits[((waits.len() - 1) as f64 * q) as usize] as f64 / 1e6;
                println!(
                    "redis commands x{tasks}: {:.0}/s p50={:.4} p99={:.4} p99.9={:.4} ms",
                    waits.len() as f64 / seconds,
                    at(0.5),
                    at(0.99),
                    at(0.999)
                );
            }
        });
    }
    #[test]
    fn public_redis_config_requires_a_finite_nonzero_deadline() {
        let cfg = RedisConfig {
            address: "127.0.0.1:1".into(),
            username: None,
            password: None,
            namespace: "test".into(),
            ttl: Duration::from_secs(1),
            deadline: Duration::ZERO,
            max_reply_bytes: 1024,
            tls: None,
        };
        assert!(
            RedisDiscovery::new(cfg, vec![PeerId("a".into())], 1, DiscoveryMode::Directory)
                .is_err()
        );
    }
    #[tokio::test]
    async fn modes_bound_queries_and_choose_owner_plus_one_replica() {
        let peers = (0..6).map(|n| PeerId(format!("p{n}"))).collect::<Vec<_>>();
        let deterministic =
            FixedDiscovery::new_with_mode(peers.clone(), 4, DiscoveryMode::Deterministic).unwrap();
        let query = FixedDiscovery::new_with_mode(peers, 4, DiscoveryMode::PeerQuery).unwrap();
        let id = BlockId("block".into());
        let s = scope();
        assert_eq!(deterministic.locate(&s, &id).await.unwrap().len(), 2);
        assert_eq!(query.locate(&s, &id).await.unwrap().len(), 4);
        assert_eq!(query.placement(&s, &id), deterministic.placement(&s, &id));
        assert!(query.heartbeat(&PeerId("injected".into())).await.is_err());
    }
    #[tokio::test]
    async fn selecting_two_owners_matches_the_full_digest_sort() {
        let s = scope();
        let hash = s.digest();
        for count in [0, 1, 2, 17, 257, 1024] {
            let peers = (0..count)
                .rev()
                .map(|n| PeerId(format!("p-{n}-é")))
                .collect();
            let d = FixedDiscovery::new_with_mode(peers, 7, DiscoveryMode::PeerQuery).unwrap();
            for id in [BlockId("a".into()), BlockId("x".repeat(300))] {
                let mut old = d.peers.clone();
                old.sort_by_cached_key(|p| {
                    digest(&[hash.as_bytes(), id.0.as_bytes(), p.0.as_bytes()])
                });
                old.truncate(2);
                assert_eq!(d.placement(&s, &id), old);
                for peer in &d.peers {
                    if old.len() == 7 {
                        break;
                    }
                    if !old.contains(peer) {
                        old.push(peer.clone());
                    }
                }
                assert_eq!(d.locate(&s, &id).await.unwrap(), old);
            }
        }
    }

    fn expected_lookup(d: &RedisDiscovery, s: &CacheScope, id: &BlockId) -> Vec<u8> {
        let mut args = vec!["MGET".to_owned()];
        for peer in &d.fallback.peers {
            args.push(d.key(s, id, peer));
            args.push(d.lease(peer));
        }
        let mut wire = Vec::new();
        encode(&mut wire, &args).unwrap();
        wire
    }

    #[test]
    fn directory_window_respects_both_wire_budgets() {
        let mut config = loopback("127.0.0.1:1".into(), Duration::from_secs(1));
        let peers = (0..1024).map(|i| PeerId(i.to_string())).collect();
        let directory = Directory::new(FixedDiscovery::new(peers, 1).unwrap());
        assert_eq!(directory.window(&config), 3);
        config.namespace = "x".repeat(1024);
        assert_eq!(directory.window(&config), 1);
        let small = Directory::new(
            FixedDiscovery::new(vec![PeerId("a".into()), PeerId("b".into())], 1).unwrap(),
        );
        assert_eq!(small.window(&config), LOOKUP_WINDOW);
        config.max_reply_bytes = LOOKUP_REPLY_LIMIT / 2;
        assert_eq!(small.window(&config), 2);
        config.max_reply_bytes = LOOKUP_REPLY_LIMIT;
        assert_eq!(small.window(&config), 1);
    }

    const HIT_A: &[u8] = b"*4\r\n$1\r\na\r\n$1\r\na\r\n$-1\r\n$-1\r\n";
    const HIT_B: &[u8] = b"*4\r\n$-1\r\n$-1\r\n$1\r\nb\r\n$1\r\nb\r\n";

    async fn expect_frame(stream: &mut TcpStream, expected: &[u8]) {
        let mut actual = vec![0; expected.len()];
        stream.read_exact(&mut actual).await.unwrap();
        assert_eq!(actual, expected);
    }

    async fn cold_directory() -> (Arc<RedisDiscovery>, tokio::net::TcpListener) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let d = RedisDiscovery::new(
            loopback(
                listener.local_addr().unwrap().to_string(),
                Duration::from_secs(3),
            ),
            vec![PeerId("a".into()), PeerId("b".into())],
            1,
            DiscoveryMode::Directory,
        )
        .unwrap();
        (d, listener)
    }

    async fn warm_directory() -> (Arc<RedisDiscovery>, tokio::net::TcpListener, TcpStream) {
        let (d, listener) = cold_directory().await;
        let server = async {
            let (mut stream, _) = listener.accept().await.unwrap();
            expect_frame(&mut stream, b"*1\r\n$4\r\nPING\r\n").await;
            stream.write_all(b"+PONG\r\n").await.unwrap();
            stream
        };
        let (pong, stream) = tokio::join!(d.command(vec!["PING".into()]), server);
        assert!(matches!(pong.unwrap(), Reply::Text(s) if s == "PONG"));
        (d, listener, stream)
    }

    #[tokio::test]
    async fn direct_mutations_consume_exactly_one_scalar_and_recycle_only_on_success() {
        let fallback = FixedDiscovery::new(vec![PeerId("a".into())], 1).unwrap();
        let mut directory = Directory::new(fallback);
        for value in ["+OK\r\n", ":0\r\n", ":1\r\n", "$-1\r\n", "$2\r\nβ\r\n"] {
            let wire = format!("{value}+NEXT\r\n");
            for width in [1, wire.len()] {
                directory.reply_bytes = Vec::with_capacity(128);
                let original = directory.reply_bytes.as_ptr();
                let mut stream = BufReader::with_capacity(width, wire.as_bytes());
                assert!(matches!(
                    direct_reply(&mut stream, value.len(), &mut directory)
                        .await
                        .unwrap(),
                    Reply::Acknowledged
                ));
                assert!(directory.reply_bytes.is_empty());
                assert_eq!(directory.reply_bytes.as_ptr(), original);
                assert!(matches!(reply(&mut stream,7).await.unwrap(),Reply::Text(s) if s=="NEXT"));
                assert!(
                    direct_reply(&mut wire.as_bytes(), value.len() - 1, &mut directory)
                        .await
                        .is_err()
                );
                assert_eq!(directory.reply_bytes.capacity(), 0);
            }
        }

        for mut wire in [&b"-ERR failure\r\n"[..], b"$2\r\nXX!!", b"+\xff\r\n"] {
            directory.reply_bytes = Vec::with_capacity(128);
            let budget = wire.len();
            assert!(
                direct_reply(&mut wire, budget, &mut directory)
                    .await
                    .is_err()
            );
            assert_eq!(directory.reply_bytes.capacity(), 0);
        }
        let large = format!("$4096\r\n{}\r\n", "x".repeat(4096));
        direct_reply(&mut large.as_bytes(), large.len(), &mut directory)
            .await
            .unwrap();
        assert_eq!(directory.reply_bytes.capacity(), 0);

        let (mut writer, reader) = tokio::io::duplex(64);
        writer.write_all(b"$4096\r\nx").await.unwrap();
        let mut reader = BufReader::new(reader);
        directory.reply_bytes = Vec::with_capacity(128);
        tokio::select! {
            biased;
            _=direct_reply(&mut reader,8192,&mut directory)=>panic!("incomplete reply"),
            _=std::future::ready(())=>{}
        }
        assert_eq!(directory.reply_bytes.capacity(), 0);
    }

    #[test]
    fn direct_mutations_prepare_exact_frames_for_each_bulk_length() {
        let scope = scope();
        let id = BlockId("a:\r\n\0β".into());
        for (ns, peer, ttl) in [
            ("n:\r\nβ".to_string(), "name:\r\n\0β".to_string(), 30),
            ("n".repeat(29), "a".repeat(9), 99),
            ("n".repeat(30), "b".repeat(10), 100),
            ("n".repeat(799), "c".repeat(99), 999),
            ("n".repeat(800), "d".repeat(100), 1000),
            ("n".repeat(929), "e".repeat(999), 9999),
            ("n".repeat(930), "f".repeat(1000), 10000),
            ("n".repeat(1024), "g".repeat(1024), 86_400_000),
        ] {
            let mut config = loopback("127.0.0.1:1".into(), Duration::from_secs(1));
            config.namespace = ns;
            config.ttl = Duration::from_millis(ttl);
            let peer = PeerId(peer);
            let d = RedisDiscovery::new(config, vec![peer.clone()], 1, DiscoveryMode::Directory)
                .unwrap();
            let holder = d.key(&scope, &id, &peer);
            let lease = d.lease(&peer);
            let ms = ttl.to_string();
            for (op, args) in [
                (
                    Mutation::Heartbeat,
                    vec!["SET", lease.as_str(), &peer.0, "PX", &ms],
                ),
                (
                    Mutation::Advertise(&scope, &id),
                    vec!["SET", holder.as_str(), &peer.0, "PX", &ms],
                ),
                (
                    Mutation::Withdraw(&scope, &id),
                    vec!["DEL", holder.as_str()],
                ),
            ] {
                let mut expected = Vec::new();
                encode(&mut expected, &args).unwrap();
                let bytes = op.prepare(&d.config, &peer, &peer_hex(&peer)).unwrap();
                assert_eq!(&*bytes, expected.as_slice());
                assert!(bytes.len() <= hint_bound(&d.config, &peer));
            }
        }
    }

    #[tokio::test]
    async fn direct_mutations_queue_exact_bytes_and_keep_independent_results() {
        let mut config = loopback("127.0.0.1:1".into(), Duration::from_secs(5));
        config.namespace = "n".repeat(1024);
        let peer = PeerId("z".repeat(1024));
        let other = PeerId("a".into());
        let d = RedisDiscovery::new(
            config,
            vec![peer.clone(), other.clone(), peer.clone()],
            1,
            DiscoveryMode::Directory,
        )
        .unwrap();
        let scope = scope();
        let id = BlockId("id".into());
        let unknown = PeerId("none".into());
        assert!(d.heartbeat(&unknown).await.is_err());
        assert!(d.advertise(&scope, &id, &unknown).await.is_err());
        assert!(d.withdraw(&scope, &id, &unknown).await.is_err());
        assert!(d.owner.load().is_none());
        let mut heartbeat = Vec::new();
        encode(
            &mut heartbeat,
            &["SET", &d.lease(&other), &other.0, "PX", "1000"],
        )
        .unwrap();
        let mut del = Vec::new();
        encode(&mut del, &["DEL", &d.key(&scope, &id, &peer)]).unwrap();
        let expected = [placement_wire(&d, &scope, &id, &peer), heartbeat, del];
        let (tx, mut rx) = mpsc::channel(3);
        d.owner.store(Some(Arc::new(tx)));
        let (first, second, last, ()) = tokio::join!(biased;
            d.advertise(&scope, &id, &peer),
            d.heartbeat(&other),
            d.withdraw(&scope, &id, &peer),
            async {
                for (i, expected) in expected.iter().enumerate() {
                    let job = rx.try_recv().expect("barrier request");
                    let Request::Direct(bytes) = job.request else {
                        panic!("direct command entered a batch");
                    };
                    assert_eq!(bytes.bytes(),expected.as_slice());
                    job.reply.send(if i == 1 { Err(WireError) } else { Ok(Reply::Acknowledged) }).unwrap();
                }
                assert!(rx.is_empty());
            }
        );
        first.unwrap();
        assert!(second.is_err());
        last.unwrap();
    }

    #[test]
    fn concurrent_lease_template_initialization_keeps_each_callers_peer() {
        let config = loopback("127.0.0.1:1".into(), Duration::from_secs(1));
        let peers = [PeerId("a".into()), PeerId("b".repeat(1024))];
        let slot = ArcSwapOption::empty();
        let gate = std::sync::Barrier::new(peers.len());
        // Both callers have an opportunity to publish a template. They must
        // still produce the exact lease and later holder for their own peer.
        std::thread::scope(|threads| {
            for (index, peer) in peers.iter().enumerate() {
                let (config, slot, gate) = (&config, &slot, &gate);
                threads.spawn(move || {
                    let s = scope();
                    let id = BlockId("mixed".into());
                    gate.wait();
                    for op in [
                        Mutation::Heartbeat,
                        Mutation::Advertise(&s, &id),
                        Mutation::Heartbeat,
                    ] {
                        let wire = prepare_direct(slot, index, config, peer, op).unwrap();
                        let expected = op.prepare(config, peer, &peer_hex(peer)).unwrap();
                        assert_eq!(wire.bytes(), expected.as_ref());
                    }
                });
            }
        });
        let active = slot.load_full().unwrap();
        assert_eq!(active.hash, peer_hex(&peers[active.index]));
    }

    #[tokio::test]
    async fn cached_lease_is_sent_every_time_and_keeps_independent_outcomes() {
        let config = loopback("127.0.0.1:1".into(), Duration::from_secs(3));
        let peer = PeerId("local".into());
        let d =
            RedisDiscovery::new(config, vec![peer.clone()], 1, DiscoveryMode::Directory).unwrap();
        let (tx, mut rx) = mpsc::channel(2);
        d.owner.store(Some(Arc::new(tx)));
        let (one, two, ()) = tokio::join!(biased;
            d.heartbeat(&peer),
            d.heartbeat(&peer),
            async {
                let a=rx.try_recv().unwrap();
                let b=rx.try_recv().unwrap();
                let (Request::Direct(Prepared::Lease(first)), Request::Direct(Prepared::Lease(second)))=(a.request,b.request) else {
                    panic!("missing lease requests");
                };
                assert!(Arc::ptr_eq(&first,&second));
                a.reply.send(Err(WireError)).unwrap();
                b.reply.send(Ok(Reply::Acknowledged)).unwrap();
            }
        );
        assert!(one.is_err());
        two.unwrap();
    }

    #[test]
    fn direct_mutations_reuse_only_the_first_peers_lease() {
        let mut config = loopback("127.0.0.1:1".into(), Duration::from_secs(1));
        config.namespace = "n:\r\n\0β".into();
        let a = PeerId("a".into());
        let b = PeerId("b".repeat(1024));
        let slot = ArcSwapOption::empty();
        let scope = scope();
        let id = BlockId("a".into());
        let first = prepare_direct(&slot, 0, &config, &a, Mutation::Heartbeat).unwrap();
        for (index, peer) in [(0, &a), (1, &b), (0, &a)] {
            for op in [
                Mutation::Advertise(&scope, &id),
                Mutation::Withdraw(&scope, &id),
                Mutation::Heartbeat,
            ] {
                let frame = prepare_direct(&slot, index, &config, peer, op).unwrap();
                let expected = op.prepare(&config, peer, &peer_hex(peer)).unwrap();
                assert_eq!(frame.bytes(), &*expected);
                if matches!(op, Mutation::Heartbeat) && index == 0 {
                    assert_eq!(frame.bytes().as_ptr(), first.bytes().as_ptr());
                } else {
                    assert!(matches!(frame, Prepared::Ready(_)));
                }
            }
        }
    }

    #[tokio::test]
    async fn direct_mutations_accept_fragmented_scalars_without_consuming_the_next_reply() {
        timeout(Duration::from_secs(5), async {
            let (d, _listener, mut stream) = warm_directory().await;
            let s = scope();
            let id = BlockId("direct".into());
            let a = &d.fallback.peers[0];
            let b = &d.fallback.peers[1];
            let (sent, removed, heartbeat, ()) = tokio::join!(biased;
                d.advertise(&s, &id, b),
                d.withdraw(&s, &id, b),
                d.heartbeat(a),
                async {
                    expect_frame(&mut stream, &placement_wire(&d,&s,&id,b)).await;
                    stream.write_all(b"+OK\r\n").await.unwrap();
                    let mut del=Vec::new();
                    encode(&mut del,&["DEL",&d.key(&s,&id,b)]).unwrap();
                    expect_frame(&mut stream,&del).await;
                    stream.write_all(b":0\r").await.unwrap();
                    stream.write_all(b"\n").await.unwrap();
                    let mut lease=Vec::new();
                    encode(&mut lease,&["SET",&d.lease(a),&a.0,"PX","1000"]).unwrap();
                    expect_frame(&mut stream,&lease).await;
                    stream.write_all(b"+OK\r\n").await.unwrap();
                }
            );
            sent.unwrap();
            removed.unwrap();
            heartbeat.unwrap();
        })
        .await
        .unwrap();
    }

    fn placement_wire(d: &RedisDiscovery, scope: &CacheScope, id: &BlockId, p: &PeerId) -> Vec<u8> {
        let mut bytes = Vec::new();
        let key = d.key(scope, id, p);
        encode(&mut bytes, &["SET", &key, &p.0, "PX", "1000"]).unwrap();
        bytes
    }

    #[test]
    fn repeated_placement_peers_keep_fifo_and_reuse_the_reserved_frame() {
        let mut config = loopback("127.0.0.1:1".into(), Duration::from_secs(1));
        config.namespace = "n:\r\nβ".into();
        let d = RedisDiscovery::new(
            config,
            vec![
                PeerId("a".into()),
                PeerId("b\r\nγ".into()),
                PeerId("x".repeat(1024)),
            ],
            1,
            DiscoveryMode::Directory,
        )
        .unwrap();
        let peers = &d.fallback.peers;
        let s = scope();
        let mut bytes = Vec::new();
        for distinct in [3, 1] {
            let mut jobs = VecDeque::new();
            let mut expected = Vec::new();
            for n in 0..REDIS_HINT_BATCH {
                let peer_index = n % distinct;
                let id = BlockId(format!("id-{n}"));
                let (reply, _) = oneshot::channel();
                jobs.push_back(Exchange {
                    request: Request::Placement {
                        key: Box::new(hint_key(&s, &id)),
                        peer_index,
                    },
                    deadline: Instant::now() + Duration::from_secs(1),
                    reply,
                });
                expected.extend(placement_wire(&d, &s, &id, &peers[peer_index]));
            }
            encode_placements(&mut bytes, &d.config, &jobs, peers).unwrap();
            assert_eq!(bytes, expected);
            let ptr = bytes.as_ptr();
            encode_placements(&mut bytes, &d.config, &jobs, peers).unwrap();
            assert_eq!(bytes, expected);
            assert_eq!(ptr, bytes.as_ptr());
        }
    }

    #[tokio::test]
    async fn ready_placements_share_one_write_up_to_the_limit_and_stop_at_a_lookup() {
        timeout(Duration::from_secs(5), async {
            let (d, _listener, mut stream) = warm_directory().await;
            let s = scope();
            let keys = (0..REDIS_HINT_BATCH + 3)
                .map(|i| BlockId(i.to_string()))
                .collect::<Vec<_>>();
            let peers = &d.fallback.peers;
            let mut replies = Vec::new();
            let mut expected = Vec::new();
            // Queue the real placement calls before yielding to the socket owner.
            for (i, id) in keys.iter().enumerate() {
                let p = &peers[i % peers.len()];
                let mut send = d.advertise_placement(&s, id, p);
                std::future::poll_fn(|cx| {
                    assert!(send.as_mut().poll(cx).is_pending());
                    std::task::Poll::Ready(())
                })
                .await;
                if i != REDIS_HINT_BATCH + 1 {
                    expected.push(placement_wire(&d, &s, id, p));
                    replies.push(send);
                }
            }
            let (lookup, read) =
                queue_lookup(&d, "barrier", Instant::now() + Duration::from_secs(3));
            let (second, read2) =
                queue_lookup(&d, "after", Instant::now() + Duration::from_secs(3));
            let last = BlockId("last".into());
            let (tail, ()) = tokio::join!(biased;
                d.advertise_placement(&s, &last, &peers[0]),
                async {
                    // Withhold all acknowledgments until the whole group arrives.
                    for group in expected.chunks(REDIS_HINT_BATCH) {
                        expect_frame(&mut stream, &group.concat()).await;
                        let acks = b"+OK\r\n".repeat(group.len());
                        stream.write_all(&acks[..2]).await.unwrap();
                        tokio::task::yield_now().await;
                        stream.write_all(&acks[2..]).await.unwrap();
                    }
                    expect_frame(&mut stream, &lookup).await;
                    expect_frame(&mut stream, &second).await;
                    stream.write_all(HIT_B).await.unwrap();
                    stream.write_all(HIT_A).await.unwrap();
                    expect_frame(&mut stream, &placement_wire(&d, &s, &last, &peers[0])).await;
                    stream.write_all(b"+OK\r\n").await.unwrap();
                }
            );
            for send in replies {
                send.await.unwrap();
            }
            for (reply, expected) in [(read, "b"), (read2, "a")] {
                let Reply::Holders(peers) = reply.await.unwrap().unwrap() else {
                    panic!()
                };
                assert_eq!(peers, [PeerId(expected.into())]);
            }
            tail.unwrap();
            assert!(
                d.advertise_placement(&s, &last, &PeerId("other".into()))
                    .await
                    .is_err()
            );
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn singleton_placement_requires_ok_and_never_replays_before_a_barrier() {
        timeout(Duration::from_secs(5), async {
            let (d, listener, mut first) = warm_directory().await;
            let s = scope();
            let id = BlockId("single".into());
            let peer = &d.fallback.peers[0];
            let (placed, ping, ()) = tokio::join!(biased;
                d.advertise_placement(&s, &id, peer),
                d.command(vec!["PING".into()]),
                async {
                    expect_frame(&mut first, &placement_wire(&d,&s,&id,peer)).await;
                    first.write_all(b":1\r\n").await.unwrap();
                    let (mut next, _) = listener.accept().await.unwrap();
                    expect_frame(&mut next, b"*1\r\n$4\r\nPING\r\n").await;
                    next.write_all(b"+PONG\r\n").await.unwrap();
                }
            );
            assert!(placed.is_err());
            assert!(matches!(ping, Ok(Reply::Text(v)) if v == "PONG"));
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn broken_placement_acks_retire_the_stream_and_leave_direct_commands_alone() {
        timeout(Duration::from_secs(5), async {
            let (d, listener, mut first) = warm_directory().await;
            let s = scope();
            let id = BlockId("placed".into());
            let independent = BlockId("direct".into());
            let peers = &d.fallback.peers;
            let (one, two, direct, ()) = tokio::join!(biased;
                d.advertise_placement(&s, &id, &peers[0]),
                d.advertise_placement(&s, &id, &peers[1]),
                d.advertise(&s, &independent, &peers[0]),
                async {
                    for p in peers {
                        expect_frame(&mut first, &placement_wire(&d, &s, &id, p)).await;
                    }
                    first.write_all(b"+OK\r\n:1\r\n").await.unwrap();
                    let (mut next, _) = listener.accept().await.unwrap();
                    expect_frame(&mut next, &placement_wire(&d, &s, &independent, &peers[0])).await;
                    next.write_all(b"+OK\r\n").await.unwrap();
                }
            );
            assert!(one.is_err() && two.is_err());
            direct.unwrap();
        })
        .await
        .unwrap();
    }

    fn queue_lookup(
        d: &RedisDiscovery,
        block: &str,
        deadline: Instant,
    ) -> (Vec<u8>, oneshot::Receiver<WireResult<Reply>>) {
        let s = scope();
        let id = BlockId(block.into());
        let (reply, receiver) = oneshot::channel();
        d.submit(Exchange {
            request: Request::Lookup(Directory::lookup_pair(&s, &id).0),
            deadline,
            reply,
        });
        (expected_lookup(d, &s, &id), receiver)
    }

    const GROUP: [&str; 4] = ["first", "second", "third", "last"];

    #[test]
    fn shared_snapshot_reuses_exactly_one_bounded_name() {
        const { assert!(size_of::<LookupPair>() == 128) };
        for name in [
            "a".into(),
            "b".repeat(127),
            "β".repeat(64),
            "a\0b\r\nδ".into(),
            "c".repeat(129),
            "d".repeat(1024),
        ] {
            let peer = PeerId(name);
            let pair = Box::new([[b'0'; 64]; 2]);
            let ptr = pair.as_ptr().cast::<u8>();
            let result = first_holder(pair, &peer);
            assert_eq!(result, peer);
            if peer.0.len() <= 128 {
                assert_eq!(result.0.as_ptr(), ptr);
                assert_eq!(result.0.capacity(), 128);
            } else {
                assert_eq!(result.0.capacity(), peer.0.len());
            }
        }
    }

    #[tokio::test]
    async fn shared_snapshot_returns_each_jobs_buffer_and_keeps_lone_names_small() {
        timeout(Duration::from_secs(5), async {
            let (d, _listener, mut stream) = warm_directory().await;
            let deadline = Instant::now() + d.config.deadline;
            let pending = GROUP.map(|name| {
                let (pair, _) = Directory::lookup_pair(&scope(), &BlockId(name.into()));
                let ptr = pair.as_ptr().cast::<u8>() as usize;
                let (reply, rx) = oneshot::channel();
                d.submit(Exchange {
                    request: Request::Lookup(pair),
                    deadline,
                    reply,
                });
                (ptr, rx)
            });
            expect_frame(&mut stream, &expected_group(&d, &GROUP)).await;
            stream
                .write_all(b"*10\r\n$1\r\na\r\n$1\r\nb\r\n")
                .await
                .unwrap();
            for (ptr, rx) in pending {
                stream.write_all(b"$1\r\na\r\n$1\r\nb\r\n").await.unwrap();
                let Reply::Holders(found) = rx.await.unwrap().unwrap() else {
                    panic!("expected a directory reply")
                };
                assert_eq!(found, [PeerId("a".into())]);
                assert_eq!(found[0].0.as_ptr() as usize, ptr);
            }

            let (wire, rx) = queue_lookup(&d, "ordinary", deadline);
            expect_frame(&mut stream, &wire).await;
            stream.write_all(HIT_A).await.unwrap();
            let Reply::Holders(found) = rx.await.unwrap().unwrap() else {
                panic!("expected a directory reply")
            };
            assert_eq!(found, [PeerId("a".into())]);
            assert_eq!(found[0].0.capacity(), 1);
        })
        .await
        .unwrap();
    }

    fn expected_group(d: &RedisDiscovery, blocks: &[&str]) -> Vec<u8> {
        let mut args = vec!["MGET".to_owned()];
        for peer in &d.fallback.peers {
            args.push(d.lease(peer));
        }
        for block in blocks {
            for peer in &d.fallback.peers {
                args.push(d.key(&scope(), &BlockId((*block).into()), peer));
            }
        }
        let mut wire = Vec::new();
        encode(&mut wire, &args).unwrap();
        wire
    }

    async fn expect_holder(rx: oneshot::Receiver<WireResult<Reply>>, expected: &str) {
        let Reply::Holders(found) = rx.await.unwrap().unwrap() else {
            panic!("expected a directory reply")
        };
        assert_eq!(found, [PeerId(expected.into())]);
    }

    #[tokio::test]
    async fn shared_snapshot_replies_stream_in_order_and_never_reuse_a_lease() {
        timeout(Duration::from_secs(5), async {
            let (d, _listener, mut stream) = warm_directory().await;
            let end = Instant::now() + d.config.deadline;
            let [first, cancel, third, last] = GROUP.map(|name| queue_lookup(&d, name, end).1);
            let frame = expected_group(&d, &GROUP);
            expect_frame(&mut stream, &frame).await;
            drop(cancel);
            // Both peers claim the first block. Only a has a current lease.
            stream
                .write_all(b"*10\r\n$1\r\na\r\n$-1\r\n$1\r\na\r\n$1\r\nb\r\n")
                .await
                .unwrap();
            expect_holder(first, "a").await;
            // The second slot remains on the wire. The b-only third must miss.
            stream
                .write_all(b"$-1\r\n$1\r\nb\r\n$-1\r\n$1\r\nb\r\n$1\r\na\r\n$-1\r\n")
                .await
                .unwrap();
            assert!(matches!(third.await.unwrap().unwrap(), Reply::Holders(p) if p.is_empty()));
            expect_holder(last, "a").await;

            let again = GROUP.map(|name| queue_lookup(&d, name, end).1);
            expect_frame(&mut stream, &frame).await;
            stream
                .write_all(b"*10\r\n$-1\r\n$1\r\nb\r\n")
                .await
                .unwrap();
            for answer in again {
                stream.write_all(b"$1\r\na\r\n$1\r\nb\r\n").await.unwrap();
                expect_holder(answer, "b").await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn shared_snapshot_bills_each_original_budget_then_recovers_before_a_write() {
        timeout(Duration::from_secs(5), async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut config = loopback(
                listener.local_addr().unwrap().to_string(),
                Duration::from_secs(3),
            );
            config.max_reply_bytes = HIT_A.len();
            let d = RedisDiscovery::new(
                config,
                vec![PeerId("a".into()), PeerId("b".into())],
                1,
                DiscoveryMode::Directory,
            )
            .unwrap();
            let end = Instant::now() + d.config.deadline;
            let [first, bad, third, last] = GROUP.map(|name| queue_lookup(&d, name, end).1);
            let id = BlockId("publish".into());
            let peer = PeerId("a".into());
            let (reply, ack) = oneshot::channel();
            d.submit(Exchange {
                request: d
                    .hint_request(&[(Arc::new(scope()), id.clone())], &peer)
                    .unwrap(),
                deadline: end,
                reply,
            });
            let (frame, after) = queue_lookup(&d, "after", end);
            let (mut stream, _) = listener.accept().await.unwrap();
            expect_frame(&mut stream, &expected_group(&d, &GROUP)).await;
            // The first block fits exactly despite the *10 header. The next
            // has a second live value past the result limit and exceeds it.
            stream
                .write_all(b"*10\r\n$1\r\na\r\n$-1\r\n$1\r\na\r\n$-1\r\n$1\r\na\r\n$1\r\nb\r\n")
                .await
                .unwrap();
            expect_holder(first, "a").await;
            assert!(bad.await.is_err());
            let (mut retry, _) = listener.accept().await.unwrap();
            for (name, rx) in [("third", third), ("last", last)] {
                expect_frame(
                    &mut retry,
                    &expected_lookup(&d, &scope(), &BlockId(name.into())),
                )
                .await;
                retry.write_all(HIT_B).await.unwrap();
                expect_holder(rx, "b").await;
            }
            let mut bytes = Vec::new();
            encode(
                &mut bytes,
                &["SET", &d.key(&scope(), &id, &peer), "a", "PX", "1000"],
            )
            .unwrap();
            expect_frame(&mut retry, &bytes).await;
            retry.write_all(b"+OK\r\n").await.unwrap();
            assert!(matches!(ack.await.unwrap().unwrap(), Reply::Acknowledged));
            expect_frame(&mut retry, &frame).await;
            retry.write_all(HIT_A).await.unwrap();
            expect_holder(after, "a").await;
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn shared_snapshot_timeout_preserves_later_live_slots() {
        timeout(Duration::from_secs(5), async {
            let (d, listener, mut stream) = warm_directory().await;
            let now = Instant::now();
            let (_, early) = queue_lookup(&d, "first", now + Duration::from_millis(300));
            let rest = GROUP[1..]
                .iter()
                .map(|name| queue_lookup(&d, name, now + d.config.deadline))
                .collect::<Vec<_>>();
            expect_frame(&mut stream, &expected_group(&d, &GROUP)).await;
            stream.write_all(b"*10\r\n$1\r\na\r\n").await.unwrap();
            assert!(early.await.is_err());
            let (mut retry, _) = listener.accept().await.unwrap();
            for (frame, rx) in rest {
                expect_frame(&mut retry, &frame).await;
                retry.write_all(HIT_A).await.unwrap();
                expect_holder(rx, "a").await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires MOUNT_RS_CACHE_REDIS_ADDRESS pointing to an isolated Redis fixture"]
    async fn shared_snapshot_reads_existing_holders_again_after_lease_removal() {
        let mut config = loopback(
            std::env::var("MOUNT_RS_CACHE_REDIS_ADDRESS").unwrap(),
            Duration::from_secs(3),
        );
        config.namespace = format!("shared-test-{}", std::process::id());
        config.ttl = Duration::from_secs(10);
        let peer = PeerId("a".into());
        let d = RedisDiscovery::new(
            config,
            vec![peer.clone(), PeerId("b".into())],
            1,
            DiscoveryMode::Directory,
        )
        .unwrap();
        d.heartbeat(&peer).await.unwrap();
        for name in GROUP {
            d.advertise(&scope(), &BlockId(name.into()), &peer)
                .await
                .unwrap();
        }
        for live in [true, false] {
            if !live {
                d.command(vec!["DEL".into(), d.lease(&peer)]).await.unwrap();
            }
            let end = Instant::now() + d.config.deadline;
            let slots = GROUP.map(|name| queue_lookup(&d, name, end).1);
            for slot in slots {
                let Reply::Holders(found) = slot.await.unwrap().unwrap() else {
                    panic!("expected holders")
                };
                assert_eq!(
                    found.as_slice(),
                    if live {
                        std::slice::from_ref(&peer)
                    } else {
                        &[]
                    }
                );
            }
        }
    }

    #[test]
    fn shared_snapshot_never_builds_a_row_for_empty_or_local_only_discovery() {
        for peers in [Vec::new(), vec![PeerId("a".into())]] {
            let mut directory = Directory::new(FixedDiscovery::new(peers, 1).unwrap());
            let mut reads = VecDeque::new();
            for name in GROUP {
                let (reply, _) = oneshot::channel();
                reads.push_back(Exchange {
                    reply,
                    deadline: Instant::now(),
                    request: Request::Lookup(
                        Directory::lookup_pair(&scope(), &BlockId(name.into())).0,
                    ),
                });
            }
            assert_eq!(directory.group_width("owner", &reads).unwrap(), 1);
            assert!(directory.bytes.is_empty());
            assert!(
                directory
                    .encode_group(reads.iter(), &mut Vec::new())
                    .is_err()
            );
        }
    }

    #[tokio::test]
    async fn shared_snapshot_resumes_a_partial_later_write_across_an_earlier_reply() {
        // A bounded duplex requires the writer to stop and read the first
        // response. A wide duplex verifies that all commands pipeline.
        for capacity in [64usize, 128 * 1024] {
            let config = loopback("127.0.0.1:1".to_owned(), Duration::from_secs(5));
            let names = [
                "first", "second", "third", "fourth", "fifth", "sixth", "last",
            ];
            let peers = (0..64).map(|n| PeerId(format!("{n:02}"))).collect();
            let d = RedisDiscovery::new(config, peers, 1, DiscoveryMode::Directory).unwrap();
            let mut directory = Directory::new(d.fallback.clone());
            let mut reads = VecDeque::new();
            let mut answers = Vec::new();
            let config = d.config.clone();
            let deadline = Instant::now() + config.deadline;
            for name in std::iter::once("expired").chain(names) {
                let (reply, rx) = oneshot::channel();
                let slot = if name == "expired" {
                    Instant::now()
                } else {
                    deadline
                };
                reads.push_back(Exchange {
                    reply,
                    deadline: slot,
                    request: Request::Lookup(
                        Directory::lookup_pair(&scope(), &BlockId(name.into())).0,
                    ),
                });
                answers.push(Some(rx));
            }
            let expired = answers.remove(0).unwrap();
            let cancelled = answers[4].take().unwrap();
            let (client, mut server) = tokio::io::duplex(capacity);
            let stream: Connection = BufReader::new(Box::new(tokio::io::BufWriter::with_capacity(
                capacity, client,
            )));
            let mut frame = Vec::new();
            let responder = async move {
                let mut cancelled = Some(cancelled);
                let mut pending = Vec::new();
                for (i, group) in names.chunks(4).enumerate() {
                    let expected = expected_group(&d, group);
                    let mut got = vec![0; expected.len()];
                    if i > 0 {
                        // The header has left the writer. Cancel a slot
                        // after that prefix and before accepting its tail.
                        server.read_exact(&mut got[..13]).await.unwrap();
                        drop(cancelled.take());
                        if capacity == 64 {
                            server.write_all(&pending).await.unwrap();
                            pending.clear();
                        }
                        server.read_exact(&mut got[13..]).await.unwrap();
                    } else {
                        server.read_exact(&mut got).await.unwrap();
                    }
                    assert_eq!(got, expected);
                    let mut response = format!("*{}\r\n", 64 * (1 + group.len()));
                    for _ in 0..=group.len() {
                        for j in 0..64 {
                            if j == i {
                                response.push_str(&format!("$2\r\n{j:02}\r\n"));
                            } else {
                                response.push_str("$-1\r\n");
                            }
                        }
                    }
                    pending.extend_from_slice(response.as_bytes());
                }
                server.write_all(&pending).await.unwrap();
            };
            let (kept, ()) = timeout_at(deadline, async {
                tokio::join!(
                    lookup_window(&config, stream, &mut directory, &mut reads, &mut frame),
                    responder
                )
            })
            .await
            .unwrap();
            assert!(kept.is_some() && reads.is_empty());
            assert!(frame.capacity() <= SHARED_COMMAND_LIMIT);
            assert!(expired.await.is_err());
            for (i, rx) in answers.into_iter().enumerate() {
                let Some(rx) = rx else { continue };
                assert!(
                    matches!(rx.await.unwrap().unwrap(),Reply::Holders(p) if p==[PeerId(format!("{:02}",i/4))])
                );
            }
        }
    }

    #[test]
    fn shared_snapshot_frames_keep_each_scope_and_exact_bulk_length() {
        let mut config = loopback("127.0.0.1:1".into(), Duration::from_secs(2));
        config.namespace = "ns\0\r\nβ".into();
        let peers = vec![
            PeerId("a".into()),
            PeerId("z".into()),
            PeerId("peer:β".into()),
        ];
        let d = RedisDiscovery::new(config, peers, 2, DiscoveryMode::Directory).unwrap();
        let mut directory = Directory::new(d.fallback.clone());
        let mut jobs = VecDeque::new();
        let mut args = vec![String::from("MGET")];
        args.extend(d.fallback.peers.iter().map(|peer| d.lease(peer)));
        for (drive, id) in [("a", "x"), ("b", "x"), ("a", "y"), ("b", "z"), ("a", "x")] {
            let mut s = scope();
            s.identity.drive = drive.into();
            let id = BlockId(id.into());
            args.extend(d.fallback.peers.iter().map(|peer| d.key(&s, &id, peer)));
            let (reply, _) = oneshot::channel();
            jobs.push_back(Exchange {
                request: Request::Lookup(Directory::lookup_pair(&s, &id).0),
                deadline: Instant::now() + d.config.deadline,
                reply,
            });
        }
        let namespace = &d.config.namespace;
        let pair = Directory::lookup_pair(&scope(), &BlockId("before".into())).0;
        directory.frame(namespace, &pair).unwrap();
        assert_eq!(directory.group_width(namespace, &jobs).unwrap(), jobs.len());
        let mut expected = Vec::new();
        encode(&mut expected, &args).unwrap();
        let mut frame = Vec::new();
        directory.encode_group(jobs.iter(), &mut frame).unwrap();
        assert_eq!(frame, expected);
        let ordinary = directory.frame(namespace, &pair).unwrap();
        assert_eq!(
            ordinary,
            expected_lookup(&d, &scope(), &BlockId("before".into()))
        );
    }

    #[tokio::test]
    async fn shared_snapshot_masks_validate_late_values_and_leave_the_next_reply() {
        let peers = [PeerId("a".into()), PeerId("b".into()), PeerId("c".into())];
        let values = b"$1\r\na\r\n$-1\r\n$01\r\nc\r\n";
        let mut all = values.to_vec();
        all.extend_from_slice(b"+OK\r\n");
        for capacity in 1..=all.len() {
            let mut stream = BufReader::with_capacity(capacity, all.as_slice());
            let mut bytes = Vec::new();
            assert_eq!(
                peer_mask(&mut stream, &peers, values.len(), &mut bytes)
                    .await
                    .unwrap(),
                (5, 0)
            );
            let mut rest = Vec::new();
            stream.read_to_end(&mut rest).await.unwrap();
            assert_eq!(rest, b"+OK\r\n");
            let mut stream = BufReader::with_capacity(capacity, all.as_slice());
            assert!(
                peer_mask(&mut stream, &peers, values.len() - 1, &mut bytes)
                    .await
                    .is_err()
            );
            for suffix in [b"$1\r\n\xff\r\n".as_slice(), b"+OK\r\n", b"$1\r\nc\r!"] {
                let mut bad = b"$1\r\na\r\n$1\r\nb\r\n".to_vec();
                bad.extend_from_slice(suffix);
                let mut stream = BufReader::with_capacity(capacity, bad.as_slice());
                assert!(
                    peer_mask(&mut stream, &peers, bad.len(), &mut bytes)
                        .await
                        .is_err()
                );
            }
        }
    }

    #[tokio::test]
    async fn ready_lookups_pipeline_on_the_first_connection_and_after_reconnect() {
        timeout(Duration::from_secs(5), async {
            let (d, listener) = cold_directory().await;
            for _ in 0..2 {
                let end = Instant::now() + d.config.deadline;
                let (a, first) = queue_lookup(&d, "first", end);
                let (_, expired) = queue_lookup(&d, "expired", Instant::now());
                let (b, last) = queue_lookup(&d, "last", end);
                let (mut stream, _) = listener.accept().await.unwrap();
                // Both live MGETs must arrive before the first reply.
                expect_frame(&mut stream, &a).await;
                expect_frame(&mut stream, &b).await;
                assert!(expired.await.is_err());
                stream.write_all(&[HIT_A, HIT_B].concat()).await.unwrap();
                assert!(matches!(
                    first.await.unwrap().unwrap(),
                    Reply::Holders(p) if p == [PeerId("a".into())]
                ));
                assert!(matches!(
                    last.await.unwrap().unwrap(),
                    Reply::Holders(p) if p == [PeerId("b".into())]
                ));

                // Retire the stream at an unambiguous exchange boundary.
                let (c, disconnected) = queue_lookup(&d, "disconnect", end);
                expect_frame(&mut stream, &c).await;
                drop(stream);
                assert!(disconnected.await.unwrap().is_err());
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn buffered_lookups_make_progress_with_a_serial_responder() {
        for capacity in [8, 1024] {
            let config = loopback("127.0.0.1:1".into(), Duration::from_secs(2));
            let mut directory = Directory::new(
                FixedDiscovery::new(vec![PeerId("a".into()), PeerId("b".into())], 1).unwrap(),
            );
            let (client, mut server) = tokio::io::duplex(capacity);
            let stream: Connection = BufReader::new(Box::new(tokio::io::BufWriter::with_capacity(
                capacity, client,
            )));
            let mut reads = VecDeque::new();
            let mut replies = Vec::new();
            let mut frames = Vec::new();
            for block in ["one", "two", "three"] {
                let pair = Directory::lookup_pair(&scope(), &BlockId(block.into())).0;
                frames.push(directory.frame(&config.namespace, &pair).unwrap().to_vec());
                let (reply, rx) = oneshot::channel();
                reads.push_back(Exchange {
                    request: Request::Lookup(pair),
                    deadline: Instant::now() + config.deadline,
                    reply,
                });
                replies.push(rx);
            }
            let responder = async {
                for (frame, answer) in frames.into_iter().zip([HIT_A, HIT_B, HIT_A]) {
                    let mut got = vec![0; frame.len()];
                    server.read_exact(&mut got).await.unwrap();
                    assert_eq!(frame, got);
                    server.write_all(answer).await.unwrap();
                }
            };
            let (kept, ()) = timeout(config.deadline, async {
                tokio::join!(
                    lookup_pipeline(&config, stream, &mut directory, &mut reads),
                    responder
                )
            })
            .await
            .expect("writer and reader must not block each other");
            assert!(kept.is_some() && reads.is_empty());
            for (rx, peer) in replies.into_iter().zip(["a", "b", "a"]) {
                assert!(
                    matches!(rx.await.unwrap().unwrap(), Reply::Holders(p) if p == [PeerId(peer.into())])
                );
            }
        }
    }

    #[tokio::test]
    async fn lookup_slots_survive_cancellation_and_skip_unsent_jobs() {
        timeout(Duration::from_secs(5), async {
            let (d, listener, mut stream) = warm_directory().await;
            let end = Instant::now() + d.config.deadline;
            let (a, first) = queue_lookup(&d, "first", end);
            let (_, queued) = queue_lookup(&d, "queued", end);
            drop(queued);
            let (_, expired) = queue_lookup(&d, "expired", Instant::now());
            let (b, cancel) = queue_lookup(&d, "cancel", end);
            let (c, last) = queue_lookup(&d, "last", end);
            // Do not send any response until all three frames have arrived.
            for wire in [&a, &b, &c] {
                expect_frame(&mut stream, wire).await;
            }
            assert!(expired.await.is_err());
            drop(cancel);
            stream
                .write_all(&[HIT_A, HIT_A, HIT_B].concat())
                .await
                .unwrap();
            assert!(matches!(
                first.await.unwrap().unwrap(),
                Reply::Holders(p) if p == [PeerId("a".into())]
            ));
            assert!(matches!(
                last.await.unwrap().unwrap(),
                Reply::Holders(p) if p == [PeerId("b".into())]
            ));

            // Once all remaining readers leave, abandon a partial reply
            // without waiting for the original deadline.
            let (a, first) = queue_lookup(&d, "x", end);
            let (b, last) = queue_lookup(&d, "y", end);
            expect_frame(&mut stream, &a).await;
            expect_frame(&mut stream, &b).await;
            stream.write_all(&HIT_A[..8]).await.unwrap();
            drop((first, last));
            let (c, next) = queue_lookup(&d, "next", end);
            let (mut fresh, _) = listener.accept().await.unwrap();
            expect_frame(&mut fresh, &c).await;
            fresh.write_all(HIT_A).await.unwrap();
            assert!(matches!(next.await.unwrap().unwrap(), Reply::Holders(_)));
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn cancelled_head_does_not_steal_a_reply_or_cross_a_hint_barrier() {
        timeout(Duration::from_secs(5), async {
            let (d, _listener, mut stream) = warm_directory().await;
            let end = Instant::now() + d.config.deadline;
            let (a, cancel) = queue_lookup(&d, "gone", end);
            let (b, retained) = queue_lookup(&d, "retained", end);
            let s = Arc::new(scope());
            let peer = PeerId("a".into());
            let (reply, cancelled) = oneshot::channel();
            d.submit(Exchange {
                request: d.hint_request(&[(s.clone(), BlockId("skip".into()))], &peer).unwrap(),
                deadline: end,
                reply,
            });
            drop(cancelled);
            let id = BlockId("placed".into());
            let key = d.key(&s, &id, &peer);
            let (reply, ack) = oneshot::channel();
            d.submit(Exchange {
                request: d.hint_request(&[(s, id)], &peer).unwrap(),
                deadline: end,
                reply,
            });
            let (c, after) = queue_lookup(&d, "after", end);
            expect_frame(&mut stream, &a).await;
            expect_frame(&mut stream, &b).await;
            drop(cancel);
            stream.write_all(&[HIT_A,HIT_B].concat()).await.unwrap();
            assert!(matches!(retained.await.unwrap().unwrap(), Reply::Holders(p) if p == [PeerId("b".into())]));
            let mut set = Vec::new();
            encode(&mut set, &["SET", &key, "a", "PX", "1000"]).unwrap();
            expect_frame(&mut stream,&set).await;
            stream.write_all(b"+O").await.unwrap();
            assert!(timeout(Duration::from_millis(25),stream.read_u8()).await.is_err());
            stream.write_all(b"K\r\n").await.unwrap();
            assert!(matches!(ack.await.unwrap().unwrap(),Reply::Acknowledged));
            expect_frame(&mut stream,&c).await;
            stream.write_all(HIT_A).await.unwrap();
            assert!(matches!(after.await.unwrap().unwrap(), Reply::Holders(p) if p == [PeerId("a".into())]));
        }).await.unwrap();
    }

    #[tokio::test]
    async fn broken_lookup_pipeline_recovers_in_order_without_replaying_a_write() {
        timeout(Duration::from_secs(5), async {
            let (d, listener, mut stream) = warm_directory().await;
            let s = scope();
            let ids = ["first", "bad", "tail", "after"].map(|n| BlockId(n.into()));
            let peer = PeerId("a".into());
            let fallback = d.fallback.locate(&s, &ids[1]).await.unwrap();
            let client = async {
                let (first, bad, tail, write, after) = tokio::join!(
                    biased;
                    d.locate(&s, &ids[0]),
                    d.locate(&s, &ids[1]),
                    d.locate(&s, &ids[2]),
                    d.heartbeat(&peer),
                    d.locate(&s, &ids[3]),
                );
                assert_eq!(first.unwrap(), [PeerId("a".into())]);
                assert_eq!(bad.unwrap(), fallback);
                assert_eq!(tail.unwrap(), [PeerId("b".into())]);
                assert!(write.is_err());
                assert_eq!(after.unwrap(), [PeerId("a".into())]);
            };
            let server = async {
                for id in &ids[..3] {
                    expect_frame(&mut stream, &expected_lookup(&d, &s, id)).await;
                }
                stream.write_all(HIT_A).await.unwrap();
                stream.write_all(&HIT_B[..9]).await.unwrap();
                stream.shutdown().await.unwrap();
                // Nothing after the read-only prefix could be on this socket.
                assert_eq!(stream.read(&mut [0; 1]).await.unwrap(), 0);
                let (mut second, _) = listener.accept().await.unwrap();
                expect_frame(&mut second, &expected_lookup(&d, &s, &ids[2])).await;
                second.write_all(HIT_B).await.unwrap();
                let mut set = Vec::new();
                encode(&mut set, &["SET", &d.lease(&peer), "a", "PX", "1000"]).unwrap();
                expect_frame(&mut second, &set).await;
                // The SET might have committed. Neither it nor any previous
                // lookup may precede the next caller on the fresh stream.
                second.write_all(b"+O").await.unwrap();
                second.shutdown().await.unwrap();
                assert_eq!(second.read(&mut [0; 1]).await.unwrap(), 0);
                let (mut third, _) = listener.accept().await.unwrap();
                expect_frame(&mut third, &expected_lookup(&d, &s, &ids[3])).await;
                third.write_all(HIT_A).await.unwrap();
            };
            tokio::join!(client, server);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn lookup_timeout_keeps_the_later_callers_original_deadline() {
        timeout(Duration::from_secs(5), async {
            let (d, listener, mut stream) = warm_directory().await;
            let now = Instant::now();
            let (a, first) = queue_lookup(&d, "short", now + Duration::from_millis(300));
            let (b, later) = queue_lookup(&d, "later", now + d.config.deadline);
            expect_frame(&mut stream, &a).await;
            expect_frame(&mut stream, &b).await;
            stream.write_all(&HIT_A[..8]).await.unwrap();
            assert!(first.await.is_err());
            let (mut fresh, _) = listener.accept().await.unwrap();
            expect_frame(&mut fresh, &b).await;
            fresh.write_all(HIT_B).await.unwrap();
            assert!(matches!(
                later.await.unwrap().unwrap(),
                Reply::Holders(p) if p == [PeerId("b".into())]
            ));
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn retried_lookup_cannot_spend_another_full_deadline() {
        timeout(Duration::from_secs(5), async {
            let (d,listener,mut stream)=warm_directory().await;
            let now = Instant::now();
            let (first, head) = queue_lookup(&d,"first",now + Duration::from_millis(300));
            let (second, tail) = queue_lookup(&d,"second",now + Duration::from_millis(750));
            expect_frame(&mut stream,&first).await;
            expect_frame(&mut stream,&second).await;
            assert!(head.await.is_err());
            let (mut retry,_) = listener.accept().await.unwrap();
            expect_frame(&mut retry,&second).await;
            // The connection must close by the original deadline (+ scheduling
            // slack), long before a fresh three-second budget could expire.
            assert_eq!(timeout_at(now + Duration::from_millis(1500), retry.read(&mut [0;1])).await.unwrap().unwrap(),0);
            assert!(!matches!(tail.await, Ok(Ok(_))));
            let (next,answer) = queue_lookup(&d,"next",Instant::now() + d.config.deadline);
            let (mut fresh,_) = listener.accept().await.unwrap();
            expect_frame(&mut fresh,&next).await;
            fresh.write_all(HIT_B).await.unwrap();
            assert!(matches!(answer.await.unwrap().unwrap(),Reply::Holders(p) if p == [PeerId("b".into())]));
        }).await.unwrap();
    }

    #[test]
    fn directory_reuses_one_frame_across_digest_and_decimal_boundaries() {
        // The holder and lease respectively cross 999 bytes at lengths
        // 800 and 930. The peer count also changes the RESP array width.
        for (count, width) in [
            (1, 5),
            (4, 799),
            (5, 800),
            (49, 929),
            (50, 930),
            (1024, 1024),
        ] {
            let mut config = loopback("127.0.0.1:1".into(), Duration::from_secs(1));
            config.namespace = format!("β\0\r\n{}", "x".repeat(width - 5));
            let peers = (0..count)
                .map(|i| {
                    let name = if i == 0 {
                        "δ".repeat(512)
                    } else {
                        format!("p{i}\r\n")
                    };
                    PeerId(name)
                })
                .collect();
            let d = RedisDiscovery::new(config, peers, 1, DiscoveryMode::Directory).unwrap();
            let mut directory = Directory::new(d.fallback.clone());
            let namespace = &d.config.namespace;
            let mut s = scope();
            let mut original = None;
            for (backing, name) in [(3, "a"), (3, "a"), (3, "b"), (4, "b"), (5, "c"), (3, "a")] {
                s.backing = ConcurrentBackingId::from_bytes([backing; 16]).unwrap();
                let id = BlockId(name.into());
                let (pair, hash) = Directory::lookup_pair(&s, &id);
                assert_eq!(hash.as_slice(), s.digest().as_bytes());
                let frame = directory.frame(namespace, &pair).unwrap();
                assert_eq!(frame, expected_lookup(&d, &s, &id));
                let location = (frame.as_ptr(), frame.len());
                assert_eq!(*original.get_or_insert(location), location);
                assert!(directory.bytes.len() <= directory.frame_bound(namespace));
            }
        }
    }

    #[test]
    fn directory_frame_keeps_the_exact_keys_across_scope_and_block_changes() {
        let mut config = loopback("127.0.0.1:1".into(), Duration::from_secs(1));
        config.namespace = "project:β".into();
        let peers = (0..257).rev().map(|n| PeerId(format!("p-{n}"))).collect();
        let d = RedisDiscovery::new(config, peers, 3, DiscoveryMode::Directory).unwrap();
        let mut directory = Directory::new(d.fallback.clone());
        let mut s = scope();
        for (backing, name) in [(3, "a"), (3, "b"), (4, "b")] {
            s.backing = ConcurrentBackingId::from_bytes([backing; 16]).unwrap();
            let id = BlockId(name.into());
            let (pair, hash) = Directory::lookup_pair(&s, &id);
            assert_eq!(hash.as_slice(), s.digest().as_bytes());
            let frame = directory.frame(&d.config.namespace, &pair).unwrap();
            assert_eq!(frame, expected_lookup(&d, &s, &id));
        }
    }

    #[tokio::test]
    async fn ordinary_commands_reuse_the_output_buffer_and_match_the_reference() {
        let commands = [
            vec!["SET", "a\r\nβ", "node\0x", "PX", "1000"],
            vec!["DEL", "a\r\nβ"],
        ];
        let mut expected = Vec::new();
        for fields in &commands {
            encode(&mut expected, fields).unwrap();
        }
        let mut storage = vec![0xff; expected.len()];
        let original = storage.as_ptr();
        let (mut writer, mut reader) = tokio::io::duplex(2 * expected.len());
        for fields in commands {
            let args: Vec<_> = fields.into_iter().map(str::to_owned).collect();
            send(&mut writer, &args, &mut storage).await.unwrap();
            assert_eq!(storage.as_ptr(), original);
        }
        drop(writer);
        let mut received = Vec::new();
        reader.read_to_end(&mut received).await.unwrap();
        assert_eq!(received, expected);
    }

    #[tokio::test]
    async fn complete_directory_pairs_need_no_payload_scratch_and_stop_at_the_next_reply() {
        let peer = PeerId("x".repeat(999));
        let d = FixedDiscovery::new(vec![peer.clone()], 1).unwrap();
        let mut directory = Directory::new(d);
        directory.reply_bytes = Vec::with_capacity(16);
        let original_capacity = directory.reply_bytes.capacity();
        let wire = format!("*2\r\n$999\r\n{0}\r\n$999\r\n{0}\r\n:9\r\n", peer.0);
        let mut stream = wire.as_bytes();
        let answer = directory_reply(&mut stream, wire.len() - 4, &mut directory)
            .await
            .unwrap();
        assert!(matches!(answer, Reply::Holders(p) if p == [peer]));
        assert_eq!(stream, b":9\r\n");
        assert_eq!(directory.reply_bytes.capacity(), original_capacity);
    }

    #[tokio::test]
    async fn directory_pairs_survive_every_buffer_boundary_and_noncanonical_lengths() {
        let peer = PeerId("a\0β".into());
        let d = FixedDiscovery::new(vec![peer.clone(), PeerId("b".into())], 1).unwrap();
        let mut directory = Directory::new(d);
        for wire in [
            "*4\r\n$4\r\na\0β\r\n$4\r\na\0β\r\n$-1\r\n$1\r\nb\r\n+OK\r\n",
            "*4\r\n$+4\r\na\0β\r\n$004\r\na\0β\r\n$-01\r\n$1\r\nb\r\n+OK\r\n",
        ] {
            for capacity in 1..=wire.len() {
                let mut stream = BufReader::with_capacity(capacity, wire.as_bytes());
                let answer = directory_reply(&mut stream, wire.len() - 5, &mut directory)
                    .await
                    .unwrap();
                assert!(
                    matches!(answer, Reply::Holders(p) if p.as_slice() == std::slice::from_ref(&peer))
                );
                assert!(
                    matches!(reply(&mut stream, 5).await.unwrap(), Reply::Text(text) if text == "OK")
                );
            }
        }
    }

    #[tokio::test]
    async fn lookup_checks_the_entire_array_and_preserves_the_next_reply() {
        let d = FixedDiscovery::new(vec![PeerId("a".into()), PeerId("b".into())], 1).unwrap();
        let wire = b"*4\r\n$1\r\na\r\n$1\r\na\r\n$-1\r\n$1\r\nb\r\n+OK\r\n";
        let budget = wire.len() - 5;
        let mut directory = Directory::new(d);
        for capacity in [1, 64] {
            let mut stream = BufReader::with_capacity(capacity, wire.as_slice());
            let answer = directory_reply(&mut stream, budget, &mut directory)
                .await
                .unwrap();
            assert!(matches!(answer, Reply::Holders(p) if p == [PeerId("a".into())]));
            assert!(
                matches!(reply(&mut stream, 5).await.unwrap(), Reply::Text(text) if text == "OK")
            );
        }
        assert!(
            directory_reply(&mut wire.as_slice(), budget - 1, &mut directory)
                .await
                .is_err()
        );
        for mut invalid in [
            b"*2\r\n$1\r\na\r\n$1\r\na\r\n".as_slice(),
            b"*4\r\n$1\r\na\r\n$1\r\na\r\n$-1\r\n$1\r\nb\r",
            b"*4\r\n$1\r\na\r\n$1\r\na\r\n$-1\r\n$1\r\nb!!",
            b"*4\r\n$1\r\na\r\n$1\r\na\r\n+b\r\n+b\r\n",
            b"*4\r\n$1\r\na\r\n$1\r\na\r\n$-1\r\n:1\r\n",
            b"*4\r\n$1\r\na\r\n$1\r\na\r\n$-1\r\n$1\r\n\xff\r\n",
        ] {
            assert!(
                directory_reply(&mut invalid, 1024, &mut directory)
                    .await
                    .is_err()
            );
        }
    }

    #[tokio::test]
    async fn lookup_reuses_only_small_completed_reply_buffers() {
        let d = FixedDiscovery::new(vec![PeerId("a".into()), PeerId("b".into())], 1024).unwrap();
        let mut directory = Directory::new(d);
        let nil = b"*4\r\n$-1\r\n$-1\r\n$-1\r\n$-1\r\n";
        directory.reply_bytes = Vec::with_capacity(128);
        let scratch = directory.reply_bytes.as_ptr();
        let answer = directory_reply(&mut nil.as_slice(), nil.len(), &mut directory)
            .await
            .unwrap();
        assert!(matches!(answer, Reply::Holders(p) if p.is_empty()));
        assert!(directory.reply_bytes.is_empty());
        assert_eq!(directory.reply_bytes.as_ptr(), scratch);

        let large = format!(
            "*4\r\n$4096\r\n{}\r\n$-1\r\n$-1\r\n$-1\r\n",
            "x".repeat(4096)
        );
        directory_reply(&mut large.as_bytes(), large.len(), &mut directory)
            .await
            .unwrap();
        assert_eq!(directory.reply_bytes.capacity(), 0);

        // Drop a pending read with a partial bulk value. The next lookup must
        // start with no retained partial response, even after cancellation.
        let (mut writer, reader) = tokio::io::duplex(64);
        writer.write_all(b"*4\r\n$4096\r\nx").await.unwrap();
        let mut reader = BufReader::new(reader);
        directory.reply_bytes = Vec::with_capacity(128);
        tokio::select! {
            biased;
            _ = directory_reply(&mut reader, 8192, &mut directory) => panic!("incomplete reply"),
            _ = std::future::ready(()) => {}
        }
        assert_eq!(directory.reply_bytes.capacity(), 0);
        directory_reply(&mut nil.as_slice(), nil.len(), &mut directory)
            .await
            .unwrap();
        assert!(directory.reply_bytes.capacity() > 0);
        assert!(
            directory_reply(&mut nil.as_slice(), nil.len() - 1, &mut directory)
                .await
                .is_err()
        );
        assert_eq!(directory.reply_bytes.capacity(), 0);
    }

    #[tokio::test]
    async fn redis_empty_and_single_peer_lookups_do_not_start_an_owner() {
        for peers in [vec![], vec![PeerId("only".into())]] {
            let cfg = loopback("127.0.0.1:1".into(), Duration::from_secs(1));
            let d =
                RedisDiscovery::new(cfg, peers.clone(), 1024, DiscoveryMode::Directory).unwrap();
            let s = scope();
            let id = BlockId("block".into());
            assert_eq!(d.locate(&s, &id).await.unwrap(), peers);
            assert_eq!(d.placement(&s, &id), peers);
            assert!(d.owner.load().is_none());
        }
    }

    #[tokio::test]
    async fn directory_checks_fresh_leases_even_on_consecutive_identical_lookups() {
        timeout(Duration::from_secs(5), async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let cfg = loopback(
                listener.local_addr().unwrap().to_string(),
                Duration::from_secs(2),
            );
            let peers = (0..5).map(|n| PeerId(format!("n{n}"))).collect();
            let d = RedisDiscovery::new(cfg, peers, 2, DiscoveryMode::Directory).unwrap();
            let s = scope();
            let id = BlockId("block".into());
            let fallback = d.fallback.locate(&s, &id).await.unwrap();
            let holder = d
                .fallback
                .peers
                .iter()
                .find(|p| !fallback.contains(p))
                .unwrap()
                .clone();
            let wire = expected_lookup(&d, &s, &id);
            let server = async {
                let (mut stream, _) = listener.accept().await.unwrap();
                for live in [false, true, false] {
                    let mut request = vec![0; wire.len()];
                    stream.read_exact(&mut request).await.unwrap();
                    assert_eq!(request, wire);
                    let mut response = String::from("*10\r\n");
                    for p in &d.fallback.peers {
                        if p == &holder {
                            let value = format!("$2\r\n{}\r\n", p.0);
                            response.push_str(&value);
                            response.push_str(if live { &value } else { "$-1\r\n" });
                        } else {
                            // A different holder's value is never evidence for this peer.
                            response.push_str("$2\r\nxx\r\n$-1\r\n");
                        }
                    }
                    stream.write_all(response.as_bytes()).await.unwrap();
                }
            };
            let client = async {
                assert_eq!(d.locate(&s, &id).await.unwrap(), fallback);
                assert_eq!(
                    d.locate(&s, &id).await.unwrap(),
                    [holder.clone(), fallback[0].clone()]
                );
                assert_eq!(d.locate(&s, &id).await.unwrap(), fallback);
            };
            tokio::join!(server, client);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn redis_outage_is_bounded_trusted_fallback() {
        let peers = vec![PeerId("a".into()), PeerId("b".into())];
        let config = RedisConfig {
            address: "127.0.0.1:1".into(),
            username: None,
            password: None,
            namespace: "outage-test".into(),
            ttl: Duration::from_secs(1),
            deadline: Duration::from_millis(100),
            max_reply_bytes: 8192,
            tls: None,
        };
        let d = RedisDiscovery::new(config, peers.clone(), 2, DiscoveryMode::Directory).unwrap();
        let found = d.locate(&scope(), &BlockId("id".into())).await.unwrap();
        assert!(found.iter().all(|p| peers.contains(p)));
        assert_eq!(found.len(), 2);
    }
    #[tokio::test]
    #[ignore = "requires MOUNT_RS_CACHE_REDIS_ADDRESS pointing to an isolated Redis fixture"]
    async fn real_redis_hints_leases_expire_and_untrusted_ids_never_enter() {
        let address = std::env::var("MOUNT_RS_CACHE_REDIS_ADDRESS").expect("fixture address");
        let config = RedisConfig {
            address,
            username: None,
            password: None,
            namespace: format!("cache-test-{}", std::process::id()),
            ttl: Duration::from_millis(100),
            deadline: Duration::from_secs(1),
            max_reply_bytes: 65536,
            tls: None,
        };
        let peers = (0..5).map(|n| PeerId(format!("n{n}"))).collect::<Vec<_>>();
        let d = RedisDiscovery::new(config, peers.clone(), 2, DiscoveryMode::Directory).unwrap();
        let s = scope();
        let id = BlockId("opaque".into());
        let outside = d.fallback.locate(&s, &id).await.unwrap();
        let holder = peers.iter().find(|p| !outside.contains(p)).unwrap();
        d.heartbeat(holder).await.unwrap();
        d.advertise(&s, &id, holder).await.unwrap();
        assert_eq!(&d.locate(&s, &id).await.unwrap()[0], holder);
        d.command(vec![
            "SET".into(),
            d.key(&s, &id, holder),
            "injected".into(),
        ])
        .await
        .unwrap();
        assert!(
            d.locate(&s, &id)
                .await
                .unwrap()
                .iter()
                .all(|p| peers.contains(p))
        );
        d.advertise(&s, &id, holder).await.unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(d.locate(&s, &id).await.unwrap(), outside);
        d.withdraw(&s, &id, holder).await.unwrap();
    }
    #[tokio::test]
    #[ignore = "requires isolated MOUNT_RS_CACHE_REDIS_ADDRESS fixture"]
    async fn real_redis_tls_auth_and_certificate_validation() {
        let backend = std::env::var("MOUNT_RS_CACHE_REDIS_ADDRESS").expect("fixture address");
        let password = std::env::var("MOUNT_RS_CACHE_REDIS_PASSWORD").ok();
        let certificate = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let cert = certificate.cert.der().clone();
        let key =
            rustls::pki_types::PrivatePkcs8KeyDer::from(certificate.signing_key.serialize_der())
                .into();
        let server =
            rustls::ServerConfig::builder_with_provider(Arc::new(mount_rs_core::aws_lc_provider()))
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(vec![cert.clone()], key)
                .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let (stop, mut stopping) = tokio::sync::watch::channel(false);
        let proxy = tokio::spawn(async move {
            let mut workers = tokio::task::JoinSet::new();
            loop {
                tokio::select! {_=stopping.changed()=>break,accepted=listener.accept()=>{let (tcp,_)=accepted.unwrap();if workers.len()>=4{continue;}let acceptor=acceptor.clone();let backend=backend.clone();workers.spawn(async move{let Ok(Ok(mut tls))=timeout(Duration::from_secs(1),acceptor.accept(tcp)).await else{return;};let mut redis=TcpStream::connect(backend).await.unwrap();let _=tokio::io::copy_bidirectional(&mut tls,&mut redis).await;});},_=workers.join_next(),if !workers.is_empty()=>{}}
            }
        });
        let mut roots = rustls::RootCertStore::empty();
        roots.add(cert).unwrap();
        let cfg = RedisConfig {
            address,
            username: None,
            password,
            namespace: format!("tls-cache-test-{}", std::process::id()),
            ttl: Duration::from_millis(150),
            deadline: Duration::from_secs(1),
            max_reply_bytes: 65536,
            tls: Some(RedisTlsConfig {
                roots,
                server_name: "localhost".into(),
            }),
        };
        let peer = PeerId("trusted".into());
        let d = RedisDiscovery::new(cfg.clone(), vec![peer.clone()], 1, DiscoveryMode::Directory)
            .unwrap();
        d.heartbeat(&peer).await.unwrap();
        d.advertise(&scope(), &BlockId("id".into()), &peer)
            .await
            .unwrap();
        assert_eq!(
            d.locate(&scope(), &BlockId("id".into())).await.unwrap(),
            vec![peer.clone()]
        );
        let mut bad_ca = cfg.clone();
        bad_ca.tls.as_mut().unwrap().roots = rustls::RootCertStore::empty();
        let untrusted =
            RedisDiscovery::new(bad_ca, vec![peer.clone()], 1, DiscoveryMode::Directory).unwrap();
        assert!(untrusted.heartbeat(&peer).await.is_err());
        assert_eq!(
            untrusted
                .locate(&scope(), &BlockId("id".into()))
                .await
                .unwrap(),
            vec![peer.clone()]
        );
        if cfg.password.is_some() {
            let mut bad_auth = cfg;
            bad_auth.password = Some("wrong-fixture-password".into());
            let rejected =
                RedisDiscovery::new(bad_auth, vec![peer.clone()], 1, DiscoveryMode::Directory)
                    .unwrap();
            assert!(rejected.heartbeat(&peer).await.is_err());
        }
        let _ = stop.send(true);
        proxy.await.unwrap();
    }
}
