//! Trusted branch worker for an already authenticated coordinator connection.
//!
//! Dedicate one connection to each branch. The coordinator grants the lease
//! and owns the revision history. This worker holds one copy-on-write base and
//! transmits only deltas after its first read. An ambiguous response requires
//! a fresh connection, lease and load. No write is replayed automatically.

use std::{
    io::{BufReader, Read},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant, SystemTime},
};

use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::STANDARD};
use mount_rs_core::turn_gate::TurnLock;
use mount_rs_core::{
    ErrorCode, FsError, Result,
    storage::{
        BlockFlushTarget, BlockId, BlockInput, BlockStore, ConcurrentBackingId, FencedBlockFlush,
        FencedMetadataFlush, LoadedMetadata, MetadataStore, Namespace, SharedBlockWriter,
        WriterLease,
    },
};
use mount_rs_remote_protocol::{
    Operation, OperationName, branch_delta,
    worker::{
        BARRIER_BATCH_VERSION, JSON_DELTA_VERSION, Lease, MAX_BATCH, MAX_BLOCK_BYTES,
        MAX_METADATA_BYTES, MAX_PAGED_SNAPSHOT_BYTES, MAX_TTL_MS, PART_BYTES,
        PUBLISH_FLUSH_VERSION, WORKER_VERSION, WorkerReply as Reply, WorkerRequest as Request,
    },
};
use sha2::{Digest, Sha256};

use crate::{connection::RemoteConnection, driver::fs_error};

/// A branch-scoped metadata store and immutable block provider. Keep these
/// credentials on the storage server and expose only the resulting filesystem
/// to mounted clients. A repository cache can wrap a clone of the block side.
#[derive(Clone)]
pub struct RemoteWorker(Arc<WorkerInner>);

/// Progress acknowledged by the coordinator for this worker session.
/// A sample from a live session is informational, not a durability barrier.
#[derive(Debug, serde::Serialize)]
pub struct WorkerPosition<'a> {
    pub repository: &'a str,
    pub branch_id: u64,
    pub branch: &'a str,
    pub revision: u64,
    pub fence: u64,
}

/// Per-connection activity. Request counts include unsuccessful attempts.
/// Bytes count verified payloads before base64 and transport framing. No
/// paths, credentials, block digests or lease tokens are recorded.
#[derive(Default, serde::Serialize)]
pub struct WorkerMetrics {
    requests: AtomicU64,
    renewals: AtomicU64,
    confirmed_renewals: AtomicU64,
    flushes: AtomicU64,
    publications: AtomicU64,
    delta_bytes: AtomicU64,
    snapshot_bytes: AtomicU64,
    blocks_read: AtomicU64,
    bytes_read: AtomicU64,
    blocks_written: AtomicU64,
    bytes_written: AtomicU64,
}

struct WorkerInner {
    connection: Arc<RemoteConnection>,
    drive: String,
    repository: String,
    name: String,
    branch_id: u64,
    authority: ConcurrentBackingId,
    protocol_version: u32,
    metrics: WorkerMetrics,
    acknowledged_revision: AtomicU64,
    // One transfer cursor and one published base per writer. Independent
    // block requests, including cache misses, never wait for this turn.
    metadata: TurnLock<Metadata>,
}

#[derive(Default)]
struct Metadata {
    lease: Option<WriterLease>,
    last_fence: u64,
    revision: u64,
    base: Option<Namespace>,
    legacy_snapshot: bool,
}

struct SnapshotPages {
    incoming: tokio::sync::mpsc::Receiver<Vec<u8>>,
    current: std::io::Cursor<Vec<u8>>,
}

impl Read for SnapshotPages {
    fn read(&mut self, output: &mut [u8]) -> std::io::Result<usize> {
        if output.is_empty() {
            return Ok(0);
        }
        loop {
            let n = self.current.read(output)?;
            if n != 0 {
                return Ok(n);
            }
            let Some(bytes) = self.incoming.blocking_recv() else {
                return Ok(0);
            };
            self.current = std::io::Cursor::new(bytes);
        }
    }
}

impl Metadata {
    fn require(&self, lease: &WriterLease) -> Result<()> {
        if self.lease.as_ref() == Some(lease) {
            Ok(())
        } else {
            Err(FsError::new(ErrorCode::Estale))
        }
    }
}

fn ttl_ms(ttl: Duration) -> Result<u64> {
    u64::try_from(ttl.as_millis())
        .ok()
        .filter(|ms| (1..=MAX_TTL_MS).contains(ms))
        .ok_or_else(|| FsError::new(ErrorCode::Einval))
}

fn digest(bytes: &[u8]) -> String {
    format!("b{:x}", Sha256::digest(bytes))
}

fn valid_id(id: &str) -> bool {
    id.len() == 65
        && id.starts_with('b')
        && id.as_bytes()[1..]
            .iter()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(c))
}

impl RemoteWorker {
    /// Bind to an exact operator-provisioned repository, immutable backing and
    /// branch incarnation. A remote name alone never chooses the authority.
    pub async fn connect(
        connection: Arc<RemoteConnection>,
        drive: String,
        repository: &str,
        name: &str,
        branch_id: u64,
        authority: ConcurrentBackingId,
    ) -> Result<Self> {
        if drive.is_empty()
            || drive.len() > mount_rs_remote_protocol::binary::MAX_DRIVE_ID_BYTES
            || repository.is_empty()
            || repository.len() > 256
            || name.is_empty()
            || name.len() > 128
            || branch_id == 0
        {
            return Err(FsError::new(ErrorCode::Einval));
        }
        let mut worker = Self(Arc::new(WorkerInner {
            connection,
            drive,
            repository: repository.to_owned(),
            name: name.to_owned(),
            branch_id,
            authority,
            protocol_version: WORKER_VERSION,
            metrics: WorkerMetrics::default(),
            acknowledged_revision: AtomicU64::new(0),
            metadata: TurnLock::default(),
        }));
        for version in [
            JSON_DELTA_VERSION,
            PUBLISH_FLUSH_VERSION,
            BARRIER_BATCH_VERSION,
            WORKER_VERSION,
        ] {
            match worker.describe_backing(version).await {
                Ok(()) => {
                    Arc::get_mut(&mut worker.0)
                        .expect("unshared worker during protocol negotiation")
                        .protocol_version = version;
                    break;
                }
                Err(error) if error.is(ErrorCode::Enotsup) && version != WORKER_VERSION => {}
                Err(error) => return Err(error),
            }
        }
        Ok(worker)
    }

    async fn describe_backing(&self, requested_version: u32) -> Result<()> {
        match self
            .request(Request::Describe {
                version: requested_version,
            })
            .await?
        {
            Reply::Description {
                version,
                repository,
                authority,
                branch_id,
                name,
            } if version == requested_version
                && repository == self.0.repository
                && authority == self.0.authority.to_hex()
                && branch_id == self.0.branch_id
                && name == self.0.name =>
            {
                Ok(())
            }
            Reply::Description { .. } => {
                self.0.connection.close();
                Err(FsError::new(ErrorCode::Estale).with_syscall("branch worker binding"))
            }
            _ => Err(self.invalid_reply()),
        }
    }

    pub fn metrics(&self) -> &WorkerMetrics {
        &self.0.metrics
    }

    /// Last revision acknowledged by the coordinator, even during an RPC.
    pub fn acknowledged_revision(&self) -> Option<u64> {
        let revision = self.0.acknowledged_revision.load(Relaxed);
        (revision != 0).then_some(revision)
    }

    /// Return the last known coordinator position after the lease is released.
    /// Only a caller that drained the filesystem can use it as a drain receipt.
    pub fn released_position(&self) -> Option<WorkerPosition<'_>> {
        let state = self.0.metadata.try_lock()?;
        (state.lease.is_none() && state.revision != 0 && state.last_fence != 0).then_some(
            WorkerPosition {
                repository: &self.0.repository,
                branch_id: self.0.branch_id,
                branch: &self.0.name,
                revision: state.revision,
                fence: state.last_fence,
            },
        )
    }

    fn invalid_reply(&self) -> FsError {
        // Reject malformed successful replies just as we reject a lost reply.
        // The coordinator may already have advanced the revision or lease.
        self.0.connection.close();
        FsError::new(ErrorCode::Eproto).with_syscall("branch worker reply")
    }

    async fn request(&self, request: Request) -> Result<Reply> {
        self.metrics().requests.fetch_add(1, Relaxed);
        match &request {
            Request::Renew { .. } => {
                self.metrics().renewals.fetch_add(1, Relaxed);
            }
            Request::Flush | Request::FlushCurrent { .. } => {
                self.metrics().flushes.fetch_add(1, Relaxed);
            }
            _ => {}
        }
        let operation = Operation {
            name: OperationName::BranchWorker,
            body: serde_json::to_value(request).map_err(mount_rs_core::backend_error)?,
        };
        let value = self
            .0
            .connection
            .request(&self.0.drive, operation)
            .await
            .map_err(fs_error)?;
        serde_json::from_value(value).map_err(|_| self.invalid_reply())
    }

    async fn done(&self, request: Request) -> Result<()> {
        match self.request(request).await? {
            Reply::Done => Ok(()),
            _ => Err(self.invalid_reply()),
        }
    }

    async fn grant(&self, ttl: Duration, make: impl FnOnce(u64) -> Request) -> Result<Lease> {
        let ttl_ms = ttl_ms(ttl)?;
        let request = make(ttl_ms);
        // Expiry is in coordinator time. A delayed grant can have expired by
        // the time it arrives, even on an otherwise healthy connection.
        // Include suspend in the budget on hosts where Instant excludes it.
        let started = Instant::now();
        let wall = SystemTime::now();
        let Reply::Granted { lease } = self.request(request).await? else {
            return Err(self.invalid_reply());
        };
        let ttl = Duration::from_millis(ttl_ms);
        if started.elapsed() >= ttl || !wall.elapsed().is_ok_and(|elapsed| elapsed < ttl) {
            self.0.connection.close();
            return Err(FsError::new(ErrorCode::Estale).with_syscall("branch lease response"));
        }
        Ok(lease)
    }

    async fn fetch(&self, known: Option<u64>) -> Result<Option<LoadedMetadata>> {
        let mut state = self.0.metadata.lock().await;
        if state.lease.is_none() {
            return Err(FsError::new(ErrorCode::Estale));
        }
        let known = known.filter(|r| state.base.is_some() && *r == state.revision);
        if !state.legacy_snapshot {
            match self.request(Request::LoadPaged { known }).await {
                Ok(Reply::Unchanged { revision }) if known == Some(revision) => return Ok(None),
                Ok(reply) => {
                    let (revision, namespace, total) =
                        self.fetch_pages(reply, state.revision).await?;
                    return self
                        .install_snapshot(&mut state, revision, namespace, total)
                        .await
                        .map(Some);
                }
                // Version-one coordinators reject an unknown worker request.
                Err(error) if error.is(ErrorCode::Einval) || error.is(ErrorCode::Enotsup) => {
                    state.legacy_snapshot = true;
                }
                Err(error) => return Err(error),
            }
        }
        let mut reply = self.request(Request::Load { known }).await?;
        let (revision, total) = match reply {
            Reply::Unchanged { revision } if known == Some(revision) => return Ok(None),
            Reply::Metadata {
                revision, total, ..
            } if revision > 0
                && revision >= state.revision
                && (1..=MAX_METADATA_BYTES).contains(&total) =>
            {
                (revision, total)
            }
            _ => return Err(self.invalid_reply()),
        };
        let mut bytes = vec![0; total];
        let mut next = 0;
        loop {
            let Reply::Metadata {
                revision: part,
                offset,
                total: size,
                data,
            } = reply
            else {
                return Err(self.invalid_reply());
            };
            if part != revision || offset != next || size != total {
                return Err(self.invalid_reply());
            }
            let end = total.min(next + PART_BYTES);
            let count = STANDARD
                .decode_slice(data, &mut bytes[next..end])
                .map_err(|_| self.invalid_reply())?;
            if count == 0 {
                return Err(self.invalid_reply());
            }
            next += count;
            if next == total {
                break;
            }
            reply = self
                .request(Request::Continue {
                    revision,
                    offset: next,
                })
                .await?;
        }
        let namespace: Namespace =
            serde_json::from_slice(&bytes).map_err(|_| self.invalid_reply())?;
        self.install_snapshot(&mut state, revision, namespace, total)
            .await
            .map(Some)
    }

    async fn fetch_pages(
        &self,
        mut reply: Reply,
        minimum_revision: u64,
    ) -> Result<(u64, Namespace, usize)> {
        let Reply::MetadataPage { revision, .. } = &reply else {
            return Err(self.invalid_reply());
        };
        let revision = *revision;
        if revision == 0 || revision < minimum_revision {
            return Err(self.invalid_reply());
        }
        let (pages, incoming) = tokio::sync::mpsc::channel(1);
        let parser = tokio::task::spawn_blocking(move || {
            serde_json::from_reader::<_, Namespace>(BufReader::with_capacity(
                64 * 1024,
                SnapshotPages {
                    incoming,
                    current: std::io::Cursor::default(),
                },
            ))
        });
        let mut next = 0_usize;
        loop {
            let Reply::MetadataPage {
                revision: part,
                offset,
                done,
                data,
            } = reply
            else {
                return Err(self.invalid_reply());
            };
            if part != revision || offset != next || data.len() > PART_BYTES.div_ceil(3) * 4 {
                return Err(self.invalid_reply());
            }
            let decoded = STANDARD.decode(data).map_err(|_| self.invalid_reply())?;
            if decoded.len() > PART_BYTES || (!done && decoded.len() != PART_BYTES) {
                return Err(self.invalid_reply());
            }
            next += decoded.len();
            if next > MAX_PAGED_SNAPSHOT_BYTES || (done && next == 0) {
                return Err(self.invalid_reply());
            }
            pages
                .send(decoded)
                .await
                .map_err(|_| self.invalid_reply())?;
            if done {
                break;
            }
            reply = self
                .request(Request::ContinuePaged {
                    revision,
                    offset: next,
                })
                .await?;
        }
        drop(pages);
        let namespace = parser
            .await
            .map_err(|_| self.invalid_reply())?
            .map_err(|_| self.invalid_reply())?;
        Ok((revision, namespace, next))
    }

    async fn install_snapshot(
        &self,
        state: &mut Metadata,
        revision: u64,
        namespace: Namespace,
        total: usize,
    ) -> Result<LoadedMetadata> {
        let namespace = tokio::task::spawn_blocking(move || {
            namespace.validate()?;
            Ok::<_, FsError>(namespace)
        })
        .await
        .map_err(|_| self.invalid_reply())?
        .inspect_err(|_| self.0.connection.close())?;
        self.metrics()
            .snapshot_bytes
            .fetch_add(total as u64, Relaxed);
        state.revision = revision;
        state.base = Some(namespace.clone());
        self.0.acknowledged_revision.store(revision, Relaxed);
        Ok(LoadedMetadata {
            revision,
            namespace: Some(namespace),
        })
    }

    async fn send_delta(
        &self,
        expected: u64,
        lease: &WriterLease,
        delta: &[u8],
        flush_blocks: bool,
    ) -> Result<u64> {
        let total = delta.len();
        if total > MAX_METADATA_BYTES {
            return Err(FsError::new(ErrorCode::Efbig));
        }
        let mut offset = 0;
        for part in delta.chunks(PART_BYTES) {
            let next = offset + part.len();
            let request = if self.0.protocol_version >= JSON_DELTA_VERSION
                && part.len() == total
                && total >= 16 * 1024
            {
                // JSON is already the delta codec. Keep the streaming
                // format for multipart transfers and legacy workers.
                let data = std::str::from_utf8(part).map_err(mount_rs_core::backend_error)?;
                Request::PublishJson {
                    expected,
                    lease: lease.into(),
                    data: data.to_owned(),
                    flush_blocks,
                }
            } else {
                Request::Publish {
                    expected,
                    lease: lease.into(),
                    offset,
                    total,
                    data: STANDARD.encode(part),
                    flush_blocks: flush_blocks && next == total,
                }
            };
            let reply = self.request(request).await?;
            match reply {
                Reply::Accepted { offset: ack } if next < total && ack == next => offset = next,
                Reply::Published { revision } if next == total && revision > expected => {
                    self.metrics().publications.fetch_add(1, Relaxed);
                    self.metrics().delta_bytes.fetch_add(total as u64, Relaxed);
                    return Ok(revision);
                }
                _ => return Err(self.invalid_reply()),
            }
        }
        Err(self.invalid_reply())
    }
}

#[async_trait]
impl FencedMetadataFlush for RemoteWorker {
    fn confirms_flush(&self, completed: &FencedBlockFlush, lease: &WriterLease) -> bool {
        completed.target.matches(self.0.as_ref()) && &completed.lease == lease
    }

    async fn flush_if_current(&self, lease: Arc<WriterLease>) -> Result<bool> {
        let state = self.0.metadata.lock().await;
        if state.lease.as_ref() != Some(lease.as_ref()) {
            return Ok(false);
        }
        match self
            .done(Request::FlushCurrent {
                lease: lease.as_ref().into(),
                authority: None,
            })
            .await
        {
            Ok(()) => Ok(true),
            Err(e) if e.is(ErrorCode::Estale) => Ok(false),
            Err(e) => Err(e),
        }
    }

    async fn flush_pair_if_current(
        &self,
        lease: Arc<WriterLease>,
        blocks: BlockFlushTarget,
    ) -> Result<bool> {
        // Even another open on the same branch owns a distinct transport.
        // Only this exact session can combine its two barriers in one RPC.
        if !blocks.matches(self.0.as_ref()) {
            return Ok(false);
        }
        self.flush_if_current(lease).await
    }
}

#[async_trait]
impl MetadataStore for RemoteWorker {
    fn fenced_flush(&self) -> Option<&dyn FencedMetadataFlush> {
        Some(self)
    }

    fn durable(&self) -> bool {
        true
    }

    fn publish_includes_flush_barrier(&self) -> bool {
        true
    }

    async fn load(&self) -> Result<LoadedMetadata> {
        self.fetch(None).await?.ok_or_else(|| self.invalid_reply())
    }

    async fn load_if_changed(&self, known: u64) -> Result<Option<LoadedMetadata>> {
        self.fetch(Some(known)).await
    }

    async fn acquire_writer(&self, owner: &str, ttl: Duration) -> Result<WriterLease> {
        if owner.is_empty() || owner.len() > 256 || owner.chars().any(char::is_control) {
            return Err(FsError::new(ErrorCode::Einval));
        }
        let mut state = self.0.metadata.lock().await;
        let lease = self
            .grant(ttl, |ttl_ms| Request::Acquire {
                owner: owner.to_owned(),
                ttl_ms,
            })
            .await?;
        // The coordinator determines expiry. A client's wall clock can differ.
        if lease.owner != owner || lease.fence <= state.last_fence || lease.expires_at_ms == 0 {
            return Err(self.invalid_reply());
        }
        let lease = WriterLease::from(lease);
        state.last_fence = lease.fence;
        state.lease = Some(lease.clone());
        state.base = None;
        Ok(lease)
    }

    async fn renew_writer(&self, lease: &WriterLease, ttl: Duration) -> Result<WriterLease> {
        let mut state = self.0.metadata.lock().await;
        state.require(lease)?;
        let renewed = self
            .grant(ttl, |ttl_ms| Request::Renew {
                lease: Lease::from(lease),
                ttl_ms,
            })
            .await?;
        if renewed.owner != lease.owner
            || renewed.fence != lease.fence
            || renewed.expires_at_ms == 0
        {
            return Err(self.invalid_reply());
        }
        let renewed = WriterLease::from(renewed);
        state.lease = Some(renewed.clone());
        self.metrics().confirmed_renewals.fetch_add(1, Relaxed);
        Ok(renewed)
    }

    async fn release_writer(&self, lease: &WriterLease) -> Result<()> {
        let mut state = self.0.metadata.lock().await;
        state.require(lease)?;
        self.done(Request::Release {
            lease: lease.into(),
        })
        .await?;
        state.lease = None;
        state.base = None;
        Ok(())
    }

    fn flushes_blocks_during_publish(&self, target: &BlockFlushTarget) -> bool {
        self.0.protocol_version >= PUBLISH_FLUSH_VERSION && target.matches(self.0.as_ref())
    }

    async fn publish(
        &self,
        expected: u64,
        lease: &WriterLease,
        namespace: Namespace,
    ) -> Result<u64> {
        self.publish_namespace(expected, lease, namespace, false)
            .await
    }

    async fn publish_with_block_flush(
        &self,
        expected: u64,
        lease: &WriterLease,
        namespace: Namespace,
    ) -> Result<u64> {
        if self.0.protocol_version < PUBLISH_FLUSH_VERSION {
            return Err(FsError::enotsup("combined block flush and publication"));
        }
        self.publish_namespace(expected, lease, namespace, true)
            .await
    }

    async fn flush(&self) -> Result<()> {
        self.done(Request::Flush).await
    }
}

#[async_trait]
impl BlockStore for RemoteWorker {
    fn publish_flush_target(&self) -> Option<BlockFlushTarget> {
        (self.0.protocol_version >= PUBLISH_FLUSH_VERSION)
            .then(|| BlockFlushTarget::new(self.0.clone()))
    }

    async fn flush_for_commit(
        &self,
        expected: Option<ConcurrentBackingId>,
    ) -> Result<Option<FencedBlockFlush>> {
        if expected.is_some_and(|id| id != self.0.authority) {
            return Err(FsError::new(ErrorCode::Estale));
        }
        // Keep the token stable for this request. If a renewal wins before
        // the filesystem consumes the completion, it will validate again.
        let state = self.0.metadata.lock().await;
        let lease = state
            .lease
            .as_ref()
            .ok_or_else(|| FsError::new(ErrorCode::Estale))?;
        self.done(Request::FlushCurrent {
            lease: lease.into(),
            authority: expected.map(|id| id.to_hex()),
        })
        .await?;
        Ok(Some(FencedBlockFlush {
            target: BlockFlushTarget::new(self.0.clone()),
            lease: lease.clone(),
        }))
    }

    fn flush_target(&self) -> Option<BlockFlushTarget> {
        Some(BlockFlushTarget::new(self.0.clone()))
    }

    fn durable(&self) -> bool {
        true
    }

    fn put_includes_flush_barrier(&self) -> bool {
        true
    }

    fn uses_sha256_block_ids(&self) -> bool {
        true
    }

    fn shared_writer(&self) -> Option<&dyn SharedBlockWriter> {
        Some(self)
    }

    async fn prepare_concurrent_backing(&self) -> Result<ConcurrentBackingId> {
        let authority = self.0.authority;
        self.verify_concurrent_backing(authority).await?;
        Ok(authority)
    }

    async fn verify_concurrent_backing(&self, expected: ConcurrentBackingId) -> Result<()> {
        if expected != self.0.authority {
            return Err(FsError::new(ErrorCode::Estale));
        }
        self.describe_backing(self.0.protocol_version).await
    }

    async fn put(&self, bytes: &[u8]) -> Result<BlockId> {
        let mut ids = self
            .upload(&[BlockInput::Borrowed(bytes)], None, false)
            .await?;
        ids.pop().ok_or_else(|| self.invalid_reply())
    }

    async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
        if !valid_id(&id.0) {
            return Err(FsError::new(ErrorCode::Einval));
        }
        let reply = self.request(Request::Get { id: id.0.clone() }).await?;
        let Reply::Block { data } = reply else {
            return Err(self.invalid_reply());
        };
        if data.len() > MAX_BLOCK_BYTES.div_ceil(3) * 4 {
            return Err(self.invalid_reply());
        }
        let bytes = STANDARD.decode(data).map_err(|_| self.invalid_reply())?;
        if bytes.len() > MAX_BLOCK_BYTES || digest(&bytes) != id.0 {
            return Err(self.invalid_reply());
        }
        self.metrics().blocks_read.fetch_add(1, Relaxed);
        self.metrics()
            .bytes_read
            .fetch_add(bytes.len() as u64, Relaxed);
        Ok(bytes)
    }

    async fn get_for_migration(&self, id: &BlockId) -> Result<Vec<u8>> {
        self.get(id).await
    }

    async fn flush(&self) -> Result<()> {
        self.done(Request::Flush).await
    }

    async fn delete(&self, _: &BlockId) -> Result<()> {
        Err(FsError::enotsup("remote block deletion"))
    }
}

impl RemoteWorker {
    async fn publish_namespace(
        &self,
        expected: u64,
        lease: &WriterLease,
        namespace: Namespace,
        flush_blocks: bool,
    ) -> Result<u64> {
        let mut state = self.0.metadata.lock().await;
        state.require(lease)?;
        let base = state
            .base
            .as_ref()
            .ok_or_else(|| FsError::new(ErrorCode::Estale))?;
        if state.revision != expected {
            return Err(FsError::new(ErrorCode::Eagain));
        }
        let delta = branch_delta::encode(base, &namespace)?;
        let revision = self
            .send_delta(expected, lease, &delta, flush_blocks)
            .await?;
        state.revision = revision;
        state.base = Some(namespace);
        self.0.acknowledged_revision.store(revision, Relaxed);
        Ok(revision)
    }

    async fn upload(
        &self,
        mut parts: &[BlockInput<'_>],
        expected: Option<ConcurrentBackingId>,
        barrier: bool,
    ) -> Result<Vec<BlockId>> {
        if expected.is_some_and(|id| id != self.0.authority) {
            return Err(FsError::new(ErrorCode::Estale));
        }
        if parts.iter().any(|p| p.as_ref().len() > MAX_BLOCK_BYTES) {
            return Err(FsError::new(ErrorCode::Efbig));
        }
        let mut result = Vec::with_capacity(parts.len());
        while !parts.is_empty() {
            let mut remaining = MAX_BLOCK_BYTES;
            let mut blocks = Vec::with_capacity(parts.len().min(MAX_BATCH));
            for part in parts.iter().take(MAX_BATCH) {
                let bytes = part.as_ref();
                if bytes.len() > remaining {
                    break;
                }
                blocks.push(STANDARD.encode(bytes));
                remaining -= bytes.len();
            }
            let (submitted, rest) = parts.split_at(blocks.len());
            let Reply::Stored { ids } = self
                .request(Request::Put {
                    blocks,
                    authority: expected.map(|id| id.to_hex()),
                    barrier: barrier && self.0.protocol_version >= BARRIER_BATCH_VERSION,
                })
                .await?
            else {
                return Err(self.invalid_reply());
            };
            if ids.len() != submitted.len() {
                return Err(self.invalid_reply());
            }
            for (id, part) in ids.into_iter().zip(submitted) {
                if digest(part.as_ref()) != id {
                    return Err(self.invalid_reply());
                }
                result.push(BlockId(id));
            }
            self.metrics()
                .blocks_written
                .fetch_add(submitted.len() as u64, Relaxed);
            self.metrics()
                .bytes_written
                .fetch_add((MAX_BLOCK_BYTES - remaining) as u64, Relaxed);
            parts = rest;
        }
        Ok(result)
    }
}

#[async_trait]
impl SharedBlockWriter for RemoteWorker {
    fn accepts_batches(&self) -> bool {
        true
    }

    async fn put_shared(&self, bytes: &Arc<Vec<u8>>) -> Result<BlockId> {
        self.put(bytes).await
    }

    async fn try_put_batch(&self, parts: &[BlockInput<'_>]) -> Result<Option<Vec<BlockId>>> {
        self.upload(parts, None, false).await.map(Some)
    }

    async fn try_put_verified_batch(
        &self,
        expected: ConcurrentBackingId,
        parts: &[BlockInput<'_>],
    ) -> Result<Option<Vec<BlockId>>> {
        self.upload(parts, Some(expected), false).await.map(Some)
    }

    async fn try_put_barrier_batch(
        &self,
        expected: Option<ConcurrentBackingId>,
        parts: &[BlockInput<'_>],
    ) -> Result<Option<Vec<BlockId>>> {
        self.upload(parts, expected, true).await.map(Some)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connection::{ClientError, Transport};
    use mount_rs_core::{
        S_IFDIR, Stats,
        chunking::{Chunker, FixedSizeChunker},
        storage::{NAMESPACE_FORMAT_VERSION, NodeData, NodeMetadata},
    };
    use mount_rs_remote_protocol::{Message, WireError};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    const TTL: Duration = Duration::from_secs(30);

    struct Fake {
        handler: Box<dyn Fn(Request) -> Option<Reply> + Send + Sync>,
        calls: AtomicUsize,
        closed: AtomicBool,
    }

    #[async_trait]
    impl Transport for Fake {
        async fn exchange(&self, message: Message) -> std::result::Result<Message, ClientError> {
            let Message::Request {
                request_id,
                drive_id,
                operation,
            } = message
            else {
                panic!("not a request");
            };
            assert_eq!(drive_id, "storage");
            assert_eq!(operation.name, OperationName::BranchWorker);
            self.calls.fetch_add(1, Ordering::SeqCst);
            let request = serde_json::from_value(operation.body).unwrap();
            let paged = matches!(request, Request::LoadPaged { .. });
            let unsupported_version = matches!(
                request,
                Request::Describe {
                    version: PUBLISH_FLUSH_VERSION | JSON_DELTA_VERSION
                }
            );
            let result = match (self.handler)(request) {
                Some(reply) => Ok(serde_json::to_value(reply).unwrap()),
                None if unsupported_version => Err(WireError {
                    code: "ENOTSUP".into(),
                }),
                None if paged => Err(WireError {
                    code: "EINVAL".into(),
                }),
                None => return Err(ClientError::Transport),
            };
            Ok(Message::Response { request_id, result })
        }

        fn close(&self) {
            self.closed.store(true, Ordering::SeqCst);
        }
    }

    fn authority() -> ConcurrentBackingId {
        ConcurrentBackingId::from_bytes([0x42; 16]).unwrap()
    }

    fn description() -> Reply {
        Reply::Description {
            version: JSON_DELTA_VERSION,
            name: "scratch".into(),
            repository: "repo".into(),
            authority: authority().to_hex(),
            branch_id: 7,
        }
    }

    fn granted(fence: u64, expires_at_ms: u64) -> Reply {
        Reply::Granted {
            lease: Lease {
                owner: "owner".into(),
                fence,
                expires_at_ms,
            },
        }
    }

    async fn connect(
        handler: impl Fn(Request) -> Option<Reply> + Send + Sync + 'static,
    ) -> (Result<RemoteWorker>, Arc<Fake>) {
        let fake = Arc::new(Fake {
            handler: Box::new(handler),
            calls: AtomicUsize::new(0),
            closed: AtomicBool::new(false),
        });
        let channel = RemoteConnection::from_transport(fake.clone());
        (
            RemoteWorker::connect(channel, "storage".into(), "repo", "scratch", 7, authority())
                .await,
            fake,
        )
    }

    async fn worker(
        handler: impl Fn(Request) -> Option<Reply> + Send + Sync + 'static,
    ) -> (RemoteWorker, Arc<Fake>) {
        let (worker, fake) = connect(move |r| match r {
            Request::Describe {
                version: JSON_DELTA_VERSION,
            } => Some(description()),
            Request::Acquire { owner, ttl_ms } => {
                assert_eq!(owner, "owner");
                assert_eq!(ttl_ms, 30_000);
                Some(granted(3, 40000))
            }
            _ => handler(r),
        })
        .await;
        (worker.unwrap(), fake)
    }

    fn namespace() -> Namespace {
        let root = NodeMetadata {
            stats: Stats {
                dev: 1,
                ino: 1,
                mode: S_IFDIR | 0o700,
                nlink: 2,
                uid: 1000,
                gid: 1000,
                rdev: 0,
                size: 0,
                blksize: 4096,
                blocks: 0,
                atime_ms: 0,
                mtime_ms: 0,
                ctime_ms: 0,
                birthtime_ms: 0,
            },
            data: NodeData::Directory {
                entries: Vec::new(),
            },
        };
        Namespace {
            format_version: NAMESPACE_FORMAT_VERSION,
            root: 1,
            next_inode: 2,
            default_uid: 1000,
            default_gid: 1000,
            umask: 0o022,
            default_chunker: FixedSizeChunker::new(4096).unwrap().config(),
            nodes: [(1, root)].into(),
        }
    }

    #[tokio::test]
    async fn binds_every_description_field_before_accepting_work() {
        for mismatch in 0..5 {
            let (result, fake) = connect(move |_| {
                let mut reply = description();
                let Reply::Description {
                    version,
                    repository,
                    authority,
                    branch_id,
                    name,
                } = &mut reply
                else {
                    unreachable!()
                };
                match mismatch {
                    0 => *version += 1,
                    1 => repository.push('2'),
                    2 => *authority = "00".repeat(16),
                    3 => *branch_id += 1,
                    _ => name.push('2'),
                }
                Some(reply)
            })
            .await;
            assert!(matches!(result, Err(e) if e.is(ErrorCode::Estale)));
            assert!(fake.closed.load(Ordering::SeqCst));
        }
    }

    #[tokio::test]
    async fn one_lease_covers_a_segmented_load_and_exact_revision_deltas() {
        let bytes = serde_json::to_vec(&namespace()).unwrap();
        let (worker, fake) = worker(move |req| {
            Some(match req {
                Request::LoadPaged { known: None } => return None,
                Request::Load { known: None } => Reply::Metadata {
                    revision: 8,
                    total: bytes.len(),
                    offset: 0,
                    data: STANDARD.encode(&bytes[..10]),
                },
                Request::Continue {
                    revision: 8,
                    offset: 10,
                } => Reply::Metadata {
                    revision: 8,
                    total: bytes.len(),
                    offset: 10,
                    data: STANDARD.encode(&bytes[10..]),
                },
                Request::Load { known: Some(8) } => Reply::Unchanged { revision: 8 },
                Request::Renew { lease, .. }
                    if lease.fence == 3 && lease.expires_at_ms == 40000 =>
                {
                    granted(3, 50000)
                }
                Request::Publish {
                    expected,
                    lease,
                    offset: 0,
                    total,
                    data,
                    flush_blocks: false,
                } => {
                    assert_eq!(lease.expires_at_ms, 50000);
                    let delta = STANDARD.decode(data).unwrap();
                    assert_eq!(delta.len(), total);
                    let mut base = namespace();
                    if expected == 10 {
                        base.next_inode = 3;
                    } else {
                        assert_eq!(expected, 8);
                    }
                    let ns = branch_delta::apply(&base, &delta).unwrap();
                    assert_eq!(ns.next_inode, base.next_inode + 1);
                    Reply::Published {
                        revision: expected + 2,
                    }
                }
                Request::Release { lease } if lease.fence == 3 && lease.expires_at_ms == 50000 => {
                    Reply::Done
                }
                _ => panic!("unexpected worker request"),
            })
        })
        .await;
        assert!(worker.load().await.unwrap_err().is(ErrorCode::Estale));
        let old = worker.acquire_writer("owner", TTL).await.unwrap();
        let mut ns = worker.load().await.unwrap().namespace.unwrap();
        assert!(worker.load_if_changed(8).await.unwrap().is_none());
        let lease = worker.clone().renew_writer(&old, TTL).await.unwrap();
        assert_eq!(worker.metrics().renewals.load(Relaxed), 1);
        assert_eq!(worker.metrics().confirmed_renewals.load(Relaxed), 1);
        assert!(
            worker
                .release_writer(&old)
                .await
                .unwrap_err()
                .is(ErrorCode::Estale)
        );
        assert!(
            worker
                .publish(7, &lease, ns.clone())
                .await
                .unwrap_err()
                .is(ErrorCode::Eagain)
        );
        for revision in [8, 10] {
            ns.next_inode += 1;
            assert_eq!(
                worker.publish(revision, &lease, ns.clone()).await.unwrap(),
                revision + 2
            );
        }
        worker.release_writer(&lease).await.unwrap();
        assert!(worker.load().await.unwrap_err().is(ErrorCode::Estale));
        assert!(!fake.closed.load(Ordering::SeqCst));
        assert_eq!(fake.calls.load(Ordering::SeqCst), 10);
    }

    #[tokio::test]
    async fn a_grant_delayed_past_its_ttl_ends_the_session() {
        for renew in [false, true] {
            let (worker, fake) = connect(move |request| match request {
                Request::Describe { .. } => Some(description()),
                Request::Acquire { .. } if renew => Some(granted(1, 5000)),
                Request::Acquire { .. } | Request::Renew { .. } => {
                    std::thread::sleep(Duration::from_millis(3));
                    Some(granted(1, u64::MAX))
                }
                _ => unreachable!(),
            })
            .await;
            let worker = worker.unwrap();
            let short = Duration::from_millis(1);
            let result = if renew {
                let lease = worker.acquire_writer("owner", TTL).await.unwrap();
                worker.renew_writer(&lease, short).await
            } else {
                worker.acquire_writer("owner", short).await
            };
            assert!(result.unwrap_err().is(ErrorCode::Estale));
            assert!(fake.closed.load(Ordering::SeqCst));
        }
    }

    #[tokio::test]
    async fn invalid_grants_and_changed_renewal_fences_are_terminal() {
        for which in 0..3 {
            let (worker, fake) = connect(move |r| match r {
                Request::Describe { .. } => Some(description()),
                _ => Some(match which {
                    0 => granted(0, 100),
                    1 => granted(1, 0),
                    _ => Reply::Granted {
                        lease: Lease {
                            owner: "other".into(),
                            fence: 1,
                            expires_at_ms: 100,
                        },
                    },
                }),
            })
            .await;
            let worker = worker.unwrap();
            for ttl in [Duration::ZERO, Duration::from_millis(MAX_TTL_MS + 1)] {
                assert!(
                    worker
                        .acquire_writer("owner", ttl)
                        .await
                        .unwrap_err()
                        .is(ErrorCode::Einval)
                );
            }
            assert!(
                worker
                    .acquire_writer("owner", TTL)
                    .await
                    .unwrap_err()
                    .is(ErrorCode::Eproto)
            );
            assert_eq!(fake.calls.load(Ordering::SeqCst), 2);
            assert!(fake.closed.load(Ordering::SeqCst));
        }
        let (worker, fake) = worker(|_| Some(granted(4, 50000))).await;
        let lease = worker.acquire_writer("owner", TTL).await.unwrap();
        assert!(
            worker
                .renew_writer(&lease, TTL)
                .await
                .unwrap_err()
                .is(ErrorCode::Eproto)
        );
        assert!(fake.closed.load(Ordering::SeqCst));
        assert_eq!(worker.metrics().renewals.load(Relaxed), 1);
        assert_eq!(worker.metrics().confirmed_renewals.load(Relaxed), 0);
    }

    #[tokio::test]
    async fn paired_sync_requires_the_exact_session_and_live_writer_token() {
        let (other, _) = worker(|_| panic!("no I/O on unrelated worker")).await;
        let (worker, fake) = worker(|r| match r {
            Request::FlushCurrent {
                lease,
                authority: None,
            } if lease.fence == 3 && lease.expires_at_ms == 40000 => Some(Reply::Done),
            _ => panic!("unexpected request"),
        })
        .await;
        let lease = Arc::new(worker.acquire_writer("owner", TTL).await.unwrap());
        let mut old = (*lease).clone();
        old.expires_at_ms -= 1;
        assert!(!worker.flush_if_current(Arc::new(old)).await.unwrap());
        assert!(
            !worker
                .flush_pair_if_current(lease.clone(), other.flush_target().unwrap())
                .await
                .unwrap()
        );
        assert!(
            worker
                .flush_pair_if_current(lease, worker.clone().flush_target().unwrap())
                .await
                .unwrap()
        );
        assert_eq!(fake.calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn a_checked_barrier_covers_only_one_session_and_one_exact_token() {
        let (other, _) = worker(|_| panic!("no I/O on unrelated worker")).await;
        let (worker, fake) = worker(|r| match r {
            Request::FlushCurrent {
                lease,
                authority: Some(id),
            } => {
                assert_eq!(id, authority().to_hex());
                assert_eq!(lease.expires_at_ms, 40000);
                Some(Reply::Done)
            }
            _ => panic!("expected a single checked barrier"),
        })
        .await;
        assert!(worker.flush_for_commit(Some(authority())).await.is_err());
        let lease = worker.acquire_writer("owner", TTL).await.unwrap();
        let wrong = ConcurrentBackingId::from_bytes([7; 16]).unwrap();
        assert!(
            matches!(worker.flush_for_commit(Some(wrong)).await, Err(e) if e.is(ErrorCode::Estale))
        );
        let completed = worker
            .flush_for_commit(Some(authority()))
            .await
            .unwrap()
            .unwrap();
        assert!(worker.confirms_flush(&completed, &lease));
        assert!(!other.confirms_flush(&completed, &lease));
        let mut renewed = lease.clone();
        renewed.expires_at_ms += 1;
        assert!(!worker.confirms_flush(&completed, &renewed));
        let mut replaced = lease;
        replaced.fence += 1;
        assert!(!worker.confirms_flush(&completed, &replaced));
        assert_eq!(fake.calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn a_missing_or_malformed_checked_barrier_reply_is_terminal() {
        for lost in [false, true] {
            let (worker, fake) = worker(move |r| {
                assert!(matches!(r, Request::FlushCurrent { .. }));
                (!lost).then_some(Reply::Unchanged { revision: 7 })
            })
            .await;
            worker.acquire_writer("owner", TTL).await.unwrap();
            assert!(worker.flush_for_commit(Some(authority())).await.is_err());
            assert!(worker.flush_for_commit(Some(authority())).await.is_err());
            assert_eq!(fake.calls.load(Ordering::SeqCst), 3);
            assert!(fake.closed.load(Ordering::SeqCst));
        }
    }

    #[tokio::test]
    async fn rejects_broken_metadata_streams_without_publishing_a_partial_base() {
        for which in 0..8 {
            let (worker, fake) = worker(move |req| {
                Some(match req {
                    Request::LoadPaged { .. } => return None,
                    Request::Load { .. } => Reply::Metadata {
                        revision: 9,
                        offset: 0,
                        total: 2,
                        data: STANDARD.encode([b'{']),
                    },
                    Request::Continue {
                        revision: 9,
                        offset: 1,
                    } => match which {
                        0 => Reply::Unchanged { revision: 9 },
                        _ => Reply::Metadata {
                            revision: if which == 1 { 10 } else { 9 },
                            offset: if which == 2 { 0 } else { 1 },
                            total: if which == 3 { 3 } else { 2 },
                            data: match which {
                                4 => STANDARD.encode(b"}}"),
                                5 => String::new(),
                                6 => "!!".into(),
                                _ => STANDARD.encode(b"}"),
                            },
                        },
                    },
                    _ => panic!("unexpected request"),
                })
            })
            .await;
            worker.acquire_writer("owner", TTL).await.unwrap();
            assert!(worker.load().await.unwrap_err().is(ErrorCode::Eproto));
            assert!(worker.0.metadata.lock().await.base.is_none());
            assert!(fake.closed.load(Ordering::SeqCst));
        }
    }

    #[tokio::test]
    async fn hydrates_paged_snapshot_and_rejects_an_incorrect_continuation() {
        for invalid in [false, true] {
            // Padding keeps this a valid namespace while forcing a full first page.
            let mut bytes = vec![b' '; PART_BYTES];
            bytes.extend(serde_json::to_vec(&namespace()).unwrap());
            let (worker, fake) = worker(move |req| {
                Some(match req {
                    Request::LoadPaged { known: None } => Reply::MetadataPage {
                        revision: 9,
                        offset: 0,
                        done: false,
                        data: STANDARD.encode(&bytes[..PART_BYTES]),
                    },
                    Request::ContinuePaged {
                        revision: 9,
                        offset: PART_BYTES,
                    } => Reply::MetadataPage {
                        revision: 9,
                        offset: if invalid { 0 } else { PART_BYTES },
                        done: true,
                        data: STANDARD.encode(&bytes[PART_BYTES..]),
                    },
                    _ => panic!("unexpected request"),
                })
            })
            .await;
            worker.acquire_writer("owner", TTL).await.unwrap();
            let result = worker.load().await;
            if invalid {
                assert!(result.unwrap_err().is(ErrorCode::Eproto));
                assert!(worker.0.metadata.lock().await.base.is_none());
                assert!(fake.closed.load(Ordering::SeqCst));
            } else {
                let loaded = result.unwrap();
                assert_eq!(loaded.revision, 9);
                assert_eq!(loaded.namespace.unwrap().nodes, namespace().nodes);
            }
        }
    }

    #[tokio::test]
    async fn segmented_publication_never_replays_a_lost_or_invalid_ack() {
        let delta = vec![9; PART_BYTES + 7];
        for which in 0..5 {
            let (worker, fake) = worker(move |req| {
                let Request::Publish {
                    expected: 10,
                    offset,
                    data,
                    total,
                    ..
                } = req
                else {
                    panic!("unexpected request");
                };
                assert_eq!(total, PART_BYTES + 7);
                if offset == 0 {
                    assert_eq!(STANDARD.decode(data).unwrap().len(), PART_BYTES);
                    return Some(match which {
                        0 => Reply::Published { revision: 12 },
                        1 => Reply::Accepted {
                            offset: PART_BYTES - 1,
                        },
                        _ => Reply::Accepted { offset: PART_BYTES },
                    });
                }
                assert_eq!(offset, PART_BYTES);
                assert_eq!(STANDARD.decode(data).unwrap(), [9; 7]);
                match which {
                    2 => None,
                    3 => Some(Reply::Published { revision: 10 }),
                    _ => Some(Reply::Published { revision: 12 }),
                }
            })
            .await;
            let lease = worker.acquire_writer("owner", TTL).await.unwrap();
            let result = worker.send_delta(10, &lease, &delta, false).await;
            if which == 4 {
                assert_eq!(result.unwrap(), 12);
            } else {
                let err = result.unwrap_err();
                assert!(err.is(if which == 2 {
                    ErrorCode::Eio
                } else {
                    ErrorCode::Eproto
                }));
                assert!(fake.closed.load(Ordering::SeqCst));
            }
            assert_eq!(
                fake.calls.load(Ordering::SeqCst),
                if which < 2 { 3 } else { 4 }
            );
        }
    }

    #[tokio::test]
    async fn combined_flush_marks_only_the_final_publish_part() {
        let (worker, fake) = worker(|request| {
            let Request::Publish {
                offset,
                total,
                flush_blocks,
                ..
            } = request
            else {
                panic!("unexpected worker request");
            };
            assert_eq!(total, PART_BYTES + 7);
            assert_eq!(flush_blocks, offset == PART_BYTES);
            Some(if flush_blocks {
                Reply::Published { revision: 11 }
            } else {
                Reply::Accepted { offset: PART_BYTES }
            })
        })
        .await;
        let lease = worker.acquire_writer("owner", TTL).await.unwrap();
        assert!(worker.flushes_blocks_during_publish(&worker.publish_flush_target().unwrap()));
        let other = BlockFlushTarget::new(Arc::new(()));
        assert!(!worker.flushes_blocks_during_publish(&other));
        assert_eq!(
            worker
                .send_delta(10, &lease, &vec![8; PART_BYTES + 7], true)
                .await
                .unwrap(),
            11
        );
        assert_eq!(fake.calls.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn one_part_json_delta_uses_negotiation_and_preserves_the_barrier() {
        for version in [JSON_DELTA_VERSION, PUBLISH_FLUSH_VERSION] {
            let data = serde_json::json!({"record": "a".repeat(20 * 1024)}).to_string();
            let wanted = data.clone();
            let (worker, fake) = connect(move |request| match request {
                Request::Describe {
                    version: advertised,
                } if advertised == version => {
                    let mut reply = description();
                    let Reply::Description {
                        version: supported, ..
                    } = &mut reply
                    else {
                        unreachable!()
                    };
                    *supported = version;
                    Some(reply)
                }
                Request::Acquire { .. } => Some(granted(3, 40000)),
                Request::PublishJson {
                    expected: 10,
                    lease,
                    data,
                    flush_blocks: true,
                } if version == JSON_DELTA_VERSION => {
                    assert_eq!(lease.fence, 3);
                    assert_eq!(data, wanted);
                    Some(Reply::Published { revision: 11 })
                }
                Request::Publish {
                    expected: 10,
                    lease,
                    offset: 0,
                    total,
                    data,
                    flush_blocks: true,
                } if version == PUBLISH_FLUSH_VERSION => {
                    assert_eq!(lease.fence, 3);
                    assert_eq!(total, wanted.len());
                    assert_eq!(STANDARD.decode(data).unwrap(), wanted.as_bytes());
                    Some(Reply::Published { revision: 11 })
                }
                _ => None,
            })
            .await;
            let worker = worker.unwrap();
            let lease = worker.acquire_writer("owner", TTL).await.unwrap();
            assert_eq!(
                worker
                    .send_delta(10, &lease, data.as_bytes(), true)
                    .await
                    .unwrap(),
                11
            );
            let describes = if version == JSON_DELTA_VERSION { 1 } else { 2 };
            assert_eq!(fake.calls.load(Ordering::SeqCst), describes + 2);
        }
    }

    #[tokio::test]
    async fn version_two_workers_keep_the_separate_block_barrier() {
        let (result, fake) = connect(|request| match request {
            Request::Describe {
                version: BARRIER_BATCH_VERSION,
            } => {
                let mut reply = description();
                let Reply::Description { version, .. } = &mut reply else {
                    unreachable!()
                };
                *version = BARRIER_BATCH_VERSION;
                Some(reply)
            }
            _ => None,
        })
        .await;
        let worker = result.unwrap();
        assert!(worker.publish_flush_target().is_none());
        assert_eq!(worker.0.protocol_version, BARRIER_BATCH_VERSION);
        assert_eq!(fake.calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn a_batch_blocking_a_barrier_keeps_its_backing_check_and_priority() {
        let (worker, _) = worker(|request| match request {
            Request::Put {
                blocks,
                authority: Some(id),
                barrier: true,
            } => {
                assert_eq!(id, authority().to_hex());
                Some(Reply::Stored {
                    ids: blocks
                        .iter()
                        .map(|bytes| digest(&STANDARD.decode(bytes).unwrap()))
                        .collect(),
                })
            }
            _ => panic!("expected a batch needed by a barrier"),
        })
        .await;
        let parts = [
            BlockInput::Borrowed(b"first"),
            BlockInput::Borrowed(b"second"),
        ];
        let ids = worker
            .try_put_barrier_batch(Some(authority()), &parts)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ids, [BlockId(digest(b"first")), BlockId(digest(b"second"))]);
    }

    #[tokio::test]
    async fn every_split_of_a_queued_batch_names_the_exact_backing() {
        let (worker, fake) = worker(|request| {
            let Request::Put {
                blocks,
                authority: Some(id),
                barrier: false,
            } = request
            else {
                panic!("unexpected request")
            };
            assert_eq!(id, authority().to_hex());
            assert!((1..=MAX_BATCH).contains(&blocks.len()));
            Some(Reply::Stored {
                ids: blocks
                    .iter()
                    .map(|bytes| digest(&STANDARD.decode(bytes).unwrap()))
                    .collect(),
            })
        })
        .await;
        let parts: Vec<_> = (0..=MAX_BATCH)
            .map(|i| BlockInput::Shared(Arc::new(i.to_le_bytes().to_vec())))
            .collect();
        let wrong = ConcurrentBackingId::from_bytes([1; 16]).unwrap();
        assert!(
            worker
                .try_put_verified_batch(wrong, &parts)
                .await
                .unwrap_err()
                .is(ErrorCode::Estale)
        );
        let ids = worker
            .try_put_verified_batch(authority(), &parts)
            .await
            .unwrap()
            .unwrap();
        assert!(
            ids.into_iter()
                .map(|id| id.0)
                .eq(parts.iter().map(|p| digest(p.as_ref())))
        );
        assert_eq!(fake.calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn batch_limits_count_and_bytes_preserving_the_id_order() {
        let (worker, fake) = worker(|r| {
            let Request::Put {
                blocks,
                authority: None,
                barrier: false,
            } = r
            else {
                panic!("unexpected request")
            };
            assert!((1..=MAX_BATCH).contains(&blocks.len()));
            let mut size = 0;
            let ids = blocks
                .into_iter()
                .map(|block| {
                    let bytes = STANDARD.decode(block).unwrap();
                    size += bytes.len();
                    digest(&bytes)
                })
                .collect();
            assert!(size <= MAX_BLOCK_BYTES);
            Some(Reply::Stored { ids })
        })
        .await;
        let large = vec![12; MAX_BLOCK_BYTES + 1];
        assert!(worker.put(&large).await.unwrap_err().is(ErrorCode::Efbig));
        let mut parts: Vec<_> = (0..=MAX_BATCH)
            .map(|i| BlockInput::Shared(Arc::new(i.to_le_bytes().to_vec())))
            .collect();
        parts.push(BlockInput::Borrowed(&large[..MAX_BLOCK_BYTES]));
        let ids = worker.try_put_batch(&parts).await.unwrap().unwrap();
        let stats = serde_json::to_value(worker.metrics()).unwrap();
        assert_eq!(stats["requests"], 4);
        assert_eq!(stats["blocks_written"], parts.len());
        assert_eq!(
            stats["bytes_written"],
            parts.iter().map(|part| part.as_ref().len()).sum::<usize>()
        );
        assert!(
            ids.into_iter()
                .map(|id| id.0)
                .eq(parts.iter().map(|p| digest(p.as_ref())))
        );
        assert_eq!(fake.calls.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn a_cache_miss_does_not_wait_for_metadata_publication() {
        let (worker, _) = worker(|req| {
            let Request::Get { id } = req else {
                panic!("unexpected request");
            };
            assert_eq!(id, digest(b"committed"));
            Some(Reply::Block {
                data: STANDARD.encode(b"committed"),
            })
        })
        .await;
        let _held = worker.0.metadata.lock().await;
        let id = BlockId(digest(b"committed"));
        let bytes = tokio::time::timeout(Duration::from_secs(1), worker.get(&id))
            .await
            .expect("block read queued behind metadata")
            .unwrap();
        assert_eq!(bytes, b"committed");
    }

    #[tokio::test]
    async fn rejects_corrupt_blocks_and_wrong_upload_receipts() {
        for which in 0..3 {
            let (worker, fake) = worker(move |_| {
                Some(match which {
                    0 => Reply::Block {
                        data: STANDARD.encode(b"wrong"),
                    },
                    1 => Reply::Stored { ids: vec![] },
                    _ => Reply::Stored {
                        ids: vec![digest(b"wrong")],
                    },
                })
            })
            .await;
            let id = BlockId(digest(b"right"));
            assert!(
                worker
                    .get(&BlockId(id.0.to_uppercase()))
                    .await
                    .unwrap_err()
                    .is(ErrorCode::Einval)
            );
            let err = if which == 0 {
                worker.get(&id).await.unwrap_err()
            } else {
                worker.put(b"right").await.unwrap_err()
            };
            assert!(err.is(ErrorCode::Eproto));
            assert!(fake.closed.load(Ordering::SeqCst));
            assert_eq!(fake.calls.load(Ordering::SeqCst), 2);
        }
    }
}
