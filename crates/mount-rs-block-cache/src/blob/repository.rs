//! Shared cache for branches of a single verified immutable block authority.
//!
//! The repository coordinator owns the full BlockStore. Hand consumers a
//! RepositoryFile for an authorized, pinned metadata view, never a raw store.
//! A hit must pass the same authorization check as a miss.
use crate::blob::{
    CacheMetrics, CacheScope, CachedBlockStore, DistributedRuntime, IntegrityPolicy, LocalCache,
};
use async_trait::async_trait;
use mount_rs_core::park_cell::ParkCell;
use mount_rs_core::{
    ErrorCode, FsError, Result,
    storage::{
        BlockExtent, BlockFlushTarget, BlockId, BlockInput, BlockRead, BlockReconcileReport,
        BlockStore, ConcurrentBackingId, FencedBlockFlush, NodeData, NodeMetadata,
        SharedBlockWriter, validate_node_kind,
    },
};
use std::{collections::BTreeSet, sync::Arc, time::Duration};
use tokio::{sync::Semaphore, task::JoinHandle};

pub(crate) const TAG: &str = "\0mount-rs-repository-v1:";
const PREFETCH_SLOTS: usize = 4;

/// The trusted repository's backing store. Clones share a single registration,
/// dirty-write barrier and prefetch budget. A branch name is never a cache key.
///
/// The scope identifies the server cluster, tenant partition, immutable
/// repository identity (in `identity.drive`) and verified physical backing.
/// The owner must supply these from trusted metadata, independent of the
/// requesting client. Do not reuse a repository identity across tenants.
#[derive(Clone)]
pub struct RepositoryCache {
    store: Arc<CachedBlockStore>,
    scope: Arc<CacheScope>,
    slots: Arc<Semaphore>,
    max_blob_bytes: usize,
}

impl RepositoryCache {
    /// Verify a previously persisted authority before admitting cache hits or
    /// registering the scope with peer services. Never provision a new ID.
    pub async fn open(
        backing: Arc<dyn BlockStore>,
        local: Arc<LocalCache>,
        scope: CacheScope,
        policy: IntegrityPolicy,
        runtime: Option<Arc<DistributedRuntime>>,
    ) -> Result<Self> {
        // A namespace journal carries one branch's lease and pending state.
        // Put each such adapter above the shared repository cache.
        if backing.namespace_writeback().is_some() {
            return Err(invalid("use a separate writeback journal per branch"));
        }
        if backing.repository_id().is_some() {
            return Err(invalid("the backing is already bound to a repository"));
        }
        let mut identity = scope.identity.clone();
        if [&identity.cluster, &identity.partition, &identity.drive]
            .iter()
            .any(|part| part.is_empty() || part.len() > 256 || part.contains('\0'))
        {
            return Err(invalid("invalid repository cache identity"));
        }
        // Policy changes must not reuse data admitted under a weaker policy.
        let encoding = match policy {
            IntegrityPolicy::Opaque => "opaque",
            IntegrityPolicy::Sha256Prefixed => "sha256-b",
            IntegrityPolicy::Sha256Colon => "sha256-colon",
            IntegrityPolicy::ObjectStoreSha256OrOpaque => "object-store",
            IntegrityPolicy::PgliteMd5 => "pglite-md5",
        };
        let digest = crate::blob::raw_digest(&[encoding.as_bytes(), identity.drive.as_bytes()]);
        identity.drive = format!("{TAG}{}", hex::encode(digest));
        let max_blob_bytes = local.max_blob_bytes();
        let mut store = CachedBlockStore::new(backing, local, identity, policy);
        if let Some(runtime) = runtime {
            store = store.with_runtime(runtime);
        }
        store.bind_repository(scope.backing).await?;
        Ok(Self {
            store: Arc::new(store),
            scope: Arc::new(scope),
            slots: Arc::new(Semaphore::new(PREFETCH_SLOTS)),
            max_blob_bytes,
        })
    }

    pub fn metrics(&self) -> Arc<CacheMetrics> {
        self.store.metrics()
    }

    fn checked(&self) -> Result<&CachedBlockStore> {
        self.store.check_repository(self.scope.backing)?;
        Ok(&self.store)
    }

    /// Issue a read-only capability for a single file at an immutable revision.
    ///
    /// The coordinator supplies the pinned node from its own trusted manifest
    /// and keeps the pin alive (for example, in the authorizer closure). The
    /// closure checks the principal, branch and revision lease at issue time,
    /// before each logical read and before each speculative block. It must
    /// return an error once the grant is revoked. The consumer cannot request
    /// arbitrary block IDs, change branches or read beyond an extent.
    pub fn file(
        &self,
        scope: &CacheScope,
        branch: &str,
        node: Arc<NodeMetadata>,
        policy: PrefetchPolicy,
        authorize: impl Fn(&CacheScope, &str, &NodeMetadata) -> Result<()> + Send + Sync + 'static,
    ) -> Result<RepositoryFile> {
        if scope != self.scope.as_ref() {
            return Err(FsError::new(ErrorCode::Exdev).with_syscall("repository cache"));
        }
        if branch.is_empty() || branch.len() > 256 || branch.contains('\0') {
            return Err(invalid("invalid branch"));
        }
        self.checked()?;
        authorize(scope, branch, &node)?;
        validate_node_kind(&node)?;
        if !matches!(node.data, NodeData::File(_)) {
            return Err(invalid("expected a regular file"));
        }
        if !(1..=1024).contains(&policy.max_blocks) || policy.window_bytes == 0 {
            return Err(invalid("invalid prefetch window"));
        }
        Ok(RepositoryFile {
            grant: Arc::new(Grant {
                cache: self.clone(),
                branch: branch.to_owned(),
                node,
                authorize: Box::new(authorize),
                policy,
            }),
            stream: ParkCell::new(Stream::default()),
        })
    }
}

fn invalid(message: &'static str) -> FsError {
    FsError::new(ErrorCode::Einval)
        .with_syscall("repository cache")
        .with_message(message)
}

#[async_trait]
impl BlockStore for RepositoryCache {
    fn repository_id(&self) -> Option<&str> {
        Some(&self.scope.identity.drive)
    }

    fn shared_writer(&self) -> Option<&dyn SharedBlockWriter> {
        self.store.repository_writer()?;
        Some(self)
    }

    fn read_batch_size(&self) -> usize {
        self.store.repository_batch_size()
    }

    async fn read_batch(&self, reads: &mut [BlockRead<'_>]) -> Result<()> {
        self.checked()?.repository_read_batch(reads).await
    }

    fn uses_sha256_block_ids(&self) -> bool {
        self.store.uses_sha256_block_ids()
    }

    fn durable(&self) -> bool {
        self.store.durable()
    }

    fn put_includes_flush_barrier(&self) -> bool {
        self.store.repository_put_barrier()
    }

    async fn prepare_concurrent_backing(&self) -> Result<ConcurrentBackingId> {
        let id = self.scope.backing;
        self.verify_concurrent_backing(id).await?;
        Ok(id)
    }

    async fn verify_concurrent_backing(&self, expected: ConcurrentBackingId) -> Result<()> {
        if expected != self.scope.backing {
            return Err(FsError::new(ErrorCode::Estale).with_syscall("repository cache"));
        }
        // A failed authority check disables all clones, including live grants.
        // Only opening a new verified instance can re-enable caching.
        self.checked()?.recheck_repository(expected).await
    }

    async fn put(&self, bytes: &[u8]) -> Result<BlockId> {
        self.checked()?.put(bytes).await
    }

    async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
        self.checked()?.get(id).await
    }

    async fn get_for_migration(&self, id: &BlockId) -> Result<Vec<u8>> {
        self.checked()?.get_for_migration(id).await
    }

    async fn read_into(&self, id: &BlockId, offset: usize, buffer: &mut [u8]) -> Result<()> {
        self.checked()?.read_into(id, offset, buffer).await
    }

    async fn flush(&self) -> Result<()> {
        self.checked()?.flush().await
    }

    fn publish_flush_target(&self) -> Option<BlockFlushTarget> {
        self.store
            .repository_publish_flush_target(self.scope.backing)
    }

    async fn flush_for_commit(
        &self,
        expected: Option<ConcurrentBackingId>,
    ) -> Result<Option<FencedBlockFlush>> {
        if expected.is_some_and(|id| id != self.scope.backing) {
            return Err(FsError::new(ErrorCode::Estale).with_syscall("repository cache"));
        }
        self.checked()?.flush_repository(expected).await
    }

    async fn delete(&self, id: &BlockId) -> Result<()> {
        self.checked()?.delete(id).await
    }

    async fn reconcile(
        &self,
        live: &BTreeSet<BlockId>,
        grace: Duration,
    ) -> Result<BlockReconcileReport> {
        self.checked()?.reconcile(live, grace).await
    }
}

#[async_trait]
impl SharedBlockWriter for RepositoryCache {
    fn overlap_replacements(&self) -> bool {
        self.store
            .repository_writer()
            .is_some_and(|writer| writer.overlap_replacements())
    }

    async fn put_shared(&self, bytes: &Arc<Vec<u8>>) -> Result<BlockId> {
        self.checked()?.repository_put_shared(bytes).await
    }

    fn accepts_batches(&self) -> bool {
        self.store
            .repository_writer()
            .is_some_and(|writer| writer.accepts_batches())
    }

    async fn try_put_batch(&self, parts: &[BlockInput<'_>]) -> Result<Option<Vec<BlockId>>> {
        self.checked()?
            .repository_put_batch(parts, None, false)
            .await
    }

    async fn try_put_verified_batch(
        &self,
        expected: ConcurrentBackingId,
        parts: &[BlockInput<'_>],
    ) -> Result<Option<Vec<BlockId>>> {
        self.put_batch(parts, Some(expected), false).await
    }

    async fn try_put_barrier_batch(
        &self,
        expected: Option<ConcurrentBackingId>,
        parts: &[BlockInput<'_>],
    ) -> Result<Option<Vec<BlockId>>> {
        self.put_batch(parts, expected, true).await
    }
}

impl RepositoryCache {
    async fn put_batch(
        &self,
        parts: &[BlockInput<'_>],
        expected: Option<ConcurrentBackingId>,
        barrier: bool,
    ) -> Result<Option<Vec<BlockId>>> {
        if expected.is_some_and(|expected| expected != self.scope.backing) {
            return Err(FsError::new(ErrorCode::Estale).with_syscall("repository cache"));
        }
        self.checked()?
            .repository_put_batch(parts, expected, barrier)
            .await
    }
}

/// Per-file policy. The logical window bounds lookahead; an immutable block
/// covering just part of the window can be larger. Blocks above the cache's
/// admission limit are skipped when their extent already proves that fact.
#[derive(Clone, Copy, Debug)]
pub struct PrefetchPolicy {
    pub window_bytes: u64,
    /// Unique blocks per window, in 1..=1024.
    pub max_blocks: usize,
    /// Trigger read-ahead after two consecutive forward reads. A seek cancels
    /// outstanding work. Explicit prefetch is available with either setting.
    pub sequential: bool,
}

impl Default for PrefetchPolicy {
    fn default() -> Self {
        Self {
            window_bytes: 4 * 1024 * 1024,
            max_blocks: 8,
            sequential: true,
        }
    }
}

/// Counts successful warm operations, including blocks already resident.
/// Use CacheMetrics to distinguish hits from actual backing requests.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PrefetchReport {
    pub blocks: usize,
    pub bytes: u64,
}

type Authorize = dyn Fn(&CacheScope, &str, &NodeMetadata) -> Result<()> + Send + Sync;

struct Grant {
    cache: RepositoryCache,
    branch: String,
    node: Arc<NodeMetadata>,
    authorize: Box<Authorize>,
    policy: PrefetchPolicy,
}

impl Grant {
    fn check(&self) -> Result<&CachedBlockStore> {
        (self.authorize)(&self.cache.scope, &self.branch, &self.node)?;
        self.cache.checked()
    }

    fn extents(&self, start: u64, end: u64) -> &[BlockExtent] {
        let NodeData::File(layout) = &self.node.data else {
            unreachable!("grant requires a validated regular file")
        };
        let extents = &layout.extents;
        let first = extents.partition_point(|e| e.file_offset + e.length <= start);
        let count = extents[first..].partition_point(|e| e.file_offset < end);
        &extents[first..first + count]
    }

    async fn prefetch(&self, start: u64, length: u64, ahead: bool) -> Result<PrefetchReport> {
        self.check()?;
        let end = start
            .saturating_add(length.min(self.policy.window_bytes))
            .min(self.node.stats.size);
        let mut report = PrefetchReport::default();
        if start >= end {
            return Ok(report);
        }
        let mut seen = BTreeSet::new();
        for e in self.extents(start, end) {
            // A partial block just served by the demand read is already hot.
            if (ahead && e.file_offset < start)
                || e.block_offset + e.length > self.cache.max_blob_bytes as u64
                || !seen.insert(&e.block)
            {
                continue;
            }
            let Some(len) = self.check()?.warm(&e.block).await? else {
                // Dirty writes may not enter the clean cache before flush.
                break;
            };
            report.blocks += 1;
            report.bytes = report.bytes.saturating_add(len as u64);
            if report.blocks == self.policy.max_blocks {
                break;
            }
        }
        Ok(report)
    }
}

#[derive(Default)]
struct Stream {
    end: Option<u64>,
    task: Option<JoinHandle<()>>,
}

impl Stream {
    fn stop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

impl Drop for Stream {
    fn drop(&mut self) {
        self.stop();
    }
}

/// An authorized immutable file. Its read-ahead state is private to this
/// reader, while all granted readers share verified content in the repository.
pub struct RepositoryFile {
    grant: Arc<Grant>,
    stream: ParkCell<Stream>,
}

impl RepositoryFile {
    /// Warm a bounded logical range. Reads are deduplicated within the
    /// window. No data is returned and sparse holes require no I/O.
    pub async fn prefetch(&self, offset: u64, length: u64) -> Result<PrefetchReport> {
        self.grant.check()?;
        let _permit = self
            .grant
            .cache
            .slots
            .acquire()
            .await
            .map_err(|_| crate::blob::error())?;
        self.grant.prefetch(offset, length, false).await
    }

    /// Read only bytes mapped by the granted file, respecting sparse holes,
    /// sub-block extents and EOF. On failure discard the output buffer.
    pub async fn read_at(&self, offset: u64, buffer: &mut [u8]) -> Result<usize> {
        let g = &self.grant;
        g.check()?;
        let end = offset
            .saturating_add(buffer.len() as u64)
            .min(g.node.stats.size);
        if g.policy.sequential && !buffer.is_empty() {
            // Cancel before the demand read can wait behind a speculative
            // miss. A seek beyond EOF also stops the previous stream.
            let mut stream = self.stream.lock_recovered();
            if stream.end != Some(offset) || end <= offset {
                stream.stop();
                stream.end = None;
            }
        }
        if end <= offset {
            return Ok(0);
        }
        let n = (end - offset) as usize;
        buffer[..n].fill(0);
        for e in g.extents(offset, end) {
            let start = offset.max(e.file_offset);
            let stop = end.min(e.file_offset + e.length);
            let block_offset = usize::try_from(e.block_offset + (start - e.file_offset))
                .map_err(|_| FsError::new(ErrorCode::Eoverflow))?;
            let range = (start - offset) as usize..(stop - offset) as usize;
            g.check()?
                .read_into(&e.block, block_offset, &mut buffer[range])
                .await?;
        }
        if g.policy.sequential {
            self.observe(offset, end);
        }
        Ok(n)
    }

    fn observe(&self, offset: u64, end: u64) {
        let mut stream = self.stream.lock_recovered();
        if stream.end.replace(end) != Some(offset) || end == self.grant.node.stats.size {
            stream.stop();
            return;
        }
        if stream.task.as_ref().is_some_and(|task| !task.is_finished()) {
            return;
        }
        let future_end = end.saturating_add(self.grant.policy.window_bytes);
        if self
            .grant
            .extents(end, future_end)
            .last()
            .is_none_or(|e| e.file_offset < end)
        {
            return;
        }
        // Never queue speculative work behind a saturated repository.
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let Ok(permit) = self.grant.cache.slots.clone().try_acquire_owned() else {
            return;
        };
        let grant = self.grant.clone();
        stream.task = Some(runtime.spawn(async move {
            let _permit = permit;
            let _ = grant.prefetch(end, grant.policy.window_bytes, true).await;
        }));
    }
}

#[cfg(all(test, unix))]
mod tests;
