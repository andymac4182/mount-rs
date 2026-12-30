//! Immutable byte blocks backed by an [\`object_store::ObjectStore\`].
//!
//! This adapter deliberately does not store namespace metadata or a snapshot
//! manifest. Each successful \`put\` is one provider-confirmed object upload;
//! metadata providers remain responsible for publishing references to it.

mod qualification;
pub use qualification::{
    PrivateQualificationPrefix, generate_private_qualification_prefix, prove_two_configured_clients,
};

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use futures_util::StreamExt;
use mesh_cache::front::{Entry, HotFront, RecencyFloor};
use mesh_cache::pending::Pending;
use mount_rs_core::storage::{
    BlockId, BlockInput, BlockReconcileReport, BlockStore, ConcurrentBackingId, SharedBlock,
    SharedBlockWriter,
};
use mount_rs_core::turn_cell::TurnCell;
use mount_rs_core::{ErrorCode, FsError, Result, backend_error};
use object_store::ObjectStoreExt;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, PutMode, PutOptions, PutPayload};
use sha2::{Digest, Sha256};
use tokio::sync::watch;

const BLOCK_ID_PREFIX: char = 'b';
const LEGACY_BLOCK_ID_HEX_CHARS: usize = 32;
const CONTENT_BLOCK_ID_HEX_CHARS: usize = 64;
const MAX_CACHE_BYTES: usize = 64 * 1024 * 1024;
// Allow up to eight independent ranges per read. Limit the extra GETs
// across all stores in this process. When busy, use the original serial
// path immediately, without queueing behind unrelated clients.
const READ_GROUP: usize = 8;
static EXTRA_READS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(32);
const MAX_CACHE_ENTRIES: usize = 4096;
const CONCURRENT_PROBE_NAME: &str = "_mount-rs-concurrent-probe-v1";
const CONCURRENT_PROBE_BYTES: &[u8] = b"mount-rs:object-store:concurrent-preflight:v1\n";
const CONCURRENT_PROBE_TIMEOUT: Duration = Duration::from_secs(20);
const BACKING_ID_NAME: &str = "_mount-rs-backing-id-v2";
const BACKING_ID_MAGIC: &[u8; 4] = b"MRC2";

/// Claim one immutable identity under the exact configured prefix. Both
/// independently signed clients must directly read the winner before it can
/// be returned to a metadata provider.
pub async fn prepare_configured_backing_id(
    probe: &dyn ObjectStore,
    blocks: &ObjectStoreBlockStore,
) -> Result<ConcurrentBackingId> {
    let candidate = ConcurrentBackingId::from_bytes(*uuid::Uuid::new_v4().as_bytes())?;
    prepare_configured_backing_id_with_candidate(probe, blocks, candidate).await
}

async fn prepare_configured_backing_id_with_candidate(
    probe: &dyn ObjectStore,
    blocks: &ObjectStoreBlockStore,
    candidate: ConcurrentBackingId,
) -> Result<ConcurrentBackingId> {
    let path = blocks.backing_id_path();
    tokio::time::timeout(CONCURRENT_PROBE_TIMEOUT, async {
        let mut attempts = 0_u32;
        let mut create_accepted = false;
        let mut backoff_before_retry = false;
        loop {
            match read_backing_id_from_both(probe, blocks.store.as_ref(), &path, Some(candidate))
                .await?
            {
                MarkerVisibility::Winner(id) => return Ok(id),
                MarkerVisibility::Partial => {
                    tokio::time::sleep(backing_id_backoff(attempts, candidate)).await;
                    attempts = attempts.saturating_add(1);
                    continue;
                }
                MarkerVisibility::Missing if create_accepted => {
                    tokio::time::sleep(backing_id_backoff(attempts, candidate)).await;
                    attempts = attempts.saturating_add(1);
                    continue;
                }
                MarkerVisibility::Missing => {}
            }
            if backoff_before_retry {
                tokio::time::sleep(backing_id_backoff(attempts, candidate)).await;
            }
            let mut payload = Vec::with_capacity(20);
            payload.extend_from_slice(BACKING_ID_MAGIC);
            payload.extend_from_slice(&candidate.as_bytes());
            let create = probe
                .put_opts(
                    &path,
                    PutPayload::from(payload),
                    PutOptions {
                        mode: PutMode::Create,
                        ..PutOptions::default()
                    },
                )
                .await;
            match create {
                Ok(_) => create_accepted = true,
                Err(object_store::Error::AlreadyExists { .. })
                | Err(object_store::Error::Precondition { .. }) => {}
                Err(error) if is_retryable_backing_claim_error(&error) => {}
                Err(error) => return Err(backing_id_object_error("create", &error)),
            }
            backoff_before_retry = true;
            attempts = attempts.saturating_add(1);
        }
    })
    .await
    .map_err(|_| FsError::backend("object-store backing identity claim timed out"))?
}

/// Verify an established prefix through both configured signed clients.
/// This path is read-only and never repairs or recreates a missing marker.
pub async fn verify_configured_backing_id(
    probe: &dyn ObjectStore,
    blocks: &ObjectStoreBlockStore,
    expected: ConcurrentBackingId,
) -> Result<()> {
    let path = blocks.backing_id_path();
    let visibility = tokio::time::timeout(
        CONCURRENT_PROBE_TIMEOUT,
        read_backing_id_from_both(probe, blocks.store.as_ref(), &path, None),
    )
    .await
    .map_err(|_| FsError::backend("object-store backing identity verification timed out"))??;
    match visibility {
        MarkerVisibility::Winner(id) if id == expected => Ok(()),
        _ => Err(stale_backing_id()),
    }
}

enum MarkerVisibility {
    Missing,
    Partial,
    Winner(ConcurrentBackingId),
}

async fn read_backing_id_from_both(
    probe: &dyn ObjectStore,
    blocks: &dyn ObjectStore,
    path: &ObjectPath,
    retry_throttled: Option<ConcurrentBackingId>,
) -> Result<MarkerVisibility> {
    let first = read_backing_id(probe, path, retry_throttled).await?;
    let second = read_backing_id(blocks, path, retry_throttled).await?;
    match (first, second) {
        (Some(first), Some(second)) if first == second => Ok(MarkerVisibility::Winner(first)),
        (None, None) => Ok(MarkerVisibility::Missing),
        (Some(_), Some(_)) => Err(stale_backing_id()),
        _ => Ok(MarkerVisibility::Partial),
    }
}

async fn read_backing_id(
    store: &dyn ObjectStore,
    path: &ObjectPath,
    retry_throttled: Option<ConcurrentBackingId>,
) -> Result<Option<ConcurrentBackingId>> {
    let mut attempts = 0_u32;
    let jitter = retry_throttled.map_or_else(
        || u64::from(uuid::Uuid::new_v4().as_bytes()[0]) % 101,
        |candidate| u64::from(candidate.as_bytes()[0]) % 101,
    );
    let bytes = loop {
        match read_direct_object_bytes_once(store, path).await {
            Ok(bytes) => break bytes,
            Err(error) if is_temporary_object_read_error(&error) => {
                tokio::time::sleep(probe_backoff(attempts, jitter)).await;
                attempts = attempts.saturating_add(1);
            }
            Err(error) => return Err(backing_id_object_error("read", &error)),
        }
    };
    let Some(bytes) = bytes else { return Ok(None) };
    if bytes.len() != 20 || &bytes[..4] != BACKING_ID_MAGIC {
        return Err(stale_backing_id());
    }
    let id = ConcurrentBackingId::from_bytes(bytes[4..].try_into().expect("length checked"))
        .map_err(|_| stale_backing_id())?;
    Ok(Some(id))
}

async fn read_direct_object_bytes_once(
    store: &dyn ObjectStore,
    path: &ObjectPath,
) -> object_store::Result<Option<Vec<u8>>> {
    let result = match store.get(path).await {
        Ok(result) => result,
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        Err(error) => return Err(error),
    };
    Ok(Some(result.bytes().await?.to_vec()))
}

fn backing_id_backoff(attempts: u32, candidate: ConcurrentBackingId) -> Duration {
    let scale = 1_u64 << attempts.min(4);
    let jitter = u64::from(candidate.as_bytes()[0]) % 101;
    Duration::from_millis((100 * scale + jitter).min(1_700))
}

fn is_retryable_backing_claim_error(error: &object_store::Error) -> bool {
    is_throttled_error(error)
        || matches!(
            error,
            object_store::Error::Generic { .. } | object_store::Error::JoinError { .. }
        )
}

fn stale_backing_id() -> FsError {
    FsError::new(ErrorCode::Estale)
        .with_syscall("verify object-store backing")
        .with_message("object-store backing identity is missing, changed, or inconsistent")
}

fn backing_id_object_error(operation: &str, error: &object_store::Error) -> FsError {
    FsError::backend(format!(
        "object-store backing identity {operation} failed ({:?})",
        classify_error(error)
    ))
}

/// Check a configured signed object-store client before enabling concurrent
/// metadata publication over its blocks.
///
/// This probe reads an existing value before performing a conditional create
/// under the same block prefix. The reserved
/// object is stable across mounts and excluded from block reconciliation.
/// Callers must use a client built from a validated service configuration:
/// an arbitrary injected `ObjectStore` cannot establish a shared backing.
pub async fn probe_configured_concurrent_prefix(
    store: &dyn ObjectStore,
    prefix: &str,
) -> Result<()> {
    let prefix = validate_prefix(prefix)?;
    let path = ObjectPath::from(format!("{prefix}/{CONCURRENT_PROBE_NAME}"));
    let jitter = u64::from(uuid::Uuid::new_v4().as_bytes()[0]) % 101;
    tokio::time::timeout(CONCURRENT_PROBE_TIMEOUT, async {
        let mut attempts = 0_u32;
        let mut attempted_create = false;
        let mut create_accepted = false;
        loop {
            match read_direct_object_bytes_once(store, &path).await {
                Ok(Some(bytes)) if bytes.as_slice() == CONCURRENT_PROBE_BYTES => return Ok(()),
                Ok(Some(_)) => {
                    return Err(FsError::backend(
                        "object-store concurrent preflight probe changed unexpectedly",
                    ));
                }
                Ok(None) => {}
                Err(error) if is_temporary_object_read_error(&error) => {
                    tokio::time::sleep(probe_backoff(attempts, jitter)).await;
                    attempts = attempts.saturating_add(1);
                    continue;
                }
                Err(error) => return Err(probe_error("read", &error)),
            }

            if attempted_create {
                tokio::time::sleep(probe_backoff(attempts, jitter)).await;
                attempts = attempts.saturating_add(1);
            }
            if create_accepted {
                // A successful Create can still be invisible to a later GET.
                // Keep reading within the deadline without writing it again.
                continue;
            }

            let create = store
                .put_opts(
                    &path,
                    PutPayload::from(CONCURRENT_PROBE_BYTES.to_vec()),
                    PutOptions {
                        mode: PutMode::Create,
                        ..PutOptions::default()
                    },
                )
                .await;
            attempted_create = true;
            match create {
                Ok(_) => create_accepted = true,
                Err(object_store::Error::AlreadyExists { .. })
                | Err(object_store::Error::Precondition { .. }) => {}
                Err(error) if is_retryable_backing_claim_error(&error) => {}
                Err(error) => return Err(probe_error("write", &error)),
            }
        }
    })
    .await
    .map_err(|_| FsError::backend("object-store concurrent preflight probe timed out"))?
}

fn probe_backoff(attempts: u32, jitter: u64) -> Duration {
    let scale = 1_u64 << attempts.min(4);
    Duration::from_millis((100 * scale + jitter).min(1_700))
}

fn probe_error(operation: &str, error: &object_store::Error) -> FsError {
    // Provider error strings may contain service URLs or authorization data.
    // Report only a bounded error class in startup diagnostics.
    FsError::backend(format!(
        "object-store concurrent preflight {operation} failed ({:?})",
        classify_error(error)
    ))
}

/// Stable, bounded classes for object-store block errors.
///
/// The adapter deliberately does not expose provider messages, object paths,
/// or request identifiers as metric labels. `Authentication` includes the
/// invalid or expired workload-identity path; applications can alert on it
/// without parsing a backend error string.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ObjectStoreBlockStoreErrorClass {
    NotFound,
    Authentication,
    Permission,
    ConditionalConflict,
    Throttled,
    Client,
    Server,
}

/// Point-in-time diagnostics for an immutable object-store block provider.
///
/// The counters describe logical block-store operations. `retry_exhausted`
/// counts only terminal errors carrying the object-store client's bounded
/// retry marker; successful internal retries are intentionally not inferred
/// from a provider error string and require deployment-level instrumentation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ObjectStoreBlockStoreStats {
    pub puts: u64,
    pub gets: u64,
    pub deletes: u64,
    pub reconciles: u64,
    pub successes: u64,
    pub errors: u64,
    pub duration_ms_total: u64,
    pub duration_ms_max: u64,
    pub bytes_read: u64,
    pub bytes_written: u64,
    pub conditional_conflicts: u64,
    pub id_collision_exhausted: u64,
    pub retry_exhausted: u64,
    pub cache_hits: u64,
    pub error_classes: BTreeMap<ObjectStoreBlockStoreErrorClass, u64>,
}

#[derive(Default)]
struct ObjectStoreBlockStoreStatsState {
    puts: AtomicU64,
    gets: AtomicU64,
    deletes: AtomicU64,
    reconciles: AtomicU64,
    successes: AtomicU64,
    errors: AtomicU64,
    duration_ms_total: AtomicU64,
    duration_ms_max: AtomicU64,
    bytes_read: AtomicU64,
    bytes_written: AtomicU64,
    conditional_conflicts: AtomicU64,
    id_collision_exhausted: AtomicU64,
    retry_exhausted: AtomicU64,
    cache_hits: AtomicU64,
    not_found_errors: AtomicU64,
    authentication_errors: AtomicU64,
    permission_errors: AtomicU64,
    conditional_errors: AtomicU64,
    throttled_errors: AtomicU64,
    client_errors: AtomicU64,
    server_errors: AtomicU64,
}

#[derive(Clone, Copy)]
enum BlockOperation {
    Put,
    Get,
    Delete,
    Reconcile,
}

impl ObjectStoreBlockStoreStatsState {
    fn start(&self, operation: BlockOperation) -> Instant {
        match operation {
            BlockOperation::Put => increment(&self.puts),
            BlockOperation::Get => increment(&self.gets),
            BlockOperation::Delete => increment(&self.deletes),
            BlockOperation::Reconcile => increment(&self.reconciles),
        }
        Instant::now()
    }

    fn success(&self, started: Instant, bytes_read: u64, bytes_written: u64) {
        increment(&self.successes);
        let elapsed_ms = elapsed_ms(started);
        add(&self.duration_ms_total, elapsed_ms);
        update_max(&self.duration_ms_max, elapsed_ms);
        add(&self.bytes_read, bytes_read);
        add(&self.bytes_written, bytes_written);
    }

    fn error(&self, started: Instant, error: &object_store::Error) {
        self.logical_error(started);
        self.remote_error(error);
    }

    // Count provider errors once per attempt, including a GET shared
    // between readers. Each caller records its own logical result.
    fn remote_error(&self, error: &object_store::Error) {
        if has_retry_exhaustion_marker(error) {
            increment(&self.retry_exhausted);
        }
        match classify_error(error) {
            ObjectStoreBlockStoreErrorClass::NotFound => increment(&self.not_found_errors),
            ObjectStoreBlockStoreErrorClass::Authentication => {
                increment(&self.authentication_errors)
            }
            ObjectStoreBlockStoreErrorClass::Permission => increment(&self.permission_errors),
            ObjectStoreBlockStoreErrorClass::ConditionalConflict => {
                increment(&self.conditional_errors)
            }
            ObjectStoreBlockStoreErrorClass::Throttled => increment(&self.throttled_errors),
            ObjectStoreBlockStoreErrorClass::Client => increment(&self.client_errors),
            ObjectStoreBlockStoreErrorClass::Server => increment(&self.server_errors),
        }
    }

    fn logical_error(&self, started: Instant) {
        increment(&self.errors);
        let elapsed_ms = elapsed_ms(started);
        add(&self.duration_ms_total, elapsed_ms);
        update_max(&self.duration_ms_max, elapsed_ms);
    }

    fn conditional_conflict(&self) {
        increment(&self.conditional_conflicts);
    }

    fn cache_hit(&self) {
        increment(&self.cache_hits);
    }

    fn snapshot(&self) -> ObjectStoreBlockStoreStats {
        let mut error_classes = BTreeMap::new();
        insert_nonzero(
            &mut error_classes,
            ObjectStoreBlockStoreErrorClass::NotFound,
            load(&self.not_found_errors),
        );
        insert_nonzero(
            &mut error_classes,
            ObjectStoreBlockStoreErrorClass::Authentication,
            load(&self.authentication_errors),
        );
        insert_nonzero(
            &mut error_classes,
            ObjectStoreBlockStoreErrorClass::Permission,
            load(&self.permission_errors),
        );
        insert_nonzero(
            &mut error_classes,
            ObjectStoreBlockStoreErrorClass::ConditionalConflict,
            load(&self.conditional_errors),
        );
        insert_nonzero(
            &mut error_classes,
            ObjectStoreBlockStoreErrorClass::Throttled,
            load(&self.throttled_errors),
        );
        insert_nonzero(
            &mut error_classes,
            ObjectStoreBlockStoreErrorClass::Client,
            load(&self.client_errors),
        );
        insert_nonzero(
            &mut error_classes,
            ObjectStoreBlockStoreErrorClass::Server,
            load(&self.server_errors),
        );
        ObjectStoreBlockStoreStats {
            puts: load(&self.puts),
            gets: load(&self.gets),
            deletes: load(&self.deletes),
            reconciles: load(&self.reconciles),
            successes: load(&self.successes),
            errors: load(&self.errors),
            duration_ms_total: load(&self.duration_ms_total),
            duration_ms_max: load(&self.duration_ms_max),
            bytes_read: load(&self.bytes_read),
            bytes_written: load(&self.bytes_written),
            conditional_conflicts: load(&self.conditional_conflicts),
            id_collision_exhausted: load(&self.id_collision_exhausted),
            retry_exhausted: load(&self.retry_exhausted),
            cache_hits: load(&self.cache_hits),
            error_classes,
        }
    }
}

type HotObject = Entry<bytes::Bytes>;

struct CachedObject {
    hot: Arc<HotObject>,
    /// Key under which `recency` currently files this entry. Writers only.
    linked: (u64, u64),
}

// A miss shares its provider request with other readers of the same
// immutable block. Each caller still checks its own range. A cancelled
// initializer releases the cell so a waiting reader can take its place.
type Download = tokio::sync::OnceCell<Result<bytes::Bytes>>;

#[derive(Default)]
struct ObjectStoreBlockCacheState {
    downloads: HashMap<String, std::sync::Weak<Download>>,
    entries: HashMap<Arc<str>, CachedObject>,
    /// Eviction order by (epoch of last known use, link sequence). Hits do
    /// not write here; eviction re-files entries hit since they were linked.
    recency: BTreeMap<(u64, u64), Arc<str>>,
    floor: RecencyFloor,
    /// Advances by two per insertion, so the odd epoch a hit records is
    /// newer than every earlier link. Hits only read it.
    sequence: u64,
    bytes: usize,
}

impl ObjectStoreBlockCacheState {
    fn download(&mut self, id: &str) -> Arc<Download> {
        if let Some(existing) = self.downloads.get(id).and_then(std::sync::Weak::upgrade) {
            return existing;
        }
        // Only callers keep a download alive. Prune abandoned slots at
        // capacity and serve excess requests without retaining their data.
        if self.downloads.len() >= MAX_CACHE_ENTRIES {
            self.downloads.retain(|_, cell| cell.strong_count() > 0);
        }
        let new = Arc::new(Download::new());
        if self.downloads.len() < MAX_CACHE_ENTRIES {
            self.downloads.insert(id.to_owned(), Arc::downgrade(&new));
        }
        new
    }

    fn take(&mut self, id: &str) -> Option<Arc<HotObject>> {
        let entry = self.entries.remove(id)?;
        self.recency.remove(&entry.linked);
        self.bytes = self.bytes.saturating_sub(entry.hot.value.len());
        Some(entry.hot)
    }
}

const CACHE_FRONT_PROBE: usize = 4;

/// Bounded cache of recently written and fetched blocks.
///
/// A hit takes no lock: cached blocks are published in a fixed table of
/// atomic slots probed from the block id's hash, and a hit loads one slot,
/// compares the id and copies out of the block it guards, without taking a
/// reference count. The index behind the lock stays the authority; its
/// writers publish each entry and retract it before freeing the payload. An
/// entry whose probe window is full is not published and is read through
/// the index.
///
/// A completed upload tries the index once. Under contention, one
/// additional batch (at most 256 entries and 64 MiB) can wait for the
/// index. Excess uploads skip cache admission. Removals and successful
/// provider confirmations still use the authoritative path.
struct ObjectStoreBlockCache {
    /// Taken with one compare-and-swap and held only for in-memory index
    /// updates; see `TurnCell`.
    state: TurnCell<ObjectStoreBlockCacheState>,
    arriving: std::sync::OnceLock<Pending<(Arc<str>, bytes::Bytes)>>,
    front: HotFront<bytes::Bytes, CACHE_FRONT_PROBE>,
    /// The index's current sequence, for hits to stamp recency with.
    epoch: AtomicU64,
}

impl Default for ObjectStoreBlockCache {
    fn default() -> Self {
        Self {
            state: TurnCell::new(ObjectStoreBlockCacheState::default()),
            arriving: std::sync::OnceLock::new(),
            front: HotFront::new(MAX_CACHE_ENTRIES),
            epoch: AtomicU64::new(0),
        }
    }
}

impl ObjectStoreBlockCache {
    fn next_sequence(&self, state: &mut ObjectStoreBlockCacheState) -> u64 {
        state.sequence += 2;
        self.epoch.store(state.sequence, Ordering::Relaxed);
        state.sequence
    }

    fn evict_oldest(&self, state: &mut ObjectStoreBlockCacheState) -> Option<Arc<HotObject>> {
        let mut check_tie = true;
        loop {
            let (key, id) = state.recency.pop_first()?;
            let used = state.entries.get(&id)?.hot.last_used();
            if state.floor.needs_relink(key.0, used, || {
                std::mem::take(&mut check_tie)
                    && state
                        .entries
                        .values()
                        .all(|other| other.linked.0 < used && other.hot.last_used() == used)
            }) {
                let linked = (used, self.next_sequence(state));
                state.entries.get_mut(&id)?.linked = linked;
                state.recency.insert(linked, id);
                continue;
            }
            let entry = state.entries.remove(&id)?;
            state.bytes = state.bytes.saturating_sub(entry.hot.value.len());
            return Some(entry.hot);
        }
    }

    /// Runs `read` on a cached block: from the table when it is published
    /// there, otherwise through the index.
    #[inline]
    fn read<R>(
        &self,
        id: &str,
        read: impl FnOnce(&[u8]) -> R,
    ) -> std::result::Result<R, Arc<Download>> {
        let epoch = self.epoch.load(Ordering::Relaxed) | 1;
        self.front.visit(id, |entry| {
            if let Some(hot) = entry {
                hot.touch(epoch);
                return Ok(read(&hot.value));
            }
            let bytes = self
                .with(|state| {
                    let Some(entry) = state.entries.get(id) else {
                        return Err(state.download(id));
                    };
                    entry.hot.touch(epoch);
                    Ok(entry.hot.value.clone())
                })
                .unwrap_or_else(|| Err(Arc::default()))?;
            Ok(read(&bytes))
        })
    }

    #[cfg(test)]
    fn get(&self, id: &str) -> Option<Vec<u8>> {
        self.read(id, <[u8]>::to_vec).ok()
    }

    fn finish_download(&self, id: &str, slot: &Arc<Download>, result: &Result<bytes::Bytes>) {
        // Allocate outside the index. A slice returned by a provider can
        // retain a larger object, so keep only the exact block in the cache.
        let cached = result
            .as_ref()
            .ok()
            .filter(|b| b.len() <= MAX_CACHE_BYTES)
            .map(|b| bytes::Bytes::copy_from_slice(b));
        let _retired = self.with(|state| {
            // A later put or remove may have invalidated this download
            // while the provider was reading it. Never resurrect that entry.
            if !state
                .downloads
                .get(id)
                .is_some_and(|current| current.ptr_eq(&Arc::downgrade(slot)))
            {
                return None;
            }
            state.downloads.remove(id);
            cached.map(|bytes| self.file(state, Arc::from(id), bytes))
        });
    }

    #[cfg(test)]
    fn insert(&self, id: &str, bytes: &[u8]) {
        self.insert_upload(id, bytes::Bytes::copy_from_slice(bytes));
    }

    // Only complete, exact allocations prepared by the writer enter here.
    // Provider-returned views still go through finish_download.
    fn insert_upload(&self, id: &str, bytes: bytes::Bytes) {
        if bytes.len() > MAX_CACHE_BYTES {
            return;
        }
        let id = Arc::from(id);
        if !self.has_pending()
            && let Some(Ok(mut state)) = self.state.try_lock()
        {
            let retired = self.file(&mut state, id, bytes);
            drop(state);
            drop(retired);
        } else {
            // Only a verified, content-addressed write reaches this path.
            // Skipping admission cannot change the bytes for this ID.
            let pending = self
                .arriving
                .get_or_init(|| Pending::new(INFLIGHT_PUT_SLOTS, MAX_CACHE_BYTES));
            let len = bytes.len();
            let _ = pending.try_push((id, bytes), len);
        }
        self.settle();
    }

    fn has_pending(&self) -> bool {
        self.arriving
            .get()
            .is_some_and(|pending| !pending.is_empty())
    }

    /// Files one block. Returns what the caller frees after unlocking.
    fn file(
        &self,
        state: &mut ObjectStoreBlockCacheState,
        id: Arc<str>,
        payload: bytes::Bytes,
    ) -> Vec<Arc<HotObject>> {
        let mut retired = Vec::new();
        state.downloads.remove(id.as_ref());
        retired.extend(state.take(&id));
        while state.entries.len() >= MAX_CACHE_ENTRIES
            || state.bytes.saturating_add(payload.len()) > MAX_CACHE_BYTES
        {
            let Some(evicted) = self.evict_oldest(state) else {
                break;
            };
            retired.push(evicted);
        }
        retired.iter().for_each(|hot| self.front.retract(hot));
        let sequence = self.next_sequence(state);
        let linked = (sequence, sequence);
        state.bytes = state.bytes.saturating_add(payload.len());
        state.recency.insert(linked, Arc::clone(&id));
        let hot = Arc::new(HotObject::new(Arc::clone(&id), payload, sequence));
        // The index remains authoritative on a full probe window.
        let _ = self.front.publish(&hot);
        state.entries.insert(id, CachedObject { hot, linked });
        retired
    }

    fn file_arrivals(&self, state: &mut ObjectStoreBlockCacheState) -> Vec<Arc<HotObject>> {
        let mut retired = Vec::new();
        if let Some(pending) = self.arriving.get() {
            pending.drain(usize::MAX, |(id, payload)| {
                retired.extend(self.file(state, id, payload));
            });
        }
        retired
    }

    /// Files queued blocks unless another thread holds the index, in which
    /// case that thread does it.
    fn settle(&self) {
        while self.has_pending() {
            let Some(turn) = self.state.try_lock() else {
                return;
            };
            let Ok(mut state) = turn else {
                // A panicked writer has abandoned this cache.
                if let Some(pending) = self.arriving.get() {
                    pending.drain(usize::MAX, drop);
                }
                return;
            };
            let retired = self.file_arrivals(&mut state);
            drop(state);
            drop(retired);
        }
    }

    /// Runs `work` on the index with every queued block filed first.
    fn with<R>(&self, work: impl FnOnce(&mut ObjectStoreBlockCacheState) -> R) -> Option<R> {
        let mut state = self.state.lock().ok()?;
        let retired = self.file_arrivals(&mut state);
        let result = work(&mut state);
        drop(state);
        drop(retired);
        self.settle();
        Some(result)
    }

    fn remove(&self, id: &str) {
        let retired = self.with(|state| {
            state.downloads.remove(id);
            let retired = state.take(id);
            retired.iter().for_each(|hot| self.front.retract(hot));
            retired
        });
        drop(retired);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReconcileCandidate {
    Protected,
    Recent,
    Delete,
}

fn classify_reconcile_candidate(
    in_scope: bool,
    valid_id: bool,
    is_live: bool,
    last_modified_ms: i64,
    now_ms: u128,
    grace_ms: u128,
) -> Option<ReconcileCandidate> {
    if !in_scope || !valid_id {
        return None;
    }
    if is_live {
        return Some(ReconcileCandidate::Protected);
    }
    let cutoff_ms = now_ms.saturating_sub(grace_ms);
    if last_modified_ms < 0 || (last_modified_ms as u128) >= cutoff_ms {
        return Some(ReconcileCandidate::Recent);
    }
    Some(ReconcileCandidate::Delete)
}

#[cfg(kani)]
mod verification {
    use super::*;

    #[kani::proof]
    #[kani::unwind(2)]
    fn reconciliation_deletes_only_unreferenced_direct_old_blocks() {
        let in_scope: bool = kani::any();
        let valid_id: bool = kani::any();
        let is_live: bool = kani::any();
        let last_modified_ms: i64 = kani::any();
        let now_ms: u128 = kani::any();
        let grace_ms: u128 = kani::any();

        let actual = classify_reconcile_candidate(
            in_scope,
            valid_id,
            is_live,
            last_modified_ms,
            now_ms,
            grace_ms,
        );
        let expected = if !in_scope || !valid_id {
            None
        } else if is_live {
            Some(ReconcileCandidate::Protected)
        } else if last_modified_ms < 0 {
            Some(ReconcileCandidate::Recent)
        } else {
            let modified_ms = last_modified_ms as u128;
            if modified_ms < now_ms && now_ms - modified_ms > grace_ms {
                Some(ReconcileCandidate::Delete)
            } else {
                Some(ReconcileCandidate::Recent)
            }
        };
        assert_eq!(actual, expected);

        kani::cover!(!in_scope && actual.is_none());
        kani::cover!(in_scope && !valid_id && actual.is_none());
        kani::cover!(
            in_scope && valid_id && is_live && actual == Some(ReconcileCandidate::Protected)
        );
        kani::cover!(
            in_scope
                && valid_id
                && !is_live
                && last_modified_ms < 0
                && actual == Some(ReconcileCandidate::Recent)
        );
        kani::cover!(
            in_scope
                && valid_id
                && !is_live
                && last_modified_ms >= 0
                && actual == Some(ReconcileCandidate::Recent)
        );
        kani::cover!(actual == Some(ReconcileCandidate::Delete));
    }

    fn check_block_id_grammar<const N: usize>() {
        let bytes: [u8; N] = kani::any();
        let actual = valid_block_id_bytes(&bytes);
        let expected = bytes[0] == b'b'
            && bytes[1..]
                .iter()
                .all(|byte| (b'0'..=b'9').contains(byte) || (b'a'..=b'f').contains(byte));
        assert_eq!(actual, expected);
        kani::cover!(actual);
        kani::cover!(bytes[0] != b'b' && !actual);
        kani::cover!(bytes[0] == b'b' && bytes[1] == b'/' && !actual);
        kani::cover!(bytes[0] == b'b' && bytes[1] == b'A' && !actual);
    }

    #[kani::proof]
    #[kani::unwind(70)]
    fn legacy_block_id_grammar_is_lowercase_hex() {
        check_block_id_grammar::<{ 1 + LEGACY_BLOCK_ID_HEX_CHARS }>();
    }

    #[kani::proof]
    #[kani::unwind(70)]
    fn content_block_id_grammar_is_lowercase_hex() {
        check_block_id_grammar::<{ 1 + CONTENT_BLOCK_ID_HEX_CHARS }>();
    }
}

type InFlightPutResult = std::result::Result<(), FsError>;

const INFLIGHT_PUT_SLOTS: usize = 256;
const INFLIGHT_PUT_PROBE: usize = 8;

/// Uploads in progress, found without a lock: a fixed table of atomic slots
/// probed from the block id's hash. Blocks are content-addressed, so sharing
/// an upload only saves a request; a put that finds its probe window full
/// uploads unshared.
type InFlightPuts = Arc<[arc_swap::ArcSwapOption<InFlightPut>]>;

fn inflight_put_slots() -> InFlightPuts {
    (0..INFLIGHT_PUT_SLOTS)
        .map(|_| arc_swap::ArcSwapOption::empty())
        .collect()
}

fn inflight_put_window(id: &str) -> impl Iterator<Item = usize> {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    id.hash(&mut hasher);
    let start = hasher.finish() as usize;
    (0..INFLIGHT_PUT_PROBE).map(move |step| start.wrapping_add(step) % INFLIGHT_PUT_SLOTS)
}

struct InFlightPut {
    id: String,
    result: watch::Sender<Option<InFlightPutResult>>,
}

impl InFlightPut {
    fn new(id: &str) -> Arc<Self> {
        let (result, _) = watch::channel(None);
        Arc::new(Self {
            id: id.to_owned(),
            result,
        })
    }

    fn subscribe(&self) -> watch::Receiver<Option<InFlightPutResult>> {
        self.result.subscribe()
    }

    fn finish(&self, result: InFlightPutResult) {
        // A caller can hold a slot reference and still be about to
        // subscribe. Retain the result even with no receivers yet.
        self.result.send_replace(Some(result));
    }
}

enum InFlightPutClaim {
    Leader(InFlightPutGuard),
    Follower(watch::Receiver<Option<InFlightPutResult>>),
}

struct InFlightPutGuard {
    entry: Arc<InFlightPut>,
    entries: InFlightPuts,
    /// Where followers find this upload; `None` when it is not shared.
    slot: Option<usize>,
    completed: bool,
}

impl InFlightPutGuard {
    fn remove(&self) {
        let Some(slot) = self.slot else {
            return;
        };
        let slot = &self.entries[slot];
        let current = slot.load();
        if current
            .as_ref()
            .is_some_and(|entry| Arc::ptr_eq(entry, &self.entry))
        {
            slot.compare_and_swap(&current, None);
        }
    }

    fn finish(mut self, result: InFlightPutResult) {
        self.remove();
        self.entry.finish(result);
        self.completed = true;
    }
}

impl Drop for InFlightPutGuard {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        self.remove();
        self.entry
            .finish(Err(backend_error("object-store block upload canceled")));
    }
}

async fn wait_for_inflight_put(
    mut receiver: watch::Receiver<Option<InFlightPutResult>>,
) -> Result<()> {
    loop {
        let result = receiver.borrow().clone();
        if let Some(result) = result {
            return result;
        }
        if receiver.changed().await.is_err() {
            return Err(backend_error("object-store block upload canceled"));
        }
    }
}

fn increment(value: &AtomicU64) {
    let _ = value.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(1))
    });
}

fn add(value: &AtomicU64, amount: u64) {
    let _ = value.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(amount))
    });
}

fn load(value: &AtomicU64) -> u64 {
    value.load(Ordering::Relaxed)
}

fn elapsed_ms(started: Instant) -> u64 {
    started.elapsed().as_millis().min(u64::MAX as u128) as u64
}

fn update_max(value: &AtomicU64, candidate: u64) {
    let mut current = load(value);
    while candidate > current {
        match value.compare_exchange_weak(current, candidate, Ordering::Relaxed, Ordering::Relaxed)
        {
            Ok(_) => return,
            Err(observed) => current = observed,
        }
    }
}

fn insert_nonzero(
    classes: &mut BTreeMap<ObjectStoreBlockStoreErrorClass, u64>,
    class: ObjectStoreBlockStoreErrorClass,
    count: u64,
) {
    if count > 0 {
        classes.insert(class, count);
    }
}

fn classify_error(error: &object_store::Error) -> ObjectStoreBlockStoreErrorClass {
    if is_throttled_error(error) {
        return ObjectStoreBlockStoreErrorClass::Throttled;
    }
    match error {
        object_store::Error::NotFound { .. } => ObjectStoreBlockStoreErrorClass::NotFound,
        object_store::Error::Unauthenticated { .. } => {
            ObjectStoreBlockStoreErrorClass::Authentication
        }
        object_store::Error::PermissionDenied { .. } => ObjectStoreBlockStoreErrorClass::Permission,
        object_store::Error::AlreadyExists { .. }
        | object_store::Error::Precondition { .. }
        | object_store::Error::NotModified { .. } => {
            ObjectStoreBlockStoreErrorClass::ConditionalConflict
        }
        object_store::Error::InvalidPath { .. }
        | object_store::Error::NotSupported { .. }
        | object_store::Error::NotImplemented { .. }
        | object_store::Error::UnknownConfigurationKey { .. } => {
            ObjectStoreBlockStoreErrorClass::Client
        }
        object_store::Error::Generic { .. } | object_store::Error::JoinError { .. } => {
            ObjectStoreBlockStoreErrorClass::Server
        }
        _ => ObjectStoreBlockStoreErrorClass::Server,
    }
}

fn is_throttled_error(error: &object_store::Error) -> bool {
    let message = error.to_string();
    message.contains("SlowDown") || message.contains(" 429 ") || message.contains(" 503 ")
}

fn is_temporary_object_read_error(error: &object_store::Error) -> bool {
    if is_throttled_error(error) || matches!(error, object_store::Error::JoinError { .. }) {
        return true;
    }
    if !matches!(error, object_store::Error::Generic { .. }) {
        return false;
    }
    let message = error.to_string().to_ascii_lowercase();
    message.contains("connection reset")
        || message.contains("connection refused")
        || message.contains("connection aborted")
        || message.contains("timed out")
        || message.contains("timeout")
        || message.contains("transport error")
}

fn has_retry_exhaustion_marker(error: &object_store::Error) -> bool {
    let message = error.to_string();
    message.contains("after ") && message.contains("max_retries:")
}

/// Immutable blocks stored below one object-store prefix.
#[derive(Clone)]
pub struct ObjectStoreBlockStore {
    store: Arc<dyn ObjectStore>,
    prefix: ObjectPath,
    durable: bool,
    stats: Arc<ObjectStoreBlockStoreStatsState>,
    cache: Arc<ObjectStoreBlockCache>,
    inflight_puts: InFlightPuts,
}

impl ObjectStoreBlockStore {
    /// Create a block store over an existing object store.
    ///
    /// \`prefix\` is normalized once and all block IDs are validated before a
    /// provider call. \`durable\` is intentionally caller-declared: an
    /// in-memory object store is volatile, while a configured remote object
    /// store is normally durable. The adapter never guesses from the object-store
    /// implementation type.
    pub fn new(
        store: Arc<dyn ObjectStore>,
        prefix: impl Into<String>,
        durable: bool,
    ) -> Result<Self> {
        Ok(Self {
            store,
            prefix: validate_prefix(&prefix.into())?,
            durable,
            stats: Arc::new(ObjectStoreBlockStoreStatsState::default()),
            cache: Arc::new(ObjectStoreBlockCache::default()),
            inflight_puts: inflight_put_slots(),
        })
    }

    /// Return the configured scope for diagnostics and provider setup tests.
    pub fn prefix(&self) -> &str {
        self.prefix.as_ref()
    }

    /// Return a bounded, label-safe snapshot of object-store block activity.
    ///
    /// The snapshot is shared by clones of this block store. It is intended
    /// for health endpoints and application-owned exporters; it does not
    /// install a collector or turn provider-account evidence into a hosted
    /// SLO result.
    pub fn stats(&self) -> ObjectStoreBlockStoreStats {
        self.stats.snapshot()
    }

    fn backing_id_path(&self) -> ObjectPath {
        ObjectPath::from(format!("{}/{BACKING_ID_NAME}", self.prefix))
    }

    fn object_path(&self, id: &BlockId) -> Result<ObjectPath> {
        validate_block_id(id)?;
        Ok(self.path_for_valid_id(id))
    }

    fn path_for_valid_id(&self, id: &BlockId) -> ObjectPath {
        ObjectPath::from(format!("{}/{}", self.prefix, id.0))
    }

    // Both paths serve the requested slice directly from verified bytes.
    // A cold range read still checks the full content digest before copying.
    async fn read_block<T>(
        &self,
        id: &BlockId,
        mut read: impl FnMut(&[u8]) -> Result<T>,
    ) -> Result<T> {
        validate_block_id(id)?;
        let started = self.stats.start(BlockOperation::Get);
        let slot = match self.cache.read(&id.0, |bytes| (bytes.len(), read(bytes))) {
            Ok((length, result)) => {
                self.stats.cache_hit();
                self.stats.success(started, length as u64, 0);
                return result;
            }
            Err(slot) => slot,
        };
        let fetched = slot
            .get_or_init(|| async {
                let result = self.download(id).await;
                self.cache.finish_download(&id.0, &slot, &result);
                result
            })
            .await;
        match fetched {
            Ok(bytes) => {
                self.stats.success(started, bytes.len() as u64, 0);
                read(bytes)
            }
            Err(error) => {
                self.stats.logical_error(started);
                Err(error.clone())
            }
        }
    }

    async fn download(&self, id: &BlockId) -> Result<bytes::Bytes> {
        let path = self.path_for_valid_id(id);
        let result = self.store.get(&path).await.map_err(|error| {
            self.stats.remote_error(&error);
            map_get_error(error)
        })?;
        let bytes = result.bytes().await.map_err(|error| {
            self.stats.remote_error(&error);
            backend_error(format!("read object-store block: {error}"))
        })?;
        if id.0.len() == 1 + CONTENT_BLOCK_ID_HEX_CHARS && block_id(&bytes) != id.0 {
            return Err(FsError::backend(
                "object-store content-addressed block digest mismatch",
            ));
        }
        Ok(bytes)
    }

    fn claim_put(&self, id: &str) -> InFlightPutClaim {
        // A follower that subscribes after the leader finished still reads
        // the result: the channel keeps its last value.
        for index in inflight_put_window(id) {
            if let Some(existing) = &*self.inflight_puts[index].load()
                && existing.id == id
            {
                return InFlightPutClaim::Follower(existing.subscribe());
            }
        }
        let entry = InFlightPut::new(id);
        let leader = |slot| {
            InFlightPutClaim::Leader(InFlightPutGuard {
                entry: Arc::clone(&entry),
                entries: Arc::clone(&self.inflight_puts),
                slot,
                completed: false,
            })
        };
        for index in inflight_put_window(id) {
            let slot = &self.inflight_puts[index];
            loop {
                let current = slot.load();
                match &*current {
                    Some(existing) if existing.id == id => {
                        return InFlightPutClaim::Follower(existing.subscribe());
                    }
                    Some(_) => break,
                    None => {
                        let previous = slot.compare_and_swap(&current, Some(Arc::clone(&entry)));
                        if previous.is_none() {
                            return leader(Some(index));
                        }
                    }
                }
            }
        }
        leader(None)
    }

    async fn put_block(&self, input: BlockInput<'_>) -> Result<BlockId> {
        let bytes = input.as_ref();
        let started = self.stats.start(BlockOperation::Put);
        let id = BlockId(block_id(bytes));
        let path = self.object_path(&id)?;
        match self.claim_put(&id.0) {
            InFlightPutClaim::Follower(receiver) => match wait_for_inflight_put(receiver).await {
                Ok(()) => {
                    self.stats.success(started, 0, bytes.len() as u64);
                    Ok(id)
                }
                Err(error) => {
                    self.stats.logical_error(started);
                    Err(error)
                }
            },
            InFlightPutClaim::Leader(guard) => {
                // Only the leader needs an upload buffer. Never pin spare
                // capacity on behalf of the provider or its local cache.
                let payload = match input {
                    BlockInput::Shared(owner) if owner.len() == owner.capacity() => {
                        bytes::Bytes::from_owner(SharedBlock(owner))
                    }
                    input => bytes::Bytes::copy_from_slice(input.as_ref()),
                };
                let result = self.put_remote(&id, payload, &path, started).await;
                match result {
                    Ok(()) => {
                        guard.finish(Ok(()));
                        Ok(id)
                    }
                    Err(error) => {
                        guard.finish(Err(error.clone()));
                        Err(error)
                    }
                }
            }
        }
    }

    async fn put_remote(
        &self,
        id: &BlockId,
        bytes: bytes::Bytes,
        path: &ObjectPath,
        started: Instant,
    ) -> Result<()> {
        let result = self
            .store
            .put_opts(
                path,
                PutPayload::from(bytes.clone()),
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                },
            )
            .await;
        match result {
            Ok(_) => {
                let len = bytes.len() as u64;
                self.cache.insert_upload(&id.0, bytes);
                self.stats.success(started, 0, len);
                Ok(())
            }
            // Content addressing makes a conditional-create conflict an
            // idempotent success only after the existing object is checked.
            // The digest is still validated by comparing the immutable bytes;
            // a collision or manually-corrupted object fails closed.
            Err(object_store::Error::AlreadyExists { .. })
            | Err(object_store::Error::Precondition { .. }) => {
                self.stats.conditional_conflict();
                let existing = match self.store.get(path).await {
                    Ok(result) => match result.bytes().await {
                        Ok(bytes) => bytes,
                        Err(error) => {
                            self.cache.remove(&id.0);
                            self.stats.error(started, &error);
                            return Err(backend_error(format!(
                                "verify object-store block: {error}"
                            )));
                        }
                    },
                    Err(error) => {
                        self.cache.remove(&id.0);
                        self.stats.error(started, &error);
                        return Err(map_not_found(error));
                    }
                };
                if existing != bytes {
                    self.cache.remove(&id.0);
                    increment(&self.stats.errors);
                    return Err(backend_error(
                        "object-store content-addressed block collision",
                    ));
                }
                let len = bytes.len() as u64;
                self.cache.insert_upload(&id.0, bytes);
                self.stats.success(started, 0, len);
                Ok(())
            }
            Err(error) => {
                self.cache.remove(&id.0);
                self.stats.error(started, &error);
                Err(backend_error(format!("put object-store block: {error}")))
            }
        }
    }
}

#[async_trait]
impl SharedBlockWriter for ObjectStoreBlockStore {
    async fn put_shared(&self, bytes: &Arc<Vec<u8>>) -> Result<BlockId> {
        self.put_block(BlockInput::Shared(Arc::clone(bytes))).await
    }
}

#[async_trait]
impl BlockStore for ObjectStoreBlockStore {
    fn uses_sha256_block_ids(&self) -> bool {
        true
    }

    fn durable(&self) -> bool {
        self.durable
    }

    async fn get_for_migration(&self, id: &BlockId) -> Result<Vec<u8>> {
        let path = self.object_path(id)?;
        // Migration must check the current remote bytes rather than a cached
        // value from an earlier successful read in this process.
        let result = self.store.get(&path).await.map_err(|error| match error {
            object_store::Error::NotFound { .. } => map_get_error(error),
            error => FsError::backend(format!(
                "object-store migration block read failed ({:?})",
                classify_error(&error)
            )),
        })?;
        let bytes = result.bytes().await.map_err(|error| {
            FsError::backend(format!(
                "object-store migration block read failed ({:?})",
                classify_error(&error)
            ))
        })?;
        if id.0.len() == 1 + CONTENT_BLOCK_ID_HEX_CHARS && block_id(&bytes) != id.0 {
            return Err(FsError::backend(
                "object-store migration block digest mismatch",
            ));
        }
        Ok(bytes.to_vec())
    }

    fn shared_writer(&self) -> Option<&dyn SharedBlockWriter> {
        Some(self)
    }

    async fn put(&self, bytes: &[u8]) -> Result<BlockId> {
        self.put_block(BlockInput::Borrowed(bytes)).await
    }

    async fn read_into(&self, id: &BlockId, offset: usize, buffer: &mut [u8]) -> Result<()> {
        self.read_block(id, |bytes| {
            mount_rs_core::storage::copy_block_range(bytes, offset, buffer)
        })
        .await
    }

    fn read_batch_size(&self) -> usize {
        READ_GROUP
    }

    async fn read_batch(&self, reads: &mut [mount_rs_core::storage::BlockRead<'_>]) -> Result<()> {
        for group in reads.chunks_mut(READ_GROUP) {
            let extra = group.len() - 1;
            if extra > 0
                && let Ok(_spare) = EXTRA_READS.try_acquire_many(extra as u32)
            {
                let pending = group
                    .iter_mut()
                    .map(|range| self.read_into(range.id, range.offset, range.buffer));
                futures_util::future::try_join_all(pending).await?;
            } else {
                for range in group {
                    self.read_into(range.id, range.offset, range.buffer).await?;
                }
            }
        }
        Ok(())
    }

    async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
        self.read_block(id, |bytes| Ok(bytes.to_vec())).await
    }

    /// \`put_opts\` does not return until the object store has accepted the
    /// complete object. There are therefore no deferred uploads to drain;
    /// this is the confirmed-upload barrier required before metadata publish.
    async fn flush(&self) -> Result<()> {
        Ok(())
    }

    async fn delete(&self, id: &BlockId) -> Result<()> {
        let path = self.object_path(id)?;
        let started = self.stats.start(BlockOperation::Delete);
        let deletion = async {
            self.store.head(&path).await?;
            self.store.delete(&path).await
        }
        .await;
        if matches!(deletion, Ok(()) | Err(object_store::Error::NotFound { .. })) {
            self.cache.remove(&id.0);
        }
        match deletion {
            Ok(()) => {
                self.stats.success(started, 0, 0);
                Ok(())
            }
            Err(error) => {
                self.stats.error(started, &error);
                Err(map_not_found(error))
            }
        }
    }

    /// Reconcile only objects in this block-store prefix. Objects newer than
    /// the supplied grace period are retained because they may belong to an
    /// in-flight or ambiguous publication whose metadata result has not been
    /// reconciled.
    async fn reconcile(
        &self,
        live: &BTreeSet<BlockId>,
        grace: std::time::Duration,
    ) -> Result<BlockReconcileReport> {
        if grace.is_zero() {
            return Err(FsError::new(ErrorCode::Einval)
                .with_syscall("reconcile blocks")
                .with_message("reconciliation grace period must be positive"));
        }
        let started = self.stats.start(BlockOperation::Reconcile);
        let mut listing = self.store.list(Some(&self.prefix));
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis();
        let prefix = format!("{}/", self.prefix);
        let mut report = BlockReconcileReport::default();

        while let Some(object) = listing.next().await {
            let object = match object {
                Ok(object) => object,
                Err(error) => {
                    self.stats.error(started, &error);
                    return Err(backend_error(format!(
                        "list object-store blocks for reconciliation: {error}"
                    )));
                }
            };
            let relative = object.location.as_ref().strip_prefix(&prefix);
            let in_scope =
                relative.is_some_and(|relative| !relative.is_empty() && !relative.contains('/'));
            let id = relative
                .filter(|_| in_scope)
                .map(|relative| BlockId(relative.to_owned()));
            let valid_id = id.as_ref().is_some_and(|id| validate_block_id(id).is_ok());
            let is_live = id.as_ref().is_some_and(|id| live.contains(id));
            let Some(candidate) = classify_reconcile_candidate(
                in_scope,
                valid_id,
                is_live,
                object.last_modified.timestamp_millis(),
                now_ms,
                grace.as_millis(),
            ) else {
                continue;
            };
            report.scanned = report.scanned.saturating_add(1);
            match candidate {
                ReconcileCandidate::Protected => {
                    report.protected = report.protected.saturating_add(1);
                    continue;
                }
                ReconcileCandidate::Recent => {
                    report.recent = report.recent.saturating_add(1);
                    continue;
                }
                ReconcileCandidate::Delete => {}
            }
            match self.store.delete(&object.location).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => {
                    self.cache.remove(&id.expect("validated direct block ID").0);
                    report.deleted = report.deleted.saturating_add(1);
                }
                Err(error) => {
                    self.stats.error(started, &error);
                    return Err(backend_error(format!(
                        "delete unreferenced object-store block during reconciliation: {error}"
                    )));
                }
            }
        }
        self.stats.success(started, 0, 0);
        Ok(report)
    }
}

fn validate_prefix(prefix: &str) -> Result<ObjectPath> {
    let normalized = prefix.trim_matches('/');
    if normalized.is_empty() || normalized.contains('\0') {
        return Err(invalid_scope("block prefix must be non-empty"));
    }
    if normalized
        .split('/')
        .any(|component| component.is_empty() || component == "." || component == "..")
    {
        return Err(invalid_scope(
            "block prefix contains an unsafe path component",
        ));
    }
    Ok(ObjectPath::from(normalized.to_owned()))
}

fn validate_block_id(id: &BlockId) -> Result<()> {
    if !valid_block_id_bytes(id.0.as_bytes()) {
        return Err(invalid_scope("invalid object-store block ID"));
    }
    Ok(())
}

fn valid_block_id_bytes(bytes: &[u8]) -> bool {
    bytes.first() == Some(&(BLOCK_ID_PREFIX as u8))
        && (bytes.len() == 1 + LEGACY_BLOCK_ID_HEX_CHARS
            || bytes.len() == 1 + CONTENT_BLOCK_ID_HEX_CHARS)
        && bytes[1..]
            .iter()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

fn invalid_scope(message: &'static str) -> FsError {
    FsError::new(ErrorCode::Einval)
        .with_syscall("block path")
        .with_message(message)
}

fn map_not_found(error: object_store::Error) -> FsError {
    match error {
        object_store::Error::NotFound { .. } => {
            FsError::new(ErrorCode::Enoent).with_syscall("block object")
        }
        error => backend_error(format!("object-store block object: {error}")),
    }
}

fn map_get_error(error: object_store::Error) -> FsError {
    map_not_found(error)
}

fn block_id(bytes: &[u8]) -> String {
    format!("{BLOCK_ID_PREFIX}{}", hex::encode(Sha256::digest(bytes)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::stream::BoxStream;
    use mount_rs_core::storage::{BlockStore, ConcurrentBackingId};
    use object_store::memory::InMemory;
    use object_store::{
        GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, PutMultipartOptions,
        PutResult,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Barrier;

    mod reads;

    // Only LIST reports the fixture timestamp. Reads, writes and deletes
    // still go to the same in-memory object store.
    #[derive(Debug)]
    struct FixedListTimeStore {
        inner: Arc<InMemory>,
        modified: SystemTime,
    }

    fn store_with_list_time(
        prefix: &str,
        modified: SystemTime,
    ) -> (ObjectStoreBlockStore, Arc<InMemory>) {
        let inner = Arc::new(InMemory::new());
        let listing = FixedListTimeStore {
            inner: inner.clone(),
            modified,
        };
        let blocks = ObjectStoreBlockStore::new(Arc::new(listing), prefix, false).unwrap();
        (blocks, inner)
    }

    impl std::fmt::Display for FixedListTimeStore {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("FixedListTimeStore")
        }
    }

    #[async_trait]
    impl ObjectStore for FixedListTimeStore {
        async fn put_opts(
            &self,
            location: &ObjectPath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &ObjectPath,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &ObjectPath,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<ObjectPath>>,
        ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            let modified = self.modified;
            self.inner
                .list(prefix)
                .map(move |object| {
                    object.map(|mut meta| {
                        meta.last_modified = modified.into();
                        meta
                    })
                })
                .boxed()
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    #[derive(Debug)]
    struct InterceptStore {
        inner: Arc<InMemory>,
        get_calls: AtomicUsize,
        get_delay: Duration,
        get_gate: Option<tokio::sync::Semaphore>,
        put_calls: AtomicUsize,
        last_upload: AtomicUsize,
        marker_create_calls: AtomicUsize,
        non_atomic_create: bool,
        marker_fault_once: AtomicUsize,
        marker_get_fault_once: AtomicUsize,
        probe_fault_once: AtomicUsize,
        probe_get_fault_once: AtomicUsize,
    }

    impl InterceptStore {
        fn new(marker_fault_once: usize) -> Self {
            Self::with_inner(Arc::new(InMemory::new()), marker_fault_once, false)
        }

        fn with_inner(
            inner: Arc<InMemory>,
            marker_fault_once: usize,
            non_atomic_create: bool,
        ) -> Self {
            Self {
                inner,
                get_calls: AtomicUsize::new(0),
                get_delay: Duration::ZERO,
                get_gate: None,
                put_calls: AtomicUsize::new(0),
                last_upload: AtomicUsize::new(0),
                marker_create_calls: AtomicUsize::new(0),
                non_atomic_create,
                marker_fault_once: AtomicUsize::new(marker_fault_once),
                marker_get_fault_once: AtomicUsize::new(0),
                probe_fault_once: AtomicUsize::new(0),
                probe_get_fault_once: AtomicUsize::new(0),
            }
        }
    }

    impl std::fmt::Display for InterceptStore {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("InterceptStore")
        }
    }

    #[async_trait]
    impl ObjectStore for InterceptStore {
        async fn put_opts(
            &self,
            location: &ObjectPath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.put_calls.fetch_add(1, Ordering::SeqCst);
            self.last_upload.store(
                payload
                    .iter()
                    .next()
                    .map_or(0, |part| part.as_ptr() as usize),
                Ordering::SeqCst,
            );
            if location.as_ref().ends_with(BACKING_ID_NAME) {
                if opts.mode == PutMode::Create {
                    self.marker_create_calls.fetch_add(1, Ordering::SeqCst);
                    if self.non_atomic_create {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                        return self.inner.put(location, payload).await;
                    }
                }
                match self.marker_fault_once.swap(0, Ordering::SeqCst) {
                    1 => {
                        return Err(object_store::Error::Generic {
                            store: "InterceptStore",
                            source: Box::new(std::io::Error::other("HTTP 429 Too Many Requests")),
                        });
                    }
                    2 => {
                        self.inner.put_opts(location, payload, opts).await?;
                        return Err(object_store::Error::Generic {
                            store: "InterceptStore",
                            source: Box::new(std::io::Error::other("lost create reply")),
                        });
                    }
                    _ => {}
                }
            }
            if location.as_ref().ends_with(CONCURRENT_PROBE_NAME) {
                match self.probe_fault_once.swap(0, Ordering::SeqCst) {
                    1 => {
                        return Err(object_store::Error::Generic {
                            store: "InterceptStore",
                            source: Box::new(std::io::Error::other("HTTP 429 Too Many Requests")),
                        });
                    }
                    2 => {
                        self.inner.put_opts(location, payload, opts).await?;
                        return Err(object_store::Error::Generic {
                            store: "InterceptStore",
                            source: Box::new(std::io::Error::other("lost probe create reply")),
                        });
                    }
                    3 => {
                        return Err(object_store::Error::Precondition {
                            path: location.to_string(),
                            source: Box::new(std::io::Error::other("conflict before visibility")),
                        });
                    }
                    _ => {}
                }
            }
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &ObjectPath,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &ObjectPath,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            if location.as_ref().ends_with(BACKING_ID_NAME)
                && self.marker_get_fault_once.swap(0, Ordering::SeqCst) == 1
            {
                return Err(object_store::Error::Generic {
                    store: "InterceptStore",
                    source: Box::new(std::io::Error::other("HTTP 429 Too Many Requests")),
                });
            }
            if location.as_ref().ends_with(CONCURRENT_PROBE_NAME) {
                let failure = self.probe_get_fault_once.swap(0, Ordering::SeqCst);
                if matches!(failure, 1 | 2) {
                    return Err(object_store::Error::Generic {
                        store: "InterceptStore",
                        source: Box::new(std::io::Error::other(if failure == 1 {
                            "HTTP 429 Too Many Requests"
                        } else {
                            "connection reset by peer"
                        })),
                    });
                }
            }
            let head = options.head;
            let result = self.inner.get_opts(location, options).await;
            if !head {
                self.get_calls.fetch_add(1, Ordering::SeqCst);
                if let Some(gate) = &self.get_gate {
                    gate.acquire().await.unwrap().forget();
                }
                if !self.get_delay.is_zero() {
                    tokio::time::sleep(self.get_delay).await;
                }
            }
            result
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<ObjectPath>>,
        ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    #[tokio::test]
    async fn signed_two_client_gate_rejects_non_atomic_create_before_volume_claim() {
        let backing = Arc::new(InMemory::new());
        let first = Arc::new(InterceptStore::with_inner(backing.clone(), 0, true));
        let second = Arc::new(InterceptStore::with_inner(backing.clone(), 0, true));
        let selected_prefix = "test-owned/non-atomic/blocks";
        let prefix = generate_private_qualification_prefix(selected_prefix).unwrap();

        let error = prove_two_configured_clients(
            first.clone(),
            second.clone(),
            first.clone(),
            second.clone(),
            &prefix,
        )
        .await
        .expect_err("a backend that accepts both conditional Creates is unsafe for MRC2");
        assert!(
            error.is(ErrorCode::Enotsup),
            "unexpected gate failure: {error}"
        );
        assert_eq!(
            first.marker_create_calls.load(Ordering::SeqCst)
                + second.marker_create_calls.load(Ordering::SeqCst),
            2,
            "both signed clients must attempt distinct Creates"
        );
        let path = ObjectPath::from(selected_prefix);
        let remaining = backing.list(Some(&path)).collect::<Vec<_>>().await;
        assert!(
            remaining.is_empty(),
            "gate leaked a private or production marker: {remaining:?}"
        );
    }

    #[tokio::test]
    async fn backing_identity_existing_probe_does_not_put_hot_key_again() {
        let store = InterceptStore::new(0);
        probe_configured_concurrent_prefix(&store, "probe/blocks")
            .await
            .unwrap();
        probe_configured_concurrent_prefix(&store, "probe/blocks")
            .await
            .unwrap();
        assert_eq!(store.put_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn configured_prefix_probe_retries_a_throttled_create() {
        let store = InterceptStore::new(0);
        store.probe_fault_once.store(1, Ordering::SeqCst);
        probe_configured_concurrent_prefix(&store, "probe/throttle")
            .await
            .unwrap();
        assert_eq!(store.put_calls.load(Ordering::SeqCst), 2);
        let path = ObjectPath::from("probe/throttle/_mount-rs-concurrent-probe-v1");
        assert_eq!(
            store
                .inner
                .get(&path)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            CONCURRENT_PROBE_BYTES
        );
    }

    #[tokio::test]
    async fn configured_prefix_probe_reads_the_winner_after_a_lost_reply() {
        let store = InterceptStore::new(0);
        store.probe_fault_once.store(2, Ordering::SeqCst);
        probe_configured_concurrent_prefix(&store, "probe/lost-reply")
            .await
            .unwrap();
        assert_eq!(
            store.put_calls.load(Ordering::SeqCst),
            1,
            "an accepted create must not be replayed"
        );
        probe_configured_concurrent_prefix(&store, "probe/lost-reply")
            .await
            .unwrap();
        assert_eq!(
            store.put_calls.load(Ordering::SeqCst),
            1,
            "reopen must remain read-only"
        );
    }

    #[tokio::test]
    async fn configured_prefix_probe_retries_a_conflict_without_a_visible_winner() {
        let store = InterceptStore::new(0);
        store.probe_fault_once.store(3, Ordering::SeqCst);
        probe_configured_concurrent_prefix(&store, "probe/conflict")
            .await
            .unwrap();
        assert_eq!(store.put_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn configured_prefix_probe_retries_a_throttled_direct_get() {
        let store = InterceptStore::new(0);
        store.probe_get_fault_once.store(1, Ordering::SeqCst);
        probe_configured_concurrent_prefix(&store, "probe/get-throttle")
            .await
            .unwrap();
        assert_eq!(store.put_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn configured_prefix_probe_retries_a_temporary_transport_get() {
        let store = InterceptStore::new(0);
        store.probe_get_fault_once.store(2, Ordering::SeqCst);
        probe_configured_concurrent_prefix(&store, "probe/reset")
            .await
            .unwrap();
        assert_eq!(store.put_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn backing_identity_race_returns_one_persisted_id() {
        let backing = Arc::new(InMemory::new());
        let start = Arc::new(Barrier::new(32));
        let mut clients = Vec::new();
        for index in 1..=32_u8 {
            let backing = backing.clone();
            let start = start.clone();
            clients.push(tokio::spawn(async move {
                let blocks = ObjectStoreBlockStore::new(backing.clone(), "race/blocks", true)
                    .expect("client block scope");
                let candidate = ConcurrentBackingId::from_bytes([index; 16])
                    .expect("distinct nonzero candidate");
                start.wait().await;
                prepare_configured_backing_id_with_candidate(backing.as_ref(), &blocks, candidate)
                    .await
            }));
        }
        let mut selected = Vec::new();
        for client in clients {
            selected.push(client.await.expect("client task").expect("claimed marker"));
        }
        let marker = ObjectPath::from("race/blocks/_mount-rs-backing-id-v2");
        let stored = backing
            .get(&marker)
            .await
            .expect("one persisted marker")
            .bytes()
            .await
            .expect("marker bytes");
        assert_eq!(stored.len(), 20);
        assert_eq!(&stored[..4], b"MRC2");
        let persisted = ConcurrentBackingId::from_bytes(stored[4..].try_into().unwrap()).unwrap();
        assert!(selected.iter().all(|id| *id == persisted));
    }

    #[tokio::test]
    async fn backing_identity_scope_and_read_only_verification_fail_closed() {
        let first_store = Arc::new(InterceptStore::new(0));
        let first = ObjectStoreBlockStore::new(first_store.clone(), "scope/first", true).unwrap();
        let same_prefix =
            ObjectStoreBlockStore::new(first_store.clone(), "scope/first", true).unwrap();
        let sibling =
            ObjectStoreBlockStore::new(first_store.clone(), "scope/sibling", true).unwrap();
        let other_store = Arc::new(InMemory::new());
        let other = ObjectStoreBlockStore::new(other_store.clone(), "scope/first", true).unwrap();

        assert!(
            first
                .prepare_concurrent_backing()
                .await
                .unwrap_err()
                .is(ErrorCode::Enotsup)
        );
        let selected = prepare_configured_backing_id(first_store.as_ref(), &first)
            .await
            .unwrap();
        let writes = first_store.put_calls.load(Ordering::SeqCst);
        assert_eq!(
            prepare_configured_backing_id(first_store.as_ref(), &same_prefix)
                .await
                .unwrap(),
            selected
        );
        assert_eq!(
            first_store.put_calls.load(Ordering::SeqCst),
            writes,
            "reopen must GET without PUT"
        );
        assert!(
            first
                .verify_concurrent_backing(selected)
                .await
                .unwrap_err()
                .is(ErrorCode::Enotsup)
        );
        verify_configured_backing_id(first_store.as_ref(), &first, selected)
            .await
            .unwrap();

        let sibling_id = prepare_configured_backing_id(first_store.as_ref(), &sibling)
            .await
            .unwrap();
        let other_id = prepare_configured_backing_id(other_store.as_ref(), &other)
            .await
            .unwrap();
        assert_ne!(sibling_id, selected);
        assert_ne!(other_id, selected);
        assert!(
            verify_configured_backing_id(first_store.as_ref(), &first, sibling_id)
                .await
                .unwrap_err()
                .is(ErrorCode::Estale)
        );

        let path = first.backing_id_path();
        first_store.inner.delete(&path).await.unwrap();
        let writes = first_store.put_calls.load(Ordering::SeqCst);
        assert!(
            verify_configured_backing_id(first_store.as_ref(), &first, selected)
                .await
                .unwrap_err()
                .is(ErrorCode::Estale)
        );
        assert_eq!(
            first_store.put_calls.load(Ordering::SeqCst),
            writes,
            "verification must not repair a missing marker"
        );
        assert!(matches!(
            first_store.inner.get(&path).await,
            Err(object_store::Error::NotFound { .. })
        ));
    }

    #[tokio::test]
    async fn backing_identity_rejects_tampering_and_inconsistent_signed_views() {
        let first_store = Arc::new(InMemory::new());
        let blocks =
            ObjectStoreBlockStore::new(first_store.clone(), "tamper/blocks", true).unwrap();
        let selected = prepare_configured_backing_id(first_store.as_ref(), &blocks)
            .await
            .unwrap();
        let path = blocks.backing_id_path();
        for replacement in [
            b"MRC1"
                .iter()
                .copied()
                .chain(selected.as_bytes())
                .collect::<Vec<_>>(),
            b"MRC2"
                .iter()
                .copied()
                .chain([0_u8; 16])
                .collect::<Vec<_>>(),
            b"MRC2"
                .iter()
                .copied()
                .chain(selected.as_bytes())
                .chain([0])
                .collect::<Vec<_>>(),
        ] {
            first_store
                .put(&path, PutPayload::from(replacement))
                .await
                .unwrap();
            assert!(
                verify_configured_backing_id(first_store.as_ref(), &blocks, selected)
                    .await
                    .unwrap_err()
                    .is(ErrorCode::Estale)
            );
            assert!(
                prepare_configured_backing_id(first_store.as_ref(), &blocks)
                    .await
                    .unwrap_err()
                    .is(ErrorCode::Estale)
            );
        }

        let second_store = Arc::new(InMemory::new());
        let first_id = ConcurrentBackingId::from_bytes([1; 16]).unwrap();
        let second_id = ConcurrentBackingId::from_bytes([2; 16]).unwrap();
        for (store, id) in [(&first_store, first_id), (&second_store, second_id)] {
            let mut marker = b"MRC2".to_vec();
            marker.extend_from_slice(&id.as_bytes());
            store.put(&path, PutPayload::from(marker)).await.unwrap();
        }
        assert!(
            verify_configured_backing_id(second_store.as_ref(), &blocks, first_id)
                .await
                .unwrap_err()
                .is(ErrorCode::Estale)
        );
    }

    #[tokio::test]
    async fn backing_identity_reconciles_throttle_and_lost_create_reply_by_direct_get() {
        for fault in [1, 2] {
            let store = Arc::new(InterceptStore::new(fault));
            let blocks = ObjectStoreBlockStore::new(store.clone(), "fault/blocks", true).unwrap();
            let candidate = ConcurrentBackingId::from_bytes([fault as u8; 16]).unwrap();
            let selected =
                prepare_configured_backing_id_with_candidate(store.as_ref(), &blocks, candidate)
                    .await
                    .unwrap();
            assert_eq!(selected, candidate);
            verify_configured_backing_id(store.as_ref(), &blocks, candidate)
                .await
                .unwrap();
            assert_eq!(
                store.put_calls.load(Ordering::SeqCst),
                if fault == 1 { 2 } else { 1 }
            );
        }
    }

    #[tokio::test]
    async fn backing_identity_verify_retries_temporary_direct_read_without_writing() {
        let store = Arc::new(InterceptStore::new(0));
        let blocks =
            ObjectStoreBlockStore::new(store.clone(), "verify-throttle/blocks", true).unwrap();
        let selected = prepare_configured_backing_id(store.as_ref(), &blocks)
            .await
            .unwrap();
        let writes = store.put_calls.load(Ordering::SeqCst);
        store.marker_get_fault_once.store(1, Ordering::SeqCst);
        verify_configured_backing_id(store.as_ref(), &blocks, selected)
            .await
            .unwrap();
        assert_eq!(store.put_calls.load(Ordering::SeqCst), writes);
    }

    #[tokio::test]
    async fn backing_identity_retries_a_throttled_direct_get() {
        let store = Arc::new(InterceptStore::new(0));
        store.marker_get_fault_once.store(1, Ordering::SeqCst);
        let blocks = ObjectStoreBlockStore::new(store.clone(), "get-fault/blocks", true).unwrap();
        let id = prepare_configured_backing_id_with_candidate(
            store.as_ref(),
            &blocks,
            ConcurrentBackingId::from_bytes([3; 16]).unwrap(),
        )
        .await
        .unwrap();
        verify_configured_backing_id(store.as_ref(), &blocks, id)
            .await
            .unwrap();
        assert_eq!(store.put_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn backing_identity_marker_is_outside_reconciliation_block_names() {
        let store = Arc::new(InMemory::new());
        let blocks =
            ObjectStoreBlockStore::new(store.clone(), "reconcile-authority/blocks", true).unwrap();
        let selected = prepare_configured_backing_id(store.as_ref(), &blocks)
            .await
            .unwrap();
        let id = blocks.put(b"one valid data block").await.unwrap();
        let report = blocks
            .reconcile(&BTreeSet::from([id]), Duration::from_secs(60))
            .await
            .unwrap();
        assert_eq!(report.scanned, 1);
        assert_eq!(report.deleted, 0);
        verify_configured_backing_id(store.as_ref(), &blocks, selected)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn backing_identity_migration_read_bypasses_stale_cache() {
        let backing = Arc::new(InMemory::new());
        let blocks = ObjectStoreBlockStore::new(backing.clone(), "migration/blocks", true).unwrap();
        let id = blocks.put(b"original immutable bytes").await.unwrap();
        assert_eq!(blocks.get(&id).await.unwrap(), b"original immutable bytes");
        let path = ObjectPath::from(format!("migration/blocks/{}", id.0));
        backing
            .put(&path, PutPayload::from(b"changed behind cache".to_vec()))
            .await
            .unwrap();
        assert_eq!(blocks.get(&id).await.unwrap(), b"original immutable bytes");
        assert!(
            blocks
                .get_for_migration(&id)
                .await
                .expect_err("migration must see the damaged remote content")
                .is(ErrorCode::Eio)
        );
    }

    #[tokio::test]
    async fn backing_identity_migration_reads_a_legacy_short_id_directly() {
        let backing = Arc::new(InMemory::new());
        let blocks = ObjectStoreBlockStore::new(backing.clone(), "legacy/blocks", true).unwrap();
        let id = BlockId("b0123456789abcdef0123456789abcdef".to_owned());
        let path = ObjectPath::from(format!("legacy/blocks/{}", id.0));
        backing
            .put(&path, PutPayload::from(b"legacy bytes".to_vec()))
            .await
            .unwrap();
        assert_eq!(
            blocks
                .get_for_migration(&id)
                .await
                .expect("direct legacy read"),
            b"legacy bytes"
        );
    }

    async fn stores() -> (ObjectStoreBlockStore, ObjectStoreBlockStore, Arc<InMemory>) {
        let object_store = Arc::new(InMemory::new());
        let first =
            ObjectStoreBlockStore::new(object_store.clone(), "vol-a/blocks", false).unwrap();
        let second =
            ObjectStoreBlockStore::new(object_store.clone(), "vol-b/blocks", false).unwrap();
        (first, second, object_store)
    }

    #[tokio::test]
    async fn concurrent_put_claims_share_one_completion() {
        let (store, _, _) = stores().await;
        let id = "bshared";
        let leader = match store.claim_put(id) {
            InFlightPutClaim::Leader(guard) => guard,
            InFlightPutClaim::Follower(_) => panic!("first claim must be the leader"),
        };
        let follower = match store.claim_put(id) {
            InFlightPutClaim::Follower(receiver) => receiver,
            InFlightPutClaim::Leader(_) => panic!("second claim must be a follower"),
        };

        leader.finish(Ok(()));
        wait_for_inflight_put(follower).await.unwrap();
        assert!(matches!(store.claim_put(id), InFlightPutClaim::Leader(_)));
    }

    #[tokio::test]
    async fn late_put_subscriber_observes_the_actual_completion() {
        let (store, _, _) = stores().await;
        for success in [true, false] {
            let InFlightPutClaim::Leader(leader) = store.claim_put("bshared") else {
                panic!("first claim should start an upload");
            };
            // A second caller found the matching entry and was preempted
            // before subscribe(). At this point there are no receivers.
            let observed = Arc::clone(&leader.entry);
            leader.finish(if success {
                Ok(())
            } else {
                Err(FsError::new(ErrorCode::Enospc))
            });
            let late = observed.subscribe();
            drop(observed);
            let result = wait_for_inflight_put(late).await;
            if success {
                result.unwrap();
            } else {
                assert!(result.unwrap_err().is(ErrorCode::Enospc));
            }
        }
    }

    #[tokio::test]
    async fn canceled_put_claim_releases_followers() {
        let (store, _, _) = stores().await;
        let id = "bcanceled";
        let leader = match store.claim_put(id) {
            InFlightPutClaim::Leader(guard) => guard,
            InFlightPutClaim::Follower(_) => panic!("first claim must be the leader"),
        };
        let follower = match store.claim_put(id) {
            InFlightPutClaim::Follower(receiver) => receiver,
            InFlightPutClaim::Leader(_) => panic!("second claim must be a follower"),
        };

        drop(leader);
        assert!(
            wait_for_inflight_put(follower)
                .await
                .unwrap_err()
                .is(ErrorCode::Eio)
        );
    }

    #[tokio::test]
    async fn upload_and_cache_share_only_an_exact_whole_allocation() {
        let remote = Arc::new(InterceptStore::new(0));
        let store = ObjectStoreBlockStore::new(remote.clone(), "objects", false).unwrap();
        let data = Arc::new(vec![42; 4096]);
        let id = store.put(&data).await.unwrap();
        let cached = || {
            let ptr = store
                .cache
                .read(&id.0, |bytes| {
                    assert_eq!(bytes, data.as_slice());
                    bytes.as_ptr() as usize
                })
                .ok()
                .unwrap();
            assert_eq!(ptr, remote.last_upload.load(Ordering::SeqCst));
            ptr
        };
        assert_ne!(cached(), data.as_ptr() as usize);

        // A verified create conflict must still consult the provider.
        let writer = store.shared_writer().unwrap();
        assert_eq!(writer.put_shared(&data).await.unwrap(), id);
        assert_eq!(cached(), data.as_ptr() as usize);
        let mut spare = Vec::with_capacity(65536);
        spare.extend_from_slice(&data);
        let spare = Arc::new(spare);
        assert_eq!(writer.put_shared(&spare).await.unwrap(), id);
        assert_ne!(cached(), spare.as_ptr() as usize);
        assert_eq!(remote.put_calls.load(Ordering::SeqCst), 3);
        assert_eq!(remote.get_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn put_reuses_a_completed_inflight_upload() {
        let (store, _, _) = stores().await;
        let bytes = b"coalesced bytes";
        let id = block_id(bytes);
        let leader = match store.claim_put(&id) {
            InFlightPutClaim::Leader(guard) => guard,
            InFlightPutClaim::Follower(_) => panic!("first claim must be the leader"),
        };
        let waiting_store = store.clone();
        let put = tokio::spawn(async move { waiting_store.put(bytes).await });
        tokio::task::yield_now().await;

        store.cache.insert(&id, bytes);
        leader.finish(Ok(()));
        assert_eq!(put.await.unwrap().unwrap(), BlockId(id));
        assert_eq!(store.stats().puts, 1);
        assert_eq!(store.stats().successes, 1);
    }

    #[tokio::test]
    async fn puts_are_confirmed_immutable_and_scoped() {
        let (first, second, object_store) = stores().await;
        assert!(!first.durable());
        assert_eq!(first.prefix(), "vol-a/blocks");

        let first_id = first.put(b"first bytes").await.unwrap();
        let second_id = first.put(b"first bytes").await.unwrap();
        assert_eq!(
            first_id, second_id,
            "object-store blocks are content-addressed"
        );
        assert_eq!(first.get(&first_id).await.unwrap(), b"first bytes");
        assert_eq!(first.get(&second_id).await.unwrap(), b"first bytes");
        first.flush().await.unwrap();

        assert!(
            second
                .get(&first_id)
                .await
                .unwrap_err()
                .is(ErrorCode::Enoent)
        );
        assert!(
            second
                .delete(&first_id)
                .await
                .unwrap_err()
                .is(ErrorCode::Enoent)
        );
        assert_eq!(first.get(&first_id).await.unwrap(), b"first bytes");

        let listing = object_store
            .list_with_delimiter(Some(&ObjectPath::from("vol-a/blocks")))
            .await
            .unwrap();
        assert_eq!(listing.objects.len(), 1);
        assert!(
            listing
                .objects
                .iter()
                .all(|object| object.location.as_ref().starts_with("vol-a/blocks/b"))
        );
    }

    #[tokio::test]
    async fn conditional_create_replay_checks_existing_bytes_before_success() {
        let object_store = Arc::new(InMemory::new());
        let matching =
            ObjectStoreBlockStore::new(object_store.clone(), "matching/blocks", false).unwrap();
        let conflicting =
            ObjectStoreBlockStore::new(object_store.clone(), "conflicting/blocks", false).unwrap();

        // Exercise distinct object IDs so every case begins with a fresh
        // conditional create against the provider.
        for value in 0..16u8 {
            let bytes = [value];
            let id = block_id(&bytes);
            let matching_path = ObjectPath::from(format!("matching/blocks/{id}"));
            object_store
                .put(&matching_path, PutPayload::from(bytes.to_vec()))
                .await
                .unwrap();
            assert_eq!(matching.put(&bytes).await.unwrap(), BlockId(id.clone()));
            assert_eq!(matching.get(&BlockId(id.clone())).await.unwrap(), bytes);

            let conflicting_path = ObjectPath::from(format!("conflicting/blocks/{id}"));
            let different_bytes = [value, 0];
            object_store
                .put(
                    &conflicting_path,
                    PutPayload::from(different_bytes.to_vec()),
                )
                .await
                .unwrap();
            assert!(
                conflicting
                    .put(&bytes)
                    .await
                    .unwrap_err()
                    .is(ErrorCode::Eio),
                "a different object at a content-addressed path must fail closed"
            );
            assert_eq!(
                object_store
                    .get(&conflicting_path)
                    .await
                    .unwrap()
                    .bytes()
                    .await
                    .unwrap(),
                different_bytes.as_slice(),
                "a failed replay must preserve the existing object"
            );
        }

        assert_eq!(matching.stats().conditional_conflicts, 16);
        assert_eq!(matching.stats().successes, 32);
        assert_eq!(conflicting.stats().conditional_conflicts, 16);
        assert_eq!(conflicting.stats().errors, 16);
    }

    #[tokio::test]
    async fn range_reads_verify_the_entire_block_before_modifying_the_buffer() {
        let backing = Arc::new(InMemory::new());
        let store = ObjectStoreBlockStore::new(backing.clone(), "volume/blocks", true).unwrap();
        let id = store.put(b"abc").await.unwrap();
        assert_eq!(
            id.0,
            "bba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        let path = store.object_path(&id).unwrap();
        store.cache.remove(&id.0);
        backing
            .put(&path, PutPayload::from(b"abd".to_vec()))
            .await
            .unwrap();
        let mut range = [42; 2];
        assert!(
            store
                .read_into(&id, 0, &mut range)
                .await
                .unwrap_err()
                .is(ErrorCode::Eio)
        );
        assert_eq!(range, [42; 2]);

        backing
            .put(&path, PutPayload::from(b"abc".to_vec()))
            .await
            .unwrap();
        store.read_into(&id, 0, &mut range).await.unwrap();
        assert_eq!(&range, b"ab");
        store.read_into(&id, 1, &mut range).await.unwrap();
        assert_eq!(&range, b"bc");
        let stats = store.stats();
        assert_eq!(stats.cache_hits, 1);
        assert_eq!(stats.errors, 1);
        assert_eq!(stats.bytes_read, 6);
    }

    #[tokio::test]
    async fn get_rejects_remote_bytes_that_do_not_match_content_block_id() {
        let backing = Arc::new(InMemory::new());
        let writer = ObjectStoreBlockStore::new(backing.clone(), "volume/blocks", true).unwrap();
        let id = writer.put(b"original block").await.unwrap();
        let path = ObjectPath::from(format!("volume/blocks/{}", id.0));
        backing
            .put(&path, PutPayload::from(b"corrupted block".to_vec()))
            .await
            .unwrap();

        let reader = ObjectStoreBlockStore::new(backing.clone(), "volume/blocks", true).unwrap();
        let error = reader
            .get(&id)
            .await
            .expect_err("content-addressed block bytes must be verified before returning");
        assert!(error.is(ErrorCode::Eio));

        backing
            .put(&path, PutPayload::from(b"original block".to_vec()))
            .await
            .unwrap();
        assert_eq!(reader.get(&id).await.unwrap(), b"original block");
    }

    #[tokio::test]
    async fn get_preserves_legacy_short_block_ids_without_a_full_digest() {
        let backing = Arc::new(InMemory::new());
        let id = BlockId("b0123456789abcdef0123456789abcdef".to_owned());
        backing
            .put(
                &ObjectPath::from(format!("volume/blocks/{}", id.0)),
                PutPayload::from(b"legacy block".to_vec()),
            )
            .await
            .unwrap();

        let reader = ObjectStoreBlockStore::new(backing, "volume/blocks", true).unwrap();
        assert_eq!(reader.get(&id).await.unwrap(), b"legacy block");
    }

    #[tokio::test]
    async fn cached_put_recreates_a_block_deleted_by_another_client() {
        let backing = Arc::new(InMemory::new());
        let writer = ObjectStoreBlockStore::new(backing.clone(), "volume/blocks", true).unwrap();
        let body = b"reused after remote deletion";
        let id = writer.put(body).await.unwrap();
        let path = ObjectPath::from(format!("volume/blocks/{}", id.0));
        backing.delete(&path).await.unwrap();

        assert_eq!(writer.put(body).await.unwrap(), id);
        let fresh_reader = ObjectStoreBlockStore::new(backing, "volume/blocks", true).unwrap();
        assert_eq!(fresh_reader.get(&id).await.unwrap(), body);
    }

    #[tokio::test]
    async fn cached_put_rejects_a_replaced_remote_block() {
        let backing = Arc::new(InMemory::new());
        let writer = ObjectStoreBlockStore::new(backing.clone(), "volume/blocks", true).unwrap();
        let body = b"original immutable block";
        let id = writer.put(body).await.unwrap();
        let path = ObjectPath::from(format!("volume/blocks/{}", id.0));
        backing
            .put(&path, PutPayload::from(b"different remote bytes".to_vec()))
            .await
            .unwrap();

        let error = writer
            .put(body)
            .await
            .expect_err("cached bytes do not prove the remote object still has that identity");
        assert!(error.is(ErrorCode::Eio));
        let read_error = writer
            .get(&id)
            .await
            .expect_err("a verified remote collision must invalidate the writer's cached block");
        assert!(read_error.is(ErrorCode::Eio));
    }

    #[tokio::test]
    async fn volatility_is_explicit_and_missing_or_invalid_blocks_fail_closed() {
        let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let volatile = ObjectStoreBlockStore::new(object_store.clone(), "blocks", false).unwrap();
        let unrelated: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let declared_durable = ObjectStoreBlockStore::new(unrelated, "blocks", true).unwrap();
        assert!(!volatile.durable());
        assert!(declared_durable.durable());
        assert!(
            volatile
                .prepare_concurrent_backing()
                .await
                .expect_err("an injected object store does not prove a shared backing")
                .is(ErrorCode::Enotsup)
        );
        assert!(
            declared_durable
                .prepare_concurrent_backing()
                .await
                .expect_err("durability declarations do not prove a shared backing")
                .is(ErrorCode::Enotsup)
        );

        let missing = BlockId("b00000000000000000000000000000000".to_owned());
        assert!(
            volatile
                .get(&missing)
                .await
                .unwrap_err()
                .is(ErrorCode::Enoent)
        );
        assert!(
            volatile
                .delete(&missing)
                .await
                .unwrap_err()
                .is(ErrorCode::Enoent)
        );
        for invalid in [
            BlockId("../other".to_owned()),
            BlockId("bUPPER00000000000000000000000000".to_owned()),
            BlockId("b0000/other".to_owned()),
        ] {
            assert!(
                volatile
                    .get(&invalid)
                    .await
                    .unwrap_err()
                    .is(ErrorCode::Einval)
            );
            assert!(
                volatile
                    .delete(&invalid)
                    .await
                    .unwrap_err()
                    .is(ErrorCode::Einval)
            );
        }
        assert!(
            ObjectStoreBlockStore::new(Arc::new(InMemory::new()), "blocks/../other", false,)
                .is_err()
        );
    }

    #[tokio::test]
    async fn configured_prefix_probe_is_idempotent_and_detects_a_changed_object() {
        let backing = InMemory::new();
        probe_configured_concurrent_prefix(&backing, "volume/blocks")
            .await
            .unwrap();
        probe_configured_concurrent_prefix(&backing, "volume/blocks")
            .await
            .unwrap();
        let path = ObjectPath::from(format!("volume/blocks/{CONCURRENT_PROBE_NAME}"));
        backing
            .put(&path, PutPayload::from(b"changed".to_vec()))
            .await
            .unwrap();
        assert!(
            probe_configured_concurrent_prefix(&backing, "volume/blocks")
                .await
                .expect_err("a service changing the capability marker must fail closed")
                .is(ErrorCode::Eio)
        );
    }

    #[tokio::test]
    async fn delete_is_confirmed_and_does_not_alias_another_prefix() {
        let (first, second, _) = stores().await;
        let id = first.put(&[0, 255, 3]).await.unwrap();
        first.delete(&id).await.unwrap();
        assert!(first.get(&id).await.unwrap_err().is(ErrorCode::Enoent));
        assert!(second.get(&id).await.unwrap_err().is(ErrorCode::Enoent));
        assert!(first.delete(&id).await.unwrap_err().is(ErrorCode::Enoent));
    }

    #[test]
    fn contended_uploads_bound_entries_and_removal_orders_after_queued_data() {
        let cache = ObjectStoreBlockCache::default();
        cache.insert("warm", b"stored");
        assert!(cache.arriving.get().is_none());
        let turn = cache.state.lock().unwrap();
        for i in 0..INFLIGHT_PUT_SLOTS {
            cache.insert(&format!("held-{i}"), b"x");
        }
        let extra = Arc::new(vec![2; 8]);
        let weak = Arc::downgrade(&extra);
        cache.insert_upload("overflow", bytes::Bytes::from_owner(SharedBlock(extra)));
        assert!(weak.upgrade().is_none());
        let pending = cache.arriving.get().unwrap();
        assert_eq!(pending.len(), INFLIGHT_PUT_SLOTS);
        assert_eq!(pending.reserved_bytes(), INFLIGHT_PUT_SLOTS);
        drop(turn);
        cache.remove("held-0");
        assert!(pending.is_empty());
        assert_eq!(pending.reserved_bytes(), 0);
        assert!(cache.get("overflow").is_none());
        assert!(cache.get("held-0").is_none());
        assert_eq!(cache.get("held-1").unwrap(), b"x");
        assert_eq!(cache.get("warm").unwrap(), b"stored");
    }

    #[test]
    fn contended_uploads_charge_each_buffer_and_release_superseded_owners() {
        let cache = ObjectStoreBlockCache::default();
        let turn = cache.state.lock().unwrap();
        // Charge clones independently without allocating 64 MiB in the test.
        let payload = Arc::new(vec![42; MAX_CACHE_BYTES / 64]);
        let weak = Arc::downgrade(&payload);
        let bytes = bytes::Bytes::from_owner(SharedBlock(payload));
        for _ in 0..64 {
            cache.insert_upload("same", bytes.clone());
        }
        drop(bytes);
        cache.insert("extra", b"x");
        let pending = cache.arriving.get().unwrap();
        assert_eq!(pending.len(), 64);
        assert_eq!(pending.reserved_bytes(), MAX_CACHE_BYTES);
        drop(turn);
        cache.settle();
        assert!(pending.is_empty());
        assert_eq!(pending.reserved_bytes(), 0);
        assert!(cache.get("extra").is_none());
        assert!(weak.upgrade().is_some());
        cache.remove("same");
        assert!(weak.upgrade().is_none());
        cache.insert("again", b"x");
        assert_eq!(cache.get("again").unwrap(), b"x");
    }

    #[test]
    fn a_full_front_window_still_serves_the_index_and_shares_keys() {
        let cache = ObjectStoreBlockCache::default();
        let ids = (0..=CACHE_FRONT_PROBE)
            .map(|i| format!("{i}-0123456789abcdef"))
            .collect::<Vec<_>>();
        for (i, id) in ids.iter().enumerate() {
            cache.insert(id, &[i as u8]);
        }
        let last = ids.last().unwrap();
        assert!(cache.front.visit(last, |entry| entry.is_none()));
        for (i, id) in ids.iter().enumerate() {
            assert_eq!(cache.get(id).unwrap(), [i as u8]);
        }
        cache.remove(&ids[0]);
        assert!(cache.get(&ids[0]).is_none());
        assert_eq!(cache.get(last).unwrap(), [CACHE_FRONT_PROBE as u8]);
        let state = cache.state.lock().unwrap();
        for (key, entry) in &state.entries {
            assert!(Arc::ptr_eq(key, &entry.hot.key));
            assert!(Arc::ptr_eq(key, &state.recency[&entry.linked]));
        }
    }

    #[test]
    fn a_read_sweep_preserves_eviction_order_without_relinking_every_entry() {
        let cache = ObjectStoreBlockCache::default();
        for key in ["a", "b", "c"] {
            cache.insert(key, key.as_bytes());
        }
        for key in ["c", "b", "a"] {
            assert_eq!(cache.get(key).unwrap(), key.as_bytes());
        }
        {
            let mut state = cache.state.lock().unwrap();
            let old = cache.evict_oldest(&mut state).unwrap();
            cache.front.retract(&old);
            assert_eq!(old.key.as_ref(), "a");
            assert_eq!(state.sequence, 6);
        }
        cache.insert("d", b"d");
        assert_eq!(cache.get("b").unwrap(), b"b");
        let mut state = cache.state.lock().unwrap();
        for victim in ["c", "d", "b"] {
            let old = cache.evict_oldest(&mut state).unwrap();
            cache.front.retract(&old);
            assert_eq!(old.key.as_ref(), victim);
        }
        assert_eq!(state.bytes, 0);
    }

    #[tokio::test]
    async fn cached_blocks_serve_ranges_and_keep_recently_hit_entries() {
        let (store, _, _) = stores().await;
        let id = store.put(b"0123456789").await.unwrap();
        let mut range = [0; 4];
        store.read_into(&id, 3, &mut range).await.unwrap();
        assert_eq!(&range, b"3456");
        assert_eq!(store.stats().cache_hits, 1);
        // Past the end of the block is an error, cached or not.
        assert!(store.read_into(&id, 8, &mut range).await.is_err());
        store.cache.remove(&id.0);
        store.read_into(&id, 6, &mut range).await.unwrap();
        assert_eq!(&range, b"6789");

        // A hit moves an entry behind everything linked before it, so the
        // entry evicted at capacity is the oldest one never read since.
        let cache = ObjectStoreBlockCache::default();
        for index in 0..MAX_CACHE_ENTRIES {
            cache.insert(&format!("b{index}"), b"x");
        }
        assert_eq!(cache.get("b0").unwrap(), b"x");
        cache.insert("overflow", b"y");
        assert!(cache.get("b0").is_some());
        assert!(cache.get("b1").is_none());
        assert!(cache.get("overflow").is_some());
        cache.insert("overflow", b"replaced");
        assert_eq!(cache.get("overflow").unwrap(), b"replaced");
        let state = cache.state.lock().unwrap();
        assert_eq!(state.entries.len(), MAX_CACHE_ENTRIES);
        assert_eq!(state.recency.len(), MAX_CACHE_ENTRIES);
        assert_eq!(state.bytes, MAX_CACHE_ENTRIES - 1 + b"replaced".len());
    }

    #[tokio::test]
    async fn stats_are_bounded_shared_and_classify_missing_objects() {
        let (first, _, _) = stores().await;
        let clone = first.clone();
        let id = clone.put(b"stats").await.unwrap();
        assert_eq!(first.get(&id).await.unwrap(), b"stats");

        let missing = BlockId("b00000000000000000000000000000000".to_owned());
        assert!(first.get(&missing).await.unwrap_err().is(ErrorCode::Enoent));
        assert!(
            first
                .delete(&missing)
                .await
                .unwrap_err()
                .is(ErrorCode::Enoent)
        );

        let stats = first.stats();
        assert_eq!(stats.puts, 1);
        assert_eq!(stats.gets, 2);
        assert_eq!(stats.deletes, 1);
        assert_eq!(stats.successes, 2);
        assert_eq!(stats.errors, 2);
        assert_eq!(stats.bytes_written, 5);
        assert_eq!(stats.bytes_read, 5);
        assert_eq!(stats.conditional_conflicts, 0);
        assert_eq!(stats.id_collision_exhausted, 0);
        assert_eq!(stats.cache_hits, 1);
        assert_eq!(stats.retry_exhausted, 0);
        assert_eq!(
            stats
                .error_classes
                .get(&ObjectStoreBlockStoreErrorClass::NotFound),
            Some(&2)
        );
        assert!(stats.duration_ms_total >= stats.duration_ms_max);
    }

    #[tokio::test]
    async fn reconciliation_protects_live_and_recent_blocks_then_deletes_old_blocks() {
        // The same object is recent with a 60s grace and old with a 1s grace.
        let (first, _) =
            store_with_list_time("vol-a/blocks", SystemTime::now() - Duration::from_secs(10));
        let id = first.put(b"reconcile me").await.unwrap();
        let live = BTreeSet::from([id.clone()]);

        let protected = first
            .reconcile(&live, std::time::Duration::from_secs(60))
            .await
            .unwrap();
        assert_eq!(protected.scanned, 1);
        assert_eq!(protected.protected, 1);
        assert_eq!(protected.recent, 0);
        assert_eq!(protected.deleted, 0);

        let recent = first
            .reconcile(&BTreeSet::new(), std::time::Duration::from_secs(60))
            .await
            .unwrap();
        assert_eq!(recent.recent, 1);
        assert_eq!(recent.deleted, 0);
        assert_eq!(first.get(&id).await.unwrap(), b"reconcile me");

        let deleted = first
            .reconcile(&BTreeSet::new(), std::time::Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(deleted.deleted, 1);
        assert!(first.get(&id).await.unwrap_err().is(ErrorCode::Enoent));
    }

    #[tokio::test]
    async fn reconciliation_retains_a_block_with_an_invalid_pre_epoch_timestamp() {
        let (store, backing) = store_with_list_time("blocks", UNIX_EPOCH - Duration::from_secs(1));
        let id = store.put(b"cannot establish age").await.unwrap();
        let report = store
            .reconcile(&BTreeSet::new(), std::time::Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(report.scanned, 1);
        assert_eq!(report.recent, 1);
        assert_eq!(report.deleted, 0);
        backing
            .head(&store.object_path(&id).unwrap())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn reconciliation_only_deletes_old_direct_valid_ids_in_its_scope() {
        let (store, object_store) =
            store_with_list_time("vol-a/blocks", SystemTime::now() - Duration::from_secs(10));
        let live_id = store.put(b"live").await.unwrap();
        let dead_id = store.put(b"dead").await.unwrap();
        let nested = ObjectPath::from(format!("vol-a/blocks/nested/{}", block_id(b"nested")));
        let sibling = ObjectPath::from(format!("vol-a/blocks-other/{}", block_id(b"sibling")));
        let malformed = ObjectPath::from("vol-a/blocks/bINVALID");

        for path in [&nested, &sibling, &malformed] {
            object_store
                .put(path, PutPayload::from(b"unmanaged".to_vec()))
                .await
                .unwrap();
        }

        let report = store
            .reconcile(
                &BTreeSet::from([live_id.clone()]),
                std::time::Duration::from_millis(1),
            )
            .await
            .unwrap();
        assert_eq!(report.scanned, 2);
        assert_eq!(report.protected, 1);
        assert_eq!(report.recent, 0);
        assert_eq!(report.deleted, 1);
        assert_eq!(store.get(&live_id).await.unwrap(), b"live");
        assert!(store.get(&dead_id).await.unwrap_err().is(ErrorCode::Enoent));
        for path in [&nested, &sibling, &malformed] {
            assert!(object_store.head(path).await.is_ok(), "{path} must survive");
        }
    }

    /// The index and the lock-free table in front of it change together,
    /// inside the index's section: after inserts and removes of the same
    /// few ids have raced, the table serves nothing the index does not
    /// hold, and the index's own tallies agree with its entries. The
    /// section is synchronous and calls out to nothing, so there is no
    /// seam to park in and this is a stress run.
    #[test]
    fn racing_inserts_and_removes_leave_the_front_agreeing_with_the_index() {
        const THREADS: usize = 4;
        const ROUNDS: usize = 3000;
        const IDS: usize = 8;
        let cache = ObjectStoreBlockCache::default();
        let start = std::sync::Barrier::new(THREADS);
        std::thread::scope(|threads| {
            for thread in 0..THREADS {
                let (cache, start) = (&cache, &start);
                threads.spawn(move || {
                    start.wait();
                    for round in 0..ROUNDS {
                        let id = format!("b{}", (round * 7 + thread * 3) % IDS);
                        if (round + thread) % 2 == 0 {
                            cache.insert(&id, &[thread as u8; 16]);
                        } else {
                            cache.remove(&id);
                        }
                    }
                });
            }
        });
        // Nothing is left queued behind a thread that has gone.
        cache.with(|_| ()).unwrap();
        let state = cache.state.lock().unwrap();
        let mut published = 0;
        for hot in cache.front.published() {
            published += 1;
            let indexed = state
                .entries
                .get(&hot.key)
                .unwrap_or_else(|| panic!("{} is served but no longer cached", hot.key));
            assert!(
                Arc::ptr_eq(&indexed.hot, &hot),
                "{} is served from a payload the index replaced",
                hot.key
            );
        }
        assert!(published <= IDS);
        assert_eq!(state.recency.len(), state.entries.len());
        let held: usize = state
            .entries
            .values()
            .map(|entry| entry.hot.value.len())
            .sum();
        assert_eq!(state.bytes, held);
    }
}
