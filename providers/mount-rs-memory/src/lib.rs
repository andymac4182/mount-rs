//! Volatile, independent metadata and immutable block stores for mount-rs.
//!
//! The two stores deliberately have separate state and handles. Metadata keeps
//! namespace records and block references only; file bytes are owned by
//! [`MemoryBlockStore`]. A metadata publication is guarded by a volume-wide
//! writer lease with a monotonically increasing fencing token. The store is
//! volatile, so `durable()` is always false and `flush()` is only a successful
//! no-op barrier.

use arc_swap::ArcSwap;
use async_trait::async_trait;
use mount_rs_core::storage::{
    BlockId, BlockStore, LoadedMetadata, MetadataStore, Namespace, WriterLease,
};
use mount_rs_core::versioning::{
    PublicationId, ReadLease, ReadLeaseRequest, VersionHead, VersionId, VersionInfo,
    VersionPublication, VersionedMetadataStore, VolumeId,
};
use mount_rs_core::{ErrorCode, FsError, Result};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Provider-owned time source used by the metadata lease implementation.
///
/// Lease callers never supply a wall-clock timestamp. Tests can inject a
/// [`ManualClock`] so expiry and fencing behavior are deterministic.
pub trait Clock: Send + Sync {
    fn now_ms(&self) -> u64;
}

/// Wall-clock implementation used by [`MemoryMetadataStore::new`].
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> u64 {
        match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(duration) => u64::try_from(duration.as_millis()).unwrap_or(u64::MAX),
            Err(_) => 0,
        }
    }
}

/// Injectable monotonic test clock.
#[derive(Debug, Clone, Default)]
pub struct ManualClock {
    value_ms: Arc<AtomicU64>,
}

impl ManualClock {
    pub fn new(now_ms: u64) -> Self {
        Self {
            value_ms: Arc::new(AtomicU64::new(now_ms)),
        }
    }

    pub fn set_ms(&self, now_ms: u64) {
        self.value_ms.store(now_ms, Ordering::SeqCst);
    }

    /// Advance the clock, returning false instead of wrapping on overflow.
    pub fn advance_ms(&self, amount_ms: u64) -> bool {
        self.value_ms
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |now| {
                now.checked_add(amount_ms)
            })
            .is_ok()
    }
}

impl Clock for ManualClock {
    fn now_ms(&self) -> u64 {
        self.value_ms.load(Ordering::SeqCst)
    }
}

#[derive(Debug, Clone)]
struct LeaseState {
    owner: String,
    fence: u64,
    expires_at_ms: u64,
}

/// The whole metadata state as one immutable value.
///
/// A transition copies this struct and publishes the copy, so the namespace
/// and the three maps are shared by pointer: a lease renewal copies a few
/// words, and only a transition that edits a map copies that map (its
/// entries are themselves shared, so the copy is of pointers and keys).
#[derive(Clone)]
struct MetadataState {
    revision: u64,
    namespace: Option<Arc<Namespace>>,
    last_fence: u64,
    lease: Option<LeaseState>,
    next_version: u64,
    versions: Arc<BTreeMap<VersionId, Arc<VersionInfo>>>,
    head: Option<VersionId>,
    next_read_fence: u64,
    pins: Arc<BTreeMap<String, ReadLease>>,
    operations: Arc<BTreeMap<String, VersionId>>,
}

impl Default for MetadataState {
    fn default() -> Self {
        Self {
            revision: 0,
            namespace: None,
            last_fence: 0,
            lease: None,
            next_version: 1,
            versions: Arc::default(),
            head: None,
            next_read_fence: 0,
            pins: Arc::default(),
            operations: Arc::default(),
        }
    }
}

/// What one attempt at a transition decided.
enum Step<T> {
    /// Answer without changing the state.
    Keep(T),
    /// Publish this state, and answer if it was published.
    Publish(MetadataState, T),
}

/// Volatile metadata store with a linearizable in-process lease/revision CAS.
///
/// Cloning this value creates another handle to the same store. The clock is
/// shared by the handles, while block storage remains entirely separate.
#[derive(Clone)]
pub struct MemoryMetadataStore {
    state: Arc<ArcSwap<MetadataState>>,
    /// Fixed when the store is created.
    volume_id: VolumeId,
    clock: Arc<dyn Clock>,
}

impl fmt::Debug for MemoryMetadataStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MemoryMetadataStore")
            .field("durable", &false)
            .finish_non_exhaustive()
    }
}

impl Default for MemoryMetadataStore {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryMetadataStore {
    pub fn new() -> Self {
        Self::with_clock(Arc::new(SystemClock))
    }

    pub fn with_clock(clock: Arc<dyn Clock>) -> Self {
        static NEXT_VOLUME: AtomicU64 = AtomicU64::new(1);
        let sequence = NEXT_VOLUME.fetch_add(1, Ordering::Relaxed);
        let volume_id = VolumeId::new(format!("memory-{}-{sequence}", std::process::id()))
            .expect("generated memory volume id is valid");
        Self {
            state: Arc::new(ArcSwap::from_pointee(MetadataState::default())),
            volume_id,
            clock,
        }
    }

    /// One lease or revision transition, which checks and updates several
    /// fields as a single linearizable step.
    ///
    /// Nothing is locked. `step` reads the published state and the clock and
    /// either answers or proposes a successor; the successor is published
    /// only if the state it was computed from is still the published one,
    /// and otherwise `step` runs again on the newer state. So `step` may run
    /// more than once and must have no effect of its own. The clock is read
    /// on every attempt, so an expiry check is never made against a time
    /// older than the state it is checked against.
    fn transition<T>(
        &self,
        mut step: impl FnMut(&MetadataState, u64) -> Result<Step<T>>,
    ) -> Result<T> {
        loop {
            let current = self.state.load_full();
            let now_ms = self.clock.now_ms();
            match step(&current, now_ms)? {
                Step::Keep(answer) => return Ok(answer),
                Step::Publish(next, answer) => {
                    let previous = self.state.compare_and_swap(&current, Arc::new(next));
                    if Arc::ptr_eq(&previous, &current) {
                        return Ok(answer);
                    }
                }
            }
        }
    }
}

#[async_trait]
impl MetadataStore for MemoryMetadataStore {
    fn durable(&self) -> bool {
        false
    }

    async fn load(&self) -> Result<LoadedMetadata> {
        let state = self.state.load_full();
        Ok(LoadedMetadata {
            revision: state.revision,
            namespace: state.namespace.as_deref().cloned(),
        })
    }

    async fn acquire_writer(&self, owner: &str, ttl: Duration) -> Result<WriterLease> {
        if owner.is_empty() {
            return Err(FsError::new(ErrorCode::Einval)
                .with_message("writer lease owner must not be empty"));
        }
        let ttl_ms = duration_ms(ttl)?;
        self.transition(|state, now_ms| {
            let expires_at_ms = expiry(now_ms, ttl_ms)?;
            if let Some(current) = &state.lease
                && now_ms < current.expires_at_ms
            {
                return Err(FsError::new(ErrorCode::Eagain)
                    .with_message("a writer lease is already active"));
            }
            let fence = state
                .last_fence
                .checked_add(1)
                .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
            let lease = LeaseState {
                owner: owner.to_owned(),
                fence,
                expires_at_ms,
            };
            let mut next = state.clone();
            next.last_fence = fence;
            next.lease = Some(lease.clone());
            Ok(Step::Publish(next, to_public_lease(lease)))
        })
    }

    async fn renew_writer(&self, lease: &WriterLease, ttl: Duration) -> Result<WriterLease> {
        let ttl_ms = duration_ms(ttl)?;
        self.transition(|state, now_ms| {
            let expires_at_ms = expiry(now_ms, ttl_ms)?;
            validate_lease(state, lease, now_ms)?;
            let renewed = LeaseState {
                owner: lease.owner.clone(),
                fence: lease.fence,
                expires_at_ms,
            };
            let mut next = state.clone();
            next.lease = Some(renewed.clone());
            Ok(Step::Publish(next, to_public_lease(renewed)))
        })
    }

    async fn release_writer(&self, lease: &WriterLease) -> Result<()> {
        self.transition(|state, now_ms| {
            validate_lease(state, lease, now_ms)?;
            let mut next = state.clone();
            next.lease = None;
            Ok(Step::Publish(next, ()))
        })
    }

    async fn publish(
        &self,
        expected_revision: u64,
        lease: &WriterLease,
        namespace: Namespace,
    ) -> Result<u64> {
        let namespace = Arc::new(namespace);
        self.transition(|state, now_ms| {
            validate_lease(state, lease, now_ms)?;
            if state.revision != expected_revision {
                return Err(FsError::new(ErrorCode::Eagain).with_message(format!(
                    "metadata revision conflict: expected {expected_revision}, actual {}",
                    state.revision
                )));
            }
            let revision = state
                .revision
                .checked_add(1)
                .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
            let mut next = state.clone();
            next.namespace = Some(Arc::clone(&namespace));
            next.revision = revision;
            Ok(Step::Publish(next, revision))
        })
    }

    async fn flush(&self) -> Result<()> {
        Ok(())
    }
}

#[async_trait]
impl VersionedMetadataStore for MemoryMetadataStore {
    fn volume_id(&self) -> VolumeId {
        self.volume_id.clone()
    }

    async fn version_head(&self) -> Result<Option<VersionHead>> {
        let state = self.state.load_full();
        let Some(version) = state.head.clone() else {
            return Ok(None);
        };
        if version.volume != self.volume_id {
            return Err(FsError::new(ErrorCode::Eio)
                .with_syscall("version head")
                .with_message("stored version head belongs to another volume"));
        }
        let record = state.versions.get(&version).ok_or_else(|| {
            FsError::new(ErrorCode::Eio)
                .with_syscall("version head")
                .with_message("stored version head references a missing version")
        })?;
        record.validate_for_volume(&self.volume_id)?;
        Ok(Some(VersionHead {
            version,
            revision: state.revision,
        }))
    }

    async fn load_version(&self, id: &VersionId) -> Result<VersionInfo> {
        if id.volume != self.volume_id {
            return Err(FsError::new(ErrorCode::Enoent)
                .with_syscall("load version")
                .with_message("version belongs to another volume"));
        }
        let version = self
            .state
            .load()
            .versions
            .get(id)
            .cloned()
            .ok_or_else(|| FsError::new(ErrorCode::Enoent).with_syscall("load version"))?;
        version.validate_for_volume(&self.volume_id)?;
        Ok(VersionInfo::clone(&version))
    }

    async fn list_versions(&self) -> Result<Vec<VersionInfo>> {
        let state = self.state.load_full();
        state
            .versions
            .values()
            .map(|version| {
                version.validate_for_volume(&self.volume_id)?;
                Ok(VersionInfo::clone(version))
            })
            .collect()
    }

    async fn find_publication(&self, operation_id: &PublicationId) -> Result<Option<VersionInfo>> {
        let state = self.state.load_full();
        let Some(id) = state.operations.get(&operation_id.0) else {
            return Ok(None);
        };
        let version = state
            .versions
            .get(id)
            .ok_or_else(|| FsError::new(ErrorCode::Eio))?;
        version.validate_for_volume(&self.volume_id)?;
        Ok(Some(VersionInfo::clone(version)))
    }

    async fn publish_version(
        &self,
        lease: &WriterLease,
        publication: VersionPublication,
    ) -> Result<VersionInfo> {
        // The volume id is fixed, so this whole-namespace validation does
        // not depend on the state and runs once, outside the retry loop. It
        // is reported only when the publication is not a replay, as before.
        let mut validated: Option<Result<()>> = None;
        let committed = self.transition(|state, now_ms| {
            if let Some(existing_id) = state.operations.get(&publication.operation_id.0) {
                let existing = state
                    .versions
                    .get(existing_id)
                    .cloned()
                    .ok_or_else(|| FsError::new(ErrorCode::Eio))?;
                existing.validate_for_volume(&self.volume_id)?;
                if !publication.matches_committed(&existing)? {
                    return Err(FsError::new(ErrorCode::Eexist)
                        .with_syscall("publish version")
                        .with_message("publication id was reused with a different payload"));
                }
                return Ok(Step::Keep((existing, false)));
            }
            validated
                .get_or_insert_with(|| publication.validate(&self.volume_id))
                .clone()?;
            if publication.durable {
                return Err(FsError::new(ErrorCode::Enotsup)
                    .with_syscall("publish version")
                    .with_message("memory version store is volatile"));
            }
            validate_lease(state, lease, now_ms)?;
            if state.revision != publication.expected_revision {
                return Err(FsError::new(ErrorCode::Eagain)
                    .with_syscall("publish version")
                    .with_message(format!(
                        "metadata revision conflict: expected {}, actual {}",
                        publication.expected_revision, state.revision
                    )));
            }
            if let Some(head) = state.head.as_ref()
                && (head.volume != self.volume_id || !state.versions.contains_key(head))
            {
                return Err(FsError::new(ErrorCode::Eio)
                    .with_syscall("publish version")
                    .with_message("stored version head references an invalid version"));
            }
            if state.head.as_ref() != publication.expected_parent.as_ref() {
                return Err(FsError::new(ErrorCode::Eagain)
                    .with_syscall("publish version")
                    .with_message("version head changed concurrently"));
            }
            let sequence = state.next_version;
            let id = VersionId::new(self.volume_id.clone(), sequence)?;
            let info = Arc::new(VersionInfo {
                id: id.clone(),
                parent: publication.expected_parent.clone(),
                restored_from: publication.restored_from.clone(),
                forked_from: publication.forked_from.clone(),
                kind: publication.kind.clone(),
                namespace: publication.namespace.clone(),
                block_store_id: publication.block_store_id.clone(),
                created_at_ms: i64::try_from(now_ms).unwrap_or(i64::MAX),
                durable: false,
            });
            info.validate()?;
            let next_sequence = state
                .next_version
                .checked_add(1)
                .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
            let revision = state
                .revision
                .checked_add(1)
                .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
            let mut next = state.clone();
            next.next_version = next_sequence;
            next.namespace = Some(Arc::new(publication.namespace.clone()));
            next.revision = revision;
            next.head = Some(id.clone());
            Arc::make_mut(&mut next.operations)
                .insert(publication.operation_id.0.clone(), id.clone());
            Arc::make_mut(&mut next.versions).insert(id, Arc::clone(&info));
            Ok(Step::Publish(next, (info, true)))
        })?;
        Ok(match committed {
            (existing, false) => VersionInfo::clone(&existing),
            // The caller's own namespace is moved into the answer, so a
            // publication copies the namespace twice, as it always did.
            (info, true) => VersionInfo {
                id: info.id.clone(),
                parent: publication.expected_parent,
                restored_from: publication.restored_from,
                forked_from: publication.forked_from,
                kind: publication.kind,
                namespace: publication.namespace,
                block_store_id: publication.block_store_id,
                created_at_ms: info.created_at_ms,
                durable: false,
            },
        })
    }

    async fn open_view_pin(&self, id: &VersionId, request: ReadLeaseRequest) -> Result<ReadLease> {
        let ttl_ms = request.validate()?;
        self.transition(|state, now_ms| {
            if id.volume != self.volume_id || !state.versions.contains_key(id) {
                return Err(FsError::new(ErrorCode::Enoent).with_syscall("open version view"));
            }
            let expires_at_ms = now_ms
                .checked_add(ttl_ms)
                .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
            let fence = state
                .next_read_fence
                .checked_add(1)
                .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
            let view_id = format!("{}-view-{fence}", self.volume_id);
            let lease = ReadLease {
                volume: self.volume_id.clone(),
                version: id.clone(),
                view_id: view_id.clone(),
                owner: request.owner.clone(),
                fence,
                expires_at_ms,
            };
            let mut next = state.clone();
            next.next_read_fence = fence;
            Arc::make_mut(&mut next.pins).insert(view_id, lease.clone());
            Ok(Step::Publish(next, lease))
        })
    }

    async fn renew_view_pin(
        &self,
        lease: &ReadLease,
        request: ReadLeaseRequest,
    ) -> Result<ReadLease> {
        let ttl_ms = request.validate()?;
        self.transition(|state, now_ms| {
            let current = state
                .pins
                .get(&lease.view_id)
                .cloned()
                .ok_or_else(|| FsError::new(ErrorCode::Estale).with_syscall("renew view"))?;
            validate_read_lease(&current, lease, now_ms)?;
            if current.owner != request.owner {
                return Err(FsError::new(ErrorCode::Estale).with_syscall("renew view"));
            }
            let expires_at_ms = now_ms
                .checked_add(ttl_ms)
                .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
            let renewed = ReadLease {
                expires_at_ms,
                ..current
            };
            let mut next = state.clone();
            Arc::make_mut(&mut next.pins).insert(lease.view_id.clone(), renewed.clone());
            Ok(Step::Publish(next, renewed))
        })
    }

    async fn close_view_pin(&self, lease: &ReadLease) -> Result<()> {
        self.transition(|state, now_ms| {
            let Some(current) = state.pins.get(&lease.view_id) else {
                return Ok(Step::Keep(()));
            };
            if !(current == lease && current.expires_at_ms <= now_ms) {
                validate_read_lease(current, lease, now_ms)?;
            }
            let mut next = state.clone();
            Arc::make_mut(&mut next.pins).remove(&lease.view_id);
            Ok(Step::Publish(next, ()))
        })
    }

    async fn delete_version(&self, lease: &WriterLease, id: &VersionId) -> Result<()> {
        self.transition(|state, now_ms| {
            validate_lease(state, lease, now_ms)?;
            if id.volume != self.volume_id {
                return Err(FsError::new(ErrorCode::Enoent).with_syscall("delete version"));
            }
            if state.head.as_ref() == Some(id) {
                return Err(FsError::new(ErrorCode::Ebusy)
                    .with_syscall("delete version")
                    .with_message("current version cannot be deleted"));
            }
            if state
                .pins
                .values()
                .any(|pin| pin.version == *id && pin.expires_at_ms > now_ms)
            {
                return Err(FsError::new(ErrorCode::Ebusy)
                    .with_syscall("delete version")
                    .with_message("version has an active read lease"));
            }
            if !state.versions.contains_key(id) {
                return Err(FsError::new(ErrorCode::Enoent).with_syscall("delete version"));
            }
            let mut next = state.clone();
            Arc::make_mut(&mut next.versions).remove(id);
            Arc::make_mut(&mut next.operations).retain(|_, operation_id| operation_id != id);
            Ok(Step::Publish(next, ()))
        })
    }
}

const BLOCK_GROUPS: usize = 256;
const PAGES_PER_GROUP: usize = 64;
const BUCKETS_PER_PAGE: usize = 16;
const GROUP_BUCKETS: usize = PAGES_PER_GROUP * BUCKETS_PER_PAGE;

/// One block in a bucket's chain. Chains are immutable: a change installs a
/// new head, so a reader that loaded the old one keeps a consistent chain.
struct BlockNode {
    id: BlockId,
    bytes: Arc<Vec<u8>>,
    next: Option<Arc<BlockNode>>,
}

type Bucket = arc_swap::ArcSwapOption<BlockNode>;
type BucketPage = [Bucket; BUCKETS_PER_PAGE];
type BucketGroup = [OnceLock<Box<BucketPage>>; PAGES_PER_GROUP];

/// Blocks by id, with no lock on any path: a hash table whose buckets are
/// atomically replaced immutable chains. A read loads one bucket head and
/// walks it without taking a reference count; a put or delete swaps in a new
/// head and retries if another writer got there first. Each group of
/// 1,024 buckets is sparse. Allocate just one page on first use, since
/// even an empty ArcSwap checks for readers on drop. Thousands of small
/// stores otherwise spend most of shutdown dropping unused buckets.
struct MemoryBlocks {
    groups: [OnceLock<Box<BucketGroup>>; BLOCK_GROUPS],
    len: AtomicUsize,
}

impl Default for MemoryBlocks {
    fn default() -> Self {
        Self {
            groups: std::array::from_fn(|_| OnceLock::new()),
            len: AtomicUsize::new(0),
        }
    }
}

impl fmt::Debug for MemoryBlocks {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MemoryBlocks")
            .field("len", &self.len())
            .finish()
    }
}

fn chain_find<'a>(mut node: Option<&'a BlockNode>, id: &BlockId) -> Option<&'a BlockNode> {
    while let Some(current) = node {
        if current.id == *id {
            return Some(current);
        }
        node = current.next.as_deref();
    }
    None
}

fn same_head(left: &Option<Arc<BlockNode>>, right: &Option<Arc<BlockNode>>) -> bool {
    left.as_ref().map(Arc::as_ptr) == right.as_ref().map(Arc::as_ptr)
}

impl MemoryBlocks {
    fn position(id: &BlockId) -> (usize, usize) {
        // Ids are digests, optionally with a collision suffix.
        let hash = id.0.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
        });
        let hash = (hash ^ (hash >> 31)) as usize;
        (hash % BLOCK_GROUPS, (hash / BLOCK_GROUPS) % GROUP_BUCKETS)
    }

    fn bucket(&self, id: &BlockId) -> Option<&Bucket> {
        let (group, bucket) = Self::position(id);
        let pages = self.groups[group].get()?;
        let page = pages[bucket / BUCKETS_PER_PAGE].get()?;
        Some(&page[bucket % BUCKETS_PER_PAGE])
    }

    fn bucket_for_insert(&self, id: &BlockId) -> &Bucket {
        let (group, bucket) = Self::position(id);
        let pages =
            self.groups[group].get_or_init(|| Box::new(std::array::from_fn(|_| OnceLock::new())));
        let page = pages[bucket / BUCKETS_PER_PAGE]
            .get_or_init(|| Box::new(std::array::from_fn(|_| Bucket::empty())));
        &page[bucket % BUCKETS_PER_PAGE]
    }

    fn len(&self) -> usize {
        self.len.load(Ordering::Acquire)
    }

    /// Runs `read` on the block's bytes, if it exists.
    #[inline]
    fn read<R>(&self, id: &BlockId, read: impl FnOnce(&Vec<u8>) -> R) -> Option<R> {
        let head = self.bucket(id)?.load();
        chain_find(head.as_deref(), id).map(|node| read(&node.bytes))
    }

    /// Stores `bytes` under `id` unless the id is taken. Never overwrites.
    fn insert_if_absent(&self, id: &BlockId, bytes: &Arc<Vec<u8>>) -> bool {
        let bucket = self.bucket_for_insert(id);
        loop {
            let head = bucket.load();
            if chain_find(head.as_deref(), id).is_some() {
                return false;
            }
            let node = Arc::new(BlockNode {
                id: id.clone(),
                bytes: Arc::clone(bytes),
                next: Option::clone(&head),
            });
            let previous = bucket.compare_and_swap(&head, Some(node));
            if same_head(&previous, &head) {
                self.len.fetch_add(1, Ordering::AcqRel);
                return true;
            }
        }
    }

    fn remove(&self, id: &BlockId) -> bool {
        let Some(bucket) = self.bucket(id) else {
            return false;
        };
        loop {
            let head = bucket.load();
            let Some(removed) = chain_find(head.as_deref(), id) else {
                return false;
            };
            // Copy the nodes ahead of the removed one; share the rest.
            let mut ahead = Vec::new();
            let mut node = head.as_deref();
            while let Some(current) = node {
                if std::ptr::eq(current, removed) {
                    break;
                }
                ahead.push(current);
                node = current.next.as_deref();
            }
            let mut chain = removed.next.clone();
            for current in ahead.into_iter().rev() {
                chain = Some(Arc::new(BlockNode {
                    id: current.id.clone(),
                    bytes: Arc::clone(&current.bytes),
                    next: chain,
                }));
            }
            let previous = bucket.compare_and_swap(&head, chain);
            if same_head(&previous, &head) {
                self.len.fetch_sub(1, Ordering::AcqRel);
                return true;
            }
        }
    }
}

/// Volatile content-addressed block store. Cloning shares the blocks.
#[derive(Debug, Clone, Default)]
pub struct MemoryBlockStore {
    blocks: Arc<MemoryBlocks>,
}

impl MemoryBlockStore {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl BlockStore for MemoryBlockStore {
    fn durable(&self) -> bool {
        false
    }

    async fn put(&self, bytes: &[u8]) -> Result<BlockId> {
        let base_id = block_id(bytes);
        let mut cached = None;
        let mut id = base_id.clone();
        let mut collision = 0_u64;
        loop {
            // Immutable bytes are compared in place; an ordinary duplicate
            // put needs no payload allocation.
            match self
                .blocks
                .read(&id, |existing| existing.as_slice() == bytes)
            {
                Some(true) => return Ok(id),
                Some(false) => {
                    collision = collision
                        .checked_add(1)
                        .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
                    id = BlockId(format!("{}-{collision}", base_id.0));
                    continue;
                }
                None => {}
            }
            let payload = cached.get_or_insert_with(|| Arc::new(bytes.to_vec()));
            if self.blocks.insert_if_absent(&id, payload) {
                return Ok(id);
            }
            // Another put won publication. Recheck its immutable value;
            // never overwrite a competing block.
        }
    }

    async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
        self.blocks
            .read(id, Vec::clone)
            .ok_or_else(|| FsError::new(ErrorCode::Enoent).with_message("block not found"))
    }

    async fn read_into(&self, id: &BlockId, offset: usize, buffer: &mut [u8]) -> Result<()> {
        self.blocks
            .read(id, |bytes| {
                mount_rs_core::storage::copy_block_range(bytes, offset, buffer)
            })
            .ok_or_else(|| FsError::new(ErrorCode::Enoent).with_message("block not found"))?
    }

    async fn flush(&self) -> Result<()> {
        Ok(())
    }

    async fn delete(&self, id: &BlockId) -> Result<()> {
        if self.blocks.remove(id) {
            Ok(())
        } else {
            Err(FsError::new(ErrorCode::Enoent).with_message("block not found"))
        }
    }
}

fn duration_ms(ttl: Duration) -> Result<u64> {
    let ttl_ms = u64::try_from(ttl.as_millis())
        .map_err(|_| FsError::new(ErrorCode::Eoverflow).with_message("lease TTL overflows ms"))?;
    if ttl_ms == 0 {
        return Err(FsError::new(ErrorCode::Einval).with_message("lease TTL must be positive"));
    }
    Ok(ttl_ms)
}

fn expiry(now_ms: u64, ttl_ms: u64) -> Result<u64> {
    now_ms
        .checked_add(ttl_ms)
        .ok_or_else(|| FsError::new(ErrorCode::Eoverflow).with_message("lease expiry overflows ms"))
}

fn validate_lease(state: &MetadataState, lease: &WriterLease, now_ms: u64) -> Result<()> {
    let Some(current) = &state.lease else {
        return Err(stale_lease("no active writer lease"));
    };
    if now_ms >= current.expires_at_ms {
        return Err(stale_lease("writer lease expired"));
    }
    if current.owner != lease.owner
        || current.fence != lease.fence
        || current.expires_at_ms != lease.expires_at_ms
    {
        return Err(stale_lease("writer lease fencing token is stale"));
    }
    Ok(())
}

fn validate_read_lease(current: &ReadLease, supplied: &ReadLease, now_ms: u64) -> Result<()> {
    if now_ms >= current.expires_at_ms {
        return Err(FsError::new(ErrorCode::Estale).with_syscall("read lease"));
    }
    if current.volume != supplied.volume
        || current.version != supplied.version
        || current.view_id != supplied.view_id
        || current.owner != supplied.owner
        || current.fence != supplied.fence
        || current.expires_at_ms != supplied.expires_at_ms
    {
        return Err(FsError::new(ErrorCode::Estale).with_syscall("read lease"));
    }
    Ok(())
}

fn stale_lease(message: &'static str) -> FsError {
    FsError::new(ErrorCode::Estale).with_message(message)
}

fn to_public_lease(lease: LeaseState) -> WriterLease {
    WriterLease {
        owner: lease.owner,
        fence: lease.fence,
        expires_at_ms: lease.expires_at_ms,
    }
}

// A dependency-free deterministic content identity. This is not advertised as
// a cryptographic digest; the collision branch in put preserves immutable
// identity even if a future implementation changes this function.
fn block_id(bytes: &[u8]) -> BlockId {
    const OFFSETS: [u64; 4] = [
        0xcbf29ce484222325,
        0x84222325cbf29ce4,
        0x9e3779b185ebca87,
        0xd6e8feb86659fd93,
    ];
    const PRIMES: [u64; 4] = [0x100000001b3, 0x100000001b3, 0x100000001b3, 0x100000001b3];
    let mut lanes = OFFSETS;
    for (index, byte) in bytes.iter().copied().enumerate() {
        let index = u64::try_from(index).unwrap_or(u64::MAX);
        for (lane, value) in lanes.iter_mut().enumerate() {
            let lane_value = u64::try_from(lane).unwrap_or(u64::MAX);
            *value ^= u64::from(byte)
                .wrapping_add(index.wrapping_mul(0x9e37_79b9_7f4a_7c15 ^ lane_value));
            *value = value
                .wrapping_mul(PRIMES[lane])
                .rotate_left((lane as u32).wrapping_mul(11).wrapping_add(5));
        }
    }
    let length = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    for (lane, value) in lanes.iter_mut().enumerate() {
        let lane_value = u64::try_from(lane).unwrap_or(u64::MAX);
        *value ^= length.wrapping_add(lane_value.wrapping_mul(0x517c_c1b7_2722_0a95));
        *value = value
            .wrapping_mul(PRIMES[lane])
            .rotate_left((lane as u32).wrapping_mul(13).wrapping_add(7));
    }
    BlockId(format!(
        "mem-{length:016x}-{:016x}{:016x}{:016x}{:016x}",
        lanes[0], lanes[1], lanes[2], lanes[3]
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn concurrent_duplicate_publication_preserves_colliding_blocks() {
        let blocks = MemoryBlockStore::new();
        let base = block_id(b"new bytes");
        assert!(
            blocks
                .blocks
                .insert_if_absent(&base, &Arc::new(b"collision".to_vec()))
        );
        let barrier = Arc::new(std::sync::Barrier::new(8));
        let tasks: Vec<_> = (0..8)
            .map(|_| {
                let blocks = blocks.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    block_on(blocks.put(b"new bytes")).unwrap()
                })
            })
            .collect();
        let ids: Vec<_> = tasks.into_iter().map(|task| task.join().unwrap()).collect();
        assert!(ids.iter().all(|id| id == &ids[0]));
        assert_ne!(ids[0], base);
        assert_eq!(block_on(blocks.get(&base)).unwrap(), b"collision");
        assert_eq!(block_on(blocks.get(&ids[0])).unwrap(), b"new bytes");
        assert_eq!(blocks.blocks.len(), 2);
    }

    #[test]
    fn small_block_stores_only_initialize_pages_on_insert() {
        let blocks = MemoryBlocks::default();
        let ids = (0..48)
            .map(|i| BlockId(format!("block-{i}")))
            .collect::<Vec<_>>();
        let allocated = || {
            blocks
                .groups
                .iter()
                .filter_map(OnceLock::get)
                .flat_map(|pages| pages.iter())
                .filter(|page| page.get().is_some())
                .count()
        };
        for id in &ids {
            assert!(blocks.bucket(id).is_none());
            assert!(!blocks.remove(id));
        }
        assert_eq!(allocated(), 0);
        let mut occupied = std::collections::BTreeSet::new();
        for (i, id) in ids.iter().enumerate() {
            let (group, bucket) = MemoryBlocks::position(id);
            occupied.insert((group, bucket / BUCKETS_PER_PAGE));
            assert!(blocks.insert_if_absent(id, &Arc::new(vec![i as u8])));
            assert_eq!(allocated(), occupied.len());
        }
        for (i, id) in ids.iter().enumerate() {
            assert_eq!(blocks.read(id, |bytes| bytes[0]), Some(i as u8));
            assert!(blocks.remove(id));
        }
        assert_eq!(blocks.len(), 0);
        assert_eq!(allocated(), occupied.len());
    }

    #[test]
    fn blocks_sharing_a_bucket_survive_each_others_removal() {
        // Find three ids that hash to one bucket.
        let mut seen = std::collections::HashMap::<(usize, usize), Vec<BlockId>>::new();
        let colliding = (0_u64..)
            .find_map(|index| {
                let id = BlockId(format!("chained-{index}"));
                let bucket = seen.entry(MemoryBlocks::position(&id)).or_default();
                bucket.push(id);
                (bucket.len() == 3).then(|| bucket.clone())
            })
            .unwrap();
        for removed in 0..3 {
            let blocks = MemoryBlocks::default();
            for (index, id) in colliding.iter().enumerate() {
                assert!(blocks.insert_if_absent(id, &Arc::new(vec![index as u8])));
                assert!(!blocks.insert_if_absent(id, &Arc::new(vec![9])));
            }
            assert!(blocks.remove(&colliding[removed]));
            assert!(!blocks.remove(&colliding[removed]));
            assert_eq!(blocks.len(), 2);
            for (index, id) in colliding.iter().enumerate() {
                let found = blocks.read(id, |bytes| bytes[0]);
                assert_eq!(found, (index != removed).then_some(index as u8));
            }
        }
    }

    #[test]
    fn immutable_block_reads_own_returned_bytes() {
        let blocks = MemoryBlockStore::new();
        let id = block_on(blocks.put(&vec![19; 65536])).unwrap();
        let mut bytes = block_on(blocks.get(&id)).unwrap();
        bytes[0] = 0;
        assert_eq!(block_on(blocks.get(&id)).unwrap()[0], 19);
        block_on(blocks.delete(&id)).unwrap();
        assert_eq!(bytes.len(), 65536);
        assert_eq!(
            block_on(blocks.get(&id)).unwrap_err().code,
            ErrorCode::Enoent
        );
    }
    use mount_rs_core::chunking::{Chunker, FixedSizeChunker};
    use mount_rs_core::storage::{BlockExtent, FileLayout, NodeData, NodeMetadata};
    use mount_rs_core::types::{S_IFDIR, S_IFREG, Stats};
    use mount_rs_core::versioning::{BlockStoreId, VersionKind};
    use std::future::Future;
    use std::task::{Context, Poll, Wake, Waker};

    struct NoopWaker;

    impl Wake for NoopWaker {
        fn wake(self: Arc<Self>) {}

        fn wake_by_ref(self: &Arc<Self>) {}
    }

    fn block_on<F: Future>(future: F) -> F::Output {
        let waker = Waker::from(Arc::new(NoopWaker));
        let mut context = Context::from_waker(&waker);
        let mut future = Box::pin(future);
        loop {
            match future.as_mut().poll(&mut context) {
                Poll::Ready(value) => return value,
                Poll::Pending => std::thread::yield_now(),
            }
        }
    }

    fn sample_namespace(marker: u64) -> Namespace {
        let mut nodes: BTreeMap<u64, NodeMetadata> = BTreeMap::new();
        nodes.insert(
            1,
            NodeMetadata {
                stats: Stats {
                    dev: 1,
                    ino: 1,
                    mode: S_IFDIR | 0o755,
                    nlink: 2,
                    uid: 1000,
                    gid: 1000,
                    rdev: 0,
                    size: marker,
                    blksize: 4096,
                    blocks: 1,
                    atime_ms: 1,
                    mtime_ms: 1,
                    ctime_ms: 1,
                    birthtime_ms: 1,
                },
                data: NodeData::Directory {
                    entries: Vec::new(),
                },
            },
        );
        Namespace {
            format_version: 1,
            root: 1,
            next_inode: 2,
            default_uid: 1000,
            default_gid: 1000,
            umask: 0o022,
            default_chunker: FixedSizeChunker::new(4096).unwrap().config(),
            nodes: nodes.into(),
        }
    }

    fn assert_error<T>(result: Result<T>, code: ErrorCode) {
        match result {
            Ok(_) => panic!("expected {code:?}"),
            Err(error) => assert_eq!(error.code, code),
        }
    }

    #[test]
    fn lease_fence_changes_after_expiry_and_rejects_stale_owner() {
        let clock = Arc::new(ManualClock::new(1_000));
        let store = MemoryMetadataStore::with_clock(clock.clone());
        let alice = block_on(store.acquire_writer("alice", Duration::from_secs(1))).unwrap();
        assert_eq!(alice.fence, 1);
        assert_error(
            block_on(store.acquire_writer("bob", Duration::from_millis(999))),
            ErrorCode::Eagain,
        );

        assert!(clock.advance_ms(1_000));
        let bob = block_on(store.acquire_writer("bob", Duration::from_secs(1))).unwrap();
        assert_eq!(bob.fence, 2);
        assert_error(
            block_on(store.renew_writer(&alice, Duration::from_secs(1))),
            ErrorCode::Estale,
        );
        assert_error(block_on(store.release_writer(&alice)), ErrorCode::Estale);
        assert_error(
            block_on(store.publish(0, &alice, sample_namespace(1))),
            ErrorCode::Estale,
        );
        assert!(!store.durable());
        assert!(!MemoryBlockStore::new().durable());
    }

    #[test]
    fn renewal_is_provider_timed_and_expiry_is_part_of_the_token() {
        let clock = Arc::new(ManualClock::new(50));
        let store = MemoryMetadataStore::with_clock(clock.clone());
        let lease = block_on(store.acquire_writer("owner", Duration::from_millis(100))).unwrap();
        assert_eq!(lease.expires_at_ms, 150);
        assert!(clock.advance_ms(25));
        let renewed = block_on(store.renew_writer(&lease, Duration::from_millis(100))).unwrap();
        assert_eq!(renewed.fence, lease.fence);
        assert_eq!(renewed.expires_at_ms, 175);
        assert_error(
            block_on(store.publish(0, &lease, sample_namespace(1))),
            ErrorCode::Estale,
        );
        assert!(clock.advance_ms(100));
        assert_error(
            block_on(store.renew_writer(&renewed, Duration::from_millis(1))),
            ErrorCode::Estale,
        );
    }

    #[test]
    fn publication_is_revision_cas_and_load_returns_isolated_metadata() {
        let clock = Arc::new(ManualClock::new(0));
        let store = MemoryMetadataStore::with_clock(clock);
        let lease = block_on(store.acquire_writer("owner", Duration::from_secs(10))).unwrap();
        assert_eq!(
            block_on(store.publish(0, &lease, sample_namespace(7))).unwrap(),
            1
        );
        assert_error(
            block_on(store.publish(0, &lease, sample_namespace(8))),
            ErrorCode::Eagain,
        );
        let mut loaded = block_on(store.load()).unwrap();
        let namespace = loaded.namespace.as_mut().unwrap();
        namespace.nodes.get_mut(&1).unwrap().stats.size = 99;
        let loaded_again = block_on(store.load()).unwrap();
        assert_eq!(loaded_again.revision, 1);
        assert_eq!(loaded_again.namespace.unwrap().nodes[&1].stats.size, 7);
    }

    /// Writers racing for the lease: one holds it at a time, and the fences
    /// handed out are distinct and increase in the order they were granted.
    #[test]
    fn racing_acquires_hand_out_one_lease_at_a_time_with_increasing_fences() {
        const THREADS: usize = 8;
        const ROUNDS: usize = 500;
        let store = MemoryMetadataStore::with_clock(Arc::new(ManualClock::new(0)));
        let held = std::sync::atomic::AtomicBool::new(false);
        let last_seen = AtomicU64::new(0);
        let barrier = std::sync::Barrier::new(THREADS);
        let fences: Vec<u64> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..THREADS)
                .map(|thread| {
                    let (store, held, last_seen, barrier) = (&store, &held, &last_seen, &barrier);
                    scope.spawn(move || {
                        barrier.wait();
                        let owner = format!("owner-{thread}");
                        let mut fences = Vec::new();
                        for _ in 0..ROUNDS {
                            let Ok(lease) =
                                block_on(store.acquire_writer(&owner, Duration::from_secs(10)))
                            else {
                                continue;
                            };
                            assert!(
                                !held.swap(true, Ordering::SeqCst),
                                "two writers hold the lease"
                            );
                            // Granted while no other lease was live, so it is
                            // newer than every fence granted before it.
                            assert!(last_seen.swap(lease.fence, Ordering::SeqCst) < lease.fence);
                            fences.push(lease.fence);
                            let renewed =
                                block_on(store.renew_writer(&lease, Duration::from_secs(20)))
                                    .unwrap();
                            assert_eq!(renewed.fence, lease.fence);
                            held.store(false, Ordering::SeqCst);
                            block_on(store.release_writer(&renewed)).unwrap();
                        }
                        fences
                    })
                })
                .collect();
            handles
                .into_iter()
                .flat_map(|handle| handle.join().unwrap())
                .collect()
        });
        let mut sorted = fences.clone();
        sorted.sort_unstable();
        // Every acquire that succeeded consumed exactly one fence.
        assert_eq!(sorted, (1..=fences.len() as u64).collect::<Vec<_>>());
        assert_eq!(store.state.load().last_fence, fences.len() as u64);
    }

    /// Publishes racing at one revision under one live lease: exactly one
    /// wins each round, the rest see a conflict, and revisions advance by
    /// one per round.
    #[test]
    fn exactly_one_of_the_publishes_racing_at_a_revision_wins() {
        const THREADS: usize = 6;
        const ROUNDS: u64 = 300;
        let store = MemoryMetadataStore::with_clock(Arc::new(ManualClock::new(0)));
        let lease = block_on(store.acquire_writer("owner", Duration::from_secs(10))).unwrap();
        let barrier = std::sync::Barrier::new(THREADS);
        let wins: Vec<Vec<u64>> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..THREADS)
                .map(|thread| {
                    let (store, lease, barrier) = (&store, &lease, &barrier);
                    scope.spawn(move || {
                        let mut wins = Vec::new();
                        for round in 0..ROUNDS {
                            barrier.wait();
                            let marker = round * 100 + thread as u64;
                            match block_on(store.publish(round, lease, sample_namespace(marker))) {
                                Ok(revision) => {
                                    assert_eq!(revision, round + 1);
                                    wins.push(round);
                                }
                                Err(error) => assert_eq!(error.code, ErrorCode::Eagain),
                            }
                            // Wait for every thread's attempt at this round.
                            barrier.wait();
                            assert_eq!(block_on(store.load()).unwrap().revision, round + 1);
                        }
                        wins
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|handle| handle.join().unwrap())
                .collect()
        });
        let mut all: Vec<u64> = wins.into_iter().flatten().collect();
        all.sort_unstable();
        assert_eq!(all, (0..ROUNDS).collect::<Vec<_>>(), "one winner per round");
    }

    /// Version publications racing at one head: with different operation
    /// ids exactly one becomes the head; with one shared operation id every
    /// caller is answered with the same committed version.
    #[test]
    fn racing_version_publications_commit_once() {
        const THREADS: usize = 6;
        for round in 0..200_u64 {
            let store = MemoryMetadataStore::with_clock(Arc::new(ManualClock::new(0)));
            let lease = block_on(store.acquire_writer("owner", Duration::from_secs(10))).unwrap();
            let publication = |operation: String, marker: u64| VersionPublication {
                expected_revision: 0,
                expected_parent: None,
                operation_id: PublicationId::new(operation).unwrap(),
                namespace: sample_namespace(marker),
                block_store_id: BlockStoreId::new("memory-blocks").unwrap(),
                kind: VersionKind::Snapshot,
                restored_from: None,
                forked_from: None,
                durable: false,
            };
            let shared = round % 2 == 0;
            let barrier = std::sync::Barrier::new(THREADS);
            let results: Vec<Result<VersionInfo>> = std::thread::scope(|scope| {
                let handles: Vec<_> = (0..THREADS)
                    .map(|thread| {
                        let (store, lease, barrier, publication) =
                            (&store, &lease, &barrier, &publication);
                        scope.spawn(move || {
                            let request = if shared {
                                publication("same".to_owned(), 7)
                            } else {
                                publication(format!("operation-{thread}"), thread as u64)
                            };
                            barrier.wait();
                            block_on(store.publish_version(lease, request))
                        })
                    })
                    .collect();
                handles
                    .into_iter()
                    .map(|handle| handle.join().unwrap())
                    .collect()
            });
            let committed: Vec<&VersionInfo> =
                results.iter().filter_map(|r| r.as_ref().ok()).collect();
            if shared {
                assert_eq!(
                    committed.len(),
                    THREADS,
                    "a replay is answered, not refused"
                );
            } else {
                assert_eq!(committed.len(), 1, "one publication wins the head");
                for result in &results {
                    if let Err(error) = result {
                        assert_eq!(error.code, ErrorCode::Eagain);
                    }
                }
            }
            for version in &committed {
                assert_eq!(version.id, committed[0].id);
            }
            assert_eq!(block_on(store.list_versions()).unwrap().len(), 1);
            let head = block_on(store.version_head()).unwrap().unwrap();
            assert_eq!(head.version, committed[0].id);
            assert_eq!(head.revision, 1);
            let state = store.state.load();
            assert_eq!((state.next_version, state.operations.len()), (2, 1));
        }
    }

    #[test]
    fn version_head_rejects_dangling_record_and_forged_lease_owner() {
        let clock = Arc::new(ManualClock::new(0));
        let store = MemoryMetadataStore::with_clock(clock);
        let writer = block_on(store.acquire_writer("owner", Duration::from_secs(10))).unwrap();
        let publication = VersionPublication {
            expected_revision: 0,
            expected_parent: None,
            operation_id: PublicationId::new("head-integrity").unwrap(),
            namespace: sample_namespace(1),
            block_store_id: BlockStoreId::new("memory-blocks").unwrap(),
            kind: VersionKind::Snapshot,
            restored_from: None,
            forked_from: None,
            durable: false,
        };
        let version = block_on(store.publish_version(&writer, publication)).unwrap();
        let pin = block_on(store.open_view_pin(
            &version.id,
            ReadLeaseRequest {
                owner: "reader".to_owned(),
                ttl: Duration::from_secs(10),
            },
        ))
        .unwrap();
        let forged = ReadLease {
            owner: "forged".to_owned(),
            ..pin.clone()
        };
        assert_error(
            block_on(store.renew_view_pin(
                &forged,
                ReadLeaseRequest {
                    owner: pin.owner.clone(),
                    ttl: Duration::from_secs(10),
                },
            )),
            ErrorCode::Estale,
        );

        store.state.rcu(|state| {
            let mut next = MetadataState::clone(state);
            next.head = Some(VersionId::new(store.volume_id(), version.id.sequence + 1).unwrap());
            next
        });
        assert_error(block_on(store.version_head()), ErrorCode::Eio);
    }

    #[test]
    fn metadata_contains_extents_not_file_bytes_and_blocks_are_immutable() {
        let blocks = MemoryBlockStore::new();
        let id = block_on(blocks.put(b"hello")).unwrap();
        assert_eq!(block_on(blocks.put(b"hello")).unwrap(), id);
        let other = block_on(blocks.put(b"world")).unwrap();
        assert_ne!(id, other);
        let mut read = block_on(blocks.get(&id)).unwrap();
        read[0] = b'X';
        assert_eq!(block_on(blocks.get(&id)).unwrap(), b"hello");

        let mut namespace = sample_namespace(0);
        namespace.nodes.insert(
            2,
            NodeMetadata {
                stats: Stats {
                    dev: 1,
                    ino: 2,
                    mode: S_IFREG | 0o644,
                    nlink: 1,
                    uid: 1000,
                    gid: 1000,
                    rdev: 0,
                    size: 5,
                    blksize: 4096,
                    blocks: 1,
                    atime_ms: 1,
                    mtime_ms: 1,
                    ctime_ms: 1,
                    birthtime_ms: 1,
                },
                data: NodeData::File(FileLayout {
                    chunker: FixedSizeChunker::new(4096).unwrap().config(),
                    extents: vec![BlockExtent {
                        file_offset: 0,
                        block: id.clone(),
                        block_offset: 0,
                        length: 5,
                    }],
                }),
            },
        );
        let metadata = MemoryMetadataStore::with_clock(Arc::new(ManualClock::new(0)));
        let lease = block_on(metadata.acquire_writer("owner", Duration::from_secs(1))).unwrap();
        block_on(metadata.publish(0, &lease, namespace)).unwrap();
        let loaded = block_on(metadata.load()).unwrap().namespace.unwrap();
        match &loaded.nodes[&2].data {
            NodeData::File(layout) => {
                assert_eq!(layout.extents[0].block, id);
                assert_eq!(layout.extents[0].length, 5);
            }
            _ => panic!("expected file layout"),
        }

        block_on(blocks.delete(&other)).unwrap();
        assert_error(block_on(blocks.get(&other)), ErrorCode::Enoent);
        assert_error(block_on(blocks.delete(&other)), ErrorCode::Enoent);
    }

    #[test]
    fn rejects_zero_ttl_and_expiry_overflow_without_mutating_lease_state() {
        let clock = Arc::new(ManualClock::new(u64::MAX - 1));
        let store = MemoryMetadataStore::with_clock(clock);
        assert_error(
            block_on(store.acquire_writer("owner", Duration::from_nanos(1))),
            ErrorCode::Einval,
        );
        assert_error(
            block_on(store.acquire_writer("owner", Duration::from_millis(2))),
            ErrorCode::Eoverflow,
        );
        let lease = block_on(store.acquire_writer("owner", Duration::from_millis(1))).unwrap();
        assert_eq!(lease.fence, 1);
        assert_eq!(lease.expires_at_ms, u64::MAX);
    }
}
