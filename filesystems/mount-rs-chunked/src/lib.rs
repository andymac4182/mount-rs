//! Filesystem orchestration over independent metadata and immutable block stores.
//!
//! [`ChunkedFs`] deliberately keeps namespace records and file bytes in
//! separate providers. A write stores new immutable blocks and flushes them
//! before a coordinated metadata revision publishes references to those blocks.
//! Historical views and branch selection belong to the metadata coordinator.
//!
//! Choose [`ChunkedOptions::fixed`] for frequent positional writes or
//! [`ChunkedOptions::fastcdc`] when whole files are replaced with shifted
//! content. A FastCDC upload keeps its cuts across stream fragments. A
//! positional edit instead cuts the new bytes independently and keeps both
//! surviving slices of an old block by reference. Many small positional
//! edits can therefore grow the extent list. A whole-file replacement
//! rechunks it. The `shifted_chunks` example measures logical block reuse
//! after inserting a prefix into the same input under both policies.

pub use mount_rs_block_cache::ram as cache;
mod migration;
pub use cache::{BlockCacheStats, CachedBlockStore};
pub use migration::{migrate_mrc1_backing, migrate_trusted_unstamped_mrc1_backing};

use async_trait::async_trait;
use mount_rs_core::chunking::{Chunker, FastCdcChunker, FixedSizeChunker, from_config};
use mount_rs_core::diagnostics::RequestTrace;
use mount_rs_core::diagnostics::profile::{self, Event, Span};
use mount_rs_core::driver::{
    CreateEntryRequest, CreatedEntries, DirectoryPage, FileHandle, FsDriver, GuardedDirectoryEntry,
    GuardedMutation, GuardedMutationResult, GuardedRead, GuardedReadResult, GuardedSetattr,
    ObservedEntry, PathGuard, PathIdentity, StreamedFileWrite,
};
use mount_rs_core::error::{ErrorCode, FsError, Result};
use mount_rs_core::handle::OpenFlags;
use mount_rs_core::node_map::NodeSnapshot;
use mount_rs_core::park_cell::ParkCell;
use mount_rs_core::path::{is_path_inside, normalize_path, normalize_path_cow, split_path};
use mount_rs_core::storage::{
    BlockExtent, BlockFlushTarget, BlockRead, BlockReconcileReport, BlockStore, CheckoutRequest,
    ConcurrentBackingId, ConcurrentModeState, DelegatedCheckin, DelegatedPublish, DirectoryGrant,
    FencedBlockFlush, FencedMetadataFlush, FileLayout, InodeId, InodeVersion, MetadataStore,
    NAMESPACE_FORMAT_VERSION, Namespace, NodeData, NodeMetadata, WriterLease,
};
use mount_rs_core::turn_gate::TurnGate;
use mount_rs_core::types::{
    Capabilities, DirEntry, FileType, MkdirOptions, S_IFDIR, S_IFMT, S_IFREG, Stats, StatsFs,
    now_ms,
};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const BLOCK_SIZE: u64 = 4096;
const MAX_SYMLINK_DEPTH: usize = 40;
const DEFAULT_LEASE_TTL: Duration = Duration::from_secs(30);
const LEASE_RENEWAL_MARGIN: Duration = Duration::from_secs(5);
/// Give the provider time to wait out ordinary storage contention. A SQLite
/// transaction can spend up to five seconds waiting for a writer. Abandoning
/// a dispatched renewal can leave a committed token with no local owner.
const HEARTBEAT_RENEWAL_FLOOR: Duration = Duration::from_secs(5);

/// How long the owner heartbeat waits for one renewal before it fails the
/// volume closed. Allow at least half the heartbeat window and the requested
/// renewal wait, with an absolute ceiling of half the lease. The heartbeat
/// is scheduled every half window, at most an eighth of the lease.
/// This only budgets how long to await the reply. A slow renewal never
/// extends read trust before confirmation or relaxes publication fencing.
fn heartbeat_renewal_limit(window: Duration, lease_ttl: Duration, wait: Duration) -> Duration {
    (window / 2)
        .max(HEARTBEAT_RENEWAL_FLOOR)
        .max(wait)
        .min(lease_ttl / 2)
}
const DEFAULT_CHUNK_SIZE: usize = 64 * 1024;
const MAX_PENDING_MUTATIONS: usize = 1024;
/// Every operation enters the lifecycle gate, on every core, so its counter
/// is striped. Sixteen stripes keep the cores of a typical server apart.
const LIFECYCLE_STRIPES: usize = 16;
// Eight continuously active writers can exhaust 32 or 64 quick CAS attempts
// while other writers keep advancing the shared revision. The timed backoff
// below caps each delay at 20 ms, so 128 attempts bound retry waiting to at
// most about 2.6 seconds before reporting a known, uncommitted conflict.
const MAX_CONCURRENT_CAS_RETRIES: usize = 128;
/// Most block puts a single write keeps in flight. Blocks are
/// immutable and independent, so small chunks need not wait on each other,
/// and a store that batches puts (SQLite) can commit many in one step.
const MAX_WRITE_PUTS: usize = mount_rs_block_cache::MAX_WRITE_PUTS;
/// Most chunk bytes those puts may hold, since a store may copy each one.
const MAX_WRITE_PUT_BYTES: u64 = 8 * 1024 * 1024;
const CAS_BACKOFF_INITIAL_MICROS: u64 = 250;
const CAS_BACKOFF_MAX_MICROS: u64 = 20_000;
// The W26 Ozone qualification uses 64 concurrent lifecycle workers. Start
// with the small fast-path window used by local providers, then extend it
// only while newly-prepared remote operations are still arriving. The total
// window remains bounded and scheduler-yield based rather than depending on
// provider-controlled time.
const MUTATION_BATCH_INITIAL_YIELD_ROUNDS: usize = 8;
const MUTATION_BATCH_MAX_YIELD_ROUNDS: usize = 64;
const MUTATION_BATCH_IDLE_YIELD_ROUNDS: usize = 2;
const MUTATION_BATCH_REQUEST_TARGET: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReacquiredFence {
    Next,
    Fenced,
    Overflow,
}

/// An expired writer may resume only with the immediately next fence token.
/// A skipped or wrapped token means some other ownership event may have
/// intervened, even when the provider returns the same owner name.
fn classify_reacquired_fence(prior: u64, acquired: u64) -> ReacquiredFence {
    match prior.checked_add(1) {
        None => ReacquiredFence::Overflow,
        Some(next) if acquired == next => ReacquiredFence::Next,
        Some(_) => ReacquiredFence::Fenced,
    }
}

#[cfg(kani)]
mod verification {
    use super::{ReacquiredFence, classify_reacquired_fence};

    /// The production lease-recovery guard accepts only a strict one-step
    /// increase over full-range fence tokens, never a wrap or skipped token.
    #[kani::proof]
    fn reacquired_writer_fence_is_exactly_next() {
        let prior: u64 = kani::any();
        let acquired: u64 = kani::any();
        let decision = classify_reacquired_fence(prior, acquired);
        let exactly_next = acquired > prior && acquired - prior == 1;

        assert_eq!(decision == ReacquiredFence::Next, exactly_next);
        assert_eq!(decision == ReacquiredFence::Overflow, prior == u64::MAX);
        kani::cover!(prior == u64::MAX && decision == ReacquiredFence::Overflow);
        kani::cover!(prior == 7 && acquired == 8 && decision == ReacquiredFence::Next);
        kani::cover!(prior == 7 && acquired == 9 && decision == ReacquiredFence::Fenced);
        kani::cover!(prior == 7 && acquired == 7 && decision == ReacquiredFence::Fenced);
    }
}

/// Runtime configuration for a newly-created namespace.
///
/// Read and directory-listing access-time behavior.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AtimePolicy {
    /// Preserve the existing atime updates on reads and directory listings.
    #[default]
    Strict,
    /// Do not change atime on reads or listings. Lease checks and write
    /// durability are unchanged. This is an explicit filesystem semantic
    /// choice, not lazy metadata writeback.
    NoAtime,
}

/// Coordination policy for independently mounted clients.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OwnershipMode {
    Exclusive,
    Shared,
}

/// The chunker's serialized configuration is stored in the namespace and in
/// every file layout. Existing files always use their persisted configuration;
/// changing this value only affects a newly-created namespace.
#[derive(Clone)]
pub struct ChunkedOptions {
    pub owner: String,
    pub lease_ttl: Duration,
    pub concurrent_writes: bool,
    /// Opt in to independently versioned inode publication.
    pub inode_updates: bool,
    pub writeback: bool,
    pub delegated: bool,
    pub checkout_path: Option<String>,
    pub chunker: Arc<dyn Chunker>,
    pub uid: u32,
    pub gid: u32,
    pub umask: u32,
    pub root_mode: u32,
    /// Read and listing atime behavior. Defaults to strict.
    pub atime_policy: AtimePolicy,
    /// Opt-in background heartbeat window for an idle exclusive owner. Zero
    /// (the default) disables it. When set it must be at least 20 ms and at
    /// most a quarter of `lease_ttl`; the provider lease is renewed every
    /// half window so an idle owner keeps its fence. The default renewal
    /// timeout is half the window with a five-second floor, capped at half
    /// the lease. A timeout fails the volume closed because the outcome
    /// is then unknown. While set, all cached lease decisions
    /// expire within this window of starting the last successful renewal,
    /// even if a remote provider's wall clock runs ahead of this host.
    pub read_lease_cache_window: Duration,
}

impl ChunkedOptions {
    pub fn new(owner: impl Into<String>, chunker: Arc<dyn Chunker>) -> Self {
        Self {
            owner: owner.into(),
            lease_ttl: DEFAULT_LEASE_TTL,
            concurrent_writes: false,
            inode_updates: false,
            writeback: false,
            delegated: false,
            checkout_path: None,
            chunker,
            uid: 0,
            gid: 0,
            umask: 0,
            root_mode: 0o755,
            atime_policy: AtimePolicy::Strict,
            read_lease_cache_window: Duration::ZERO,
        }
    }

    pub fn fixed(owner: impl Into<String>, chunk_size: usize) -> Result<Self> {
        Ok(Self::new(
            owner,
            Arc::new(FixedSizeChunker::new(chunk_size)?),
        ))
    }

    /// Use fixed whole-file chunks and write only the changed byte range
    /// on positional overwrites.
    pub fn fixed_sliced(owner: impl Into<String>, chunk_size: usize) -> Result<Self> {
        Ok(Self::new(
            owner,
            Arc::new(FixedSizeChunker::new(chunk_size)?.with_sliced_writes()),
        ))
    }

    /// Choose FastCDC 2020 for a new namespace. Existing namespaces and
    /// files always restore their own persisted layout settings.
    pub fn fastcdc(
        owner: impl Into<String>,
        min_size: usize,
        avg_size: usize,
        max_size: usize,
    ) -> Result<Self> {
        Ok(Self::new(
            owner,
            Arc::new(FastCdcChunker::new(min_size, avg_size, max_size)?),
        ))
    }

    pub fn with_lease_ttl(mut self, lease_ttl: Duration) -> Self {
        self.lease_ttl = lease_ttl;
        self
    }

    pub fn with_atime_policy(mut self, policy: AtimePolicy) -> Self {
        self.atime_policy = policy;
        self
    }

    pub fn with_read_lease_cache_window(mut self, window: Duration) -> Self {
        self.read_lease_cache_window = window;
        self
    }

    pub fn with_concurrent_writes(mut self, concurrent_writes: bool) -> Self {
        self.concurrent_writes = concurrent_writes;
        self.delegated = false;
        self.checkout_path = None;
        self
    }

    pub fn with_inode_updates(mut self, enabled: bool) -> Self {
        self.inode_updates = enabled;
        if enabled {
            self.concurrent_writes = true;
        }
        self
    }

    pub fn with_writeback(mut self, writeback: bool) -> Self {
        self.writeback = writeback;
        self
    }

    pub fn with_ownership_mode(mut self, mode: OwnershipMode) -> Self {
        self.concurrent_writes = mode == OwnershipMode::Shared;
        self.writeback = mode == OwnershipMode::Exclusive;
        self.delegated = mode == OwnershipMode::Shared;
        if mode == OwnershipMode::Exclusive {
            self.checkout_path = None;
        }
        self
    }

    pub fn with_checkout_path(mut self, path: impl Into<String>) -> Self {
        self = self.with_ownership_mode(OwnershipMode::Shared);
        self.checkout_path = Some(path.into());
        self
    }

    pub fn with_identity(mut self, uid: u32, gid: u32, umask: u32) -> Self {
        self.uid = uid;
        self.gid = gid;
        self.umask = umask;
        self
    }

    pub fn with_root_mode(mut self, root_mode: u32) -> Self {
        self.root_mode = root_mode;
        self
    }
}

impl Default for ChunkedOptions {
    fn default() -> Self {
        static NEXT_OWNER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let sequence = NEXT_OWNER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Self::fixed(
            format!("mount-rs-chunked-{}-{sequence}", std::process::id()),
            DEFAULT_CHUNK_SIZE,
        )
        .expect("the built-in chunk size is non-zero")
    }
}

type AsyncGateGuard<'a> = mount_rs_core::turn_gate::Turn<'a>;

#[derive(Clone)]
struct AsyncGate {
    state: Arc<TurnGate>,
}

impl AsyncGate {
    fn new() -> Self {
        Self {
            state: Arc::new(TurnGate::new()),
        }
    }

    async fn lock(&self) -> AsyncGateGuard<'_> {
        self.state.lock().await
    }
}

#[derive(Default)]
struct PublicationGate {
    owner: TurnGate,
    queue: TurnGate,
    progress: AtomicUsize,
}

impl PublicationGate {
    async fn namespace_turn(&self) -> Option<AsyncGateGuard<'_>> {
        // Only the head of the FIFO should time the current publisher.
        // Otherwise a healthy backlog can time out every waiter together,
        // sending all of them into competing provider CAS retries. Drop the
        // queue guard before doing any I/O, including on the fallback path.
        let _head = self.queue.lock().await;
        if let Some(guard) = self.owner.try_lock() {
            return Some(guard);
        }
        let mut waiting = self.owner.lock();
        loop {
            let before = self.progress.load(Ordering::Relaxed);
            let deadline = async_io::Timer::after(Duration::from_millis(250));
            match futures_util::future::select(waiting, deadline).await {
                futures_util::future::Either::Left((guard, _)) => return Some(guard),
                futures_util::future::Either::Right((_, pending)) => waiting = pending,
            }
            if self.progress.load(Ordering::Relaxed) == before {
                return None;
            }
        }
    }
}

/// Local coordinators sharing a backing race to publish the same namespace.
/// Queue their batches before loading the revision, so each sees the prior
/// winner and can gather more prepared writes while it waits. This is only
/// scheduling: writers in other processes still race, and CAS is mandatory.
fn publication_turn(backing: ConcurrentBackingId, inode: Option<InodeId>) -> Arc<PublicationGate> {
    use std::sync::{LazyLock, Weak};
    type Turns = HashMap<(ConcurrentBackingId, Option<InodeId>), Weak<PublicationGate>>;
    let key = (backing, inode);
    static TURNS: LazyLock<ParkCell<Turns>> = LazyLock::new(Default::default);
    let mut turns = TURNS.lock_recovered();
    if let Some(turn) = turns.get(&key).and_then(Weak::upgrade) {
        return turn;
    }
    if turns.len() == turns.capacity() {
        turns.retain(|_, turn| turn.strong_count() != 0);
    }
    let turn = Arc::new(PublicationGate::default());
    turns.insert(key, Arc::downgrade(&turn));
    turn
}

struct RuntimeState {
    namespace: Arc<Namespace>,
    // Shared so a structural publish takes a pointer, not a copy, under the
    // state cell; a writer copies only while a publish still holds the old map.
    inode_revisions: Arc<BTreeMap<InodeId, u64>>,
    selected_inodes: HashMap<InodeId, NodeSnapshot>,
    // Start times of successful handle refreshes, never completion times.
    namespace_checked: Option<std::time::Instant>,
    inode_checked: HashMap<InodeId, std::time::Instant>,
    /// Local operation generation, incremented for every staged mutation.
    revision: u64,
    /// Provider CAS revision; local generations must never be used for fencing.
    persisted_revision: u64,
    pending_namespace: bool,
    open_refs: HashMap<InodeId, u64>,
    /// Read atime changes are visible immediately to this coordinator and are
    /// folded into the next fenced namespace publication. Keeping them out of
    /// the read acknowledgement path avoids a remote metadata commit for
    /// every small read while syncfs/fsync and graceful shutdown retain the
    /// durability boundary.
    pending_atime: HashMap<InodeId, i64>,
    /// Unlinked inodes remain available to existing handles but are never
    /// published. They are reclaimed on the last close or process restart.
    orphans: Orphans,
    failure: Option<FsError>,
    closed: bool,
}

/// A namespace a read works from: either a counted reference, or a guard on
/// the published one. The guard takes no reference count, so readers on
/// different cores do not write to the namespace's shared count on every
/// operation.
enum NamespaceRef {
    Counted(Arc<Namespace>),
    Published(arc_swap::Guard<Arc<Namespace>>),
}

impl std::ops::Deref for NamespaceRef {
    type Target = Arc<Namespace>;

    fn deref(&self) -> &Arc<Namespace> {
        match self {
            Self::Counted(namespace) => namespace,
            Self::Published(namespace) => namespace,
        }
    }
}

enum ReadLayoutSnapshot {
    Pinned(NodeSnapshot),
    SharedNamespace {
        namespace: NamespaceRef,
        inode: InodeId,
    },
}

impl ReadLayoutSnapshot {
    fn layout(&self) -> Result<&FileLayout> {
        match self {
            Self::Pinned(node) => match &node.data {
                NodeData::File(layout) => Ok(layout),
                _ => Err(FsError::backend("download inode is not a file")),
            },
            Self::SharedNamespace { namespace, inode } => {
                match namespace.nodes.get(inode).map(|node| &node.data) {
                    Some(NodeData::File(layout)) => Ok(layout),
                    _ => Err(FsError::backend("captured read layout is missing")),
                }
            }
        }
    }
}

/// Runtime state behind its mutex (a cell whose waiters queue and park: some
/// sections copy overlays or walk the open inodes), plus a lock-free mirror of the two things
/// a read-only operation needs from it: the committed namespace and whether
/// the runtime is in any condition (failed, closed, selected-inode overlays)
/// that requires the locked path. The mirror is refreshed whenever a guard is
/// released, so no mutation site can forget to publish it.
struct StateCell {
    mutex: mount_rs_core::park_cell::ParkCell<RuntimeState>,
    published: arc_swap::ArcSwap<Namespace>,
    /// `RuntimeState::revision` as of the last mutex release. It is stored
    /// separately from `published`, so the two are only a matched pair for a
    /// caller that tolerates a revision one publication apart.
    revision: std::sync::atomic::AtomicU64,
    /// True when readers must take the mutex instead of `published`.
    locked_reads: AtomicBool,
    /// Open references taken without the mutex. An inode's open count is
    /// its entry here plus its entry in `RuntimeState::open_refs`.
    fast_refs: FastRefs,
    /// Odd while a mutex holder is deciding, from the open references, which
    /// inodes survive a change it is making (or is swapping the namespace).
    /// A lock-free open or close is only valid if this was even and did not
    /// move while it ran; otherwise it settles the matter under the mutex.
    handle_seq: std::sync::atomic::AtomicU64,
    /// One bit per retained inode (see `retained_bit`), set for every inode
    /// in `RuntimeState::orphans`. A retained inode's lifetime is decided
    /// under the mutex, and an unlink marks its inode retained before the
    /// namespace that drops it is installed, so opens and closes of an inode
    /// whose bit is set take the mutex. Other inodes are unaffected.
    retained: std::sync::atomic::AtomicU64,
    /// Written by every open; kept off the lines the fields above share,
    /// which every operation reads.
    next_fd: Padded<std::sync::atomic::AtomicU64>,
    /// Versions in use between download frames. Registration holds a
    /// lifecycle read permit. Reconciliation takes the exclusive permit
    /// before enumerating these and the published namespace together.
    downloads: mount_rs_core::park_cell::ParkCell<HashMap<u64, Arc<HandleVersion>>>,
    /// Created only when a full volume has an older download.
    download_closed: std::sync::OnceLock<Box<tokio::sync::Notify>>,
    /// Read access times awaiting publication, recorded without the mutex.
    atimes: PendingAtimes,
    /// True when `RuntimeState::pending_atime` holds entries the table
    /// above had no room for.
    atime_overflow: AtomicBool,
}

/// Coalesced read access times, one slot per inode.
///
/// A slot holds a pointer to an immutable inode paired with its latest
/// access time, so a time can only ever be written against the inode it was
/// recorded for: a slot changes hands by replacing the pointer, never by
/// rewriting the inode under a recorder. Recording an inode that already
/// has a slot is one load and at most one compare-and-swap on that slot's
/// time; it writes nothing shared with other inodes. The first access to an
/// inode since the last publication that carried it allocates its slot.
///
/// Only the sweep frees slots, and only one sweep runs at a time (under the
/// state mutex). It closes a slot's time first, which fails if a recorder
/// raised the time since the sweep read it; a recorder that finds a slot
/// closed records in another one. So a time is either the one the sweep
/// read, and the publication carries it, or it survives the sweep.
struct PendingAtimes {
    /// False only when every slot is free, so the per-publication sweep and
    /// the per-mutation listing can skip an empty table. A recorder raises it
    /// after writing its slot; a sweep lowers it before looking and raises it
    /// again if anything is left, so a slot written during the sweep is never
    /// left behind an unraised flag.
    occupied: AtomicBool,
    slots: Box<[arc_swap::ArcSwapOption<AtimeSlot>]>,
}

struct AtimeSlot {
    inode: InodeId,
    /// Only ever raised, until the sweep closes it with `ATIME_CLOSED`.
    time: std::sync::atomic::AtomicI64,
}

impl AtimeSlot {
    /// Raises the time to at least `atime_ms`; `false` when the sweep has
    /// closed this slot and the time must be recorded elsewhere.
    fn raise(&self, atime_ms: i64) -> bool {
        let mut current = self.time.load(Ordering::SeqCst);
        loop {
            if current == ATIME_CLOSED {
                return false;
            }
            if current >= atime_ms {
                return true;
            }
            match self
                .time
                .compare_exchange(current, atime_ms, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => return true,
                Err(now) => current = now,
            }
        }
    }
}

const ATIME_SLOTS: usize = 1024;
const ATIME_PROBES: usize = 8;
/// Never a recorded time: the sweep's mark on a slot it is freeing.
const ATIME_CLOSED: i64 = i64::MIN;

impl PendingAtimes {
    fn new(policy: AtimePolicy) -> Self {
        // Mount policy is fixed. A noatime drive never records access
        // times and needs no table, even after a cold read.
        let count = match policy {
            AtimePolicy::NoAtime => 0,
            AtimePolicy::Strict => ATIME_SLOTS,
        };
        Self {
            occupied: AtomicBool::new(false),
            slots: (0..count)
                .map(|_| arc_swap::ArcSwapOption::empty())
                .collect(),
        }
    }

    fn window(&self, inode: InodeId) -> impl Iterator<Item = &arc_swap::ArcSwapOption<AtimeSlot>> {
        let start = (inode.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32) as usize;
        (0..ATIME_PROBES.min(self.slots.len()))
            .map(move |probe| &self.slots[start.wrapping_add(probe) % ATIME_SLOTS])
    }

    /// Records without the mutex; `false` means the table has no room and
    /// the caller must record under the mutex instead.
    fn record(&self, inode: InodeId, atime_ms: i64) -> bool {
        if atime_ms == ATIME_CLOSED {
            // Not a time; there is nothing to raise.
            return true;
        }
        // The inode's slot, if it has one that is not being freed.
        for slot in self.window(inode) {
            if let Some(held) = slot.load().as_deref()
                && held.inode == inode
                && held.raise(atime_ms)
            {
                self.mark_occupied();
                return true;
            }
        }
        // Otherwise a free slot. Losing it to another recorder of the same
        // inode is as good as winning it.
        let mut fresh = None;
        for slot in self.window(inode) {
            if slot.load().is_some() {
                continue;
            }
            let claim = fresh.take().unwrap_or_else(|| {
                Arc::new(AtimeSlot {
                    inode,
                    time: std::sync::atomic::AtomicI64::new(atime_ms),
                })
            });
            let previous = slot.compare_and_swap(&None::<Arc<AtimeSlot>>, Some(Arc::clone(&claim)));
            match previous.as_deref() {
                None => {
                    self.mark_occupied();
                    return true;
                }
                Some(held) if held.inode == inode && held.raise(atime_ms) => {
                    self.mark_occupied();
                    return true;
                }
                Some(_) => fresh = Some(claim),
            }
        }
        false
    }

    #[inline]
    fn mark_occupied(&self) {
        // Almost always already raised: do not write the shared line then.
        if !self.occupied.load(Ordering::SeqCst) {
            self.occupied.store(true, Ordering::SeqCst);
        }
    }

    /// The inode's pending access time, if any. Two recorders racing a sweep
    /// can leave an inode in two slots; the latest time is the one.
    fn get(&self, inode: InodeId) -> Option<i64> {
        self.window(inode)
            .filter_map(|slot| {
                let held = slot.load();
                let held = held.as_deref()?;
                (held.inode == inode).then(|| held.time.load(Ordering::SeqCst))
            })
            .filter(|time| *time != ATIME_CLOSED)
            .max()
    }

    /// Every pending time. An inode may appear twice (see `get`).
    fn entries(&self) -> impl Iterator<Item = (InodeId, i64)> {
        let slots: &[_] = if self.occupied.load(Ordering::SeqCst) {
            &self.slots
        } else {
            &[]
        };
        slots.iter().filter_map(|slot| {
            let held = slot.load();
            let held = held.as_deref()?;
            let time = held.time.load(Ordering::SeqCst);
            (time != ATIME_CLOSED).then_some((held.inode, time))
        })
    }

    /// Drops every entry `covered` says a publication now carries. Caller
    /// holds the state mutex, which makes this the only sweep running. A
    /// time raised after `covered` saw it stays for a later sweep.
    fn sweep_locked(&self, mut covered: impl FnMut(InodeId, i64) -> bool) {
        if !self.occupied.swap(false, Ordering::SeqCst) {
            return;
        }
        let mut left = false;
        for slot in self.slots.iter() {
            let Some(held) = slot.load_full() else {
                continue;
            };
            let time = held.time.load(Ordering::SeqCst);
            // Closing fails if a recorder raised the time just now. Once
            // closed, no recorder writes here again, and recorders only
            // ever fill empty slots, so the slot is still this one.
            if time != ATIME_CLOSED
                && (!covered(held.inode, time)
                    || held
                        .time
                        .compare_exchange(time, ATIME_CLOSED, Ordering::SeqCst, Ordering::SeqCst)
                        .is_err())
            {
                left = true;
                continue;
            }
            slot.compare_and_swap(&Some(held), None);
        }
        if left {
            self.occupied.store(true, Ordering::SeqCst);
        }
    }
}

/// Per-inode open-reference counts updated with single compare-and-swaps.
///
/// Each slot packs an inode and its count into one word, so claiming,
/// counting and freeing a slot are each atomic. An inode probes a short
/// window of slots; when the window is full, or the inode or count does not
/// fit, the caller counts the reference under the state mutex instead.
struct FastRefs {
    // One page per word in the occupancy bitmap. A drive using only
    // whole-file operations allocates none. A page, once installed,
    // stays in place for the lifetime of the drive.
    pages: [FastRefPage; FAST_REF_PAGES],
    installed: std::sync::atomic::AtomicU64,
    /// One bit per slot that may hold references, so listing the open inodes
    /// visits the slots in use rather than all of them. Whoever adds a
    /// reference makes sure its slot's bit is set before returning; `inodes`
    /// clears the bit of a slot it finds empty and looks at the slot again.
    in_use: [Padded<std::sync::atomic::AtomicU64>; FAST_REF_PAGES],
}

/// A value on cache lines of its own, so writes to it do not invalidate
/// whatever sits next to it for the cores reading that.
#[derive(Default)]
#[repr(align(128))]
struct Padded<T>(T);

const FAST_REF_SLOTS: usize = 1024;
const FAST_REF_PAGES: usize = FAST_REF_SLOTS / 64;
const _: () = assert!(FAST_REF_SLOTS.is_multiple_of(64) && FAST_REF_PAGES <= 64);
type FastRefPage = std::sync::OnceLock<Box<[Padded<std::sync::atomic::AtomicU64>]>>;
const FAST_REF_PROBES: usize = 8;
const FAST_REF_COUNT_BITS: u32 = 16;
const FAST_REF_COUNT_MASK: u64 = (1 << FAST_REF_COUNT_BITS) - 1;

impl FastRefs {
    fn new() -> Self {
        Self {
            pages: std::array::from_fn(|_| std::sync::OnceLock::new()),
            installed: std::sync::atomic::AtomicU64::new(0),
            in_use: std::array::from_fn(|_| Padded(std::sync::atomic::AtomicU64::new(0))),
        }
    }

    fn indexes(inode: InodeId) -> impl Iterator<Item = usize> {
        let start = (inode.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32) as usize;
        (0..FAST_REF_PROBES).map(move |probe| start.wrapping_add(probe) % FAST_REF_SLOTS)
    }

    fn window(&self, inode: InodeId) -> impl Iterator<Item = &std::sync::atomic::AtomicU64> {
        Self::indexes(inode).filter_map(|index| self.slot(index))
    }

    /// An uninstalled page is empty. Publish the page with the same
    /// sequential consistency as the reference counts and handle_seq.
    /// A reader racing the first install either observes it or reads
    /// before any acquisition in that page could have been validated.
    #[inline]
    fn slot(&self, index: usize) -> Option<&std::sync::atomic::AtomicU64> {
        let group = index / 64;
        if self.installed.load(Ordering::SeqCst) & (1 << group) == 0 {
            return None;
        }
        let page = self.pages[group].get().expect("installed reference page");
        Some(&page[index % 64].0)
    }

    #[inline]
    fn allocate_slot(&self, index: usize) -> &std::sync::atomic::AtomicU64 {
        let group = index / 64;
        let page = self.pages[group].get_or_init(|| {
            (0..64)
                .map(|_| Padded(std::sync::atomic::AtomicU64::new(0)))
                .collect()
        });
        let bit = 1 << group;
        if self.installed.load(Ordering::SeqCst) & bit == 0 {
            self.installed.fetch_or(bit, Ordering::SeqCst);
        }
        &page[index % 64].0
    }

    /// Called with a reference already counted in the slot, and before the
    /// caller validates its open against `handle_seq`: a listing that starts
    /// after that validation therefore finds the bit set.
    #[inline]
    fn mark_in_use(&self, index: usize) {
        let (word, bit) = (&self.in_use[index / 64].0, 1_u64 << (index % 64));
        // Almost always already set: do not write the shared line then.
        if word.load(Ordering::SeqCst) & bit == 0 {
            word.fetch_or(bit, Ordering::SeqCst);
        }
    }

    fn key(inode: InodeId) -> Option<u64> {
        (inode < 1 << (64 - FAST_REF_COUNT_BITS)).then_some(inode << FAST_REF_COUNT_BITS)
    }

    /// Adds one reference; `false` means the caller must count it elsewhere.
    fn acquire(&self, inode: InodeId) -> bool {
        let Some(key) = Self::key(inode) else {
            return false;
        };
        for index in Self::indexes(inode) {
            let Some(slot) = self.slot(index) else {
                continue;
            };
            let mut word = slot.load(Ordering::SeqCst);
            while word & !FAST_REF_COUNT_MASK == key
                && word & FAST_REF_COUNT_MASK != 0
                && word & FAST_REF_COUNT_MASK != FAST_REF_COUNT_MASK
            {
                match slot.compare_exchange(word, word + 1, Ordering::SeqCst, Ordering::SeqCst) {
                    Ok(_) => {
                        // Whoever claimed the slot may not have marked it yet.
                        self.mark_in_use(index);
                        return true;
                    }
                    Err(current) => word = current,
                }
            }
        }
        for index in Self::indexes(inode) {
            if self
                .allocate_slot(index)
                .compare_exchange(0, key | 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                self.mark_in_use(index);
                return true;
            }
        }
        false
    }

    /// Drops one reference previously added by `acquire`.
    fn release(&self, inode: InodeId) {
        let Some(key) = Self::key(inode) else {
            return;
        };
        for slot in self.window(inode) {
            let mut word = slot.load(Ordering::SeqCst);
            while word & !FAST_REF_COUNT_MASK == key && word & FAST_REF_COUNT_MASK != 0 {
                let next = if word & FAST_REF_COUNT_MASK == 1 {
                    0
                } else {
                    word - 1
                };
                match slot.compare_exchange(word, next, Ordering::SeqCst, Ordering::SeqCst) {
                    Ok(_) => return,
                    Err(current) => word = current,
                }
            }
        }
        debug_assert!(false, "released an open reference that was never taken");
    }

    fn count(&self, inode: InodeId) -> u64 {
        let Some(key) = Self::key(inode) else {
            return 0;
        };
        if self.installed.load(Ordering::SeqCst) == 0 {
            return 0;
        }
        self.window(inode)
            .map(|slot| slot.load(Ordering::SeqCst))
            .filter(|word| word & !FAST_REF_COUNT_MASK == key)
            .map(|word| word & FAST_REF_COUNT_MASK)
            .sum()
    }

    /// The inodes holding references, visiting only slots marked in use.
    fn inodes(&self) -> impl Iterator<Item = InodeId> {
        self.in_use
            .iter()
            .enumerate()
            .flat_map(move |(group, marks)| {
                let mut bits = marks.0.load(Ordering::SeqCst);
                std::iter::from_fn(move || {
                    while bits != 0 {
                        let bit = 1_u64 << bits.trailing_zeros();
                        bits &= !bit;
                        let slot = self
                            .slot(group * 64 + bit.trailing_zeros() as usize)
                            .expect("marked reference page");
                        let mut word = slot.load(Ordering::SeqCst);
                        if word & FAST_REF_COUNT_MASK == 0 {
                            // Unmark, then look again: a reference added in
                            // between either is seen here or finds the bit clear
                            // and sets it.
                            marks.0.fetch_and(!bit, Ordering::SeqCst);
                            word = slot.load(Ordering::SeqCst);
                            if word & FAST_REF_COUNT_MASK == 0 {
                                continue;
                            }
                            marks.0.fetch_or(bit, Ordering::SeqCst);
                        }
                        return Some(word >> FAST_REF_COUNT_BITS);
                    }
                    None
                })
            })
    }
}

impl StateCell {
    fn new(state: RuntimeState, atime_policy: AtimePolicy) -> Self {
        Self {
            published: arc_swap::ArcSwap::new(Arc::clone(&state.namespace)),
            revision: std::sync::atomic::AtomicU64::new(state.revision),
            locked_reads: AtomicBool::new(state.needs_locked_reads()),
            fast_refs: FastRefs::new(),
            handle_seq: std::sync::atomic::AtomicU64::new(0),
            retained: std::sync::atomic::AtomicU64::new(retained_filter(&state)),
            next_fd: Padded(std::sync::atomic::AtomicU64::new(3)),
            downloads: Default::default(),
            download_closed: Default::default(),
            atimes: PendingAtimes::new(atime_policy),
            atime_overflow: AtomicBool::new(!state.pending_atime.is_empty()),
            mutex: mount_rs_core::park_cell::ParkCell::new(state),
        }
    }

    /// The sequence a lock-free open or close must see unchanged when it
    /// finishes, or `None` when it has to use the mutex.
    fn handle_epoch(&self) -> Option<u64> {
        let sequence = self.handle_seq.load(Ordering::SeqCst);
        (sequence & 1 == 0).then_some(sequence)
    }

    /// Whether `inode` may be retained for open handles, in which case its
    /// opens and closes take the mutex. Read after `handle_epoch`: the
    /// filter only changes while the sequence is odd.
    fn may_be_retained(&self, inode: InodeId) -> bool {
        self.retained.load(Ordering::SeqCst) & retained_bit(inode) != 0
    }

    fn allocate_fd(&self) -> Result<u64> {
        // A live descriptor can be a download root. Never wrap to a
        // previously issued number after reporting exhaustion.
        self.next_fd
            .0
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |fd| fd.checked_add(1))
            .map_err(|_| FsError::new(ErrorCode::Emfile).with_message("file descriptor overflow"))
    }

    fn lock(&self) -> std::result::Result<StateGuard<'_>, ()> {
        let guard = self.mutex.lock().map_err(|_| ())?;
        Ok(StateGuard {
            seen_namespace: Arc::as_ptr(&guard.namespace),
            seen_locked_reads: guard.needs_locked_reads(),
            seen_atime_overflow: !guard.pending_atime.is_empty(),
            seen_retained: retained_filter(&guard),
            quiet_swap: false,
            guard,
            cell: self,
        })
    }

    /// The committed namespace without the mutex, or `None` when the caller
    /// must lock (and so observe the failure, closure or overlay itself).
    fn shared(&self) -> Option<Arc<Namespace>> {
        // Load the snapshot before the flag: a failure or close published
        // after the flag check is concurrent with this read and may be
        // linearized after it; one published before it is always seen.
        let namespace = self.published.load_full();
        (!self.locked_reads.load(Ordering::Acquire)).then_some(namespace)
    }

    // Never depend on a remote reader making progress. A single timer
    // bounds the grace period even as other handles come and go.
    async fn let_downloads_close(&self, grace: Duration) {
        let signal = self.download_closed.get_or_init(Default::default);
        let mut deadline = async_io::Timer::after(grace);
        loop {
            // Register before checking for readers so a close cannot
            // fall between inspection and the first poll.
            let done = std::pin::pin!(signal.notified());
            if !self.older_download() {
                return;
            }
            if let futures_util::future::Either::Left(_) =
                futures_util::future::select(&mut deadline, done).await
            {
                return;
            }
        }
    }
    // An older download can be the last user of a whole file's pages.
    // This is a scheduling hint. Only the full scan under the lifecycle
    // gate decides which blocks may be reused.
    fn older_download(&self) -> bool {
        let Some(view) = self.published() else {
            return false;
        };
        self.downloads
            .lock_recovered()
            .values()
            .take(32)
            .any(|version| {
                let held = &*version.leaf;
                view.nodes
                    .get(&held.stats.ino)
                    .is_none_or(|node| !std::ptr::eq(node, held))
            })
    }

    /// `shared` without taking a reference count: for the per-operation
    /// paths, which only look at the namespace and let it go.
    #[inline]
    fn published(&self) -> Option<arc_swap::Guard<Arc<Namespace>>> {
        let namespace = self.published.load();
        (!self.locked_reads.load(Ordering::Acquire)).then_some(namespace)
    }
}

struct StateGuard<'a> {
    guard: mount_rs_core::park_cell::ParkCellGuard<'a, RuntimeState>,
    cell: &'a StateCell,
    seen_namespace: *const Namespace,
    seen_locked_reads: bool,
    seen_atime_overflow: bool,
    seen_retained: u64,
    /// Set by `retain_open_detached` when the namespace about to be swapped
    /// in settles no open inode's fate, so lock-free opens and closes can
    /// carry on across the swap.
    quiet_swap: bool,
}

impl StateGuard<'_> {
    /// Call before reading open references to decide an inode's fate. Until
    /// this guard is released, lock-free opens and closes cannot complete
    /// unnoticed: they re-check under the mutex instead.
    fn begin_handle_transition(&self) {
        // Only mutex holders write the sequence.
        if self.cell.handle_seq.load(Ordering::SeqCst) & 1 == 0 {
            self.cell.handle_seq.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn has_open(&self, inode: InodeId) -> bool {
        self.guard.open_refs.contains_key(&inode) || self.cell.fast_refs.count(inode) > 0
    }

    fn release_open(&mut self, inode: InodeId, fast: bool) {
        if fast {
            self.cell.fast_refs.release(inode);
        } else if let Some(count) = self.guard.open_refs.get_mut(&inode) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                self.guard.open_refs.remove(&inode);
            }
        }
        if !self.has_open(inode) {
            self.guard.orphans.remove(&inode);
        }
    }

    fn open_count(&self, inode: InodeId) -> u64 {
        self.guard
            .open_refs
            .get(&inode)
            .copied()
            .unwrap_or(0)
            .saturating_add(self.cell.fast_refs.count(inode))
    }

    fn read_layout(&self, inode: InodeId, path: &str) -> Result<(ReadLayoutSnapshot, bool, u64)> {
        let (node, orphan) = if let Some(node) = self.namespace.nodes.get(&inode) {
            (node, None)
        } else {
            let node = self
                .orphans
                .get(&inode)
                .ok_or_else(|| error_with_path(ErrorCode::Estale, "read", path))?;
            (&*node.leaf, Some(&node.leaf))
        };
        let layout = match &node.data {
            NodeData::File(_) => match orphan {
                Some(content) => ReadLayoutSnapshot::Pinned(content.clone()),
                None => ReadLayoutSnapshot::SharedNamespace {
                    namespace: NamespaceRef::Counted(Arc::clone(&self.namespace)),
                    inode,
                },
            },
            NodeData::Directory { .. } => {
                return Err(error_with_path(ErrorCode::Eisdir, "read", path));
            }
            NodeData::Special => return Err(error_with_path(ErrorCode::Enxio, "read", path)),
            NodeData::Symlink { .. } => return Err(error_with_path(ErrorCode::Eio, "read", path)),
        };
        Ok((layout, orphan.is_some(), node.stats.size))
    }

    fn pending_atime_for(&self, inode: InodeId) -> Option<i64> {
        self.cell
            .atimes
            .get(inode)
            .max(self.guard.pending_atime.get(&inode).copied())
    }

    fn has_pending_atime(&self) -> bool {
        !self.guard.pending_atime.is_empty() || self.cell.atimes.entries().next().is_some()
    }

    fn record_atime(&mut self, inode: InodeId, atime_ms: i64) {
        if !self.cell.atimes.record(inode, atime_ms) {
            self.guard
                .pending_atime
                .entry(inode)
                .and_modify(|pending| *pending = (*pending).max(atime_ms))
                .or_insert(atime_ms);
        }
    }

    /// Forget the access times the namespace just installed already carries.
    /// Times recorded since that namespace was prepared stay pending:
    /// recorders do not wait for publications, so a blanket clear would lose
    /// them.
    fn settle_published_atimes(&mut self) {
        let RuntimeState {
            namespace,
            pending_atime,
            orphans,
            ..
        } = &mut *self.guard;
        let mut covered = |inode: InodeId, atime_ms: i64| {
            if let Some(node) = namespace.nodes.get(&inode) {
                return node.stats.atime_ms >= atime_ms;
            }
            // An open handle may be all that remains of the inode.
            // Move its access time before clearing the slot, including
            // any read that raced the publication.
            if let Some(node) = orphans.get_mut(&inode) {
                node.atime_ms = node.atime_ms.max(atime_ms);
            }
            true
        };
        pending_atime.retain(|inode, atime_ms| !covered(*inode, *atime_ms));
        self.cell.atimes.sweep_locked(covered);
    }

    fn clear_pending_atimes(&mut self) {
        self.guard.pending_atime.clear();
        self.cell.atimes.sweep_locked(|_, _| true);
    }

    fn any_open(&self) -> bool {
        !self.guard.open_refs.is_empty() || self.cell.fast_refs.inodes().next().is_some()
    }
}

impl std::ops::Deref for StateGuard<'_> {
    type Target = RuntimeState;
    fn deref(&self) -> &RuntimeState {
        &self.guard
    }
}

impl std::ops::DerefMut for StateGuard<'_> {
    fn deref_mut(&mut self) -> &mut RuntimeState {
        &mut self.guard
    }
}

impl Drop for StateGuard<'_> {
    fn drop(&mut self) {
        // Still under the mutex, so mirrors are published in commit order.
        // Raise the flag before swapping and lower it after, so a reader
        // never pairs a cleared flag with a namespace that still needs it.
        let locked_reads = self.guard.needs_locked_reads();
        let retained = retained_filter(&self.guard);
        let swapped = !std::ptr::eq(Arc::as_ptr(&self.guard.namespace), self.seen_namespace);
        if (swapped && !self.quiet_swap) || retained != self.seen_retained {
            self.begin_handle_transition();
        }
        if locked_reads && !self.seen_locked_reads {
            self.cell.locked_reads.store(true, Ordering::Release);
        }
        if swapped {
            self.cell.published.store(Arc::clone(&self.guard.namespace));
        }
        self.cell
            .revision
            .store(self.guard.revision, Ordering::Release);
        if !locked_reads && self.seen_locked_reads {
            self.cell.locked_reads.store(false, Ordering::Release);
        }
        if retained != self.seen_retained {
            self.cell.retained.store(retained, Ordering::SeqCst);
        }
        let atime_overflow = !self.guard.pending_atime.is_empty();
        if atime_overflow != self.seen_atime_overflow {
            self.cell
                .atime_overflow
                .store(atime_overflow, Ordering::SeqCst);
        }
        // Every mirror above is in place: let lock-free opens and closes
        // validate against this state again.
        if self.cell.handle_seq.load(Ordering::SeqCst) & 1 == 1 {
            self.cell.handle_seq.fetch_add(1, Ordering::SeqCst);
        }
    }
}

impl RuntimeState {
    fn needs_locked_reads(&self) -> bool {
        self.failure.is_some() || self.closed || !self.selected_inodes.is_empty()
    }
}

fn retained_bit(inode: InodeId) -> u64 {
    1 << (inode.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 58)
}

fn retained_filter(state: &RuntimeState) -> u64 {
    state.orphans.filter
}

/// A download or an unlinked handle keeps a particular version of
/// the file. Removing its last name or recording an access changes
/// only these attributes. A subsequent write installs a new version.
#[derive(Clone)]
struct HandleVersion {
    leaf: NodeSnapshot,
    atime_ms: i64,
    ctime_ms: i64,
    nlink: u64,
}

impl From<NodeSnapshot> for HandleVersion {
    fn from(node: NodeSnapshot) -> Self {
        Self {
            atime_ms: node.stats.atime_ms,
            ctime_ms: node.stats.ctime_ms,
            nlink: node.stats.nlink,
            leaf: node,
        }
    }
}

impl From<NodeMetadata> for HandleVersion {
    fn from(node: NodeMetadata) -> Self {
        Self::from(NodeSnapshot::from(node))
    }
}

impl HandleVersion {
    fn stats(&self) -> Stats {
        let mut stats = self.leaf.stats.clone();
        stats.atime_ms = self.atime_ms;
        stats.ctime_ms = self.ctime_ms;
        stats.nlink = self.nlink;
        stats
    }

    fn replace(&mut self, layout: FileLayout, size: u64, concurrent: bool) -> Result<()> {
        *self = file_after_write(self.stats(), layout, size, concurrent)?.into();
        Ok(())
    }
}

/// The retained inodes, with their `retained_bit` filter kept alongside so
/// that taking and releasing the state lock does not fold over every one of
/// them. Reads go through `Deref`; the only ways to change which inodes are
/// present are the methods here, each of which updates the filter.
struct Orphans {
    nodes: HashMap<InodeId, HandleVersion>,
    /// How many retained inodes map to each filter bit.
    sharing: [u32; 64],
    /// The bits whose count is not zero: `retained_bit` of every key.
    filter: u64,
}

impl Default for Orphans {
    fn default() -> Self {
        Self {
            nodes: HashMap::new(),
            sharing: [0; 64],
            filter: 0,
        }
    }
}

impl std::ops::Deref for Orphans {
    type Target = HashMap<InodeId, HandleVersion>;
    fn deref(&self) -> &Self::Target {
        &self.nodes
    }
}

impl Orphans {
    fn added(&mut self, inode: InodeId) {
        let bit = retained_bit(inode);
        self.sharing[bit.trailing_zeros() as usize] += 1;
        self.filter |= bit;
    }

    fn insert(&mut self, inode: InodeId, node: impl Into<HandleVersion>) {
        let replaced = self.nodes.insert(inode, node.into());
        if replaced.is_none() {
            self.added(inode);
        }
    }

    fn insert_if_absent(&mut self, inode: InodeId, node: impl Into<HandleVersion>) {
        if let std::collections::hash_map::Entry::Vacant(entry) = self.nodes.entry(inode) {
            entry.insert(node.into());
            self.added(inode);
        }
    }

    fn remove(&mut self, inode: &InodeId) -> Option<HandleVersion> {
        let removed = self.nodes.remove(inode)?;
        let bit = retained_bit(*inode);
        let sharing = &mut self.sharing[bit.trailing_zeros() as usize];
        *sharing -= 1;
        if *sharing == 0 {
            self.filter &= !bit;
        }
        Some(removed)
    }

    fn clear(&mut self) {
        *self = Self::default();
    }

    /// The node only: the key, and so the filter, cannot change through it.
    fn get_mut(&mut self, inode: &InodeId) -> Option<&mut HandleVersion> {
        self.nodes.get_mut(inode)
    }
}

/// How many changed inodes `settles_handle_fate` looks at before it gives
/// the conservative answer. A batch of ordinary writes stays well below it.
const HANDLE_FATE_SCAN: usize = 256;

/// Whether replacing `current` with `next` can matter to an open handle:
/// an inode goes away, or loses its last link. Every other publication
/// (new files, new contents, new times) leaves each inode a lock-free open
/// or close has looked at exactly as usable as it was.
///
/// `next` is nearly always made from `current`, and then this looks at the
/// changed inodes only.
fn settles_handle_fate(current: &Namespace, next: &Namespace) -> bool {
    let mut left = HANDLE_FATE_SCAN;
    !current.nodes.differences(&next.nodes, |_, before, after| {
        left -= 1;
        left > 0
            && match (before, after) {
                (Some(_), None) => false,
                (Some(before), Some(after)) => before.stats.nlink == 0 || after.stats.nlink > 0,
                (None, _) => true,
            }
    })
}

struct SnapshotAtimes(Vec<(InodeId, i64)>);

impl SnapshotAtimes {
    fn apply(self, namespace: &mut Namespace) {
        for (inode, atime_ms) in self.0 {
            if let Some(node) = namespace.nodes.get_mut(&inode) {
                node.stats.atime_ms = node.stats.atime_ms.max(atime_ms);
            }
        }
    }
}

// Exclusive edits know exactly which leaves they removed. A handle can
// open or close while metadata is being published. Decide under the same
// lock as the namespace swap, using the version at the unlink, which
// may include earlier writes in this batch.
#[derive(Default)]
struct RemovedNodes {
    // The common case is a single DELETE. Only a batch needs a list.
    first: Option<NodeSnapshot>,
    more: Vec<NodeSnapshot>,
}

static NO_REMOVALS: RemovedNodes = RemovedNodes {
    first: None,
    more: Vec::new(),
};

impl RemovedNodes {
    fn push(&mut self, node: NodeSnapshot) {
        if self.first.is_none() {
            self.first = Some(node);
        } else {
            self.more.push(node);
        }
    }

    fn retain_open(&self, state: &mut StateGuard<'_>, next: &Namespace) {
        if self.first.is_none() {
            retain_open_detached(state, next);
            return;
        }
        state.begin_handle_transition();
        for leaf in self.first.iter().chain(&self.more) {
            let inode = leaf.stats.ino;
            debug_assert!(!next.nodes.contains_key(&inode));
            if state.has_open(inode) {
                let mut version = HandleVersion::from(leaf.clone());
                version.nlink = 0;
                version.ctime_ms = now_ms();
                state.orphans.insert(inode, version);
            }
        }
    }
}

fn retain_open_detached(state: &mut StateGuard<'_>, next: &Namespace) {
    if !settles_handle_fate(&state.namespace, next) {
        // Nothing an open handle refers to is removed or unlinked: there is
        // nothing to keep for one, and nothing for an open or a close in
        // flight to be told about.
        state.quiet_swap = true;
        return;
    }
    state.quiet_swap = false;
    state.begin_handle_transition();
    let open: Vec<InodeId> = state
        .open_refs
        .iter()
        .filter(|(_, count)| **count > 0)
        .map(|(inode, _)| *inode)
        .chain(state.cell.fast_refs.inodes())
        .collect();
    let detached: Vec<_> = open
        .into_iter()
        .filter(|inode| !next.nodes.contains_key(inode))
        .filter_map(|inode| {
            state
                .selected_inodes
                .get(&inode)
                .cloned()
                .or_else(|| state.namespace.nodes.snapshot_node(&inode))
                .map(|node| (inode, node))
        })
        .collect();
    for (inode, node) in detached {
        state.orphans.insert_if_absent(inode, node);
    }
}

enum MutationResult {
    WholeFile(WholeFileMutationResult),
    // A positional write prepared from a stale layout must repeat the
    // block work under the operation gate, including any append offset.
    RetryWrite,
    Unit,
}

impl MutationResult {
    fn committed(&self) -> bool {
        matches!(
            self,
            Self::WholeFile(WholeFileMutationResult::Committed) | Self::Unit
        )
    }
}

enum WholeFileMutationResult {
    Committed,
    Conflict,
}

// Only the final batch decision may transfer the flushed layout.
// Interim CAS attempts still need the whole request for replay.
enum WholeFileReply {
    Committed,
    Replay(FileLayout),
}

enum ReplacementBytes<'a> {
    Borrowed(&'a [u8]),
    Shared(Arc<Vec<u8>>),
}

impl ReplacementBytes<'_> {
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Borrowed(bytes) => bytes,
            Self::Shared(bytes) => bytes,
        }
    }

    // A short dense replacement can enqueue its whole group before the
    // first block reaches a sync. Keep the old path for partial edits,
    // holes, content-defined layouts, and unsupported or larger writes.
    async fn group(
        &self,
        writer: &dyn mount_rs_core::storage::SharedBlockWriter,
        size: usize,
        path: &str,
    ) -> Result<Option<Vec<BlockExtent>>> {
        let data = self.as_slice();
        let mut parts = Vec::with_capacity(data.len().div_ceil(size));
        for bytes in data.chunks(size) {
            if !bytes.iter().any(|&b| b != 0) {
                return Ok(None);
            }
            parts.push(mount_rs_core::storage::BlockInput::Borrowed(bytes));
        }
        let Some(ids) = writer
            .try_put_batch(&parts)
            .await
            .map_err(|e| with_context(e, "block-put", Some(path)))?
        else {
            return Ok(None);
        };
        if ids.len() != parts.len() {
            return Err(FsError::backend("incomplete block group"));
        }
        let extents = ids
            .into_iter()
            .zip(parts)
            .enumerate()
            .map(|(n, (block, part))| BlockExtent {
                file_offset: (n * size) as u64,
                block,
                block_offset: 0,
                length: part.as_ref().len() as u64,
            })
            .collect();
        Ok(Some(extents))
    }

    // A small owned replacement can share its entire allocation with
    // the write queue and cache.
    async fn prepare<B: BlockStore>(
        &self,
        blocks: &Arc<B>,
        mut layout: FileLayout,
        path: &str,
    ) -> Result<FileLayout> {
        let data = self.as_slice();
        if let Some(writer) = blocks.shared_writer()
            && let Some(size) = fixed_chunk_size(&layout.chunker)?
        {
            if data.len() <= size
                && let Self::Shared(bytes) = self
            {
                layout.extents = store_shared_chunk(writer, path, 0, bytes).await?;
                return Ok(layout);
            }
            if data.len() > size
                && data.len() as u64 <= MAX_WRITE_PUT_BYTES
                && data.len().div_ceil(size) <= MAX_WRITE_PUTS
                && writer.accepts_batches()
                && let Some(extents) = Box::pin(self.group(writer, size, path)).await?
            {
                layout.extents = extents;
                return Ok(layout);
            }
        }
        rewrite_layout(
            blocks.as_ref(),
            &layout,
            0,
            0,
            data,
            u64::try_from(data.len())
                .map_err(|_| error_with_path(ErrorCode::Efbig, "write", path))?,
            path,
        )
        .await
    }
}

struct WholeFileMutation {
    path: String,
    inode: InodeId,
    expected_revision: u64,
    new_inode: bool,
    original: Option<NodeSnapshot>,
    layout: FileLayout,
    data_length: u64,
}

// An exclusive owner's batch has just one publication attempt.
// Hand it the prepared extents and block IDs. A multi-writer
// batch can lose its CAS and must keep them for another attempt.
fn layout_for_attempt(layout: &mut FileLayout, concurrent: bool) -> FileLayout {
    if concurrent {
        layout.clone()
    } else {
        FileLayout {
            chunker: layout.chunker.clone(),
            extents: std::mem::take(&mut layout.extents),
        }
    }
}

struct PreparedHandleWrite {
    overwrite: Option<std::ops::Range<u64>>,
    inode: InodeId,
    original: NodeSnapshot,
    layout: FileLayout,
    size: u64,
}

impl PreparedHandleWrite {
    // Another edit may have changed attributes or moved the file.
    // Follow the inode and keep its current attributes. Never install
    // bytes based on a stale version.
    fn apply(&mut self, namespace: &mut Namespace, concurrent: bool) -> Result<MutationResult> {
        let Some(current) = namespace.nodes.get(&self.inode) else {
            return Ok(MutationResult::RetryWrite);
        };
        let layout = if write_base_unchanged(current, &self.original) {
            layout_for_attempt(&mut self.layout, concurrent)
        } else if let Some(range) = &self.overwrite
            && current.stats.ino == self.inode
            && current.stats.size == self.size
            && let NodeData::File(latest) = &current.data
            && latest.chunker == self.layout.chunker
        {
            // Full fixed chunks depend only on the caller's bytes. Apply
            // just those chunks to the latest file, including sparse holes.
            let replacement = self
                .layout
                .extents
                .iter()
                .filter(|extent| range.contains(&extent.file_offset))
                .cloned()
                .collect();
            FileLayout {
                chunker: latest.chunker.clone(),
                extents: replace_extent_range(
                    &latest.extents,
                    range.start,
                    range.end,
                    replacement,
                )?,
            }
        } else {
            return Ok(MutationResult::RetryWrite);
        };
        let replacement = file_after_write(current.stats.clone(), layout, self.size, concurrent)?;
        namespace.nodes.insert_snapshot(self.inode, replacement);
        Ok(MutationResult::Unit)
    }
}

enum MutationRequest {
    WriteAt {
        mutation: Box<PreparedHandleWrite>,
        reply: tokio::sync::oneshot::Sender<Result<MutationResult>>,
        committed: Arc<AtomicBool>,
    },
    WholeFile {
        mutation: Box<WholeFileMutation>,
        retry_busy: bool,
        reply: tokio::sync::oneshot::Sender<Result<WholeFileReply>>,
        committed: Arc<AtomicBool>,
    },
    Unlink {
        path: String,
        reply: tokio::sync::oneshot::Sender<Result<MutationResult>>,
        committed: Arc<AtomicBool>,
    },
}

impl MutationRequest {
    fn cancelled(&self) -> bool {
        match self {
            Self::WholeFile { reply, .. } => reply.is_closed(),
            Self::WriteAt { reply, .. } | Self::Unlink { reply, .. } => reply.is_closed(),
        }
    }

    fn mark_committed(&self) {
        match self {
            Self::WholeFile { committed, .. }
            | Self::WriteAt { committed, .. }
            | Self::Unlink { committed, .. } => {
                committed.store(true, Ordering::Release);
            }
        }
    }
}

/// Prepared metadata mutations waiting for the batch runner.
///
/// Nothing here is a lock: producers push onto a lock-free queue and then try
/// to claim `running`; whoever claims it drains the queue. A runner that finds
/// the queue empty releases `running` and looks once more, so a request pushed
/// between its last drain and the release is always picked up by one side.
struct MutationQueue {
    pending: crossbeam_queue::SegQueue<MutationRequest>,
    /// Admitted requests, counted before the push so the capacity bound holds
    /// without a lock.
    len: AtomicUsize,
    running: AtomicBool,
}

impl MutationQueue {
    fn new() -> Self {
        Self {
            pending: crossbeam_queue::SegQueue::new(),
            len: AtomicUsize::new(0),
            running: AtomicBool::new(false),
        }
    }

    /// Admits one request, or hands it back when the queue is full. Returns
    /// whether the caller claimed the runner role.
    fn push(&self, request: MutationRequest) -> std::result::Result<bool, MutationRequest> {
        if self.len.fetch_add(1, Ordering::AcqRel) >= MAX_PENDING_MUTATIONS {
            self.len.fetch_sub(1, Ordering::AcqRel);
            return Err(request);
        }
        self.pending.push(request);
        Ok(self.claim())
    }

    fn claim(&self) -> bool {
        self.running
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
    }

    fn drain(&self) -> impl Iterator<Item = MutationRequest> + '_ {
        // Returning a slot lets a producer refill it immediately. Bound
        // this batch by what was queued at the start of the drain so
        // producers cannot keep growing its allocation or defer the
        // first request's publication indefinitely.
        let count = self.pending.len().min(MAX_PENDING_MUTATIONS);
        std::iter::from_fn(move || {
            let request = self.pending.pop()?;
            self.len.fetch_sub(1, Ordering::AcqRel);
            Some(request)
        })
        .take(count)
    }

    /// Releases the runner role. Returns true when a request arrived in the
    /// meantime and this caller claimed the role back.
    fn release(&self) -> bool {
        self.running.store(false, Ordering::SeqCst);
        !self.pending.is_empty() && self.claim()
    }
}

struct MutationRunnerGuard<'a> {
    queue: &'a MutationQueue,
    active: bool,
}

/// Once a metadata publication starts, dropping its future leaves the commit
/// outcome unknown. Preserve that uncertainty even when the caller cancels
/// before the provider returns or the local state records its acknowledgement.
struct PublicationGuard<'a> {
    state: &'a StateCell,
    active: bool,
}

impl<'a> PublicationGuard<'a> {
    fn new(state: &'a StateCell) -> Self {
        Self {
            state,
            active: true,
        }
    }

    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for PublicationGuard<'_> {
    fn drop(&mut self) {
        if self.active
            && let Ok(mut state) = self.state.lock()
            && state.failure.is_none()
        {
            state.failure = Some(
                FsError::new(ErrorCode::Eio)
                    .with_syscall("metadata-publish")
                    .with_message("metadata publication canceled before its outcome was known"),
            );
        }
    }
}

/// Sending a committed batch response does not prove that its caller observed
/// it. A follower may be canceled after the one-shot send and before polling
/// its queued response; that dropped caller must preserve the uncertain result.
struct MutationAcknowledgementGuard<'a> {
    state: &'a StateCell,
    committed: Arc<AtomicBool>,
    observed: bool,
}

impl<'a> MutationAcknowledgementGuard<'a> {
    fn new(state: &'a StateCell, committed: Arc<AtomicBool>) -> Self {
        Self {
            state,
            committed,
            observed: false,
        }
    }

    fn disarm(&mut self) {
        self.observed = true;
    }
}

impl Drop for MutationAcknowledgementGuard<'_> {
    fn drop(&mut self) {
        if !self.observed
            && self.committed.load(Ordering::Acquire)
            && let Ok(mut state) = self.state.lock()
            && state.failure.is_none()
        {
            state.failure = Some(
                FsError::new(ErrorCode::Eio)
                    .with_syscall("mutation-batch")
                    .with_message("caller canceled before observing a committed mutation"),
            );
        }
    }
}

/// Marks a file mutation whose immutable block work is still being
/// prepared. The mutation runner uses this as a scheduling hint only: the
/// fenced metadata publication remains the sole commit boundary, and the
/// guard is released before the prepared request waits for its response.
struct MutationPreparationGuard {
    active: bool,
    counter: Arc<AtomicUsize>,
}

impl MutationPreparationGuard {
    fn release(mut self) {
        self.active = false;
        self.counter.fetch_sub(1, Ordering::AcqRel);
    }
}

impl Drop for MutationPreparationGuard {
    fn drop(&mut self) {
        if self.active {
            self.counter.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

impl<'a> MutationRunnerGuard<'a> {
    fn new(queue: &'a MutationQueue) -> Self {
        Self {
            queue,
            active: true,
        }
    }

    fn finish(&mut self) {
        self.active = false;
    }
}

impl Drop for MutationRunnerGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            self.queue.cancel_runner();
        }
    }
}

// The new task can be dropped before its first poll. Keep ownership
// here until the task enters run_mutation_batches and takes its guard.
struct MutationHandoff<M: MetadataStore, B: BlockStore>(Option<ChunkedFs<M, B>>);

impl<M: MetadataStore, B: BlockStore> Drop for MutationHandoff<M, B> {
    fn drop(&mut self) {
        if let Some(fs) = &self.0 {
            fs.inner.mutations.cancel_runner();
        }
    }
}

impl MutationQueue {
    fn cancel_runner(&self) {
        // Only the current runner may take requests. Releasing first
        // would let us steal the next runner's own request or let it
        // publish a request we intended to cancel.
        //
        // Retain the reservations until we have given up the role.
        // Even if producers keep arriving, at most MAX_PENDING_MUTATIONS
        // requests can join this cancellation. Recheck the queue when
        // releasing, just as on a normal exit, to avoid stranding a
        // producer racing the last pop.
        let mut pending = Vec::with_capacity(self.pending.len().min(MAX_PENDING_MUTATIONS));
        loop {
            while let Some(request) = self.pending.pop() {
                pending.push(request);
            }
            if !self.release() {
                break;
            }
        }
        // Return capacity and release the role before waking any caller.
        if pending.is_empty() {
            return;
        }
        self.len.fetch_sub(pending.len(), Ordering::AcqRel);
        let error = FsError::new(ErrorCode::Eio).with_message("mutation batch runner canceled");
        for request in pending {
            mutation_reply(request, Err(error.clone()));
        }
    }
}

/// A cooperative yield is enough to let concurrent remote block operations
/// make progress without requiring a runtime-spawned worker, which is
/// important because the core ChunkedFs tests deliberately run without a
/// Tokio runtime.
struct CooperativeYield {
    yielded: bool,
}

impl Future for CooperativeYield {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        if self.yielded {
            Poll::Ready(())
        } else {
            self.yielded = true;
            context.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

async fn cooperative_yield() {
    CooperativeYield { yielded: false }.await;
}

/// A known CAS miss did not commit. Stagger independent coordinators with an
/// exponentially widening, bounded async delay before reloading the winner's
/// namespace. One executor turn alone cannot prevent hot workers on separate
/// threads from repeatedly racing the same next revision. This timer works
/// without a Tokio runtime, as required by the core and provider tests.
async fn concurrent_cas_backoff(attempt: usize, owner: &str) {
    let window = CAS_BACKOFF_INITIAL_MICROS << attempt.min(6);
    let tick = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| u64::from(duration.subsec_nanos()));
    let owner_salt = owner.bytes().fold(0xcbf29ce484222325_u64, |salt, byte| {
        (salt ^ u64::from(byte)).wrapping_mul(0x100000001b3)
    });
    let jitter = (owner_salt ^ tick ^ (attempt as u64).wrapping_mul(0x9e3779b97f4a7c15)) % window;
    let delay = Duration::from_micros((window + jitter).min(CAS_BACKOFF_MAX_MICROS));
    async_io::Timer::after(delay).await;
}

/// Take both readings before sending a renewal. Wall time includes suspend
/// on systems where Instant stops. Elapsed time also bounds the trust window
/// if the host's wall clock is subsequently moved backwards.
struct RenewalStart {
    wall: u64,
    ticks: u64,
}

fn lease_ticks_ms() -> u64 {
    static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    let since = START.get_or_init(std::time::Instant::now).elapsed();
    u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
}

impl RenewalStart {
    fn now() -> Self {
        Self {
            ticks: lease_ticks_ms(),
            wall: u64::try_from(now_ms()).unwrap_or(u64::MAX),
        }
    }
}

/// The lease the lock-free paths may trust, with both clock deadlines.
///
/// One writer at a time publishes or withdraws (the lease gate). Readers take
/// no lock, so `fence` reads the fence on both sides of the deadline and
/// rejects the pair if it changed underneath them.
#[derive(Default)]
struct LeaseTrust {
    /// Zero is never a granted fence; it marks "nothing trusted".
    fence: std::sync::atomic::AtomicU64,
    /// Expiry minus the renewal margin. Zero means "take the serialized
    /// path".
    until_ms: std::sync::atomic::AtomicU64,
    until_ticks: std::sync::atomic::AtomicU64,
}

impl LeaseTrust {
    fn publish(&self, fence: u64, until_ms: u64, until_ticks: u64) {
        // Withdraw the old deadline before the fence changes, so a deadline
        // is only ever stored beside the fence it was published for.
        if self.fence.load(Ordering::Acquire) != fence {
            self.until_ms.store(0, Ordering::Release);
            self.fence.store(fence, Ordering::Release);
        }
        self.until_ticks.store(until_ticks, Ordering::Release);
        self.until_ms.store(until_ms, Ordering::Release);
    }

    fn withdraw(&self) {
        self.until_ms.store(0, Ordering::Release);
        self.fence.store(0, Ordering::Release);
    }

    fn is_trusted(&self, now_ms: u64) -> bool {
        self.until_ms.load(Ordering::Acquire) > now_ms
            && self.until_ticks.load(Ordering::Acquire) > lease_ticks_ms()
    }

    /// The trusted fence at `now_ms`, or `None` when the caller must take the
    /// serialized path.
    fn fence(&self, now_ms: u64) -> Option<u64> {
        let fence = self.fence.load(Ordering::Acquire);
        if fence == 0 || !self.is_trusted(now_ms) {
            return None;
        }
        // A reader that stalled after the first load may be looking at the
        // deadline of a later lease. The fence only moves forward, so reading
        // the same value again means it did not change in between.
        (self.fence.load(Ordering::Acquire) == fence).then_some(fence)
    }
}

// Only a drive that runs out of space needs a queue. The scan
// worker is its sole long-lived owner. Stopping the worker drops
// pending replies, even if it never received its first poll.
#[derive(Default)]
struct ScanRequests {
    worker: futures_util::task::AtomicWaker,
    pending:
        std::sync::OnceLock<Box<crossbeam_queue::ArrayQueue<tokio::sync::oneshot::Sender<()>>>>,
}

impl ScanRequests {
    fn waiting(&self) -> bool {
        self.pending
            .get()
            .is_some_and(|waiting| !waiting.is_empty())
    }

    fn request(&self) -> Option<tokio::sync::oneshot::Receiver<()>> {
        let waiting = self
            .pending
            .get_or_init(|| Box::new(crossbeam_queue::ArrayQueue::new(32)));
        let (tx, rx) = tokio::sync::oneshot::channel();
        waiting.push(tx).ok()?;
        self.worker.wake();
        Some(rx)
    }

    // There is one consumer per drive. Register before looking for
    // requests to cover a writer arriving just as the worker sleeps.
    async fn next(&self, normal: &mut tokio::sync::mpsc::Receiver<()>) -> bool {
        std::future::poll_fn(|cx| {
            if let Poll::Ready(message) = normal.poll_recv(cx) {
                return Poll::Ready(message.is_some());
            }
            self.worker.register(cx.waker());
            if self.waiting() {
                Poll::Ready(true)
            } else {
                Poll::Pending
            }
        })
        .await
    }

    // Call only under the exclusive writer and lifecycle gates.
    // No new retry can arrive before this batch drains.
    fn complete(&self, ok: bool) {
        if let Some(waiting) = self.pending.get() {
            while let Some(tx) = waiting.pop() {
                if ok {
                    let _ = tx.send(());
                }
            }
        }
    }
}

#[derive(Default)]
enum ReuseWorker {
    #[default]
    Idle,
    Running(tokio::task::JoinHandle<()>, std::sync::Weak<ScanRequests>),
    Stopped,
}

// A cancelled operation may already have changed the expiry at the
// provider. Keep that one reply under the same gate as publication.
type PendingRenewal = Option<futures_util::future::BoxFuture<'static, Result<WriterLease>>>;

struct ChunkedInner<M, B>
where
    M: MetadataStore,
    B: BlockStore,
{
    metadata: Arc<M>,
    blocks: Arc<B>,
    concurrent_backing: Option<ConcurrentBackingId>,
    delegation: arc_swap::ArcSwapOption<DirectoryGrant>,
    delegation_generation: std::sync::atomic::AtomicU64,
    pending_checkout: arc_swap::ArcSwapOption<CheckoutRequest>,
    delegation_draining: AtomicBool,
    options: ChunkedOptions,
    gate: AsyncGate,
    lifecycle: mount_rs_core::drain_gate::DrainGate<LIFECYCLE_STRIPES>,
    state: StateCell,
    /// Replaced only under `lease_gate`; read without any lock.
    lease: arc_swap::ArcSwapOption<WriterLease>,
    lease_gate: mount_rs_core::turn_gate::TurnLock<PendingRenewal>,
    /// What the lock-free paths may trust about `lease`. Written only while
    /// `lease` is updated.
    lease_trust: LeaseTrust,
    preparing_mutations: Arc<AtomicUsize>,
    mutations: MutationQueue,
    publication_turn: Option<Arc<PublicationGate>>,
    /// Blocks stored by streamed whole-file writes that have not published.
    streamed: StreamedWrites,
    /// Optional idle-owner heartbeat; aborted under `lease_gate` on shutdown.
    lease_worker: arc_swap::ArcSwapOption<tokio::task::AbortHandle>,
    /// Only installed for online reuse. Stop incoming block writers
    /// before draining readers so GETs can run during the last fsyncs.
    reuse_writes: std::sync::OnceLock<Box<mount_rs_core::drain_gate::DrainGate>>,
    reuse_worker: mount_rs_core::turn_gate::TurnLock<ReuseWorker>,
}

/// The extents each in-progress streamed whole-file write has stored but not
/// yet published, keyed by write.
///
/// Block reconciliation counts these as live, so a minutes-long upload's
/// blocks are not reclaimed before its single publication, without the
/// upload holding the lifecycle lock between pieces. A write registers its
/// blocks under the lifecycle read lock it stored them under, and
/// reconciliation reads the registry under the write lock, so no block is
/// stored without being visible to the next reconciliation. An abandoned
/// write removes its entry, leaving its blocks to the next reconciliation.
#[derive(Default)]
struct StreamedWrites {
    next: std::sync::atomic::AtomicU64,
    active: mount_rs_core::park_cell::ParkCell<HashMap<u64, Vec<BlockExtent>>>,
}

// The first nonempty piece already owns an allocation. Move it
// into the upload instead of allocating another vector for its contents.
fn append_extents(stored: &mut Vec<BlockExtent>, extents: Vec<BlockExtent>) {
    if stored.is_empty() {
        *stored = extents;
    } else {
        stored.extend(extents);
    }
}

impl StreamedWrites {
    fn lock(&self) -> mount_rs_core::park_cell::ParkCellGuard<'_, HashMap<u64, Vec<BlockExtent>>> {
        // The map holds plain data; a panic mid-update cannot break it.
        self.active.lock_recovered()
    }

    fn register(&self) -> u64 {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        self.lock().insert(id, Vec::new());
        id
    }

    fn extend(&self, id: u64, extents: Vec<BlockExtent>) {
        if !extents.is_empty()
            && let Some(stored) = self.lock().get_mut(&id)
        {
            append_extents(stored, extents);
        }
    }

    fn take(&self, id: u64) -> Vec<BlockExtent> {
        self.lock().remove(&id).unwrap_or_default()
    }

    fn collect_roots(&self, live: &mut BTreeSet<mount_rs_core::storage::BlockId>) {
        for extents in self.lock().values() {
            live.extend(extents.iter().map(|extent| extent.block.clone()));
        }
    }
}

enum BlockBarrier {
    Pending(BlockFlushTarget),
    Complete(Option<FencedBlockFlush>),
}

/// Optional proof, checked before a reopened volume is exposed, that the
/// authoritative block store still holds committed data.
enum StartupBlocks<'a> {
    Unchecked,
    Empty,
    Probe(&'a dyn BlockStore),
}

impl StartupBlocks<'_> {
    async fn check(&self, namespace: &Namespace) -> Result<()> {
        if matches!(self, Self::Unchecked) {
            return Ok(());
        }
        let Some(extent) = namespace.nodes.values().find_map(|node| match &node.data {
            NodeData::File(layout) => layout.extents.first(),
            _ => None,
        }) else {
            return Ok(());
        };
        let stale = || {
            FsError::new(ErrorCode::Estale)
                .with_syscall("open")
                .with_message("authoritative store lacks a committed file extent")
        };
        let Self::Probe(store) = self else {
            return Err(stale());
        };
        let bytes = store.get(&extent.block).await.map_err(|error| {
            if error.code == ErrorCode::Enoent {
                stale()
            } else {
                error
            }
        })?;
        if extent
            .block_offset
            .checked_add(extent.length)
            .is_none_or(|end| end > bytes.len() as u64)
        {
            return Err(stale());
        }
        Ok(())
    }
}

/// A filesystem driver composed from one metadata provider and one block
/// provider. The providers may be different implementations and may have
/// different durability characteristics.
pub struct ChunkedFs<M, B>
where
    M: MetadataStore,
    B: BlockStore,
{
    inner: Arc<ChunkedInner<M, B>>,
}

impl<M, B> Clone for ChunkedFs<M, B>
where
    M: MetadataStore,
    B: BlockStore,
{
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<M, B> ChunkedFs<M, B>
where
    M: MetadataStore + 'static,
    B: BlockStore + 'static,
{
    async fn open_delegated(metadata: M, blocks: B, options: ChunkedOptions) -> Result<Self> {
        if !options.concurrent_writes || options.writeback {
            return Err(FsError::new(ErrorCode::Einval)
                .with_message("delegated ownership requires shared write-through mode"));
        }
        let mut delegated = metadata.delegation_state().await?;
        let backing = if let Some(state) = &delegated {
            blocks.verify_concurrent_backing(state.backing).await?;
            state.backing
        } else {
            if metadata.concurrent_mode_state().await? != ConcurrentModeState::Legacy {
                return Err(FsError::new(ErrorCode::Ebusy).with_message(
                    "delegated ownership requires explicit offline protocol migration",
                ));
            }
            let loaded = metadata.load().await?;
            loaded.validate()?;
            if loaded.revision != 0 || loaded.namespace.is_some() {
                return Err(FsError::new(ErrorCode::Ebusy).with_message(
                    "existing namespaces require explicit offline delegated enrollment",
                ));
            }
            // Establish block-provider support before initializing metadata. The final
            // delegated enrollment still follows durable Legacy root publication/release.
            let backing = blocks.prepare_concurrent_backing().await?;
            let lease = metadata
                .acquire_writer(&options.owner, options.lease_ttl)
                .await?;
            let initialized = async {
                let namespace = initial_namespace(&options)?;
                blocks.flush().await?;
                let revision = metadata.publish(0, &lease, namespace).await?;
                if !metadata.publish_includes_flush_barrier() {
                    metadata.flush().await?;
                }
                Ok::<_, FsError>(revision)
            }
            .await;
            let released = metadata.release_writer(&lease).await;
            let revision = initialized?;
            released?;
            metadata.prepare_delegated_mode(backing, revision).await?;
            blocks.verify_concurrent_backing(backing).await?;
            delegated = metadata.delegation_state().await?;
            backing
        };
        let loaded = metadata.load().await?;
        loaded.validate()?;
        let namespace = loaded
            .namespace
            .ok_or_else(|| FsError::backend("delegated namespace missing"))?;
        let authority = delegated.ok_or_else(|| FsError::backend("delegated authority missing"))?;
        if authority.backing != backing {
            return Err(FsError::new(ErrorCode::Estale));
        }
        authority.validate(&namespace)?;
        let checkout = options.checkout_path.clone();
        let fs = Self {
            inner: Arc::new(ChunkedInner {
                metadata: Arc::new(metadata),
                blocks: Arc::new(blocks),
                concurrent_backing: Some(backing),
                delegation: arc_swap::ArcSwapOption::empty(),
                delegation_generation: std::sync::atomic::AtomicU64::new(0),
                pending_checkout: arc_swap::ArcSwapOption::empty(),
                delegation_draining: AtomicBool::new(false),
                gate: AsyncGate::new(),
                lifecycle: mount_rs_core::drain_gate::DrainGate::striped(),
                state: StateCell::new(
                    RuntimeState {
                        inode_revisions: Arc::default(),
                        selected_inodes: HashMap::new(),
                        namespace_checked: None,
                        inode_checked: HashMap::new(),
                        namespace: Arc::new(namespace),
                        revision: loaded.revision,
                        persisted_revision: loaded.revision,
                        pending_namespace: false,
                        open_refs: HashMap::new(),
                        pending_atime: HashMap::new(),
                        orphans: Orphans::default(),
                        failure: None,
                        closed: false,
                    },
                    options.atime_policy,
                ),
                options,
                lease: arc_swap::ArcSwapOption::empty(),
                lease_gate: Default::default(),
                lease_trust: LeaseTrust::default(),
                preparing_mutations: Arc::new(AtomicUsize::new(0)),
                streamed: StreamedWrites::default(),
                mutations: MutationQueue::new(),
                publication_turn: None,
                lease_worker: arc_swap::ArcSwapOption::empty(),
                reuse_writes: Default::default(),
                reuse_worker: Default::default(),
            }),
        };
        if let Some(path) = checkout {
            fs.checkout_scope(&path).await?;
        }
        Ok(fs)
    }

    fn local_grant(&self) -> Result<Option<DirectoryGrant>> {
        Ok(self.inner.delegation.load().as_deref().cloned())
    }

    async fn refresh_delegation(&self) -> Result<()> {
        let authority = self
            .inner
            .metadata
            .delegation_state()
            .await?
            .ok_or_else(|| self.fail_closed(FsError::new(ErrorCode::Estale)))?;
        if Some(authority.backing) != self.inner.concurrent_backing {
            return Err(self.fail_closed(FsError::new(ErrorCode::Estale)));
        }
        if let Some(local) = self.local_grant()? {
            let actual = authority
                .grants
                .get(&local.token.root)
                .filter(|grant| grant.token == local.token)
                .ok_or_else(|| {
                    self.fail_closed(
                        FsError::new(ErrorCode::Estale)
                            .with_message("directory authority was retired"),
                    )
                })?;
            self.inner.delegation.store(Some(Arc::new(actual.clone())));
        }
        Ok(())
    }

    /// Inspect this coordinator's current authority. Shared without a grant permits namespace discovery only.
    pub async fn delegation_status(&self) -> Result<Option<DirectoryGrant>> {
        if !self.inner.options.delegated {
            return Err(FsError::new(ErrorCode::Enotsup));
        }
        let gate_profile = Span::new(Event::GateWait);
        let _gate = self.inner.gate.lock().await;
        drop(gate_profile);
        self.refresh_concurrent_namespace().await?;
        self.local_grant()
    }

    /// Acquire one directory for direct-driver access. Native mounts require unmount/remount at handoff.
    pub async fn checkout_scope(&self, path: &str) -> Result<DirectoryGrant> {
        validate_checkout_path(path)?;
        if !self.inner.options.delegated {
            return Err(FsError::new(ErrorCode::Enotsup));
        }
        let _lifecycle = self.inner.lifecycle.write().await;
        let gate_profile = Span::new(Event::GateWait);
        let _gate = self.inner.gate.lock().await;
        drop(gate_profile);
        if self.local_grant()?.is_some() {
            return Err(
                FsError::new(ErrorCode::Ebusy).with_message("coordinator already owns a scope")
            );
        }
        self.refresh_concurrent_namespace().await?;
        let (namespace, _) = self.snapshot()?;
        let root = resolve(&namespace, &normalize_path(path), true, "checkout")?;
        let generation = self
            .inner
            .delegation_generation
            .load(Ordering::SeqCst)
            .checked_add(1)
            .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
        static NEXT_SESSION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let sequence = NEXT_SESSION.fetch_add(1, Ordering::SeqCst);
        if sequence == u64::MAX {
            return Err(FsError::new(ErrorCode::Eoverflow));
        }
        use std::hash::BuildHasher;
        let nonce_a = std::collections::hash_map::RandomState::new().hash_one(sequence);
        let nonce_b = std::collections::hash_map::RandomState::new().hash_one(sequence);
        let owner = format!("{}-{nonce_a:016x}{nonce_b:016x}", self.inner.options.owner);
        // A retry reuses the pending request; the first caller to install
        // one wins and every other caller checks out with that same request.
        let request = loop {
            let pending = self.inner.pending_checkout.load();
            if let Some(request) = pending.as_deref() {
                if request.root != root {
                    return Err(FsError::new(ErrorCode::Ebusy)
                        .with_message("retry pending checkout with original scope"));
                }
                break request.clone();
            }
            let request = CheckoutRequest {
                backing: self
                    .inner
                    .concurrent_backing
                    .ok_or_else(|| FsError::new(ErrorCode::Estale))?,
                root,
                owner: owner.clone(),
            };
            let previous = self
                .inner
                .pending_checkout
                .compare_and_swap(&pending, Some(Arc::new(request.clone())));
            if previous.is_none() {
                break request;
            }
        };
        let grant = match self.inner.metadata.checkout(&request).await {
            Ok(grant) => grant,
            Err(error) => {
                // A physical-authority check can report ESTALE after a committed claim.
                // Clear a denied request only after a fresh verified state proves it is inactive.
                let verified_stale_denial = if error.code == ErrorCode::Estale {
                    let verified = async {
                        self.inner
                            .blocks
                            .verify_concurrent_backing(request.backing)
                            .await?;
                        let authority = self
                            .inner
                            .metadata
                            .delegation_state()
                            .await?
                            .ok_or_else(|| FsError::new(ErrorCode::Estale))?;
                        Ok::<_, FsError>(
                            authority.backing == request.backing
                                && !authority
                                    .grants
                                    .values()
                                    .any(|grant| grant.token.owner == request.owner),
                        )
                    }
                    .await;
                    verified.unwrap_or(false)
                } else {
                    false
                };
                if verified_stale_denial
                    || matches!(
                        error.code,
                        ErrorCode::Ebusy
                            | ErrorCode::Einval
                            | ErrorCode::Enoent
                            | ErrorCode::Enotdir
                            | ErrorCode::Eacces
                            | ErrorCode::Enotsup
                            | ErrorCode::Eoverflow
                    )
                {
                    self.inner.pending_checkout.store(None);
                }
                return Err(error);
            }
        };
        self.inner.pending_checkout.store(None);
        self.inner.delegation.store(Some(Arc::new(grant.clone())));
        self.inner
            .delegation_generation
            .store(generation, Ordering::SeqCst);
        // Always reload after the claim: a disjoint owner may have published while checkout was pending.
        self.refresh_concurrent_namespace().await?;
        Ok(grant)
    }

    /// Drain file operations, reject open handles, flush and release the exact provider grant.
    pub async fn checkin_scope(&self) -> Result<()> {
        if !self.inner.options.delegated {
            return Err(FsError::new(ErrorCode::Enotsup));
        }
        let _lifecycle = self.inner.lifecycle.write().await;
        let gate_profile = Span::new(Event::GateWait);
        let _gate = self.inner.gate.lock().await;
        drop(gate_profile);
        let Some(grant) = self.local_grant()? else {
            // Draining only means something while a grant is held. Clearing
            // it here keeps "no grant, still draining" from outliving a
            // checkin that failed after it released the grant.
            self.inner
                .delegation_draining
                .store(false, Ordering::SeqCst);
            return Ok(());
        };
        if !self.inner.delegation_draining.load(Ordering::SeqCst) {
            self.refresh_concurrent_namespace().await?;
        }
        {
            let state = self.lock_state()?;
            if state.any_open() {
                return Err(
                    FsError::new(ErrorCode::Ebusy).with_message("close handles before checkin")
                );
            }
        }
        let generation = self
            .inner
            .delegation_generation
            .load(Ordering::SeqCst)
            .checked_add(1)
            .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
        self.inner.delegation_draining.store(true, Ordering::SeqCst);
        let authority = self
            .inner
            .metadata
            .delegation_state()
            .await?
            .ok_or_else(|| self.fail_closed(FsError::new(ErrorCode::Estale)))?;
        let active = authority
            .grants
            .get(&grant.token.root)
            .is_some_and(|actual| actual.token == grant.token);
        if !active && !authority.retired.contains(&grant.token) {
            return Err(self.fail_closed(FsError::new(ErrorCode::Estale)));
        }
        if active {
            self.refresh_concurrent_namespace().await?;
            // A canceled last-close may have released its reference before its reap publication.
            // Complete that durable orphan cleanup before releasing authority.
            for attempt in 0..MAX_CONCURRENT_CAS_RETRIES {
                let (mut namespace, revision) = self.snapshot()?;
                let current = self
                    .local_grant()?
                    .ok_or_else(|| FsError::new(ErrorCode::Estale))?;
                let mut changed = false;
                for inode in current.orphan_inodes {
                    changed |= namespace.nodes.remove(&inode).is_some();
                }
                if !changed {
                    break;
                }
                match self
                    .publish_namespace_durable(revision, namespace, false, &NO_REMOVALS)
                    .await
                {
                    Ok(_) => break,
                    Err(error)
                        if error.code == ErrorCode::Eagain
                            && attempt + 1 < MAX_CONCURRENT_CAS_RETRIES =>
                    {
                        self.refresh_concurrent_namespace().await?;
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        self.inner.blocks.flush().await?;
        self.inner.metadata.flush().await?;
        let loaded = self.inner.metadata.load().await?;
        loaded.validate()?;
        let expected_revision = loaded.revision;
        // Everything that can fail runs before the grant is dropped, so the
        // grant, the generation and the draining flag change together below.
        let namespace = Arc::new(
            loaded
                .namespace
                .ok_or_else(|| FsError::backend("delegated namespace missing"))?,
        );
        self.inner
            .metadata
            .checkin(&DelegatedCheckin {
                backing: self
                    .inner
                    .concurrent_backing
                    .ok_or_else(|| FsError::new(ErrorCode::Estale))?,
                token: grant.token,
                expected_revision,
            })
            .await?;
        // A failure here leaves the grant held and draining, which a retry
        // resolves: the provider reports the token as retired.
        let mut state = self.lock_state()?;
        self.inner
            .delegation_generation
            .store(generation, Ordering::SeqCst);
        self.inner.delegation.store(None);
        state.orphans.clear();
        state.clear_pending_atimes();
        state.namespace = namespace;
        state.revision = expected_revision;
        state.persisted_revision = expected_revision;
        self.inner
            .delegation_draining
            .store(false, Ordering::SeqCst);
        Ok(())
    }

    fn require_inode_authority(&self, namespace: &Namespace, inode: InodeId) -> Result<()> {
        if !self.inner.options.delegated {
            return Ok(());
        }
        let grant = self.local_grant()?.ok_or_else(|| {
            FsError::new(ErrorCode::Eacces).with_message("checkout required for file access")
        })?;
        if grant.orphan_inodes.contains(&inode) {
            return Ok(());
        }
        let mut pending = vec![grant.token.root];
        let mut seen = BTreeSet::new();
        while let Some(current) = pending.pop() {
            if !seen.insert(current) {
                continue;
            }
            if current == inode {
                return Ok(());
            }
            if let Some(NodeMetadata {
                data: NodeData::Directory { entries },
                ..
            }) = namespace.nodes.get(&current)
            {
                pending.extend(entries.iter().map(|entry| entry.inode));
            }
        }
        Err(FsError::new(ErrorCode::Eacces).with_message("inode is outside checked-out directory"))
    }

    /// Open the current namespace. The default mode acquires a fenced writer
    /// lease; opt-in concurrent mode prepares the provider's revision-CAS
    /// protocol. An empty metadata store is initialized with an empty root
    /// directory through the selected publication path.
    pub async fn open(metadata: M, blocks: B, options: ChunkedOptions) -> Result<Self> {
        Self::open_inner(
            metadata,
            blocks,
            options,
            StartupBlocks::Unchecked,
            Duration::ZERO,
        )
        .await
    }

    /// Open a volume whose authoritative block store is known to be empty,
    /// such as a fresh owner-local disk tier. A namespace that references any
    /// committed extent fails with `ESTALE` instead of serving missing data.
    pub async fn open_with_empty_blocks(
        metadata: M,
        blocks: B,
        options: ChunkedOptions,
    ) -> Result<Self> {
        Self::open_inner(
            metadata,
            blocks,
            options,
            StartupBlocks::Empty,
            Duration::ZERO,
        )
        .await
    }

    /// Check one committed extent directly against the authoritative store
    /// before exposing a reopened volume. The normal read path may include
    /// warm caches, so it cannot prove the backing store still holds data.
    pub async fn open_with_backing_probe(
        metadata: M,
        blocks: B,
        options: ChunkedOptions,
        authoritative: &dyn BlockStore,
    ) -> Result<Self> {
        Self::open_with_backing_probe_and_renewal_wait(
            metadata,
            blocks,
            options,
            authoritative,
            Duration::ZERO,
        )
        .await
    }

    /// Probe the backing as in [`Self::open_with_backing_probe`], allowing
    /// a longer wait for an outstanding heartbeat on a remote link. The wait
    /// is capped at half the lease. It never extends cached access, changes
    /// the renewal interval or allows acknowledgment before a fenced commit.
    pub async fn open_with_backing_probe_and_renewal_wait(
        metadata: M,
        blocks: B,
        options: ChunkedOptions,
        authoritative: &dyn BlockStore,
        renewal_wait: Duration,
    ) -> Result<Self> {
        Self::open_inner(
            metadata,
            blocks,
            options,
            StartupBlocks::Probe(authoritative),
            renewal_wait,
        )
        .await
    }

    async fn open_inner(
        metadata: M,
        blocks: B,
        options: ChunkedOptions,
        startup_blocks: StartupBlocks<'_>,
        renewal_wait: Duration,
    ) -> Result<Self> {
        let checked_startup = !matches!(startup_blocks, StartupBlocks::Unchecked);
        if (checked_startup || !options.read_lease_cache_window.is_zero())
            && (options.concurrent_writes || options.delegated)
        {
            return Err(FsError::enotsup(
                "startup block checks and the owner heartbeat require exclusive ownership",
            ));
        }
        if !options.read_lease_cache_window.is_zero() {
            if options.read_lease_cache_window > options.lease_ttl / 4
                || options.read_lease_cache_window < Duration::from_millis(20)
            {
                return Err(FsError::new(ErrorCode::Einval).with_message(
                    "read lease window must be at least 20ms and at most one quarter of the provider lease TTL",
                ));
            }
            if tokio::runtime::Handle::try_current().is_err() {
                return Err(FsError::enotsup(
                    "the owner heartbeat requires a Tokio runtime",
                ));
            }
        }
        if let Some(path) = &options.checkout_path {
            validate_checkout_path(path)?;
            if !options.delegated {
                return Err(FsError::new(ErrorCode::Einval)
                    .with_message("checkout path requires delegated ownership"));
            }
        }
        if options.inode_updates
            && (!options.concurrent_writes || options.delegated || options.writeback)
        {
            return Err(FsError::new(ErrorCode::Einval).with_message(
                "inode updates require concurrent writes without delegated ownership or writeback",
            ));
        }
        if options.concurrent_writes && options.writeback {
            return Err(FsError::new(ErrorCode::Einval)
                .with_message("shared ownership cannot enable writeback"));
        }
        if let Some(writeback) = blocks.namespace_writeback() {
            if !options.writeback {
                return Err(FsError::new(ErrorCode::Einval)
                    .with_message("buffered payloads require exclusive namespace writeback"));
            }
            if let Some(interval) = writeback.publication_interval()
                && (interval.is_zero() || tokio::runtime::Handle::try_current().is_err())
            {
                return Err(FsError::new(ErrorCode::Einval)
                    .with_message("background writeback needs a nonzero interval and Tokio"));
            }
        }
        if options.delegated {
            return Self::open_delegated(metadata, blocks, options).await;
        }
        let metadata = Arc::new(metadata);
        let blocks = Arc::new(blocks);
        if options.concurrent_writes {
            // Inspect metadata before claiming a block authority. Established
            // MRC2 volumes must verify their persisted block marker read-only;
            // recreating a missing marker could bind an unrelated backing.
            let inode_mode = if options.inode_updates {
                metadata.inode_mode_state().await?
            } else {
                None
            };
            let backing = if let Some(mode) = &inode_mode {
                blocks.verify_concurrent_backing(mode.backing).await?;
                mode.backing
            } else {
                match metadata.concurrent_mode_state().await? {
                    ConcurrentModeState::Mrc2(id) => {
                        blocks.verify_concurrent_backing(id).await?;
                        metadata.prepare_bound_concurrent_mode(id).await?;
                        id
                    }
                    ConcurrentModeState::Mrc1 => {
                        return Err(FsError::new(ErrorCode::Ebusy)
                            .with_syscall("migrate MRC1 backing")
                            .with_message("stop old mounts and run migrate-concurrent-backing"));
                    }
                    ConcurrentModeState::Legacy => {
                        match metadata.preflight_new_bound_mode().await {
                            Ok(()) => {
                                let id = blocks.prepare_concurrent_backing().await?;
                                metadata.prepare_bound_concurrent_mode(id).await?;
                                blocks.verify_concurrent_backing(id).await?;
                                id
                            }
                            Err(error) => {
                                // A peer may enroll MRC2 after the Legacy inspection.
                                // Reuse its authority only through the established
                                // read-only block verification path.
                                let ConcurrentModeState::Mrc2(id) =
                                    metadata.concurrent_mode_state().await?
                                else {
                                    return Err(error);
                                };
                                blocks.verify_concurrent_backing(id).await?;
                                metadata.prepare_bound_concurrent_mode(id).await?;
                                id
                            }
                        }
                    }
                }
            };
            // Two clients may initialize one fresh volume together. Only one
            // CAS publishes its root; the loser reloads the winner's root.
            for attempt in 0..MAX_CONCURRENT_CAS_RETRIES {
                let established_inode_mode = if options.inode_updates {
                    metadata.inode_mode_state().await?
                } else {
                    None
                };
                let loaded = if established_inode_mode.is_some() {
                    let snapshot = metadata.load_inode_snapshot(backing).await?;
                    mount_rs_core::storage::LoadedMetadata {
                        revision: snapshot.structural_generation,
                        namespace: Some(snapshot.namespace),
                    }
                } else {
                    metadata.load().await?
                };
                loaded.validate()?;
                let (namespace, revision) = match loaded.namespace {
                    Some(namespace) => (namespace, loaded.revision),
                    None if loaded.revision == 0 => {
                        let namespace = initial_namespace(&options)?;
                        namespace.validate()?;
                        blocks.flush().await?;
                        blocks.verify_concurrent_backing(backing).await?;
                        match metadata
                            .publish_bound_if_revision(backing, 0, namespace.clone())
                            .await
                        {
                            Ok(revision) => {
                                if !metadata.publish_includes_flush_barrier() {
                                    metadata.flush().await?;
                                }
                                (namespace, revision)
                            }
                            Err(error) if error.code == ErrorCode::Eagain => {
                                concurrent_cas_backoff(attempt, &options.owner).await;
                                continue;
                            }
                            Err(error) => return Err(error),
                        }
                    }
                    None => {
                        return Err(FsError::backend(
                            "metadata revision has no corresponding namespace",
                        ));
                    }
                };
                let (namespace, revision, inode_revisions) = if options.inode_updates {
                    if established_inode_mode.is_none() {
                        match metadata.prepare_inode_mode(backing, revision).await {
                            Ok(()) => {}
                            Err(error) if error.code == ErrorCode::Eagain => {
                                continue;
                            }
                            Err(error) => return Err(error),
                        }
                    }
                    let snapshot = metadata.load_inode_snapshot(backing).await?;
                    snapshot.validate()?;
                    (
                        snapshot.namespace,
                        snapshot.structural_generation,
                        snapshot.inode_revisions,
                    )
                } else {
                    (namespace, revision, BTreeMap::new())
                };
                return Ok(Self {
                    inner: Arc::new(ChunkedInner {
                        metadata,
                        blocks,
                        concurrent_backing: Some(backing),
                        publication_turn: (!options.inode_updates)
                            .then(|| publication_turn(backing, None)),
                        delegation: arc_swap::ArcSwapOption::empty(),
                        delegation_generation: std::sync::atomic::AtomicU64::new(0),
                        pending_checkout: arc_swap::ArcSwapOption::empty(),
                        delegation_draining: AtomicBool::new(false),
                        gate: AsyncGate::new(),
                        lifecycle: mount_rs_core::drain_gate::DrainGate::striped(),
                        state: StateCell::new(
                            RuntimeState {
                                inode_revisions: Arc::new(inode_revisions),
                                selected_inodes: HashMap::new(),
                                namespace_checked: None,
                                inode_checked: HashMap::new(),
                                namespace: Arc::new(namespace),
                                revision,
                                persisted_revision: revision,
                                pending_namespace: false,
                                open_refs: HashMap::new(),
                                pending_atime: HashMap::new(),
                                orphans: Orphans::default(),
                                failure: None,
                                closed: false,
                            },
                            options.atime_policy,
                        ),
                        options,
                        lease: arc_swap::ArcSwapOption::empty(),
                        lease_gate: Default::default(),
                        lease_trust: LeaseTrust::default(),
                        preparing_mutations: Arc::new(AtomicUsize::new(0)),
                        streamed: StreamedWrites::default(),
                        mutations: MutationQueue::new(),
                        lease_worker: arc_swap::ArcSwapOption::empty(),
                        reuse_writes: Default::default(),
                        reuse_worker: Default::default(),
                    }),
                });
            }
            return Err(FsError::new(ErrorCode::Eagain)
                .with_syscall("initialize concurrent metadata")
                .with_message("another writer repeatedly changed the new volume"));
        }
        let mut lease = metadata
            .acquire_writer(&options.owner, options.lease_ttl)
            .await?;
        // A previous crash may have left a staged namespace, or a committed
        // one whose acknowledgment never reached the journal. Reconcile it
        // under the new lease before choosing the namespace for this mount.
        if let Some(writeback) = blocks.namespace_writeback()
            && let Err(error) = writeback
                .recover(metadata.as_ref(), &mut lease, options.lease_ttl)
                .await
        {
            let _ = metadata.release_writer(&lease).await;
            return Err(error);
        }
        let loaded = match metadata.load().await {
            Ok(loaded) => loaded,
            Err(error) => {
                let _ = metadata.release_writer(&lease).await;
                return Err(error);
            }
        };
        if let Err(error) = loaded.validate() {
            let _ = metadata.release_writer(&lease).await;
            return Err(error);
        }

        let namespace_result: Result<(Namespace, bool)> = match loaded.namespace {
            Some(namespace) => Ok((namespace, false)),
            None => {
                if loaded.revision != 0 {
                    Err(FsError::backend(
                        "metadata revision has no corresponding namespace",
                    ))
                } else {
                    // This is the transient, unpublished initial namespace;
                    // validate it directly rather than manufacturing an
                    // invalid LoadedMetadata { revision: 0, namespace: Some }
                    // value for the provider-level validator.
                    initial_namespace(&options).and_then(|namespace| {
                        namespace.validate()?;
                        Ok((namespace, true))
                    })
                }
            }
        };
        let (namespace, needs_initial_publish) = match namespace_result {
            Ok(value) => value,
            Err(error) => {
                let _ = metadata.release_writer(&lease).await;
                return Err(error);
            }
        };
        if let Err(error) = startup_blocks.check(&namespace).await {
            let _ = metadata.release_writer(&lease).await;
            return Err(error);
        }

        let filesystem = Self {
            inner: Arc::new(ChunkedInner {
                metadata,
                blocks,
                concurrent_backing: None,
                delegation: arc_swap::ArcSwapOption::empty(),
                delegation_generation: std::sync::atomic::AtomicU64::new(0),
                pending_checkout: arc_swap::ArcSwapOption::empty(),
                delegation_draining: AtomicBool::new(false),
                gate: AsyncGate::new(),
                lifecycle: mount_rs_core::drain_gate::DrainGate::striped(),
                state: StateCell::new(
                    RuntimeState {
                        inode_revisions: Arc::default(),
                        selected_inodes: HashMap::new(),
                        namespace_checked: None,
                        inode_checked: HashMap::new(),
                        namespace: Arc::new(namespace.clone()),
                        revision: loaded.revision,
                        persisted_revision: loaded.revision,
                        pending_namespace: false,
                        open_refs: HashMap::new(),
                        pending_atime: HashMap::new(),
                        orphans: Orphans::default(),
                        failure: None,
                        closed: false,
                    },
                    options.atime_policy,
                ),
                options,
                lease: arc_swap::ArcSwapOption::from_pointee(lease.clone()),
                lease_gate: Default::default(),
                lease_trust: LeaseTrust::default(),
                preparing_mutations: Arc::new(AtomicUsize::new(0)),
                streamed: StreamedWrites::default(),
                mutations: MutationQueue::new(),
                publication_turn: None,
                lease_worker: arc_swap::ArcSwapOption::empty(),
                reuse_writes: Default::default(),
                reuse_worker: Default::default(),
            }),
        };

        if needs_initial_publish
            && let Err(error) = filesystem
                .publish_namespace_durable(loaded.revision, namespace, false, &NO_REMOVALS)
                .await
        {
            // publish_namespace may have renewed the lease before the
            // publication or metadata barrier failed. Release the exact
            // latest token, not the acquisition token.
            let latest = filesystem.current_lease();
            if let Some(latest) = latest {
                let _ = filesystem.inner.metadata.release_writer(&latest).await;
            }
            return Err(error);
        }
        filesystem.start_lease_worker(renewal_wait);
        filesystem.start_writeback_worker();
        Ok(filesystem)
    }

    fn live_checkpoint_store(&self) -> Option<&dyn mount_rs_core::storage::NamespaceWriteback> {
        if !self.inner.options.writeback
            || !self.lock_free_reads()
            || self.inner.options.inode_updates
            || self.inner.options.atime_policy != AtimePolicy::NoAtime
            || self.inner.options.read_lease_cache_window.is_zero()
        {
            return None;
        }
        self.inner
            .blocks
            .namespace_writeback()
            .filter(|store| store.supports_live_checkpoint())
    }

    /// Publish the pending snapshot while the operation gate is free. Only
    /// the periodic worker calls this path. The lifecycle read guard keeps
    /// sync, shutdown and block reclamation behind the in-flight checkpoint.
    async fn checkpoint_writeback(
        &self,
        store: &dyn mount_rs_core::storage::NamespaceWriteback,
    ) -> Result<()> {
        let _lifecycle = self.inner.lifecycle.read().await;
        let (snapshot, generation, persisted) = {
            let _gate = self.inner.gate.lock().await;
            let state = self.lock_state()?;
            if let Some(error) = &state.failure {
                return Err(error.clone());
            }
            if state.closed || !state.pending_namespace {
                return Ok(());
            }
            (
                Arc::clone(&state.namespace),
                state.revision,
                state.persisted_revision,
            )
        };

        let mut trace = RequestTrace::new("chunked", "checkpoint_writeback");
        let mut barrier = PublicationGuard::new(&self.inner.state);
        self.inner
            .blocks
            .flush()
            .await
            .map_err(|error| self.fail_closed(with_context(error, "block-flush", None)))?;
        trace.stage("blocks_flushed", format_args!(""));
        {
            let mut pending = self.inner.lease_gate.lock().await;
            self.check_inode_runtime()?;
            let lease = self.renew_for_publication(&mut pending).await?;
            let revision = self
                .publish_exclusive_metadata(persisted, &lease, snapshot.as_ref().clone(), false)
                .await?;
            // Update the persisted base before a heartbeat can attempt
            // recovery. Leave the live namespace and generation untouched.
            self.lock_state()?.persisted_revision = revision;
        }
        trace.stage("published", format_args!(""));

        let _gate = self.inner.gate.lock().await;
        let covered = self.lock_state()?.revision == generation;
        if covered {
            store
                .retire(persisted, &snapshot)
                .await
                .map_err(|error| self.fail_closed(error))?;
            self.lock_state()?.pending_namespace = false;
        }
        barrier.disarm();
        trace.finish(format_args!("covered={covered}"));
        Ok(())
    }

    /// A weak reference keeps an idle task from extending a writer lease or
    /// pinning an abandoned journal. The lifecycle gate serializes periodic
    /// publication with explicit sync and shutdown.
    fn start_writeback_worker(&self) {
        let Some(interval) = self
            .inner
            .blocks
            .namespace_writeback()
            .and_then(|queue| queue.publication_interval())
        else {
            return;
        };
        let weak = Arc::downgrade(&self.inner);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(interval).await;
                let Some(inner) = weak.upgrade() else {
                    return;
                };
                let filesystem = Self { inner };
                match filesystem.lock_state() {
                    Ok(state) if state.failure.is_none() && !state.closed => {
                        if !state.pending_namespace {
                            continue;
                        }
                    }
                    _ => return,
                }
                let result = if let Some(store) = filesystem.live_checkpoint_store() {
                    filesystem.checkpoint_writeback(store).await
                } else {
                    filesystem.syncfs_with_syscall("writeback").await
                };
                if let Err(error) = result {
                    filesystem.fail_closed(error);
                    return;
                }
            }
        });
    }

    /// Keep an idle exclusive owner's provider lease alive. Each renewal is
    /// serialized with publication through `lease_gate`, so the heartbeat
    /// never swaps the token between a publication's validation and commit.
    fn start_lease_worker(&self, renewal_wait: Duration) {
        let window = self.inner.options.read_lease_cache_window;
        if window.is_zero() {
            return;
        }
        let ttl = self.inner.options.lease_ttl;
        let renewal_limit = heartbeat_renewal_limit(window, ttl, renewal_wait);
        let weak = Arc::downgrade(&self.inner);
        let task = tokio::spawn(async move {
            loop {
                tokio::time::sleep(window / 2).await;
                let Some(inner) = weak.upgrade() else {
                    return;
                };
                let filesystem = Self { inner };
                let mut pending = filesystem.inner.lease_gate.lock().await;
                match filesystem.lock_state() {
                    Ok(state) if state.failure.is_none() && !state.closed => {}
                    _ => return,
                }
                match tokio::time::timeout(
                    renewal_limit,
                    filesystem.renew_lease_inner(&mut pending, true),
                )
                .await
                {
                    Ok(Ok(_)) => {}
                    Ok(Err(_)) => return,
                    Err(_) => {
                        // The owner's own deadline is final. Never replay
                        // a timed-out heartbeat during shutdown.
                        *pending = None;
                        filesystem.fail_closed(
                            FsError::new(ErrorCode::Estale)
                                .with_syscall("lease-renew-timeout")
                                .with_message(
                                    "owner lease renewal timed out; commit outcome may be unknown",
                                ),
                        );
                        return;
                    }
                }
            }
        });
        self.inner
            .lease_worker
            .store(Some(Arc::new(task.abort_handle())));
    }

    /// Validate current owner permission and return its fencing generation.
    /// This is a routing/admission snapshot, not a transferable write lease.
    /// Every filesystem operation still validates its own owner permission.
    pub async fn checked_owner_fence(&self) -> Result<u64> {
        if self.inner.options.concurrent_writes || self.inner.options.delegated {
            return Err(FsError::enotsup(
                "owner fences are only defined for exclusive ownership",
            ));
        }
        // Session admission runs this before every request; it must not wait
        // behind a publication holding the lease gate while the cached lease
        // is still valid.
        let locked_reads = self.inner.state.locked_reads.load(Ordering::Acquire);
        if !locked_reads && let Some(fence) = self.trusted_fence() {
            return Ok(fence);
        }
        self.read_lease(false).await?;
        if !locked_reads && let Some(fence) = self.trusted_fence() {
            return Ok(fence);
        }
        {
            let state = self.lock_state()?;
            if let Some(error) = &state.failure {
                return Err(error.clone());
            }
            if state.closed {
                return Err(FsError::new(ErrorCode::Ebadf).with_message("filesystem is closed"));
            }
        }
        self.current_lease()
            .map(|lease| lease.fence)
            .ok_or_else(|| FsError::new(ErrorCode::Estale).with_message("no active writer lease"))
    }

    /// Recovery check: confirm every committed file extent is readable from
    /// the authoritative block store before exposing the volume. Ownership is
    /// re-confirmed after the last provider read, and a concurrent namespace
    /// change returns `Eagain`.
    pub async fn verify_backing_extents(&self, authoritative: &dyn BlockStore) -> Result<()> {
        if self.inner.options.concurrent_writes || self.inner.options.delegated {
            return Err(FsError::enotsup(
                "backing verification is only defined for exclusive ownership",
            ));
        }
        self.ensure_operation_lease().await?;
        let (namespace, revision) = self.snapshot()?;
        let mut required = BTreeMap::new();
        for node in namespace.nodes.values() {
            if let NodeData::File(layout) = &node.data {
                for extent in layout.extents.iter() {
                    let end = extent
                        .block_offset
                        .checked_add(extent.length)
                        .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
                    let length = required.entry(extent.block.clone()).or_insert(0);
                    *length = end.max(*length);
                }
            }
        }
        for (block, end) in required {
            self.ensure_operation_lease().await?;
            match authoritative.get(&block).await {
                Ok(bytes) if end <= bytes.len() as u64 => {}
                Err(error) if error.code != ErrorCode::Enoent => return Err(error),
                _ => {
                    return Err(FsError::new(ErrorCode::Estale)
                        .with_syscall("verify backing extents")
                        .with_message("authoritative store lacks a committed file extent"));
                }
            }
        }
        // Confirm ownership after the last provider GET before exposing the volume.
        self.renew_lease().await?;
        if self.snapshot()?.1 != revision {
            return Err(FsError::new(ErrorCode::Eagain).with_syscall("verify backing extents"));
        }
        Ok(())
    }

    /// Release the provider lease. Handles become unusable after shutdown;
    /// callers should close handles before shutting down the filesystem.
    pub async fn shutdown(&self) -> Result<()> {
        if self.inner.options.delegated {
            self.checkin_scope().await?;
            self.lock_state()?.closed = true;
            return Ok(());
        }
        // The scan callback is synchronous and never persists state.
        // Join the worker so it cannot prolong the volume lock on reopen.
        {
            let mut slot = self.inner.reuse_worker.lock().await;
            if let ReuseWorker::Running(worker, _) = &mut *slot {
                // Keep the handle in the slot until joined. A cancelled
                // shutdown leaves the next caller able to finish the join.
                worker.abort();
                let _ = worker.await;
            }
            // Never let a new worker start while the lease drains below.
            *slot = ReuseWorker::Stopped;
        }
        // Wait for any in-flight heartbeat renewal before cancelling it, so a
        // renewal is never abandoned with an unknown outcome.
        {
            let _lease_gate = self.inner.lease_gate.lock().await;
            if let Some(worker) = self.inner.lease_worker.swap(None) {
                worker.abort();
            }
        }
        // Optimistic block I/O deliberately runs outside the operation gate.
        // Take the lifecycle write lock first so an in-flight write can
        // reacquire the operation gate and publish before shutdown fences and
        // releases the writer lease. New optimistic operations are prevented
        // from starting while this writer is queued.
        let _lifecycle = self.inner.lifecycle.write().await;
        let gate_profile = Span::new(Event::GateWait);
        let _gate = self.inner.gate.lock().await;
        drop(gate_profile);
        // A failed publication fails the coordinator closed. Pending atime
        // state must not be published after that boundary: snapshot() will
        // deliberately return the original failure, and returning early here
        // would strand the provider lease until its TTL expires. The failed
        // instance is already unusable, so release the lease and preserve the
        // fail-closed state instead.
        let (already_closed, failed) = {
            let state = self.lock_state()?;
            (state.closed, state.failure.is_some())
        };
        if !already_closed && !failed {
            self.drain_writeback().await?;
            self.flush_pending_atime().await?;
        }
        // Provider I/O can outlive the lease TTL (for example, a bounded
        // remote R2 write). Refresh our own lease before releasing it so a
        // graceful shutdown is not reported as ESTALE merely because the
        // last operation was slow. `renew_lease` safely reacquires the next
        // fence when our lease expired without another owner publishing a
        // revision; a fenced instance still fails closed.
        // A route check can run outside the operation and lifecycle
        // gates. Keep the lease gate through release so no check replaces
        // the exact token between the final refresh and its release.
        let mut pending = self.inner.lease_gate.lock().await;
        let refresh = if !already_closed && self.inner.lease.load().is_some() {
            self.renew_lease_inner(&mut pending, true).await.map(|_| ())
        } else {
            Ok(())
        };
        {
            let mut state = self.lock_state()?;
            state.closed = true;
        }
        // A release may be canceled before the provider applies it, or may
        // return an ambiguous error. Keep the exact token for a later retry
        // until the provider acknowledges release. A failed refresh does not
        // prevent an attempt to release a still-valid cached token.
        let Some(lease) = self.current_lease() else {
            return refresh;
        };
        // No operation may trust the cached lease once its release is sent.
        self.cache_lease_deadline(None);
        match self.inner.metadata.release_writer(&lease).await {
            Ok(()) => {
                self.cache_lease_deadline(None);
                self.inner.lease.store(None);
                refresh
            }
            Err(error) => Err(self.fail_closed(with_context(error, "lease-release", None))),
        }
    }

    pub fn metadata_store(&self) -> Arc<M> {
        Arc::clone(&self.inner.metadata)
    }

    pub fn block_store(&self) -> Arc<B> {
        Arc::clone(&self.inner.blocks)
    }

    /// Sample locally pending metadata without performing or certifying a
    /// storage barrier. Remains available after the checkout closes.
    pub fn pending_namespace(&self) -> Result<bool> {
        let state = self.lock_state()?;
        if let Some(error) = &state.failure {
            return Err(error.clone());
        }
        Ok(state.pending_namespace || state.has_pending_atime())
    }

    /// Reconcile aged, unreferenced immutable blocks in this provider scope.
    ///
    /// The writer lease and operation gate exclude concurrent publications in
    /// this filesystem. The grace period additionally protects blocks from a
    /// crashed or ambiguous publication in another process. Open unlinked
    /// files and versions selected for downloads remain roots until their
    /// final handle closes.
    pub async fn reconcile_blocks(&self, grace: Duration) -> Result<BlockReconcileReport> {
        if self.inner.options.concurrent_writes {
            return Err(FsError::new(ErrorCode::Enotsup)
                .with_syscall("reconcile blocks")
                .with_message(
                    "concurrent writers need distributed open-handle pins before block reclamation",
                ));
        }
        if grace.is_zero() {
            return Err(FsError::new(ErrorCode::Einval)
                .with_syscall("reconcile blocks")
                .with_message("reconciliation grace period must be positive"));
        }
        let _lifecycle = self.inner.lifecycle.write().await;
        let gate_profile = Span::new(Event::GateWait);
        let _gate = self.inner.gate.lock().await;
        drop(gate_profile);
        self.validate_lease().await?;
        self.drain_writeback().await?;
        let (_, live) = self.block_roots()?;
        self.inner.blocks.reconcile(&live, grace).await
    }

    /// Service a local provider's coalesced space requests. The callback
    /// must verify its *own* current lease and durable revision and must
    /// not perform I/O. Only a provider with an exclusive volume lock
    /// and no other references may recycle immediately after this scan.
    /// The receiver closes when its backing provider is dropped.
    pub fn start_block_reuse(
        &self,
        mut requests: tokio::sync::mpsc::Receiver<()>,
        recycle: impl Fn(&WriterLease, u64, BTreeSet<mount_rs_core::storage::BlockId>) -> Result<()>
        + Send
        + 'static,
    ) -> Result<()> {
        let options = &self.inner.options;
        if options.concurrent_writes
            || options.writeback
            || options.inode_updates
            || options.delegated
        {
            return Err(FsError::enotsup(
                "local block reuse requires synchronous exclusive ownership",
            ));
        }
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| {
            FsError::new(ErrorCode::Einval)
                .with_message("local block reuse requires a Tokio runtime")
        })?;
        let weak = Arc::downgrade(&self.inner);
        let mut worker = self
            .inner
            .reuse_worker
            .try_lock()
            .ok_or_else(|| FsError::new(ErrorCode::Ebusy))?;
        self.health()?;
        if !matches!(*worker, ReuseWorker::Idle) {
            return Err(FsError::new(ErrorCode::Ebusy));
        }
        self.inner.reuse_writes.get_or_init(Default::default);
        let urgent = Arc::new(ScanRequests::default());
        let ask = Arc::downgrade(&urgent);
        let job = runtime.spawn(async move {
            while urgent.next(&mut requests).await {
                let Some(inner) = weak.upgrade() else { break };
                let fs = Self { inner };
                // Wait for this drive's block writers to finish while
                // still allowing readers to use the published revision.
                let writers = fs.inner.reuse_writes.get().expect("installed before spawn");
                let _writers = writers.write().await;
                // A writer that ran out of space has one retry. Give an
                // older reader a chance to close before taking the locks
                // that would otherwise block it from reading another frame.
                if urgent.waiting() && fs.inner.state.older_download() {
                    fs.inner
                        .state
                        .let_downloads_close(Duration::from_millis(1))
                        .await;
                }
                // Same lock order and root set as explicit reconciliation.
                // Drain optimistic writes and reads before taking the gate.
                // Keep the heartbeat from replacing the lease under a scan.
                let _lifecycle = fs.inner.lifecycle.write().await;
                let _gate = fs.inner.gate.lock().await;
                let _lease = fs.inner.lease_gate.lock().await;
                // A second request queued during the drain covers work
                // already included in this scan. Requests arriving during
                // or after the scan must still trigger a new pass.
                let _ = requests.try_recv();
                let Ok((revision, live)) = fs.block_roots() else {
                    break;
                };
                let Some(lease) = fs.current_lease() else {
                    break;
                };
                if let Err(error) = recycle(&lease, revision, live) {
                    // A lapse during a scan is recoverable at the normal
                    // lease boundary. Never recycle under a stale token.
                    if error.code != ErrorCode::Estale {
                        fs.fail_closed(with_context(error, "block-reuse", None));
                        break;
                    }
                    urgent.complete(false);
                    continue;
                }
                urgent.complete(true);
            }
        });
        *worker = ReuseWorker::Running(job, ask);
        Ok(())
    }

    fn request_reuse_scan(&self) -> Option<tokio::sync::oneshot::Receiver<()>> {
        let slot = self.inner.reuse_worker.try_lock()?;
        let ReuseWorker::Running(_, ask) = &*slot else {
            return None;
        };
        let pending = ask.upgrade()?;
        drop(slot);
        pending.request()
    }

    // Only a scheduling aid. The lifecycle gate below always provides
    // exclusion, even for writers already running when reuse starts.
    // Take this permit before lifecycle and hold it through publication.
    async fn admit_reuse_writer(&self) -> Option<mount_rs_core::drain_gate::DrainShared<'_>> {
        match self.inner.reuse_writes.get() {
            Some(writers) => Some(writers.read().await),
            None => None,
        }
    }

    // Requires both the lifecycle write guard and the operation gate.
    fn block_roots(&self) -> Result<(u64, BTreeSet<mount_rs_core::storage::BlockId>)> {
        // Access times cannot affect reachability. Pin the namespace
        // and exact revision together without copying the namespace or
        // applying pending times. Selected inode updates still matter.
        // The lifecycle and operation gates keep the view stable while
        // we scan it outside the state lock.
        let (namespace, revision) = self.locked_read_view()?;
        let mut live = BTreeSet::new();
        collect_block_roots(&namespace, &mut live);
        {
            let state = self.lock_state()?;
            for node in state.orphans.values() {
                collect_block_roots_from_node(&node.leaf, &mut live);
            }
        }
        self.inner.streamed.collect_roots(&mut live);
        // Close can remove roots while the lifecycle gate is held. Keep
        // the registry lock out of the (possibly large) extent scans.
        let downloads: Vec<_> = self
            .inner
            .state
            .downloads
            .lock_recovered()
            .values()
            .cloned()
            .collect();
        for version in downloads {
            collect_block_roots_from_node(&version.leaf, &mut live);
        }
        Ok((revision, live))
    }

    pub fn failed(&self) -> bool {
        self.inner
            .state
            .lock()
            .map(|state| state.failure.is_some())
            .unwrap_or(true)
    }

    fn lock_state(&self) -> Result<StateGuard<'_>> {
        self.inner
            .state
            .lock()
            .map_err(|_| FsError::new(ErrorCode::Eio).with_message("chunked state lock poisoned"))
    }

    fn current_lease(&self) -> Option<Arc<WriterLease>> {
        self.inner.lease.load_full()
    }

    fn confirm_lease(&self, lease: WriterLease, start: RenewalStart) -> Arc<WriterLease> {
        let lease = Arc::new(lease);
        self.inner.lease.store(Some(Arc::clone(&lease)));
        self.cache_lease_deadline(Some((&lease, start)));
        lease
    }

    fn snapshot(&self) -> Result<(Namespace, u64)> {
        let (mut namespace, revision, atimes) = self.batch_snapshot()?;
        atimes.apply(&mut namespace);
        Ok((namespace, revision))
    }

    fn batch_snapshot(&self) -> Result<(Namespace, u64, SnapshotAtimes)> {
        // Capture the small overlays under the state lock, then copy the
        // namespace outside it: the copy is proportional to the volume and
        // lock-free readers share this mutex.
        let (shared, selected, atimes, revision) = {
            let state = self.lock_state()?;
            if let Some(error) = &state.failure {
                return Err(error.clone());
            }
            if state.closed {
                return Err(FsError::new(ErrorCode::Ebadf).with_message("filesystem is closed"));
            }
            (
                Arc::clone(&state.namespace),
                state.selected_inodes.values().cloned().collect::<Vec<_>>(),
                state
                    .pending_atime
                    .iter()
                    .map(|(inode, atime_ms)| (*inode, *atime_ms))
                    .chain(state.cell.atimes.entries())
                    .collect::<Vec<_>>(),
                state.revision,
            )
        };
        let _profile = Span::new(Event::Snapshot).units(shared.nodes.len() as u64);
        let mut namespace = shared.as_ref().clone();
        // Full snapshots are reserved for namespace operations. Fold selected
        // inode acknowledgements into that candidate without copying the
        // namespace on ordinary handle reads or writes.
        for node in selected {
            namespace.nodes.replace_from_snapshot(node);
        }
        Ok((namespace, revision, SnapshotAtimes(atimes)))
    }

    /// Pin the size and contents for block I/O. The second result
    /// identifies an unlinked handle. Its link count and timestamps
    /// live separately, so always use current attributes at commit.
    fn handle_contents(
        &self,
        namespace: &Namespace,
        inode: InodeId,
        syscall: &str,
        path: &str,
    ) -> Result<(NodeSnapshot, bool)> {
        self.require_inode_authority(namespace, inode)?;
        if let Some(node) = namespace.nodes.snapshot_node(&inode) {
            return Ok((node, false));
        }
        let state = self.lock_state()?;
        state
            .orphans
            .get(&inode)
            .map(|node| (node.leaf.clone(), true))
            .ok_or_else(|| error_with_path(ErrorCode::Estale, syscall, path))
    }

    fn fail_closed(&self, error: FsError) -> FsError {
        mount_rs_core::diagnostics::trace_failure("chunked", "fail_closed", &error);
        if let Ok(mut state) = self.inner.state.lock()
            && state.failure.is_none()
        {
            state.failure = Some(error.clone());
        }
        error
    }

    /// A concurrent client cannot trust its local namespace after another
    /// process commits. Refresh before each lookup or mutation. In-flight
    /// local operations may finish between the remote load and state lock;
    /// never replace a newer locally acknowledged revision with an older one.
    fn check_inode_runtime(&self) -> Result<()> {
        let state = self.lock_state()?;
        if let Some(error) = &state.failure {
            return Err(error.clone());
        }
        if state.closed {
            return Err(FsError::new(ErrorCode::Ebadf).with_message("filesystem is closed"));
        }
        Ok(())
    }

    fn file_snapshot_source(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> Result<
        Option<(
            mount_rs_core::drain_gate::DrainShared<'_, LIFECYCLE_STRIPES>,
            NodeSnapshot,
        )>,
    > {
        if !self.lock_free_reads()
            || self.inner.options.atime_policy != AtimePolicy::NoAtime
            || self.inner.options.read_lease_cache_window.is_zero()
        {
            return Ok(None);
        }
        // The read holds the lifecycle gate through block I/O. Reconciliation
        // cannot remove the blocks until the bytes are owned, even if an
        // unlink races the read. A multi-frame download instead needs a
        // handle and a registered version between reads.
        let Some(lifecycle) = self.inner.lifecycle.try_read() else {
            return Ok(None);
        };
        let node = {
            if !self.lease_is_cached() {
                return Ok(None);
            }
            let Some(view) = self.inner.state.published() else {
                return Ok(None);
            };
            let inode = resolve(&view, path, false, "lstat")?;
            let Some(node) = view.nodes.snapshot_node(&inode) else {
                return Ok(None);
            };
            node
        };
        if node.stats.size > max_bytes as u64 {
            return Ok(None);
        }
        Ok(Some((lifecycle, node)))
    }

    // A retained inode skips lookup in the published namespace. Honor
    // its failure/close barrier anyway, including after block I/O.
    fn check_download_runtime(&self) -> Result<()> {
        if self.inner.state.locked_reads.load(Ordering::Acquire) {
            self.check_inode_runtime()?;
        }
        Ok(())
    }

    /// Called under the operation gate. A request queued before a successful
    /// provider check can use its result. A request arriving during that
    /// check must make another trip, even if the revision did not change.
    async fn refresh_handle(&self, inode: InodeId, queued: std::time::Instant) -> Result<()> {
        if !self.inner.options.concurrent_writes || self.inner.options.delegated {
            return self.ensure_operation_lease().await;
        }
        let selected = self.inner.options.inode_updates;
        let checked = {
            let state = self.lock_state()?;
            if selected {
                state.inode_checked.get(&inode).copied()
            } else {
                state.namespace_checked
            }
        };
        if checked.is_some_and(|start| start > queued) {
            return self.check_inode_runtime();
        }
        let start = std::time::Instant::now();
        if selected {
            self.refresh_selected_inode(inode).await?;
            let mut state = self.lock_state()?;
            if state.selected_inodes.contains_key(&inode) {
                state.inode_checked.insert(inode, start);
            }
        } else {
            self.refresh_concurrent_namespace().await?;
            self.lock_state()?.namespace_checked = Some(start);
        }
        Ok(())
    }

    async fn refresh_selected_inode(&self, inode: InodeId) -> Result<()> {
        self.check_inode_runtime()?;
        let backing = self
            .inner
            .concurrent_backing
            .ok_or_else(|| FsError::new(ErrorCode::Eio))?;
        // Match the existing concurrent read contract: metadata freshness
        // surrounds block I/O. Backing verification belongs to open and
        // publication; actual block reads use the existing provider path.
        // Avoid adding a block-authority transaction at each freshness check.
        let known = {
            let state = self.lock_state()?;
            if state.orphans.contains_key(&inode) {
                return Ok(());
            }
            if state.selected_inodes.contains_key(&inode) {
                state
                    .inode_revisions
                    .get(&inode)
                    .map(|revision| InodeVersion {
                        structural_generation: state.persisted_revision,
                        inode_revision: *revision,
                    })
            } else {
                None
            }
        };
        let loaded = match self
            .inner
            .metadata
            .load_inode_if_changed(backing, inode, known)
            .await
        {
            Ok(loaded) => loaded,
            Err(error) if error.code == ErrorCode::Estale || error.code == ErrorCode::Enoent => {
                self.refresh_concurrent_namespace().await?;
                if self.lock_state()?.orphans.contains_key(&inode) {
                    return Ok(());
                }
                return Err(error);
            }
            Err(error) => return Err(self.fail_closed(error)),
        };
        self.check_inode_runtime()?;
        if let Some(loaded) = loaded {
            // A snapshot carries its own key. Never overlay another inode.
            if loaded.node.stats.ino != inode {
                return Err(self.fail_closed(FsError::backend("selected inode identity changed")));
            }
            if loaded.version.structural_generation != self.lock_state()?.persisted_revision {
                self.refresh_concurrent_namespace().await?;
                // The structural snapshot may have crossed another inode write.
                return Box::pin(self.refresh_selected_inode(inode)).await;
            }
            let mut state = self.lock_state()?;
            if state.inode_revisions.get(&inode) != Some(&loaded.version.inode_revision) {
                state.revision = state
                    .revision
                    .checked_add(1)
                    .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
            }
            Arc::make_mut(&mut state.inode_revisions).insert(inode, loaded.version.inode_revision);
            state.selected_inodes.insert(inode, loaded.node.into());
        }
        Ok(())
    }

    async fn publish_inode_structure(
        &self,
        generation: u64,
        namespace: Namespace,
        blocks_flushed: bool,
    ) -> Result<u64> {
        self.check_inode_runtime()?;
        namespace.validate()?;
        let (generation, revisions) = {
            let state = self.lock_state()?;
            if state.revision != generation {
                return Err(FsError::new(ErrorCode::Eagain));
            }
            (state.persisted_revision, Arc::clone(&state.inode_revisions))
        };
        if !blocks_flushed {
            self.inner.blocks.flush().await?;
        }
        let backing = self
            .inner
            .concurrent_backing
            .ok_or_else(|| FsError::new(ErrorCode::Eio))?;
        self.inner
            .blocks
            .verify_concurrent_backing(backing)
            .await
            .map_err(|error| self.fail_closed(error))?;
        let mut publication = PublicationGuard::new(&self.inner.state);
        let next = match self
            .inner
            .metadata
            .publish_structure_if_versions(backing, generation, &revisions, namespace.clone())
            .await
        {
            Ok(next) => next,
            Err(error) if error.code == ErrorCode::Eagain => {
                publication.disarm();
                return Err(error);
            }
            Err(error) => return Err(self.fail_closed(error)),
        };
        if !self.inner.metadata.publish_includes_flush_barrier() {
            self.inner
                .metadata
                .flush()
                .await
                .map_err(|error| self.fail_closed(error))?;
        }
        self.check_inode_runtime()?;
        {
            let mut state = self.lock_state()?;
            retain_open_detached(&mut state, &namespace);
            state.namespace = Arc::new(namespace);
            state.revision = state
                .revision
                .checked_add(1)
                .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
            state.persisted_revision = next;
            state.inode_revisions = Arc::default();
            state.selected_inodes.clear();
            state.inode_checked.clear();
        }
        publication.disarm();
        // Provider records may retain or reset revisions at structural publication.
        self.refresh_concurrent_namespace().await?;
        Ok(next)
    }

    async fn write_selected_inode(
        &self,
        inode: InodeId,
        path: &str,
        buffer: &[u8],
        position: u64,
        append: bool,
    ) -> Result<(usize, u64)> {
        // Writes to one inode all depend on its previous version. Queue
        // before capturing that version to avoid preparing and discarding
        // the same blocks on each local race. Other inodes stay independent.
        let backing = self
            .inner
            .concurrent_backing
            .ok_or_else(|| FsError::new(ErrorCode::Eio))?;
        let turn = publication_turn(backing, Some(inode));
        let _turn = turn.owner.lock().await;
        for attempt in 0..MAX_CONCURRENT_CAS_RETRIES {
            let captured = {
                let _gate = self.inner.gate.lock().await;
                self.refresh_selected_inode(inode).await?;
                let state = self.lock_state()?;
                if state.orphans.contains_key(&inode) {
                    None
                } else {
                    let node = state
                        .selected_inodes
                        .get(&inode)
                        .cloned()
                        .ok_or_else(|| error_with_path(ErrorCode::Estale, "write", path))?;
                    let revision = *state
                        .inode_revisions
                        .get(&inode)
                        .ok_or_else(|| FsError::new(ErrorCode::Eio))?;
                    Some((
                        node,
                        InodeVersion {
                            structural_generation: state.persisted_revision,
                            inode_revision: revision,
                        },
                    ))
                }
            };
            let Some((original, expected)) = captured else {
                return self
                    .write_at_serial(inode, path, buffer, position, append)
                    .await;
            };
            let layout = file_layout(&original, "write", path)?;
            let start = if append {
                original.stats.size
            } else {
                position
            };
            let length = u64::try_from(buffer.len())
                .map_err(|_| error_with_path(ErrorCode::Efbig, "write", path))?;
            let end = start
                .checked_add(length)
                .ok_or_else(|| error_with_path(ErrorCode::Efbig, "write", path))?;
            if buffer.is_empty() {
                return Ok((0, start));
            }
            let size = original.stats.size.max(end);
            let layout = rewrite_layout(
                self.inner.blocks.as_ref(),
                layout,
                original.stats.size,
                start,
                buffer,
                size,
                path,
            )
            .await?;
            self.flush_mutation_blocks().await?;
            let node = file_after_write(original.stats.clone(), layout, size, true)?;
            let _gate = self.inner.gate.lock().await;
            self.check_inode_runtime()?;
            self.inner
                .blocks
                .verify_concurrent_backing(backing)
                .await
                .map_err(|error| self.fail_closed(error))?;
            let mut publication = PublicationGuard::new(&self.inner.state);
            let version = match self
                .inner
                .metadata
                .publish_inode_if_version(backing, inode, expected, node.clone())
                .await
            {
                Ok(version) => version,
                Err(error) if error.code == ErrorCode::Eagain => {
                    publication.disarm();
                    drop(_gate);
                    concurrent_cas_backoff(attempt, &self.inner.options.owner).await;
                    continue;
                }
                Err(error) => return Err(self.fail_closed(error)),
            };
            if !self.inner.metadata.publish_includes_flush_barrier() {
                self.inner
                    .metadata
                    .flush()
                    .await
                    .map_err(|error| self.fail_closed(error))?;
            }
            self.check_inode_runtime()?;
            {
                let mut state = self.lock_state()?;
                state.revision = state
                    .revision
                    .checked_add(1)
                    .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
                Arc::make_mut(&mut state.inode_revisions).insert(inode, version.inode_revision);
                state.selected_inodes.insert(inode, node.into());
            }
            publication.disarm();
            return Ok((buffer.len(), end));
        }
        Err(FsError::new(ErrorCode::Eagain)
            .with_message("another writer repeatedly changed the inode"))
    }

    /// Caller holds the operation gate and has flushed immutable blocks.
    async fn publish_selected_node(
        &self,
        inode: InodeId,
        expected: InodeVersion,
        node: NodeMetadata,
    ) -> Result<()> {
        self.check_inode_runtime()?;
        let backing = self
            .inner
            .concurrent_backing
            .ok_or_else(|| FsError::new(ErrorCode::Eio))?;
        self.inner
            .blocks
            .verify_concurrent_backing(backing)
            .await
            .map_err(|error| self.fail_closed(error))?;
        let mut publication = PublicationGuard::new(&self.inner.state);
        let version = match self
            .inner
            .metadata
            .publish_inode_if_version(backing, inode, expected, node.clone())
            .await
        {
            Ok(version) => version,
            Err(error) if error.code == ErrorCode::Eagain => {
                publication.disarm();
                return Err(error);
            }
            Err(error) => return Err(self.fail_closed(error)),
        };
        if !self.inner.metadata.publish_includes_flush_barrier() {
            self.inner
                .metadata
                .flush()
                .await
                .map_err(|error| self.fail_closed(error))?;
        }
        self.check_inode_runtime()?;
        {
            let mut state = self.lock_state()?;
            state.revision = state
                .revision
                .checked_add(1)
                .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
            Arc::make_mut(&mut state.inode_revisions).insert(inode, version.inode_revision);
            state.selected_inodes.insert(inode, node.into());
        }
        publication.disarm();
        Ok(())
    }

    async fn refresh_inode_structure(&self) -> Result<()> {
        self.check_inode_runtime()?;
        let mode = self
            .inner
            .metadata
            .inode_mode_state()
            .await
            .map_err(|error| self.fail_closed(error))?
            .ok_or_else(|| self.fail_closed(FsError::new(ErrorCode::Estale)))?;
        self.check_inode_runtime()?;
        if Some(mode.backing) != self.inner.concurrent_backing {
            return Err(self.fail_closed(FsError::new(ErrorCode::Estale)));
        }
        if mode.structural_generation != self.lock_state()?.persisted_revision {
            self.refresh_concurrent_namespace().await?;
        }
        Ok(())
    }

    /// Returns false for a missing path so creation can use a structural transaction.
    async fn replace_selected_file(&self, path: &str, data: &[u8]) -> Result<bool> {
        let size = u64::try_from(data.len())
            .map_err(|_| error_with_path(ErrorCode::Efbig, "write", path))?;
        for attempt in 0..MAX_CONCURRENT_CAS_RETRIES {
            let captured = {
                let _gate = self.inner.gate.lock().await;
                self.refresh_inode_structure().await?;
                let (namespace, generation) = {
                    let state = self.lock_state()?;
                    (Arc::clone(&state.namespace), state.persisted_revision)
                };
                let entry = walk(&namespace, path, true, "open", 0)?;
                let Some(inode) = entry.node else {
                    return Ok(false);
                };
                match self.refresh_selected_inode(inode).await {
                    Ok(()) => {}
                    Err(error)
                        if error.code == ErrorCode::Estale || error.code == ErrorCode::Enoent =>
                    {
                        if self.lock_state()?.persisted_revision != generation {
                            continue;
                        }
                        return Err(error);
                    }
                    Err(error) => return Err(error),
                }
                let state = self.lock_state()?;
                // A rename, unlink or recreation changes path meaning. Resolve
                // again against the structural winner before preparing bytes.
                if state.persisted_revision != generation {
                    None
                } else {
                    let node = state
                        .selected_inodes
                        .get(&inode)
                        .cloned()
                        .ok_or_else(|| error_with_path(ErrorCode::Estale, "write", path))?;
                    let revision = *state
                        .inode_revisions
                        .get(&inode)
                        .ok_or_else(|| FsError::new(ErrorCode::Eio))?;
                    Some((
                        inode,
                        node,
                        InodeVersion {
                            structural_generation: generation,
                            inode_revision: revision,
                        },
                    ))
                }
            };
            let Some((inode, original, expected)) = captured else {
                continue;
            };
            let chunker = match &original.data {
                NodeData::File(layout) => layout.chunker.clone(),
                NodeData::Directory { .. } => {
                    return Err(error_with_path(ErrorCode::Eisdir, "write", path));
                }
                NodeData::Special => return Err(error_with_path(ErrorCode::Enxio, "write", path)),
                NodeData::Symlink { .. } => {
                    return Err(error_with_path(ErrorCode::Eio, "write", path));
                }
            };
            let empty = FileLayout {
                chunker,
                extents: Vec::new(),
            };
            let layout = if data.is_empty() {
                empty
            } else {
                rewrite_layout(self.inner.blocks.as_ref(), &empty, 0, 0, data, size, path).await?
            };
            self.flush_mutation_blocks().await?;
            let node = file_after_write(original.stats.clone(), layout, size, true)?;
            let _gate = self.inner.gate.lock().await;
            match self.publish_selected_node(inode, expected, node).await {
                Ok(()) => return Ok(true),
                Err(error) if error.code == ErrorCode::Eagain => {
                    drop(_gate);
                    concurrent_cas_backoff(attempt, &self.inner.options.owner).await;
                }
                Err(error) => return Err(error),
            }
        }
        Err(FsError::new(ErrorCode::Eagain)
            .with_message("another writer repeatedly changed the path or inode"))
    }

    async fn truncate_selected_inode(
        &self,
        selected: Option<InodeId>,
        path: &str,
        length: u64,
    ) -> Result<()> {
        let syscall = if selected.is_some() {
            "ftruncate"
        } else {
            "truncate"
        };
        for attempt in 0..MAX_CONCURRENT_CAS_RETRIES {
            let _gate = self.inner.gate.lock().await;
            let inode = if let Some(inode) = selected {
                inode
            } else {
                self.refresh_inode_structure().await?;
                let namespace = Arc::clone(&self.lock_state()?.namespace);
                resolve(&namespace, path, true, "truncate")?
            };
            let generation = self.lock_state()?.persisted_revision;
            match self.refresh_selected_inode(inode).await {
                Ok(()) => {}
                Err(error)
                    if selected.is_none()
                        && (error.code == ErrorCode::Estale || error.code == ErrorCode::Enoent) =>
                {
                    if self.lock_state()?.persisted_revision != generation {
                        continue;
                    }
                    return Err(error);
                }
                Err(error) => return Err(error),
            }
            if selected.is_none() && self.lock_state()?.persisted_revision != generation {
                continue;
            }
            let (current, expected) = {
                let state = self.lock_state()?;
                if let Some(node) = state.orphans.get(&inode) {
                    (node.clone(), None)
                } else {
                    let node = state
                        .selected_inodes
                        .get(&inode)
                        .ok_or_else(|| error_with_path(ErrorCode::Estale, syscall, path))?;
                    let revision = *state
                        .inode_revisions
                        .get(&inode)
                        .ok_or_else(|| FsError::new(ErrorCode::Eio))?;
                    (
                        HandleVersion::from(node.clone()),
                        Some(InodeVersion {
                            structural_generation: state.persisted_revision,
                            inode_revision: revision,
                        }),
                    )
                }
            };
            let special = if selected.is_some() {
                ErrorCode::Enxio
            } else {
                ErrorCode::Einval
            };
            let layout = resized_layout(&current.leaf, length, syscall, path, special)?;
            let node = file_after_write(current.stats(), layout, length, true)?;
            let Some(expected) = expected else {
                self.lock_state()?.orphans.insert(inode, node);
                return Ok(());
            };
            self.flush_mutation_blocks().await?;
            match self.publish_selected_node(inode, expected, node).await {
                Ok(()) => return Ok(()),
                Err(error) if error.code == ErrorCode::Eagain => {
                    drop(_gate);
                    concurrent_cas_backoff(attempt, &self.inner.options.owner).await;
                }
                Err(error) => return Err(error),
            }
        }
        Err(FsError::new(ErrorCode::Eagain)
            .with_message("another writer repeatedly changed the inode"))
    }

    async fn refresh_concurrent_namespace(&self) -> Result<()> {
        let _profile = Span::new(Event::Refresh);
        if self.inner.options.inode_updates {
            self.check_inode_runtime()?;
            let backing = self
                .inner
                .concurrent_backing
                .ok_or_else(|| FsError::new(ErrorCode::Eio))?;
            self.inner
                .blocks
                .verify_concurrent_backing(backing)
                .await
                .map_err(|error| self.fail_closed(error))?;
            let snapshot = self
                .inner
                .metadata
                .load_inode_snapshot(backing)
                .await
                .map_err(|error| self.fail_closed(error))?;
            snapshot
                .validate()
                .map_err(|error| self.fail_closed(error))?;
            self.check_inode_runtime()?;
            let mut state = self.lock_state()?;
            if snapshot.structural_generation >= state.persisted_revision {
                retain_open_detached(&mut state, &snapshot.namespace);
                state.namespace = Arc::new(snapshot.namespace);
                if state.persisted_revision != snapshot.structural_generation
                    || *state.inode_revisions != snapshot.inode_revisions
                    || !state.selected_inodes.is_empty()
                {
                    state.revision = state
                        .revision
                        .checked_add(1)
                        .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
                }
                state.persisted_revision = snapshot.structural_generation;
                state.inode_revisions = Arc::new(snapshot.inode_revisions);
                state.selected_inodes.clear();
                state.inode_checked.clear();
            }
            return Ok(());
        }
        if self.inner.options.delegated {
            self.refresh_delegation().await?;
        }
        let known_revision = {
            let state = self.lock_state()?;
            if let Some(error) = &state.failure {
                return Err(error.clone());
            }
            if state.closed {
                return Err(FsError::new(ErrorCode::Ebadf).with_message("filesystem is closed"));
            }
            state.revision
        };
        let loaded = self
            .inner
            .metadata
            .load_if_changed(known_revision)
            .await
            .map_err(|error| self.fail_closed(with_context(error, "metadata-load", None)))?;
        let changed = match loaded {
            Some(loaded) => {
                loaded.validate().map_err(|error| {
                    self.fail_closed(with_context(error, "metadata-validate", None))
                })?;
                let namespace = loaded.namespace.ok_or_else(|| {
                    self.fail_closed(FsError::backend(
                        "concurrent metadata revision has no published namespace",
                    ))
                })?;
                {
                    profile::add(Event::Changed, namespace.nodes.len() as u64);
                    Some((namespace, loaded.revision))
                }
            }
            None => None,
        };
        let mut state = self.lock_state()?;
        if let Some(error) = &state.failure {
            return Err(error.clone());
        }
        if state.closed {
            return Err(FsError::new(ErrorCode::Ebadf).with_message("filesystem is closed"));
        }
        if let Some((namespace, revision)) = changed
            && revision > state.revision
        {
            // Remote rmdir can remove a directory inode entirely. A local
            // handle already opened on that inode must retain its metadata
            // until close, even though path lookup sees the new namespace.
            retain_open_detached(&mut state, &namespace);
            state.namespace = Arc::new(namespace);
            state.revision = revision;
            state.persisted_revision = revision;
            state.clear_pending_atimes();
        }
        Ok(())
    }

    async fn renew_lease(&self) -> Result<Arc<WriterLease>> {
        let mut pending = self.inner.lease_gate.lock().await;
        self.renew_lease_inner(&mut pending, false).await
    }

    /// Publish (or revoke) the instant up to which `lease_is_cached` may
    /// answer without `lease_gate`. Callers hold `lease_gate` or are the only
    /// task able to change the lease.
    fn cache_lease_deadline(&self, lease: Option<(&WriterLease, RenewalStart)>) {
        match lease {
            Some((lease, start)) => {
                let margin = self.inner.options.lease_ttl.min(LEASE_RENEWAL_MARGIN);
                let margin_ms = u64::try_from(margin.as_millis()).unwrap_or(u64::MAX);
                let ttl =
                    u64::try_from(self.inner.options.lease_ttl.as_millis()).unwrap_or(u64::MAX);
                let mut until = lease
                    .expires_at_ms
                    .min(start.wall.saturating_add(ttl))
                    .saturating_sub(margin_ms);
                let window = self.inner.options.read_lease_cache_window;
                if !window.is_zero() {
                    // Charge time in transit to this window. Never rewrite
                    // the provider's exact token to express local trust.
                    let ms = u64::try_from(window.as_millis()).unwrap_or(u64::MAX);
                    until = until.min(start.wall.saturating_add(ms));
                }
                let ticks = start.ticks.saturating_add(until.saturating_sub(start.wall));
                self.inner.lease_trust.publish(lease.fence, until, ticks);
            }
            None => self.inner.lease_trust.withdraw(),
        }
    }

    /// The cached lease deadlines checked by `renew_lease_inner`.
    /// A renewal in flight does not shorten the
    /// previous deadline. Only a confirmed renewal extends it.
    fn lease_is_cached(&self) -> bool {
        self.inner
            .lease_trust
            .is_trusted(u64::try_from(now_ms()).unwrap_or(u64::MAX))
    }

    /// The fence of the cached lease, if it needs no provider round trip.
    fn trusted_fence(&self) -> Option<u64> {
        self.inner
            .lease_trust
            .fence(u64::try_from(now_ms()).unwrap_or(u64::MAX))
    }

    /// Exclusive, non-delegated owners publish every namespace change by
    /// swapping `RuntimeState::namespace` under the state mutex, so read-only
    /// operations can use that committed snapshot without the operation gate.
    /// Concurrent and delegated modes refresh from the provider under the
    /// gate and keep the serialized path.
    fn lock_free_reads(&self) -> bool {
        !self.inner.options.concurrent_writes && !self.inner.options.delegated
    }

    /// Lease admission for a read-only operation on the lock-free path.
    /// `strict` operations (path stats) keep their forced provider check
    /// unless the owner opted into the heartbeat window, whose background
    /// renewal is what keeps a cached lease trustworthy between requests.
    async fn read_lease(&self, strict: bool) -> Result<()> {
        if (!strict || !self.inner.options.read_lease_cache_window.is_zero())
            && self.lease_is_cached()
        {
            return Ok(());
        }
        if strict && self.inner.options.read_lease_cache_window.is_zero() {
            return self.validate_lease().await;
        }
        self.ensure_operation_lease().await
    }

    async fn read_directory(
        &self,
        path: &str,
        max_entries: usize,
        page: Option<DirectoryPage<'_>>,
    ) -> Result<(Vec<DirEntry>, bool)> {
        if max_entries == 0 {
            return Err(error_with_path(ErrorCode::Einval, "scandir", path)
                .with_message("directory entry limit must be positive"));
        }
        let normalized = normalize_path(path);
        if self.lock_free_reads() && self.inner.options.atime_policy == AtimePolicy::NoAtime {
            self.read_lease(false).await?;
            let namespace = self.read_view()?;
            let (_, entries, more) = list_directory(&namespace, &normalized, max_entries, page)?;
            return Ok((entries, more));
        }
        let gate_profile = Span::new(Event::GateWait);
        let _gate = self.inner.gate.lock().await;
        drop(gate_profile);
        self.ensure_operation_lease().await?;
        let (mut namespace, revision) = self.snapshot()?;
        let (inode, entries, more) = list_directory(&namespace, &normalized, max_entries, page)?;
        if !self.inner.options.concurrent_writes
            && self.inner.options.atime_policy != AtimePolicy::NoAtime
        {
            if let Some(node) = namespace.nodes.get_mut(&inode) {
                node.stats.atime_ms = now_ms();
            }
            self.publish_namespace(revision, namespace, false).await?;
        }
        Ok((entries, more))
    }

    /// Committed namespace for a read-only operation, shared rather than
    /// copied. Pending read atimes are not folded in: callers that return
    /// stats overlay them with `overlay_atime`.
    fn read_view(&self) -> Result<Arc<Namespace>> {
        if let Some(namespace) = self.inner.state.shared() {
            return Ok(namespace);
        }
        self.read_view_at_revision().map(|(namespace, _)| namespace)
    }

    /// `read_view` plus the local revision it was captured at, for an
    /// optimistic mutation that only reads while it prepares.
    fn read_view_at_revision(&self) -> Result<(Arc<Namespace>, u64)> {
        // An exclusive owner's batch runner rebases a prepared request onto
        // the revision it finds, so the revision read here need not match the
        // namespace exactly and the pair can be read without the mutex.
        if !self.inner.options.concurrent_writes
            && !self.inner.options.delegated
            && let Some(namespace) = self.inner.state.shared()
        {
            return Ok((namespace, self.inner.state.revision.load(Ordering::Acquire)));
        }
        self.locked_read_view()
    }

    // Unlike the optimistic read above, acquire the revision and view
    // under one state lock. A recycling pass must validate this pair.
    fn locked_read_view(&self) -> Result<(Arc<Namespace>, u64)> {
        let state = self.lock_state()?;
        if let Some(error) = &state.failure {
            return Err(error.clone());
        }
        if state.closed {
            return Err(FsError::new(ErrorCode::Ebadf).with_message("filesystem is closed"));
        }
        if state.selected_inodes.is_empty() {
            return Ok((Arc::clone(&state.namespace), state.revision));
        }
        let _profile = Span::new(Event::Snapshot).units(state.namespace.nodes.len() as u64);
        let mut namespace = state.namespace.as_ref().clone();
        for node in state.selected_inodes.values() {
            namespace.nodes.replace_from_snapshot(node.clone());
        }
        Ok((Arc::new(namespace), state.revision))
    }

    fn overlay_atime(&self, inode: InodeId, stats: &mut Stats) -> Result<()> {
        if self.inner.options.atime_policy == AtimePolicy::NoAtime {
            return Ok(());
        }
        let cell = &self.inner.state;
        let pending = if cell.atime_overflow.load(Ordering::SeqCst) {
            self.lock_state()?.pending_atime_for(inode)
        } else {
            cell.atimes.get(inode)
        };
        if let Some(atime_ms) = pending {
            stats.atime_ms = stats.atime_ms.max(atime_ms);
        }
        Ok(())
    }

    /// Resolve once so the size, timestamps and entity tag can describe
    /// the same committed inode even when a replacement races the lookup.
    async fn inspect_path<T>(
        &self,
        path: &str,
        follow: bool,
        inspect: impl FnOnce(InodeId, &NodeMetadata) -> Result<T>,
    ) -> Result<T> {
        let _gate = if self.lock_free_reads() {
            self.read_lease(true).await?;
            None
        } else {
            let gate_profile = Span::new(Event::GateWait);
            let gate = self.inner.gate.lock().await;
            drop(gate_profile);
            self.validate_lease().await?;
            Some(gate)
        };
        let namespace = self.read_view()?;
        let syscall = if follow { "stat" } else { "lstat" };
        let inode = resolve(&namespace, path, follow, syscall)?;
        let node = namespace
            .nodes
            .get(&inode)
            .ok_or_else(|| error_with_path(ErrorCode::Estale, syscall, path))?;
        inspect(inode, node)
    }

    fn view_stats(&self, inode: InodeId, node: &NodeMetadata) -> Result<Stats> {
        let mut stats = node.stats.clone();
        self.overlay_atime(inode, &mut stats)?;
        Ok(stats)
    }

    /// The content tag of the node `inode` names in the lock-free snapshot,
    /// or of an orphan still held open, as [`ChunkedFs::stat_inode`] finds it.
    fn inode_content_tag(
        &self,
        inode: InodeId,
        syscall: &str,
        path: &str,
    ) -> Result<Option<String>> {
        if let Some(namespace) = self.inner.state.published()
            && let Some(node) = namespace.nodes.get(&inode)
        {
            return Ok(layout_tag(node));
        }
        let state = self.lock_state()?;
        if let Some(error) = &state.failure {
            return Err(error.clone());
        }
        if state.closed {
            return Err(FsError::new(ErrorCode::Ebadf).with_message("filesystem is closed"));
        }
        state
            .namespace
            .nodes
            .get(&inode)
            .or_else(|| state.orphans.get(&inode).map(|held| &*held.leaf))
            .map(layout_tag)
            .ok_or_else(|| error_with_path(ErrorCode::Estale, syscall, path))
    }

    async fn validate_lease(&self) -> Result<()> {
        if self.inner.options.delegated && self.inner.delegation_draining.load(Ordering::SeqCst) {
            return Err(
                FsError::new(ErrorCode::Ebusy).with_message("directory checkin is draining")
            );
        }
        if self.inner.options.concurrent_writes {
            return self.refresh_concurrent_namespace().await;
        }
        let mut pending = self.inner.lease_gate.lock().await;
        self.renew_lease_inner(&mut pending, true).await.map(|_| ())
    }

    async fn renew_lease_inner(
        &self,
        pending: &mut PendingRenewal,
        force: bool,
    ) -> Result<Arc<WriterLease>> {
        // A cancelled release leaves the token for a shutdown retry.
        // It no longer grants permission to extend the lease.
        if self.inner.state.locked_reads.load(Ordering::Acquire) && self.lock_state()?.closed {
            return Err(FsError::new(ErrorCode::Ebadf).with_message("filesystem is closed"));
        }
        let mut current = self
            .current_lease()
            .ok_or_else(|| FsError::new(ErrorCode::Ebadf).with_message("writer lease released"))?;
        // A provider renewal is a serialized metadata transaction. Avoid
        // paying that round trip for every read and optimistic block
        // operation while the cached lease still has a conservative safety
        // window. Publication still carries the provider-enforced owner,
        // fence and expiry predicates, so a clock-skewed or fenced lease
        // fails closed at the durable boundary.
        if !force && pending.is_none() && self.lease_is_cached() {
            return Ok(current);
        }
        loop {
            let resuming = pending.is_some();
            let started = RenewalStart::now();
            let renewal = pending.get_or_insert_with(|| {
                // Only the slow path needs an owned future. The provider
                // and token must outlive the caller, without the future
                // holding an owning reference back to this filesystem.
                let metadata = Arc::clone(&self.inner.metadata);
                let lease = Arc::clone(&current);
                let ttl = self.inner.options.lease_ttl;
                let inner = Arc::downgrade(&self.inner);
                Box::pin(async move {
                    match metadata.renew_writer(&lease, ttl).await {
                        Ok(renewed) => Ok(renewed),
                        Err(error) if error.code == ErrorCode::Estale => {
                            // Keep the larger recovery state out of the
                            // ordinary renewal allocation.
                            Box::pin(Self::reacquire_expired_lease(
                                &metadata,
                                inner,
                                lease.fence,
                                ttl,
                            ))
                            .await
                        }
                        Err(error) => Err(with_context(error, "lease-renew", None)),
                    }
                })
            });
            let result = renewal.await;
            *pending = None;
            let renewed = result.map_err(|error| self.fail_closed(error))?;
            if !resuming {
                return Ok(self.confirm_lease(renewed, started));
            }
            // A reply left by a cancelled caller could already be stale.
            // Carry its exact expiry into a fresh validation. Never extend
            // read trust or authorize a publication from that reply.
            current = Arc::new(renewed);
            self.inner.lease.store(Some(Arc::clone(&current)));
        }
    }

    /// Recover only an expired lease that no other writer has fenced past.
    /// The provider's revision and fencing token are the recovery boundary:
    /// if either changed, this instance cannot safely continue using its
    /// in-memory namespace and is failed closed.
    async fn reacquire_expired_lease(
        metadata: &M,
        inner: std::sync::Weak<ChunkedInner<M, B>>,
        previous_fence: u64,
        ttl: Duration,
    ) -> Result<WriterLease> {
        // The gate owns this future if the caller is cancelled. Only take
        // strong references for synchronous access to local state.
        let filesystem = || {
            inner
                .upgrade()
                .map(|inner| Self { inner })
                .ok_or_else(|| FsError::new(ErrorCode::Ebadf).with_message("filesystem is closed"))
        };
        let owner = filesystem()?.inner.options.owner.clone();
        let acquired = match metadata.acquire_writer(&owner, ttl).await {
            Ok(acquired) => acquired,
            Err(error) => {
                let error = if error.code == ErrorCode::Eagain {
                    FsError::new(ErrorCode::Estale)
                        .with_syscall("lease-acquire")
                        .with_message(error.to_string())
                } else {
                    with_context(error, "lease-acquire", None)
                };
                return Err(error);
            }
        };

        let fence_decision = classify_reacquired_fence(previous_fence, acquired.fence);
        if fence_decision == ReacquiredFence::Overflow {
            let _ = metadata.release_writer(&acquired).await;
            return Err(FsError::new(ErrorCode::Eoverflow)
                .with_syscall("lease-acquire")
                .with_message("writer lease fence overflow"));
        }
        if fence_decision != ReacquiredFence::Next || acquired.owner != owner {
            let _ = metadata.release_writer(&acquired).await;
            return Err(FsError::new(ErrorCode::Estale)
                .with_syscall("lease-acquire")
                .with_message("writer lease was fenced by another owner"));
        }

        let loaded = match metadata.load().await {
            Ok(loaded) => loaded,
            Err(error) => {
                let _ = metadata.release_writer(&acquired).await;
                return Err(with_context(error, "metadata-load", None));
            }
        };
        if let Err(error) = loaded.validate() {
            let _ = metadata.release_writer(&acquired).await;
            return Err(with_context(error, "metadata-validate", None));
        }
        let state_result = filesystem().and_then(|fs| {
            let state = fs.lock_state()?;
            if let Some(error) = &state.failure {
                Err(error.clone())
            } else if state.closed {
                Err(FsError::new(ErrorCode::Ebadf)
                    .with_syscall("lease-acquire")
                    .with_message("filesystem is closed"))
            } else {
                Ok(state.persisted_revision)
            }
        });
        let local_revision = match state_result {
            Ok(revision) => revision,
            Err(error) => {
                let _ = metadata.release_writer(&acquired).await;
                return Err(error);
            }
        };
        if loaded.revision != local_revision {
            let _ = metadata.release_writer(&acquired).await;
            return Err(FsError::new(ErrorCode::Eagain)
                .with_syscall("lease-acquire")
                .with_message("metadata changed while the writer lease was expired"));
        }
        Ok(acquired)
    }

    async fn ensure_operation_lease(&self) -> Result<()> {
        if self.inner.options.delegated && self.inner.delegation_draining.load(Ordering::SeqCst) {
            return Err(
                FsError::new(ErrorCode::Ebusy).with_message("directory checkin is draining")
            );
        }
        if self.inner.options.concurrent_writes {
            return self.refresh_concurrent_namespace().await;
        }
        // The volatile workspace may stage edits while a checkpoint holds
        // the exact writer token for publication. Staging uses the last
        // confirmed trust window and sends no metadata to the provider.
        if self.inner.options.writeback
            && self.lease_is_cached()
            && self.live_checkpoint_store().is_some()
        {
            return self.check_download_runtime();
        }
        self.renew_lease().await.map(|_| ())
    }

    async fn flush_mutation_blocks(&self) -> Result<()> {
        if self.inner.options.writeback || self.inner.blocks.put_includes_flush_barrier() {
            return Ok(());
        }
        self.inner.blocks.flush().await
    }

    async fn publish_namespace(
        &self,
        expected_revision: u64,
        namespace: Namespace,
        blocks_flushed: bool,
    ) -> Result<u64> {
        self.publish_with_removals(expected_revision, namespace, blocks_flushed, &NO_REMOVALS)
            .await
    }

    async fn publish_with_removals(
        &self,
        expected_revision: u64,
        namespace: Namespace,
        blocks_flushed: bool,
        removed: &RemovedNodes,
    ) -> Result<u64> {
        if !self.inner.options.writeback {
            // Handle creation and other namespace changes also reach this
            // path without a preceding mutation batch. Avoid queuing behind
            // unrelated writes when every acknowledged put is already safe
            // to publish. A writeback drain calls the durable path directly.
            let blocks_flushed = blocks_flushed || self.inner.blocks.put_includes_flush_barrier();
            return self
                .publish_namespace_durable(expected_revision, namespace, blocks_flushed, removed)
                .await;
        }
        if let Some(writeback) = self.inner.blocks.namespace_writeback() {
            let persisted = {
                let state = self.lock_state()?;
                if let Some(error) = &state.failure {
                    return Err(error.clone());
                }
                if state.closed {
                    return Err(FsError::new(ErrorCode::Ebadf));
                }
                if expected_revision != state.revision {
                    return Err(FsError::new(ErrorCode::Eagain));
                }
                if expected_revision == u64::MAX {
                    return Err(FsError::new(ErrorCode::Eoverflow));
                }
                state.persisted_revision
            };
            // No state lock across I/O. The operation gate serializes edits.
            // A cancelled local commit can be as ambiguous as a remote one.
            let mut guard = PublicationGuard::new(&self.inner.state);
            writeback
                .stage(persisted, &namespace)
                .await
                .map_err(|error| self.fail_closed(error))?;
            guard.disarm();
        }
        let mut state = self.lock_state()?;
        if let Some(error) = &state.failure {
            return Err(error.clone());
        }
        if state.closed {
            return Err(FsError::new(ErrorCode::Ebadf));
        }
        if expected_revision != state.revision {
            return Err(FsError::new(ErrorCode::Eagain));
        }
        let generation = state.revision.checked_add(1).ok_or_else(|| {
            FsError::new(ErrorCode::Eio).with_message("local namespace generation overflow")
        })?;
        removed.retain_open(&mut state, &namespace);
        state.namespace = Arc::new(namespace);
        state.revision = generation;
        state.pending_namespace = true;
        state.settle_published_atimes();
        Ok(generation)
    }

    async fn drain_writeback(&self) -> Result<bool> {
        if !self.inner.options.writeback {
            return Ok(false);
        }
        let (namespace, generation) = self.snapshot()?;
        let (persisted, pending_atime) = {
            let state = self.lock_state()?;
            let pending_atime = state.has_pending_atime();
            if !state.pending_namespace && !pending_atime {
                return Ok(false);
            }
            (state.persisted_revision, pending_atime)
        };
        // Arm before block I/O: canceling a required barrier makes this owner unusable.
        let mut barrier = PublicationGuard::new(&self.inner.state);
        let staged = if let Some(writeback) = self.inner.blocks.namespace_writeback() {
            // Every acknowledged edit is already staged. Only access times
            // coalesced since that edit can change the candidate here.
            if pending_atime {
                writeback
                    .stage(persisted, &namespace)
                    .await
                    .map_err(|error| self.fail_closed(error))?;
            }
            Some((writeback, namespace.clone()))
        } else {
            None
        };
        // After the payload barrier, the provider checks the exact writer
        // inside its atomic metadata publication. A separate renewal is
        // needed if the local window expired during the drain.
        self.publish_namespace_durable(persisted, namespace, false, &NO_REMOVALS)
            .await
            .map_err(|error| self.fail_closed(error))?;
        if let Some((writeback, namespace)) = staged {
            writeback
                .retire(persisted, &namespace)
                .await
                .map_err(|error| self.fail_closed(error))?;
        }
        let mut state = self.lock_state()?;
        state.revision = generation;
        state.pending_namespace = false;
        barrier.disarm();
        Ok(true)
    }

    async fn publish_namespace_durable(
        &self,
        expected_revision: u64,
        namespace: Namespace,
        blocks_flushed: bool,
        removed: &RemovedNodes,
    ) -> Result<u64> {
        if self.inner.options.inode_updates {
            return self
                .publish_inode_structure(expected_revision, namespace, blocks_flushed)
                .await;
        }
        if self.inner.options.delegated {
            let grant = self
                .local_grant()?
                .ok_or_else(|| FsError::new(ErrorCode::Eacces).with_message("checkout required"))?;
            let mut authority = self
                .inner
                .metadata
                .delegation_state()
                .await?
                .ok_or_else(|| self.fail_closed(FsError::new(ErrorCode::Estale)))?;
            if authority
                .grants
                .get(&grant.token.root)
                .is_none_or(|actual| actual.token != grant.token)
            {
                return Err(self.fail_closed(FsError::new(ErrorCode::Estale)));
            }
            // Orphan provenance changes with publication revision. Verify that the
            // authority fetched above still corresponds to this candidate's revision,
            // including publications by disjoint owners not yet loaded locally.
            if let Some(latest) = self
                .inner
                .metadata
                .load_if_changed(expected_revision)
                .await?
            {
                latest.validate()?;
                if latest.revision != expected_revision {
                    return Err(FsError::new(ErrorCode::Eagain));
                }
            }
            let (old, local_revision) = self.snapshot()?;
            if local_revision != expected_revision {
                // A concurrent discovery refresh advanced local state while immutable I/O was pending.
                // Rebase the operation rather than classify a stale candidate as an outside edit.
                return Err(FsError::new(ErrorCode::Eagain));
            }
            // Refuse invalid driver deltas before publication; the provider repeats this check atomically.
            authority
                .authorize_publish(&old, &namespace, &grant.token)
                .map_err(|error| {
                    mount_rs_core::diagnostics::trace_failure(
                        "chunked",
                        "delegated_delta_denied",
                        &error,
                    );
                    FsError::new(ErrorCode::Eacces)
                        .with_message(format!("delegated namespace change denied: {error}"))
                })?;
        }
        let mut trace = RequestTrace::new("chunked", "publish_namespace");
        trace.stage(
            "publication",
            format_args!(
                "expected_revision={expected_revision} concurrent={} blocks_flushed={blocks_flushed}",
                self.inner.options.concurrent_writes
            ),
        );
        let mut flush_during_publish = false;
        if !blocks_flushed {
            trace.stage("block_flush_start", format_args!(""));
            if self.inner.options.writeback
                && !self.inner.options.concurrent_writes
                && !self.inner.options.delegated
                && let Some(writeback) = self.inner.blocks.namespace_writeback()
            {
                flush_during_publish = writeback
                    .drain_for_publish(self.inner.metadata.as_ref())
                    .await
                    .map_err(|error| with_context(error, "block-flush", None))?;
            }
            let result = if flush_during_publish {
                trace.stage("block_flush_in_publish", format_args!(""));
                Ok(())
            } else {
                self.inner.blocks.flush().await
            };
            trace.stage(
                "block_flush_end",
                format_args!(
                    "outcome={}",
                    result
                        .as_ref()
                        .map_or_else(|error| error.code.as_str(), |_| "ok")
                ),
            );
            result.map_err(|error| with_context(error, "block-flush", None))?;
        }
        if self.inner.options.concurrent_writes {
            let backing = self.inner.concurrent_backing.ok_or_else(|| {
                self.fail_closed(
                    FsError::new(ErrorCode::Eio)
                        .with_syscall("publish bound concurrent metadata")
                        .with_message("concurrent backing ID is missing from runtime state"),
                )
            })?;
            trace.stage(
                "backing_verify_start",
                format_args!("expected_revision={expected_revision}"),
            );
            let result = self.inner.blocks.verify_concurrent_backing(backing).await;
            trace.stage(
                "backing_verify_end",
                format_args!(
                    "expected_revision={expected_revision} outcome={}",
                    result
                        .as_ref()
                        .map_or_else(|error| error.code.as_str(), |_| "ok")
                ),
            );
            result
                .map_err(|error| self.fail_closed(with_context(error, "backing-verify", None)))?;
            let mut publication = PublicationGuard::new(&self.inner.state);
            trace.stage(
                "cas_start",
                format_args!("expected_revision={expected_revision}"),
            );
            let result = if self.inner.options.delegated {
                let grant = self.local_grant()?.ok_or_else(|| {
                    FsError::new(ErrorCode::Eacces).with_message("checkout required")
                })?;
                self.inner
                    .metadata
                    .publish_delegated(
                        &DelegatedPublish {
                            backing,
                            token: grant.token,
                            expected_revision,
                        },
                        namespace.clone(),
                    )
                    .await
            } else {
                self.inner
                    .metadata
                    .publish_bound_if_revision(backing, expected_revision, namespace.clone())
                    .await
            };
            trace.stage(
                "cas_end",
                format_args!(
                    "expected_revision={expected_revision} outcome={} revision={:?}",
                    result
                        .as_ref()
                        .map_or_else(|error| error.code.as_str(), |_| "ok"),
                    result.as_ref().ok()
                ),
            );
            let revision = match result {
                Ok(revision) => revision,
                Err(error) if error.code == ErrorCode::Eagain => {
                    profile::add(Event::PublishConflict, 0);
                    // This is a known non-commit. The caller may reload and
                    // reconstruct its original operation; local state stays
                    // unchanged until a successful acknowledgement.
                    publication.disarm();
                    return Err(with_context(error, "metadata-publish", None));
                }
                Err(error) => {
                    return Err(self.fail_closed(with_context(error, "metadata-publish", None)));
                }
            };
            if !self.inner.metadata.publish_includes_flush_barrier()
                && let Err(error) = self.inner.metadata.flush().await
            {
                return Err(self.fail_closed(with_context(error, "metadata-flush", None)));
            }
            let mut state = self.lock_state()?;
            if state.closed {
                drop(state);
                return Err(self.fail_closed(
                    FsError::new(ErrorCode::Ebadf)
                        .with_message("filesystem closed during concurrent publication"),
                ));
            }
            if revision > state.revision {
                // Only a successful CAS may move detached local nodes into
                // private handle state. A retryable conflict has no local
                // orphan side effect.
                retain_open_detached(&mut state, &namespace);
                state.namespace = Arc::new(namespace);
                state.revision = revision;
                state.persisted_revision = revision;
                state.settle_published_atimes();
            }
            publication.disarm();
            drop(state);
            trace.finish(format_args!("revision={revision}"));
            return Ok(revision);
        }
        // The provider compares the exact token, expiry included. Hold the
        // lease gate from validation through commit so the idle-owner
        // heartbeat cannot renew (and so replace) the token in between, which
        // would fail a healthy owner closed with a stale fence.
        let mut pending = self.inner.lease_gate.lock().await;
        let lease = self.renew_for_publication(&mut pending).await?;
        let mut publication = PublicationGuard::new(&self.inner.state);
        let revision = self
            .publish_exclusive_metadata(
                expected_revision,
                &lease,
                namespace.clone(),
                flush_during_publish,
            )
            .await?;
        // Allocate the new snapshot and free the replaced one outside the
        // state lock: both are proportional to the volume, and lock-free
        // readers share this mutex.
        let next = Arc::new(namespace);
        let mut state = self.lock_state()?;
        // Opens do not take the operation gate, so one may have landed
        // between this mutation's preparation and now: keep what it holds.
        removed.retain_open(&mut state, &next);
        let previous = std::mem::replace(&mut state.namespace, next);
        if !self.inner.options.writeback {
            state.revision = revision;
        }
        state.persisted_revision = revision;
        state.settle_published_atimes();
        publication.disarm();
        drop(state);
        drop(previous);
        trace.finish(format_args!("revision={revision}"));
        Ok(revision)
    }

    async fn renew_for_publication(
        &self,
        pending: &mut PendingRenewal,
    ) -> Result<Arc<WriterLease>> {
        // Heartbeat owners using an atomic, durable, fenced provider can
        // validate in the publication transaction itself. Avoid a second
        // FULL transaction on every writeback sync. All other writeback
        // providers retain their explicit post-drain lease check.
        let force = self.inner.options.writeback
            && (self.inner.options.read_lease_cache_window.is_zero()
                || !self.inner.metadata.publish_includes_flush_barrier()
                || self.inner.metadata.fenced_flush().is_none());
        self.renew_lease_inner(pending, force).await
    }

    async fn publish_exclusive_metadata(
        &self,
        expected_revision: u64,
        lease: &WriterLease,
        namespace: Namespace,
        flush_blocks: bool,
    ) -> Result<u64> {
        let metadata = &self.inner.metadata;
        let result = if flush_blocks {
            metadata
                .publish_with_block_flush(expected_revision, lease, namespace)
                .await
        } else {
            metadata.publish(expected_revision, lease, namespace).await
        };
        let revision = result
            .map_err(|error| self.fail_closed(with_context(error, "metadata-publish", None)))?;
        if !self.inner.metadata.publish_includes_flush_barrier()
            && let Err(error) = self.inner.metadata.flush().await
        {
            return Err(self.fail_closed(with_context(error, "metadata-flush", None)));
        }
        Ok(revision)
    }

    /// Publish coalesced read-atime changes while the caller owns the
    /// operation gate. Ordinary mutation paths call `snapshot`, so pending
    /// values are included in any later namespace publication too.
    async fn flush_pending_atime(&self) -> Result<()> {
        if self.inner.options.concurrent_writes {
            return Ok(());
        }
        let has_pending = self.lock_state()?.has_pending_atime();
        if !has_pending {
            return Ok(());
        }
        self.ensure_operation_lease().await?;
        let (namespace, revision) = self.snapshot()?;
        self.publish_namespace(revision, namespace, false)
            .await
            .map(|_| ())
    }

    async fn submit_whole_file_mutation(
        &self,
        mutation: WholeFileMutation,
    ) -> Result<WholeFileReply> {
        let (reply, response) = tokio::sync::oneshot::channel();
        let committed = Arc::new(AtomicBool::new(false));
        let mut acknowledgement =
            MutationAcknowledgementGuard::new(&self.inner.state, Arc::clone(&committed));
        self.enqueue_mutation(MutationRequest::WholeFile {
            mutation: Box::new(mutation),
            retry_busy: self.inner.options.concurrent_writes,
            reply,
            committed,
        })
        .await;
        let result = response
            .await
            .map_err(|_| FsError::new(ErrorCode::Eio).with_message("mutation batch stopped"))??;
        acknowledgement.disarm();
        Ok(result)
    }

    async fn submit_edit(
        &self,
        edit: impl FnOnce(
            tokio::sync::oneshot::Sender<Result<MutationResult>>,
            Arc<AtomicBool>,
        ) -> MutationRequest,
    ) -> Result<MutationResult> {
        let (reply, response) = tokio::sync::oneshot::channel();
        let committed = Arc::new(AtomicBool::new(false));
        let mut acknowledgement =
            MutationAcknowledgementGuard::new(&self.inner.state, Arc::clone(&committed));
        self.enqueue_mutation(edit(reply, committed)).await;
        let result = response
            .await
            .map_err(|_| FsError::new(ErrorCode::Eio).with_message("mutation batch stopped"))??;
        acknowledgement.disarm();
        Ok(result)
    }

    async fn submit_unlink_mutation(&self, path: String) -> Result<()> {
        match self
            .submit_edit(|reply, committed| MutationRequest::Unlink {
                path,
                reply,
                committed,
            })
            .await?
        {
            MutationResult::Unit => Ok(()),
            MutationResult::RetryWrite | MutationResult::WholeFile(_) => {
                Err(FsError::new(ErrorCode::Eio)
                    .with_syscall("unlink")
                    .with_message("mutation batch returned the wrong result type"))
            }
        }
    }

    fn begin_mutation_preparation(&self) -> MutationPreparationGuard {
        self.inner
            .preparing_mutations
            .fetch_add(1, Ordering::AcqRel);
        MutationPreparationGuard {
            active: true,
            counter: Arc::clone(&self.inner.preparing_mutations),
        }
    }

    async fn enqueue_mutation(&self, request: MutationRequest) {
        match self.inner.mutations.push(request) {
            Ok(true) => self.run_mutation_batches(false).await,
            Ok(false) => {}
            Err(request @ MutationRequest::WriteAt { .. }) => {
                // No publication was attempted. Do not turn a saturated
                // queue into an application-visible failure on a handle.
                mutation_reply(request, Ok(MutationResult::RetryWrite));
            }
            Err(request) => {
                // Return the original layout on a full queue as well.
                mutation_reply(
                    request,
                    Err(FsError::new(ErrorCode::Eagain)
                        .with_message("mutation queue is at capacity")),
                );
            }
        }
    }

    /// The runner role, already claimed, carried on by a task of its own.
    fn detached_mutation_runner(self) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        let mut handoff = MutationHandoff(Some(self));
        Box::pin(async move {
            let fs = handoff.0.take().expect("mutation runner handed off once");
            fs.run_mutation_batches(true).await
        })
    }

    /// A rename or whole-file replay can race a batch just as another batch
    /// can. Take the same turn before the operation gate and the fresh load.
    /// A stalled peer must not prevent another coordinator from trying its
    /// own revision CAS. Admission never replaces the provider's checks.
    async fn namespace_turn(&self) -> Option<AsyncGateGuard<'_>> {
        self.inner.publication_turn.as_ref()?.namespace_turn().await
    }

    async fn run_mutation_batches(&self, detached: bool) {
        let mut runner = MutationRunnerGuard::new(&self.inner.mutations);
        let mut served = false;
        loop {
            // The first batch answered the request that made this caller the
            // runner. Under steady load the queue never empties, and a caller
            // that kept the role would never return to its own operation: pass
            // the role, still claimed, to a task instead. Without a runtime
            // there is nowhere to pass it, so the caller keeps draining.
            if served
                && !detached
                && !self.inner.mutations.pending.is_empty()
                && let Ok(runtime) = tokio::runtime::Handle::try_current()
            {
                runner.finish();
                runtime.spawn(self.clone().detached_mutation_runner());
                return;
            }
            // Nothing arrived while the batch ran: leave without spending
            // another gathering window on an empty queue.
            if served && self.inner.mutations.pending.is_empty() && !self.inner.mutations.release()
            {
                runner.finish();
                return;
            }
            // Let other operations finish their immutable block work and
            // enqueue their prepared metadata mutations before this runner
            // snapshots the namespace. The bounded adaptive window improves
            // coalescing for remote providers without turning publication
            // into a timer or changing the fenced revision/CAS boundary.
            let mut previous_pending = 0;
            let mut idle_rounds = 0;
            for round in 0..MUTATION_BATCH_MAX_YIELD_ROUNDS {
                cooperative_yield().await;
                let pending = self.inner.mutations.len.load(Ordering::Acquire);
                if pending >= MUTATION_BATCH_REQUEST_TARGET {
                    break;
                }
                if pending == previous_pending {
                    idle_rounds += 1;
                } else {
                    idle_rounds = 0;
                }
                previous_pending = pending;
                if round + 1 >= MUTATION_BATCH_INITIAL_YIELD_ROUNDS
                    && idle_rounds >= MUTATION_BATCH_IDLE_YIELD_ROUNDS
                    && self.inner.preparing_mutations.load(Ordering::Acquire) == 0
                {
                    break;
                }
            }

            let turn = self.namespace_turn().await;
            let batch = self.inner.mutations.drain();
            // Most drives have a single client. Reserve just that one
            // slot, or the current batch's upper bound under contention.
            let mut requests = Vec::with_capacity(batch.size_hint().1.unwrap_or(0));
            requests.extend(batch);
            if requests.is_empty() {
                if self.inner.mutations.release() {
                    continue;
                }
                runner.finish();
                return;
            }
            // Only the owner can extend its stall timer. A bypassing peer
            // must never keep other writers waiting for a stuck owner.
            let owner = turn.as_ref().and(self.inner.publication_turn.as_deref());
            self.apply_mutation_batch(requests, owner).await;
            served = true;
        }
    }

    async fn apply_mutation_batch(
        &self,
        mut requests: Vec<MutationRequest>,
        owner: Option<&PublicationGate>,
    ) {
        let mut trace = RequestTrace::new("chunked", "apply_batch");
        let gate_profile = Span::new(Event::GateWait);
        let _gate = self.inner.gate.lock().await;
        drop(gate_profile);
        let attempts = if self.inner.options.concurrent_writes {
            MAX_CONCURRENT_CAS_RETRIES
        } else {
            1
        };
        for attempt in 0..attempts {
            let prepared = self
                .ensure_operation_lease()
                .await
                .and_then(|_| self.batch_snapshot());
            let (mut namespace, revision, atimes) = match prepared {
                Ok(snapshot) => snapshot,
                Err(error) => {
                    for request in requests {
                        mutation_reply(request, Err(error.clone()));
                    }
                    return;
                }
            };
            // Refresh and publication are separate provider round trips.
            // Completing a refresh (including after a known CAS conflict)
            // is progress even if the full batch takes several intervals.
            if let Some(owner) = owner {
                owner.progress.fetch_add(1, Ordering::Relaxed);
            }
            let mut changed = false;
            let mut responses = Vec::with_capacity(requests.len());
            let mut removed = RemovedNodes::default();

            let shared_batch = requests.len() > 1;
            for request in &mut requests {
                if request.cancelled() {
                    responses.push(None);
                    continue;
                }
                let result = match request {
                    MutationRequest::WriteAt { mutation, .. } => {
                        debug_assert!(
                            !self.inner.options.delegated && !self.inner.options.writeback
                        );
                        mutation.apply(&mut namespace, self.inner.options.concurrent_writes)
                    }
                    MutationRequest::WholeFile { mutation, .. } => apply_whole_file_mutation(
                        &mut namespace,
                        revision,
                        mutation,
                        &self.inner.options,
                    )
                    .map(MutationResult::WholeFile),
                    MutationRequest::Unlink { path, .. } => {
                        // A failed unlink can leave a half-detached inode.
                        // Only a batch needs a copy to protect its other
                        // requests. A lone failure discards the snapshot.
                        let mut copy = shared_batch.then(|| namespace.clone());
                        let candidate = copy.as_mut().unwrap_or(&mut namespace);
                        apply_unlink_mutation(self, candidate, path, &mut removed).map(|()| {
                            if let Some(next) = copy {
                                namespace = next;
                            }
                            MutationResult::Unit
                        })
                    }
                };
                changed |= result.as_ref().is_ok_and(MutationResult::committed);
                responses.push(Some(result));
            }

            trace.stage("applied", format_args!("requests={}", requests.len()));
            if changed {
                // Replacements and unlinks neither test nor set access
                // times. Merge them now so we never copy an old block
                // list just to change a timestamp on a discarded leaf.
                // Open unlinked files get their times at the swap.
                atimes.apply(&mut namespace);
                match self
                    .publish_with_removals(revision, namespace, true, &removed)
                    .await
                {
                    Ok(_) => {}
                    Err(error)
                        if self.inner.options.concurrent_writes
                            && error.code == ErrorCode::Eagain
                            && attempt + 1 < attempts =>
                    {
                        // The provider confirmed no commit. Replay every
                        // request against a fresh revision before replying;
                        // only an acknowledged batch may report success.
                        concurrent_cas_backoff(attempt, &self.inner.options.owner).await;
                        continue;
                    }
                    Err(error) => {
                        for request in requests {
                            mutation_reply(request, Err(error.clone()));
                        }
                        return;
                    }
                }
            }
            trace.finish(format_args!("requests={}", requests.len()));
            for (request, response) in requests.into_iter().zip(responses) {
                if let Some(response) = response {
                    let committed = response.as_ref().is_ok_and(MutationResult::committed);
                    if committed {
                        request.mark_committed();
                    }
                    if !mutation_reply(request, response) && committed {
                        let _ = self.fail_closed(
                            FsError::new(ErrorCode::Eio)
                                .with_syscall("mutation-batch")
                                .with_message(
                                    "committed mutation response was canceled before acknowledgement",
                                ),
                        );
                    }
                }
            }
            return;
        }
    }

    async fn mutate<F, R>(&self, mut operation: F) -> Result<R>
    where
        F: FnMut(&mut Namespace) -> Result<R>,
    {
        self.mutate_with_removals(|namespace, _| operation(namespace))
            .await
    }

    async fn mutate_with_removals<F, R>(&self, mut operation: F) -> Result<R>
    where
        F: FnMut(&mut Namespace, &mut RemovedNodes) -> Result<R>,
    {
        let mut trace = RequestTrace::new("chunked", "mutate");
        trace.stage("gate_wait", format_args!(""));
        let gate_profile = Span::new(Event::GateWait);
        let _turn = self.namespace_turn().await;
        let _gate = self.inner.gate.lock().await;
        drop(gate_profile);
        trace.stage("gate_acquired", format_args!(""));
        let attempts = if self.inner.options.concurrent_writes {
            MAX_CONCURRENT_CAS_RETRIES
        } else {
            1
        };
        for attempt in 0..attempts {
            trace.stage("metadata_load_start", format_args!("attempt={attempt}"));
            let loaded = self.ensure_operation_lease().await;
            trace.stage(
                "metadata_load_end",
                format_args!(
                    "attempt={attempt} outcome={}",
                    loaded
                        .as_ref()
                        .map_or_else(|error| error.code.as_str(), |_| "ok")
                ),
            );
            loaded?;
            let (mut namespace, revision) = self.snapshot()?;
            let mut removed = RemovedNodes::default();
            let result = operation(&mut namespace, &mut removed)?;
            trace.stage(
                "publish_start",
                format_args!("attempt={attempt} expected_revision={revision}"),
            );
            match self
                .publish_with_removals(revision, namespace, false, &removed)
                .await
            {
                Ok(next_revision) => {
                    trace.finish(format_args!("attempt={attempt} revision={next_revision}"));
                    return Ok(result);
                }
                Err(error)
                    if self.inner.options.concurrent_writes
                        && error.code == ErrorCode::Eagain
                        && attempt + 1 < attempts =>
                {
                    trace.stage(
                        "cas_backoff",
                        format_args!("attempt={attempt} expected_revision={revision}"),
                    );
                    concurrent_cas_backoff(attempt, &self.inner.options.owner).await;
                }
                Err(error) => {
                    trace.finish(format_args!(
                        "attempt={attempt} error={}",
                        error.code.as_str()
                    ));
                    return Err(error);
                }
            }
        }
        Err(FsError::new(ErrorCode::Eagain)
            .with_syscall("publish concurrent metadata")
            .with_message("another writer repeatedly changed the namespace"))
    }

    async fn read_at(
        &self,
        inode: InodeId,
        path: &str,
        buffer: &mut [u8],
        position: u64,
        version: Option<&NodeSnapshot>,
    ) -> Result<usize> {
        let _lifecycle = self.inner.lifecycle.read().await;
        if self.lock_free_reads() {
            return self
                .read_at_exclusive(inode, path, buffer, position, version)
                .await;
        }
        // Both shared ownership modes refresh around block I/O.
        // Neither records access times. Keep the refreshed namespace
        // alive until the second check, or pin just the chosen version
        // for a download, delegated read or selected inode.
        debug_assert!(self.inner.options.concurrent_writes);
        let (layout, size) = {
            let queued = std::time::Instant::now();
            let gate_profile = Span::new(Event::GateWait);
            let _gate = self.inner.gate.lock().await;
            drop(gate_profile);
            self.refresh_handle(inode, queued).await?;
            let pinned = |node: NodeSnapshot| -> Result<_> {
                file_layout(&node, "read", path)?;
                let size = node.stats.size;
                Ok((ReadLayoutSnapshot::Pinned(node), size))
            };
            if let Some(version) = version {
                self.check_download_runtime()?;
                pinned(version.clone())?
            } else if self.inner.options.inode_updates {
                let state = self.lock_state()?;
                let node = state
                    .orphans
                    .get(&inode)
                    .map(|node| node.leaf.clone())
                    .or_else(|| state.selected_inodes.get(&inode).cloned())
                    .ok_or_else(|| error_with_path(ErrorCode::Estale, "read", path))?;
                pinned(node)?
            } else if self.inner.options.delegated {
                let (namespace, _) = self.locked_read_view()?;
                pinned(self.handle_contents(&namespace, inode, "read", path)?.0)?
            } else {
                let state = self.lock_state()?;
                if let Some(error) = &state.failure {
                    return Err(error.clone());
                }
                if state.closed {
                    return Err(FsError::new(ErrorCode::Ebadf).with_message("filesystem is closed"));
                }
                let (layout, _, size) = state.read_layout(inode, path)?;
                (layout, size)
            }
        };
        let count = buffer
            .len()
            .min(usize::try_from(size.saturating_sub(position)).unwrap_or(usize::MAX));
        if count > 0 {
            read_layout_into(
                &self.inner.blocks,
                layout.layout()?,
                size,
                position,
                &mut buffer[..count],
                path,
                "read",
            )
            .await?;
        }
        let queued = std::time::Instant::now();
        let gate_profile = Span::new(Event::GateWait);
        let _gate = self.inner.gate.lock().await;
        drop(gate_profile);
        self.refresh_handle(inode, queued).await?;
        if version.is_some() {
            self.check_download_runtime()?;
        }
        Ok(count)
    }

    /// Exclusive-owner read. The committed namespace is shared, not copied,
    /// and neither the operation gate nor a provider round trip is taken
    /// while the cached lease is valid, so reads overlap each other and any
    /// in-flight publication. The lease is still checked on both sides of
    /// block I/O.
    async fn read_at_exclusive(
        &self,
        inode: InodeId,
        path: &str,
        buffer: &mut [u8],
        position: u64,
        version: Option<&NodeSnapshot>,
    ) -> Result<usize> {
        self.read_lease(false).await?;
        let shared = if let Some(version) = version {
            self.check_download_runtime()?;
            Some((
                ReadLayoutSnapshot::Pinned(version.clone()),
                false,
                version.stats.size,
            ))
        } else {
            self.inner.state.published().and_then(|namespace| {
                let size = match namespace.nodes.get(&inode) {
                    Some(node) if matches!(node.data, NodeData::File(_)) => node.stats.size,
                    // Orphans and non-files are classified under the mutex.
                    _ => return None,
                };
                Some((
                    ReadLayoutSnapshot::SharedNamespace {
                        namespace: NamespaceRef::Published(namespace),
                        inode,
                    },
                    false,
                    size,
                ))
            })
        };
        let (layout, orphan, size) = if let Some(shared) = shared {
            shared
        } else {
            let state = self.lock_state()?;
            if let Some(error) = &state.failure {
                return Err(error.clone());
            }
            if state.closed {
                return Err(FsError::new(ErrorCode::Ebadf).with_message("filesystem is closed"));
            }
            state.read_layout(inode, path)?
        };
        let count = if position >= size {
            0
        } else {
            buffer
                .len()
                .min(usize::try_from(size - position).unwrap_or(usize::MAX))
        };
        if count > 0 {
            read_layout_into(
                &self.inner.blocks,
                layout.layout()?,
                size,
                position,
                &mut buffer[..count],
                path,
                "read",
            )
            .await?;
        }
        self.read_lease(false).await?;
        if version.is_some() {
            self.check_download_runtime()?;
        }
        if self.inner.options.atime_policy == AtimePolicy::NoAtime || count == 0 {
            return Ok(count);
        }
        // The access is recorded for the next publication to fold in. That
        // publication only forgets times it actually carried, so recording
        // neither waits for one in progress nor needs the state mutex.
        let original = match &layout {
            ReadLayoutSnapshot::SharedNamespace { namespace, .. } => namespace.nodes.get(&inode),
            ReadLayoutSnapshot::Pinned(version) => Some(&**version),
        };
        if let Some(original) = original
            && let Some(current) = self.inner.state.published()
            // Record the access only if the bytes returned still describe the
            // file: a concurrent rewrite owns the newer timestamps.
            && current.nodes.get(&inode).is_some_and(|node| write_base_unchanged(node, original))
            && self.inner.state.atimes.record(inode, now_ms())
        {
            return Ok(count);
        }
        let mut state = self.lock_state()?;
        if let Some(error) = &state.failure {
            return Err(error.clone());
        }
        if state.closed {
            return Err(FsError::new(ErrorCode::Ebadf).with_message("filesystem is closed"));
        }
        let Some(original) = original else {
            return Ok(count);
        };
        if !orphan
            && state
                .namespace
                .nodes
                .get(&inode)
                .is_some_and(|node| write_base_unchanged(node, original))
        {
            state.record_atime(inode, now_ms());
        } else if let Some(node) = state.orphans.get_mut(&inode)
            && write_base_unchanged(&node.leaf, original)
        {
            node.atime_ms = now_ms();
        }
        Ok(count)
    }

    async fn write_at(
        &self,
        inode: InodeId,
        path: &str,
        buffer: &[u8],
        position: u64,
        append: bool,
    ) -> Result<(usize, u64)> {
        let _writers = self.admit_reuse_writer().await;
        let _lifecycle = self.inner.lifecycle.read().await;
        if self.inner.options.inode_updates {
            return self
                .write_selected_inode(inode, path, buffer, position, append)
                .await;
        }
        let (original, orphan) = {
            let queued = std::time::Instant::now();
            let gate_profile = Span::new(Event::GateWait);
            let _gate = self.inner.gate.lock().await;
            drop(gate_profile);
            self.refresh_handle(inode, queued).await?;
            let (namespace, _) = self.read_view_at_revision()?;
            self.handle_contents(&namespace, inode, "write", path)?
        };
        let layout = file_layout(&original, "write", path)?;
        let start = if append {
            original.stats.size
        } else {
            position
        };
        let end = start
            .checked_add(buffer.len() as u64)
            .ok_or_else(|| error_with_path(ErrorCode::Efbig, "write", path))?;
        if buffer.is_empty() {
            return Ok((0, start));
        }
        let new_size = original.stats.size.max(end);

        // Block reads/writes are immutable and can safely overlap while the
        // metadata commit remains serialized below. The captured node is
        // checked again before publication so an intervening truncate,
        // replacement or unlink cannot be lost.
        let preparation = (!orphan
            && self.lock_free_reads()
            && !self.inner.options.writeback
            && self.inner.blocks.put_includes_flush_barrier())
        .then(|| self.begin_mutation_preparation());
        let new_layout = rewrite_layout(
            self.inner.blocks.as_ref(),
            layout,
            original.stats.size,
            start,
            buffer,
            new_size,
            path,
        )
        .await?;
        self.flush_mutation_blocks()
            .await
            .map_err(|error| with_context(error, "block-flush", Some(path)))?;

        // Shared writers race other coordinators even with one local caller.
        // Queue their flushed layouts so a known CAS miss can reapply the
        // batch to fresh metadata without uploading unchanged blocks again.
        let shared =
            !orphan && self.inner.options.concurrent_writes && !self.inner.options.delegated;
        if shared
            || preparation.is_some_and(|guard| {
                let others = guard.counter.load(Ordering::Acquire) > 1;
                guard.release();
                others || self.inner.mutations.running.load(Ordering::Acquire)
            })
        {
            let overwrite = (shared
                && !append
                && original.stats.size == new_size
                && fixed_chunk_size(&new_layout.chunker)?.is_some_and(|chunk| {
                    start.is_multiple_of(chunk as u64) && end.is_multiple_of(chunk as u64)
                }))
            .then_some(start..end);
            let mutation = Box::new(PreparedHandleWrite {
                overwrite,
                inode,
                original,
                layout: new_layout,
                size: new_size,
            });
            let result = Box::pin(
                self.submit_edit(|reply, committed| MutationRequest::WriteAt {
                    mutation,
                    reply,
                    committed,
                }),
            )
            .await?;
            return match result {
                MutationResult::Unit => Ok((buffer.len(), end)),
                MutationResult::RetryWrite => {
                    self.write_at_serial(inode, path, buffer, position, append)
                        .await
                }
                MutationResult::WholeFile(_) => Err(FsError::new(ErrorCode::Eio)
                    .with_syscall("write")
                    .with_message("mutation batch returned the wrong result type")),
            };
        }
        let fast_commit = {
            let gate_profile = Span::new(Event::GateWait);
            let _gate = self.inner.gate.lock().await;
            drop(gate_profile);
            self.ensure_operation_lease().await?;
            if orphan {
                let mut state = self.lock_state()?;
                match state.orphans.get_mut(&inode) {
                    Some(target) if write_base_unchanged(&target.leaf, &original) => {
                        target.replace(
                            new_layout,
                            new_size,
                            self.inner.options.concurrent_writes,
                        )?;
                        Some((buffer.len(), end))
                    }
                    _ => None,
                }
            } else {
                let (mut namespace, revision, atimes) = self.batch_snapshot()?;
                // Data must still match the version used to prepare the
                // write. Metadata can change independently while block I/O
                // is in flight, so install the new layout with current stats.
                let current = namespace
                    .nodes
                    .get(&inode)
                    .filter(|target| write_base_unchanged(target, &original));
                if let Some(target) = current {
                    let replacement = file_after_write(
                        target.stats.clone(),
                        new_layout,
                        new_size,
                        self.inner.options.concurrent_writes,
                    )?;
                    namespace.nodes.insert_snapshot(inode, replacement);
                    atimes.apply(&mut namespace);
                    match self.publish_namespace(revision, namespace, true).await {
                        Ok(_) => Some((buffer.len(), end)),
                        Err(error)
                            if self.inner.options.concurrent_writes
                                && error.code == ErrorCode::Eagain =>
                        {
                            // A known CAS loss has not published these
                            // immutable blocks. Rewrite against the winner's
                            // layout in the serialized fallback below.
                            None
                        }
                        Err(error) => return Err(error),
                    }
                } else {
                    None
                }
            }
        };
        if let Some(result) = fast_commit {
            return Ok(result);
        }

        // Preserve the existing serialized semantics for a conflicting
        // operation. The immutable blocks uploaded by the optimistic attempt
        // are intentionally left for the explicit reconciliation grace window.
        self.write_at_serial(inode, path, buffer, position, append)
            .await
    }

    async fn write_at_serial(
        &self,
        inode: InodeId,
        path: &str,
        buffer: &[u8],
        position: u64,
        append: bool,
    ) -> Result<(usize, u64)> {
        profile::add(Event::Fallback, 0);
        let gate_profile = Span::new(Event::GateWait);
        let _gate = self.inner.gate.lock().await;
        drop(gate_profile);
        let attempts = if self.inner.options.concurrent_writes {
            MAX_CONCURRENT_CAS_RETRIES
        } else {
            1
        };
        for attempt in 0..attempts {
            self.ensure_operation_lease().await?;
            let (mut namespace, revision, atimes) = self.batch_snapshot()?;
            let (node, orphan) = self.handle_contents(&namespace, inode, "write", path)?;
            let layout = file_layout(&node, "write", path)?;
            let start = if append { node.stats.size } else { position };
            let input_length = u64::try_from(buffer.len())
                .map_err(|_| error_with_path(ErrorCode::Efbig, "write", path))?;
            let end = start
                .checked_add(input_length)
                .ok_or_else(|| error_with_path(ErrorCode::Efbig, "write", path))?;
            if buffer.is_empty() {
                return Ok((0, start));
            }
            let new_size = node.stats.size.max(end);
            let new_layout = rewrite_layout(
                self.inner.blocks.as_ref(),
                layout,
                node.stats.size,
                start,
                buffer,
                new_size,
                path,
            )
            .await?;
            self.flush_mutation_blocks()
                .await
                .map_err(|error| with_context(error, "block-flush", Some(path)))?;
            if orphan {
                let mut state = self.lock_state()?;
                let target = state
                    .orphans
                    .get_mut(&inode)
                    .ok_or_else(|| error_with_path(ErrorCode::Estale, "write", path))?;
                target.replace(new_layout, new_size, self.inner.options.concurrent_writes)?;
                return Ok((buffer.len(), end));
            }
            let replacement = file_after_write(
                node.stats.clone(),
                new_layout,
                new_size,
                self.inner.options.concurrent_writes,
            )?;
            namespace.nodes.insert_snapshot(inode, replacement);
            atimes.apply(&mut namespace);
            match self.publish_namespace(revision, namespace, true).await {
                Ok(_) => return Ok((buffer.len(), end)),
                Err(error)
                    if self.inner.options.concurrent_writes
                        && error.code == ErrorCode::Eagain
                        && attempt + 1 < attempts =>
                {
                    concurrent_cas_backoff(attempt, &self.inner.options.owner).await;
                }
                Err(error) => return Err(error),
            }
        }
        Err(FsError::new(ErrorCode::Eagain)
            .with_syscall("write")
            .with_message("another writer repeatedly changed the file"))
    }

    async fn replace_owned(
        &self,
        path: &str,
        data: Vec<u8>,
        tagged: bool,
    ) -> Result<Option<String>> {
        let bytes = if !data.is_empty()
            && data.len() == data.capacity()
            && self.inner.blocks.shared_writer().is_some()
        {
            ReplacementBytes::Shared(Arc::new(data))
        } else {
            ReplacementBytes::Borrowed(&data)
        };
        self.write_file_atomic(path, bytes, tagged).await
    }

    async fn write_file_atomic(
        &self,
        path: &str,
        content: ReplacementBytes<'_>,
        tagged: bool,
    ) -> Result<Option<String>> {
        let mut once = true;
        loop {
            let mut scan = None;
            let result = self
                .try_write_file_atomic(path, &content, tagged, once.then_some(&mut scan))
                .await;
            // The attempt dropped every guard, including preparation and
            // lifecycle. Wait for a scan only after that boundary. On
            // close, scan failure or cancellation the sender goes away.
            let Some(scan) = scan else { return result };
            if scan.await.is_err() {
                return result;
            }
            once = false;
        }
    }

    async fn try_write_file_atomic(
        &self,
        path: &str,
        content: &ReplacementBytes<'_>,
        tagged: bool,
        retry: Option<&mut Option<tokio::sync::oneshot::Receiver<()>>>,
    ) -> Result<Option<String>> {
        let data = content.as_slice();
        let mut trace = RequestTrace::new("chunked", "whole_write");
        let normalized = normalize_path(path);
        let _writers = self.admit_reuse_writer().await;
        let _lifecycle = self.inner.lifecycle.read().await;
        if self.inner.options.inode_updates && self.replace_selected_file(&normalized, data).await?
        {
            trace.finish(format_args!("bytes={} selected=true", data.len()));
            return Ok(None);
        }
        let preparation = self.begin_mutation_preparation();
        // This is an optimistic, read-only preparation snapshot. The state
        // mutex keeps it coherent while the batcher's revision/CAS and
        // conflict fallback decide whether it can publish after immutable
        // block work completes. Keep it outside the global mutation gate so
        // concurrent whole-file preparations can overlap; lease renewal has
        // its own gate because it may perform a provider mutation.
        self.ensure_operation_lease().await?;
        let (chunker, original, inode, expected_revision, new_inode) = {
            // Preparation only reads: share the snapshot rather than copy a
            // namespace that the batch runner will copy again to publish.
            let (namespace, revision) = self.read_view_at_revision()?;
            let entry = walk(&namespace, &normalized, true, "open", 0)?;
            self.require_inode_authority(&namespace, entry.node.unwrap_or(entry.parent))?;
            if let Some(inode) = entry.node {
                let node = namespace
                    .nodes
                    .snapshot_node(&inode)
                    .ok_or_else(|| error_with_path(ErrorCode::Estale, "open", &entry.path))?;
                let chunker = match &node.data {
                    NodeData::File(layout) => layout.chunker.clone(),
                    NodeData::Directory { .. } => {
                        return Err(error_with_path(ErrorCode::Eisdir, "open", &entry.path));
                    }
                    NodeData::Special => {
                        return Err(error_with_path(ErrorCode::Enxio, "open", &entry.path));
                    }
                    NodeData::Symlink { .. } => {
                        return Err(error_with_path(ErrorCode::Eio, "open", &entry.path));
                    }
                };
                (chunker, Some(node), inode, revision, false)
            } else {
                let parent = namespace
                    .nodes
                    .get(&entry.parent)
                    .ok_or_else(|| error_with_path(ErrorCode::Estale, "open", &entry.path))?;
                if !matches!(parent.data, NodeData::Directory { .. }) {
                    return Err(error_with_path(ErrorCode::Enotdir, "open", &entry.path));
                }
                (
                    namespace.default_chunker.clone(),
                    None,
                    namespace.next_inode,
                    revision,
                    true,
                )
            }
        };

        let empty_layout = FileLayout {
            chunker,
            extents: Vec::new(),
        };
        trace.stage("prepared", format_args!("bytes={}", data.len()));
        let new_layout = if data.is_empty() {
            empty_layout
        } else {
            match content
                .prepare(&self.inner.blocks, empty_layout, &normalized)
                .await
            {
                Ok(layout) => layout,
                Err(error) if retry.is_some() && error.code == ErrorCode::Enospc => {
                    // No immutable blocks have escaped to the batcher yet.
                    // Enqueue without waiting while still admitted so the
                    // worker can coalesce this with its pending request.
                    if let Some(slot) = retry {
                        *slot = self.request_reuse_scan();
                    }
                    return Err(error);
                }
                Err(error) => return Err(error),
            }
        };
        trace.stage("blocks", format_args!(""));
        if !data.is_empty() {
            self.flush_mutation_blocks()
                .await
                .map_err(|error| with_context(error, "block-flush", Some(&normalized)))?;
        }

        trace.stage("flushed", format_args!(""));
        let mutation = WholeFileMutation {
            path: normalized.clone(),
            inode,
            expected_revision,
            new_inode,
            original,
            layout: new_layout,
            data_length: u64::try_from(data.len())
                .map_err(|_| error_with_path(ErrorCode::Efbig, "write", &normalized))?,
        };
        // The request is fully prepared now. Let the batch runner observe
        // other whole-file operations still doing immutable remote work, but
        // do not count this request while it waits for the shared publication
        // response; otherwise the first runner would wait on itself.
        // The batch may install several versions of one inode. Hash
        // this request's layout before handing it to the batch. Return
        // the result only after a successful publication.
        let tag = tagged.then(|| file_content_tag(&mutation.layout, mutation.data_length));
        preparation.release();
        let replay_layout = match self.submit_whole_file_mutation(mutation).await? {
            WholeFileReply::Committed => {
                trace.finish(format_args!("bytes={}", data.len()));
                return Ok(tag);
            }
            WholeFileReply::Replay(layout) => layout,
        };

        // Another publication won the optimistic race. Rebase onto the
        // winner and publish the replacement in one step, whatever the write
        // mode: truncating and rewriting through a handle would expose an
        // empty or partial file to readers, and leave one behind if the
        // process stopped between the two publications.
        let data_length = u64::try_from(data.len())
            .map_err(|_| error_with_path(ErrorCode::Efbig, "write", &normalized))?;
        trace.stage("replay", format_args!(""));
        // A changed chunker can force replacement blocks on replay.
        let committed = self
            .write_file_atomic_concurrent_replay(
                &normalized,
                Some(data),
                data_length,
                replay_layout,
            )
            .await?;
        trace.finish(format_args!("bytes={data_length} replayed=true"));
        Ok(tagged.then(|| file_content_tag(&committed, data_length)))
    }

    /// A prepared whole-file batch can lose its CAS to an unrelated writer.
    /// Rebase path/inode metadata against the winner's namespace while reusing
    /// the already-flushed immutable layout. Reprepare blocks only if the
    /// path's chunker changed. The full replacement remains one publication;
    /// truncate followed by byte writes would expose partial revisions.
    ///
    /// Without `data` (a streamed write, whose bytes are gone) a changed
    /// chunker cannot be reprepared and the write fails with `EAGAIN`.
    async fn write_file_atomic_concurrent_replay(
        &self,
        path: &str,
        data: Option<&[u8]>,
        data_length: u64,
        mut prepared_layout: FileLayout,
    ) -> Result<FileLayout> {
        let gate_profile = Span::new(Event::GateWait);
        let _turn = self.namespace_turn().await;
        let _gate = self.inner.gate.lock().await;
        drop(gate_profile);
        for attempt in 0..MAX_CONCURRENT_CAS_RETRIES {
            self.ensure_operation_lease().await?;
            let (mut namespace, revision) = self.snapshot()?;
            let entry = walk(&namespace, path, true, "open", 0)?;
            self.require_inode_authority(&namespace, entry.node.unwrap_or(entry.parent))?;
            let (inode, chunker, new_inode) = if let Some(inode) = entry.node {
                let node = namespace
                    .nodes
                    .get(&inode)
                    .ok_or_else(|| error_with_path(ErrorCode::Estale, "open", &entry.path))?;
                let chunker = match &node.data {
                    NodeData::File(layout) => layout.chunker.clone(),
                    NodeData::Directory { .. } => {
                        return Err(error_with_path(ErrorCode::Eisdir, "open", &entry.path));
                    }
                    NodeData::Special => {
                        return Err(error_with_path(ErrorCode::Enxio, "open", &entry.path));
                    }
                    NodeData::Symlink { .. } => {
                        return Err(error_with_path(ErrorCode::Eio, "open", &entry.path));
                    }
                };
                (inode, chunker, false)
            } else {
                let parent = namespace
                    .nodes
                    .get(&entry.parent)
                    .ok_or_else(|| error_with_path(ErrorCode::Estale, "open", &entry.path))?;
                if !matches!(parent.data, NodeData::Directory { .. }) {
                    return Err(error_with_path(ErrorCode::Enotdir, "open", &entry.path));
                }
                (
                    namespace.next_inode,
                    namespace.default_chunker.clone(),
                    true,
                )
            };
            if prepared_layout.chunker != chunker {
                let Some(data) = data else {
                    return Err(FsError::new(ErrorCode::Eagain)
                        .with_syscall("write file")
                        .with_path(path)
                        .with_message("the file's chunking changed while it was being written"));
                };
                let empty_layout = FileLayout {
                    chunker,
                    extents: Vec::new(),
                };
                prepared_layout = if data.is_empty() {
                    empty_layout
                } else {
                    rewrite_layout(
                        self.inner.blocks.as_ref(),
                        &empty_layout,
                        0,
                        0,
                        data,
                        data_length,
                        path,
                    )
                    .await?
                };
                self.flush_mutation_blocks()
                    .await
                    .map_err(|error| with_context(error, "block-flush", Some(path)))?;
                // Block preparation may have taken a remote round trip. Reload
                // before applying inode/path edits instead of publishing a
                // namespace revision captured before that work.
                cooperative_yield().await;
                continue;
            }
            if new_inode {
                namespace.next_inode = namespace
                    .next_inode
                    .checked_add(1)
                    .ok_or_else(|| error_with_path(ErrorCode::Eoverflow, "open", &entry.path))?;
                namespace.nodes.insert(
                    inode,
                    new_file_node(
                        inode,
                        S_IFREG | (0o666 & !namespace.umask & 0o7777),
                        namespace.default_uid,
                        namespace.default_gid,
                        prepared_layout.clone(),
                    ),
                );
                add_entry(
                    &mut namespace,
                    entry.parent,
                    entry.name().to_owned(),
                    inode,
                    "open",
                    &entry.path,
                    self.inner.options.concurrent_writes,
                )?;
            }
            let target = namespace
                .nodes
                .get_mut(&inode)
                .ok_or_else(|| error_with_path(ErrorCode::Estale, "write", path))?;
            if !new_inode {
                target.data = NodeData::File(prepared_layout.clone());
            }
            set_file_size(&mut target.stats, data_length);
            touch_modified(&mut target.stats, self.inner.options.concurrent_writes)?;
            match self.publish_namespace(revision, namespace, true).await {
                Ok(_) => return Ok(prepared_layout),
                Err(error)
                    if error.code == ErrorCode::Eagain
                        && attempt + 1 < MAX_CONCURRENT_CAS_RETRIES =>
                {
                    concurrent_cas_backoff(attempt, &self.inner.options.owner).await;
                }
                Err(error) => return Err(error),
            }
        }
        Err(FsError::new(ErrorCode::Eagain)
            .with_syscall("write file")
            .with_message("another writer repeatedly changed the namespace"))
    }

    async fn truncate_inode(&self, inode: InodeId, path: &str, length: u64) -> Result<()> {
        if self.inner.options.inode_updates {
            let _lifecycle = self.inner.lifecycle.read().await;
            return self
                .truncate_selected_inode(Some(inode), path, length)
                .await;
        }
        let gate_profile = Span::new(Event::GateWait);
        let _turn = self.namespace_turn().await;
        let _gate = self.inner.gate.lock().await;
        drop(gate_profile);
        let attempts = if self.inner.options.concurrent_writes {
            MAX_CONCURRENT_CAS_RETRIES
        } else {
            1
        };
        for attempt in 0..attempts {
            self.ensure_operation_lease().await?;
            let (mut namespace, revision, atimes) = self.batch_snapshot()?;
            let (node, orphan) = self.handle_contents(&namespace, inode, "ftruncate", path)?;
            let layout = resized_layout(&node, length, "ftruncate", path, ErrorCode::Enxio)?;
            if orphan {
                let mut state = self.lock_state()?;
                let target = state
                    .orphans
                    .get_mut(&inode)
                    .ok_or_else(|| error_with_path(ErrorCode::Estale, "ftruncate", path))?;
                target.replace(layout, length, self.inner.options.concurrent_writes)?;
                return Ok(());
            }
            let changed = file_after_write(
                node.stats.clone(),
                layout,
                length,
                self.inner.options.concurrent_writes,
            )?;
            namespace.nodes.insert_snapshot(inode, changed);
            atimes.apply(&mut namespace);
            match self.publish_namespace(revision, namespace, false).await {
                Ok(_) => return Ok(()),
                Err(error)
                    if self.inner.options.concurrent_writes
                        && error.code == ErrorCode::Eagain
                        && attempt + 1 < attempts =>
                {
                    concurrent_cas_backoff(attempt, &self.inner.options.owner).await;
                }
                Err(error) => return Err(error),
            }
        }
        Err(FsError::new(ErrorCode::Eagain)
            .with_syscall("ftruncate")
            .with_message("another writer repeatedly changed the file"))
    }

    /// Open an existing inode without the operation gate: nothing is
    /// published, so the committed snapshot is enough. Returns `None` when a
    /// racing mutation removed the inode between resolution and reference
    /// allocation; the caller then takes the serialized path.
    async fn open_existing(
        &self,
        normalized: &str,
        flags: OpenFlags,
    ) -> Result<Option<(Arc<dyn FileHandle>, PathIdentity)>> {
        self.read_lease(false).await?;
        let cell = &self.inner.state;
        // Read the sequence before the snapshot it must vouch for.
        let epoch = cell.handle_epoch();
        let (namespace, shared) = match epoch.and_then(|_| cell.published()) {
            Some(namespace) => (NamespaceRef::Published(namespace), true),
            None => (NamespaceRef::Counted(self.read_view()?), false),
        };
        let entry = walk(&namespace, normalized, true, "open", 0)?;
        let Some(inode) = entry.node else {
            return Err(error_with_path(ErrorCode::Enoent, "open", &entry.path));
        };
        let node = namespace
            .nodes
            .get(&inode)
            .ok_or_else(|| error_with_path(ErrorCode::Estale, "open", &entry.path))?;
        let kind = FileType::from_mode(node.stats.mode);
        if kind == FileType::Directory && flags.write {
            return Err(error_with_path(ErrorCode::Eisdir, "open", &entry.path));
        }
        if kind.is_special() {
            return Err(error_with_path(ErrorCode::Enxio, "open", &entry.path));
        }
        // Reserve a descriptor before acquiring a reference. A racing
        // publication can leave a gap, but no failed open strands a pin.
        let fd = cell.allocate_fd()?;
        // Count the reference first, then confirm nothing decided this
        // inode's fate in between. If the sequence is unchanged, `namespace`
        // was the committed one throughout and every later decision sees the
        // reference.
        let fast = shared && !cell.may_be_retained(inode) && cell.fast_refs.acquire(inode);
        let settled = fast && epoch == Some(cell.handle_seq.load(Ordering::SeqCst));
        if !settled {
            let mut state = self.lock_state()?;
            // A fast reference taken during a publication may be what kept
            // the unlinked inode alive; opening it then is this open ordered
            // before the unlink.
            let present = Arc::ptr_eq(&state.namespace, &namespace)
                || state.namespace.nodes.contains_key(&inode)
                || (fast && state.orphans.contains_key(&inode));
            let admitted = if !present {
                Ok(None)
            } else if !fast {
                Self::register_open(&mut state, inode).map(Some)
            } else if let Some(error) = &state.failure {
                Err(error.clone())
            } else if state.closed {
                Err(FsError::new(ErrorCode::Ebadf).with_message("filesystem is closed"))
            } else {
                Ok(Some(()))
            };
            match admitted {
                Ok(Some(())) => {}
                other => {
                    if fast {
                        cell.fast_refs.release(inode);
                    }
                    return other.map(|_| None);
                }
            }
        }
        Ok(Some((
            Arc::new(ChunkedHandle {
                filesystem: self.clone(),
                inode,
                path: normalized.to_owned(),
                fd,
                flags,
                generation: self.inner.delegation_generation.load(Ordering::SeqCst),
                state: HandleState::new_with(fast),
                gate: mount_rs_core::drain_gate::DrainGate::new(),
            }),
            PathIdentity { dev: 0, ino: inode },
        )))
    }

    fn register_open(state: &mut StateGuard<'_>, inode: InodeId) -> Result<()> {
        if let Some(error) = &state.failure {
            return Err(error.clone());
        }
        if state.closed {
            return Err(FsError::new(ErrorCode::Ebadf).with_message("filesystem is closed"));
        }
        let next_count = state
            .open_refs
            .get(&inode)
            .copied()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| {
                FsError::new(ErrorCode::Emfile).with_message("open reference overflow")
            })?;
        state.open_refs.insert(inode, next_count);
        Ok(())
    }

    /// Called with `inner.gate` held after the handle is marked closed. The
    /// local reference must be released before the first await so canceling a
    /// close cannot strand an inode behind a permanently closed handle.
    async fn close_inode_after_gate(&self, inode: InodeId) -> Result<()> {
        let should_reap = {
            let mut state = self.lock_state()?;
            state.release_open(inode, false);
            if (self.inner.options.concurrent_writes && !self.inner.options.delegated)
                || state.failure.is_some()
                || state.closed
            {
                return Ok(());
            }
            state
                .namespace
                .nodes
                .get(&inode)
                .is_some_and(|node| node.stats.nlink == 0 && !state.has_open(inode))
        };
        if !should_reap {
            return Ok(());
        }
        let attempts = if self.inner.options.delegated {
            MAX_CONCURRENT_CAS_RETRIES
        } else {
            1
        };
        for attempt in 0..attempts {
            self.ensure_operation_lease().await?;
            let (mut namespace, revision) = {
                let state = self.lock_state()?;
                if state.failure.is_some() || state.closed {
                    return Ok(());
                }
                if !state
                    .namespace
                    .nodes
                    .get(&inode)
                    .is_some_and(|node| node.stats.nlink == 0 && !state.has_open(inode))
                {
                    return Ok(());
                }
                (state.namespace.as_ref().clone(), state.revision)
            };
            namespace.nodes.remove(&inode);
            match self.publish_namespace(revision, namespace, false).await {
                Ok(_) => return Ok(()),
                Err(error) if error.code == ErrorCode::Eagain && attempt + 1 < attempts => {
                    concurrent_cas_backoff(attempt, &self.inner.options.owner).await;
                }
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    fn stat_inode(&self, inode: InodeId, syscall: &str, path: &str) -> Result<Stats> {
        // A linked inode is answered from the lock-free snapshot; orphans and
        // any failed or closed runtime take the mutex below.
        if let Some(namespace) = self.inner.state.published()
            && let Some(node) = namespace.nodes.get(&inode)
        {
            let mut stats = node.stats.clone();
            self.overlay_atime(inode, &mut stats)?;
            return Ok(stats);
        }
        let state = self.lock_state()?;
        if let Some(error) = &state.failure {
            return Err(error.clone());
        }
        if state.closed {
            return Err(FsError::new(ErrorCode::Ebadf).with_message("filesystem is closed"));
        }
        let mut stats = state
            .namespace
            .nodes
            .get(&inode)
            .map(|node| node.stats.clone())
            .or_else(|| state.orphans.get(&inode).map(HandleVersion::stats))
            .ok_or_else(|| error_with_path(ErrorCode::Estale, syscall, path))?;
        if let Some(atime_ms) = state.pending_atime_for(inode) {
            stats.atime_ms = stats.atime_ms.max(atime_ms);
        }
        Ok(stats)
    }

    /// Remove this name. Exclusive edits hold on to the last link's
    /// immutable leaf until publication, without copying its extents.
    fn remove_entry(
        &self,
        namespace: &mut Namespace,
        entry: &Entry<'_>,
        syscall: &str,
        removed: &mut RemovedNodes,
    ) -> Result<()> {
        let target = entry
            .node
            .and_then(|id| namespace.nodes.get(&id))
            .ok_or_else(|| error_with_path(ErrorCode::Estale, syscall, &entry.path))?;
        let directory = matches!(target.data, NodeData::Directory { .. });
        let last = directory || target.stats.nlink == 1;
        let retire = last && self.lock_free_reads();
        let inode = detach_entry(
            namespace,
            entry.parent,
            entry.name(),
            !retire,
            syscall,
            &entry.path,
            self.inner.options.concurrent_writes,
        )?;
        // All owners must leave the inode reachable through its other names.
        if !last {
            return Ok(());
        }
        if retire {
            let leaf = namespace
                .nodes
                .remove_snapshot(&inode)
                .ok_or_else(|| error_with_path(ErrorCode::Estale, syscall, &entry.path))?;
            removed.push(leaf);
        } else if self.inner.options.delegated {
            if !self.lock_state()?.has_open(inode) {
                namespace.nodes.remove(&inode);
            } else if directory {
                return Err(FsError::new(ErrorCode::Enotsup)
                    .with_message("open directory removal requires handle retirement"));
            }
        } else if directory {
            namespace.nodes.remove(&inode);
        }
        // Concurrent writers leave a zero-link file in the namespace for
        // handles in other processes. CAS replay has no local side effects.
        Ok(())
    }

    async fn sync_handle(&self, syscall: &str) -> Result<()> {
        self.syncfs_with_syscall(syscall).await
    }

    /// Flush immutable blocks before the metadata durability barrier. A
    /// failed metadata barrier fails the coordinator closed because the
    /// caller cannot know whether the published revision is durable.
    pub async fn syncfs(&self) -> Result<()> {
        self.syncfs_with_syscall("syncfs").await
    }

    // A close can be much more frequent than a lease renewal. The provider
    // still checks the exact token and flushes the metadata after the block
    // barrier. A pending renewal or stale token takes the ordinary path.
    async fn try_fenced_flush(
        &self,
        syscall: &str,
        flush: &dyn FencedMetadataFlush,
        blocks: BlockBarrier,
    ) -> Result<bool> {
        let pending = self.inner.lease_gate.lock().await;
        self.check_inode_runtime()?;
        if pending.is_some() || !self.lease_is_cached() {
            return Ok(false);
        }
        let Some(lease) = self.current_lease() else {
            return Ok(false);
        };
        match blocks {
            BlockBarrier::Pending(target) => flush.flush_pair_if_current(lease, target).await,
            BlockBarrier::Complete(Some(completed)) if flush.confirms_flush(&completed, &lease) => {
                Ok(true)
            }
            BlockBarrier::Complete(_) => flush.flush_if_current(lease).await,
        }
        .map_err(|error| self.fail_closed(with_context(error, syscall, None)))
    }

    async fn syncfs_with_syscall(&self, syscall: &str) -> Result<()> {
        let _lifecycle = self.inner.lifecycle.write().await;
        let gate_profile = Span::new(Event::GateWait);
        let _gate = self.inner.gate.lock().await;
        drop(gate_profile);
        self.ensure_operation_lease().await?;
        // No edit needs a namespace clone here. The two drains below
        // take their own snapshots only when they have changes to publish.
        self.check_inode_runtime()?;
        let mut barrier = self
            .inner
            .options
            .writeback
            .then(|| PublicationGuard::new(&self.inner.state));
        if self.drain_writeback().await? {
            if let Some(barrier) = &mut barrier {
                barrier.disarm();
            }
            return Ok(());
        }
        self.flush_pending_atime().await?;
        // A dirty writeback returned from drain_writeback above. With no
        // namespace pending, the ordinary fenced barrier is sufficient for
        // an exclusive writer too. Journal retirement is restricted to the
        // dirty publication path and never skipped by a clean flush.
        let fenced = if self.lock_free_reads() {
            self.inner.metadata.fenced_flush()
        } else {
            None
        };
        // A local journal owns both handles. When they match, the same
        // worker can run both barriers without another queue round trip.
        if let Some(flush) = fenced
            && self.inner.blocks.namespace_writeback().is_none()
            && let Some(target) = self.inner.blocks.flush_target()
            && self
                .try_fenced_flush(syscall, flush, BlockBarrier::Pending(target))
                .await?
        {
            if let Some(barrier) = &mut barrier {
                barrier.disarm();
            }
            return Ok(());
        }
        let completed = self
            .inner
            .blocks
            .flush_for_commit(None)
            .await
            .map_err(|error| {
                let error = with_context(error, syscall, None);
                if self.inner.options.writeback {
                    self.fail_closed(error)
                } else {
                    error
                }
            })?;
        if let Some(flush) = fenced
            && self
                .try_fenced_flush(syscall, flush, BlockBarrier::Complete(completed))
                .await?
        {
            if let Some(barrier) = &mut barrier {
                barrier.disarm();
            }
            return Ok(());
        }
        self.validate_lease().await?;
        self.inner
            .metadata
            .flush()
            .await
            .map_err(|error| self.fail_closed(with_context(error, syscall, None)))?;
        if let Some(barrier) = &mut barrier {
            barrier.disarm();
        }
        Ok(())
    }

    async fn chown_path(
        &self,
        path: &str,
        uid: u32,
        gid: u32,
        follow: bool,
        syscall: &str,
    ) -> Result<()> {
        let normalized = normalize_path(path);
        self.mutate(|namespace| {
            let inode = resolve(namespace, &normalized, follow, syscall)?;
            let node = namespace
                .nodes
                .get_mut(&inode)
                .ok_or_else(|| error_with_path(ErrorCode::Estale, syscall, &normalized))?;
            if uid != u32::MAX {
                node.stats.uid = uid;
            }
            if gid != u32::MAX {
                node.stats.gid = gid;
            }
            touch_changed(&mut node.stats, self.inner.options.concurrent_writes)?;
            Ok(())
        })
        .await
    }

    async fn utimes_path(
        &self,
        path: &str,
        atime_ms: i64,
        mtime_ms: i64,
        follow: bool,
        syscall: &str,
    ) -> Result<()> {
        let normalized = normalize_path(path);
        self.mutate(|namespace| {
            let inode = resolve(namespace, &normalized, follow, syscall)?;
            let node = namespace
                .nodes
                .get_mut(&inode)
                .ok_or_else(|| error_with_path(ErrorCode::Estale, syscall, &normalized))?;
            node.stats.atime_ms = atime_ms;
            node.stats.mtime_ms = mtime_ms;
            touch_changed(&mut node.stats, self.inner.options.concurrent_writes)?;
            Ok(())
        })
        .await
    }

    async fn open_flags_inner(
        &self,
        path: &str,
        flags: OpenFlags,
        mode: u32,
        guard: Option<(&PathGuard, &str, ObservedEntry)>,
        create_owner: Option<(u32, u32)>,
    ) -> Result<(Arc<dyn FileHandle>, PathIdentity)> {
        let mut trace = RequestTrace::new("chunked", "open");
        trace.stage(
            "flags",
            format_args!(
                "path={path:?} create={} exclusive={} truncate={}",
                flags.create, flags.exclusive, flags.truncate
            ),
        );
        if !flags.read && !flags.write {
            return Err(error_with_path(ErrorCode::Einval, "open", path));
        }
        if flags.truncate && !flags.write {
            return Err(error_with_path(ErrorCode::Einval, "open", path));
        }
        let normalized = normalize_path(path);
        if guard.is_none()
            && !flags.create
            && !flags.exclusive
            && !flags.truncate
            && self.lock_free_reads()
            && let Some(opened) = self.open_existing(&normalized, flags).await?
        {
            trace.finish(format_args!("lock_free inode={}", opened.1.ino));
            return Ok(opened);
        }
        trace.stage("gate_wait", format_args!("path={normalized:?}"));
        let gate_profile = Span::new(Event::GateWait);
        let _turn = if flags.create || flags.truncate {
            self.namespace_turn().await
        } else {
            None
        };
        let _gate = self.inner.gate.lock().await;
        drop(gate_profile);
        trace.stage("gate_acquired", format_args!("path={normalized:?}"));
        let attempts = if self.inner.options.concurrent_writes {
            MAX_CONCURRENT_CAS_RETRIES
        } else {
            1
        };
        for attempt in 0..attempts {
            trace.stage("metadata_load_start", format_args!("attempt={attempt}"));
            let loaded = self.ensure_operation_lease().await;
            trace.stage(
                "metadata_load_end",
                format_args!(
                    "attempt={attempt} outcome={}",
                    loaded
                        .as_ref()
                        .map_or_else(|error| error.code.as_str(), |_| "ok")
                ),
            );
            loaded?;
            let (mut namespace, revision) = self.snapshot()?;
            trace.stage(
                "snapshot",
                format_args!("attempt={attempt} expected_revision={revision}"),
            );
            let entry = walk(
                &namespace,
                &normalized,
                !(flags.create && flags.exclusive),
                "open",
                0,
            )?;
            if let Some((parent_guard, name, observed)) = guard {
                let original =
                    guarded_child_entry(&namespace, parent_guard, name, observed, "open")?;
                if original.path != normalized || entry.parent != original.parent {
                    return Err(stale_guard(&parent_guard.path, "open"));
                }
                if original.node.is_some_and(|inode| {
                    namespace
                        .nodes
                        .get(&inode)
                        .is_some_and(|node| matches!(node.data, NodeData::Symlink { .. }))
                }) {
                    // Regular-file CREATE must not follow a final symlink to
                    // an unobserved target, even when it stays in this parent.
                    return Err(error_with_path(ErrorCode::Eexist, "open", &normalized));
                }
                if entry.node != original.node {
                    return Err(stale_guard(&normalized, "open"));
                }
                if flags.truncate
                    && !flags.exclusive
                    && original.node.is_some()
                    && !matches!(observed, ObservedEntry::Identity(_))
                {
                    return Err(stale_guard(&normalized, "open"));
                }
            }
            if self.inner.options.delegated {
                let required = entry.node.unwrap_or(entry.parent);
                self.require_inode_authority(&namespace, required)?;
            }
            let inode = if let Some(inode) = entry.node {
                if flags.exclusive {
                    return Err(error_with_path(ErrorCode::Eexist, "open", &entry.path));
                }
                let node = namespace
                    .nodes
                    .get(&inode)
                    .ok_or_else(|| error_with_path(ErrorCode::Estale, "open", &entry.path))?;
                let kind = FileType::from_mode(node.stats.mode);
                if kind == FileType::Directory && flags.write {
                    return Err(error_with_path(ErrorCode::Eisdir, "open", &entry.path));
                }
                if kind.is_special() {
                    return Err(error_with_path(ErrorCode::Enxio, "open", &entry.path));
                }
                if flags.truncate {
                    let layout = resized_layout(node, 0, "open", &entry.path, ErrorCode::Enxio)?;
                    let changed = file_after_write(
                        node.stats.clone(),
                        layout,
                        0,
                        self.inner.options.concurrent_writes,
                    )?;
                    namespace.nodes.insert_snapshot(inode, changed);
                }
                inode
            } else {
                if !flags.create {
                    return Err(error_with_path(ErrorCode::Enoent, "open", &entry.path));
                }
                create_regular_entry(
                    &mut namespace,
                    &entry,
                    mode,
                    create_owner,
                    self.inner.options.concurrent_writes,
                )?
            };

            // Publication can truncate or create a file. Detect descriptor
            // exhaustion first and only register a live handle on success.
            let fd = self.inner.state.allocate_fd()?;
            let changed = entry.node.is_none() || flags.truncate;
            if changed {
                trace.stage(
                    "publish_start",
                    format_args!("attempt={attempt} expected_revision={revision}"),
                );
                let result = if self.inner.options.inode_updates && entry.node.is_some() {
                    let expected = {
                        let state = self.lock_state()?;
                        if state.revision != revision {
                            None
                        } else {
                            Some(InodeVersion {
                                structural_generation: state.persisted_revision,
                                inode_revision: *state
                                    .inode_revisions
                                    .get(&inode)
                                    .ok_or_else(|| FsError::new(ErrorCode::Eio))?,
                            })
                        }
                    };
                    if let Some(expected) = expected {
                        let node = namespace.nodes.get(&inode).cloned().ok_or_else(|| {
                            error_with_path(ErrorCode::Estale, "open", &entry.path)
                        })?;
                        self.flush_mutation_blocks().await?;
                        self.publish_selected_node(inode, expected, node)
                            .await
                            .map(|()| revision)
                    } else {
                        Err(FsError::new(ErrorCode::Eagain))
                    }
                } else {
                    self.publish_namespace(revision, namespace, false).await
                };
                match result {
                    Ok(next_revision) => {
                        trace.stage(
                            "publish_end",
                            format_args!("attempt={attempt} revision={next_revision}"),
                        );
                    }
                    Err(error)
                        if self.inner.options.concurrent_writes
                            && error.code == ErrorCode::Eagain
                            && attempt + 1 < attempts =>
                    {
                        trace.stage(
                            "cas_backoff",
                            format_args!("attempt={attempt} expected_revision={revision}"),
                        );
                        concurrent_cas_backoff(attempt, &self.inner.options.owner).await;
                        continue;
                    }
                    Err(error) => {
                        trace.finish(format_args!(
                            "attempt={attempt} error={}",
                            error.code.as_str()
                        ));
                        return Err(error);
                    }
                }
            }
            Self::register_open(&mut self.lock_state()?, inode)?;
            trace.finish(format_args!("attempt={attempt} inode={inode} fd={fd}"));
            return Ok((
                self.new_open_handle(inode, normalized, fd, flags),
                PathIdentity { dev: 0, ino: inode },
            ));
        }
        Err(FsError::new(ErrorCode::Eagain)
            .with_syscall("open")
            .with_message("another writer repeatedly changed the namespace"))
    }

    fn new_open_handle(
        &self,
        inode: InodeId,
        path: String,
        fd: u64,
        flags: OpenFlags,
    ) -> Arc<dyn FileHandle> {
        Arc::new(ChunkedHandle {
            filesystem: self.clone(),
            inode,
            path,
            fd,
            flags,
            generation: self.inner.delegation_generation.load(Ordering::SeqCst),
            state: HandleState::new(),
            gate: mount_rs_core::drain_gate::DrainGate::new(),
        })
    }
}

fn file_layout<'a>(node: &'a NodeMetadata, syscall: &str, path: &str) -> Result<&'a FileLayout> {
    match &node.data {
        NodeData::File(layout) => Ok(layout),
        NodeData::Directory { .. } => Err(error_with_path(ErrorCode::Eisdir, syscall, path)),
        NodeData::Special => Err(error_with_path(ErrorCode::Enxio, syscall, path)),
        NodeData::Symlink { .. } => Err(error_with_path(ErrorCode::Eio, syscall, path)),
    }
}

fn file_after_write(
    mut stats: Stats,
    layout: FileLayout,
    size: u64,
    concurrent: bool,
) -> Result<NodeMetadata> {
    set_file_size(&mut stats, size);
    touch_modified(&mut stats, concurrent)?;
    Ok(NodeMetadata {
        stats,
        data: NodeData::File(layout),
    })
}

/// Apply a positional write to one regular file from an immutable revision.
/// This works without an open filesystem or a complete namespace. It uses
/// the file's persisted chunker, sparse rules and concurrent-write timestamps.
///
/// The caller resolves the inode, pins its source blocks and supplies the
/// same block store. It must flush the store and fence publication against
/// the source revision. On failure or cancellation the node is unchanged.
/// As with a cancelled handle write, unreferenced puts may need reclaiming.
pub async fn overwrite_file<B: BlockStore + ?Sized>(
    blocks: &B,
    node: &mut NodeMetadata,
    offset: u64,
    bytes: &[u8],
) -> Result<()> {
    // This interface has no pathname. Let the caller supply its own context.
    let anonymous = |mut error: FsError| {
        error.path = None;
        error
    };
    mount_rs_core::storage::validate_node_kind(node)?;
    let layout = file_layout(node, "write", "").map_err(anonymous)?;
    if bytes.is_empty() {
        return Ok(());
    }
    let end = offset
        .checked_add(bytes.len() as u64)
        .ok_or_else(|| FsError::new(ErrorCode::Efbig).with_syscall("write"))?;
    let size = node.stats.size.max(end);
    let updated = rewrite_layout(blocks, layout, node.stats.size, offset, bytes, size, "")
        .await
        .map_err(anonymous)?;
    *node = file_after_write(node.stats.clone(), updated, size, true)?;
    Ok(())
}

/// Append a range from a pinned file layout in the same immutable block
/// store. The caller must pin the source and fence the destination until
/// publication. Extents use source-file offsets and gaps remain sparse.
pub fn append_file_extents(
    node: &mut NodeMetadata,
    source_offset: u64,
    length: u64,
    mut extents: Vec<BlockExtent>,
) -> Result<()> {
    let start = node.stats.size;
    let invalid = || FsError::new(ErrorCode::Einval).with_syscall("append extents");
    let end = start.checked_add(length).ok_or_else(invalid)?;
    for extent in &mut extents {
        extent.file_offset = extent
            .file_offset
            .checked_sub(source_offset)
            .and_then(|offset| start.checked_add(offset))
            .ok_or_else(invalid)?;
    }
    let mut layout = file_layout(node, "append extents", "")?.clone();
    layout.extents.extend(extents);
    let updated = file_after_write(node.stats.clone(), layout, end, true)?;
    mount_rs_core::storage::validate_node_kind(&updated)?;
    *node = updated;
    Ok(())
}

/// Progress of one pass over a file's extent map.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExtentCompaction {
    /// Start the next pass at this file offset. Absence means end of file.
    pub next_offset: Option<u64>,
    pub bytes: u64,
    pub extents_before: usize,
    pub extents_after: usize,
}

/// Replace one dense run of small extents with a single immutable block.
///
/// Each call inspects at most 256 extents and moves at most 256 KiB of
/// logical data. Holes stay holes, file attributes stay unchanged, and
/// the node is updated only after the replacement has been stored. The
/// caller is responsible for flushing and fencing publication.
pub async fn compact_file_extents<B: BlockStore + ?Sized>(
    blocks: &B,
    node: &mut NodeMetadata,
    offset: u64,
) -> Result<ExtentCompaction> {
    const MIN_RUN: usize = 8;
    const MAX_SCAN: usize = 256;
    const MAX_BYTES: usize = 256 * 1024;

    mount_rs_core::storage::validate_node_kind(node)?;
    let layout = file_layout(node, "compact", "")?;
    let capacity = layout.chunker.max_chunk_size()?.min(MAX_BYTES) as u64;
    let first = layout.extents.partition_point(|e| e.file_offset < offset);
    let candidates = &layout.extents[first..];
    let scan = candidates.len().min(MAX_SCAN);
    let mut first_in_run = 0;
    let mut end = candidates.first().map_or(0, |e| e.file_offset);
    for (index, extent) in candidates[..scan].iter().enumerate() {
        let extent_end = extent
            .file_offset
            .checked_add(extent.length)
            .filter(|end| *end <= node.stats.size)
            .ok_or_else(|| FsError::new(ErrorCode::Eio).with_message("invalid extent range"))?;
        if extent.file_offset != end {
            first_in_run = index;
        }
        while first_in_run < index && extent_end - candidates[first_in_run].file_offset > capacity {
            first_in_run += 1;
        }
        end = extent_end;
        let start = candidates[first_in_run].file_offset;
        if index + 1 - first_in_run < MIN_RUN {
            continue;
        }
        let mut last_in_run = index;
        for extent in &candidates[index + 1..scan] {
            if extent.file_offset != end || extent.length > capacity - (end - start) {
                break;
            }
            end = end
                .checked_add(extent.length)
                .filter(|end| *end <= node.stats.size)
                .ok_or_else(|| FsError::new(ErrorCode::Eio).with_message("invalid extent range"))?;
            last_in_run += 1;
        }
        // Only compact the selected run. In particular a sparse gap
        // doesn't turn into a stored zero range.
        let length = end - start;
        let mut bytes = vec![0; length as usize];
        read_extents_into(
            blocks,
            &candidates[first_in_run..=last_in_run],
            node.stats.size,
            start,
            &mut bytes,
            "",
            "compact",
        )
        .await?;
        let block = blocks.put(&bytes).await?;
        let extents = replace_extent_range(
            &layout.extents,
            start,
            end,
            vec![BlockExtent {
                block,
                file_offset: start,
                block_offset: 0,
                length,
            }],
        )?;
        let next_offset = candidates.get(last_in_run + 1).map(|next| next.file_offset);
        node.data = NodeData::File(FileLayout {
            chunker: layout.chunker.clone(),
            extents,
        });
        return Ok(ExtentCompaction {
            next_offset,
            bytes: length,
            extents_before: last_in_run + 1 - first_in_run,
            extents_after: 1,
        });
    }
    Ok(ExtentCompaction {
        // Overlap the tail so a run straddling the scan boundary can be
        // found by the next pass.
        next_offset: (scan < candidates.len())
            .then(|| candidates[scan - (MIN_RUN - 1)].file_offset),
        bytes: 0,
        extents_before: 0,
        extents_after: 0,
    })
}

fn write_base_unchanged(current: &NodeMetadata, original: &NodeMetadata) -> bool {
    if std::ptr::eq(current, original) {
        return true;
    }
    current.stats.ino == original.stats.ino
        && current.stats.size == original.stats.size
        && match (&current.data, &original.data) {
            (NodeData::File(current), NodeData::File(original)) => current == original,
            _ => false,
        }
}

/// A tag that identifies a file's bytes. Blocks are immutable and a block
/// identity only ever names one content, so the size and the extents fix
/// every byte, gaps reading as zeros: equal tags mean equal bytes. Equal
/// bytes stored differently may still have different tags. `None` for
/// anything but a file.
fn layout_tag(node: &NodeMetadata) -> Option<String> {
    let NodeData::File(layout) = &node.data else {
        return None;
    };
    Some(file_content_tag(layout, node.stats.size))
}

fn file_content_tag(layout: &FileLayout, size: u64) -> String {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    digest.update(b"mount-rs layout tag 1\0");
    digest.update(size.to_le_bytes());
    for extent in &layout.extents {
        digest.update(extent.file_offset.to_le_bytes());
        digest.update(extent.block_offset.to_le_bytes());
        digest.update(extent.length.to_le_bytes());
        digest.update((extent.block.0.len() as u64).to_le_bytes());
        digest.update(extent.block.0.as_bytes());
    }
    let hash = digest.finalize();
    // Leave room for a transport to quote this validator in place.
    let mut tag = String::with_capacity(34);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for &byte in &hash[..16] {
        tag.push(HEX[usize::from(byte >> 4)] as char);
        tag.push(HEX[usize::from(byte & 15)] as char);
    }
    tag
}

struct ChunkedHandle<M, B>
where
    M: MetadataStore,
    B: BlockStore,
{
    filesystem: ChunkedFs<M, B>,
    inode: InodeId,
    path: String,
    fd: u64,
    flags: OpenFlags,
    generation: u64,
    state: HandleState,
    /// Cursor, mutation and close operations are exclusive. Positional reads
    /// share it: they neither move the cursor nor change the inode, so reads
    /// on one handle overlap while close still waits for them.
    gate: mount_rs_core::drain_gate::DrainGate,
}

/// Cursor and lifecycle of one open handle. Writers of either field hold the
/// handle gate exclusively; positional reads only load `closed`.
struct HandleState {
    // The registry owns the layout so close can release it even when
    // the caller retains this handle. Frames can look it up without
    // locking the registry. A released version must never fall back to
    // the current inode.
    version: std::sync::OnceLock<std::sync::Weak<HandleVersion>>,
    position: std::sync::atomic::AtomicU64,
    closed: AtomicBool,
    /// Whether this handle's open reference is counted in `FastRefs` rather
    /// than under the state mutex. Changes only under the handle gate.
    fast_ref: AtomicBool,
}

impl HandleState {
    fn new() -> Self {
        Self::new_with(false)
    }

    fn new_with(fast_ref: bool) -> Self {
        Self {
            version: std::sync::OnceLock::new(),
            position: std::sync::atomic::AtomicU64::new(0),
            closed: AtomicBool::new(false),
            fast_ref: AtomicBool::new(fast_ref),
        }
    }

    fn download(&self) -> Result<Option<Arc<HandleVersion>>> {
        self.version
            .get()
            .map(|weak| weak.upgrade().ok_or_else(|| FsError::new(ErrorCode::Ebadf)))
            .transpose()
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
}

impl<M: MetadataStore, B: BlockStore> ChunkedHandle<M, B> {
    fn mark_closed(&self) {
        self.state.closed.store(true, Ordering::Release);
        let inner = &self.filesystem.inner;
        if self.state.version.get().is_some() {
            inner.state.downloads.lock_recovered().remove(&self.fd);
            if let Some(ready) = inner.state.download_closed.get() {
                ready.notify_waiters();
            }
        }
    }
}

impl<M: MetadataStore, B: BlockStore> Drop for ChunkedHandle<M, B> {
    fn drop(&mut self) {
        // A cancelled caller can abandon a handle before close starts.
        // Release its local roots just as a cancelled close does. A
        // durable orphan still needs the usual gated publication.
        if !self.state.is_closed() {
            self.mark_closed();
            if let Ok(mut state) = self.filesystem.inner.state.lock() {
                state.release_open(self.inode, self.state.fast_ref.load(Ordering::Acquire));
            }
        }
    }
}

impl<M, B> ChunkedHandle<M, B>
where
    M: MetadataStore + 'static,
    B: BlockStore + 'static,
{
    fn check_generation(&self, syscall: &str) -> Result<()> {
        if self.filesystem.inner.options.delegated
            && self.generation
                != self
                    .filesystem
                    .inner
                    .delegation_generation
                    .load(Ordering::SeqCst)
        {
            return Err(error_with_path(ErrorCode::Estale, syscall, &self.path));
        }
        Ok(())
    }

    fn check_open(&self, write: bool, syscall: &str) -> Result<u64> {
        self.check_generation(syscall)?;
        if self.state.is_closed() || (write && !self.flags.write) || (!write && !self.flags.read) {
            return Err(error_with_path(ErrorCode::Ebadf, syscall, &self.path));
        }
        Ok(self.state.position.load(Ordering::Acquire))
    }
}

#[async_trait]
impl<M, B> FileHandle for ChunkedHandle<M, B>
where
    M: MetadataStore + 'static,
    B: BlockStore + 'static,
{
    fn fd(&self) -> Option<u64> {
        Some(self.fd)
    }

    fn write_requires_completion(&self) -> bool {
        true
    }

    async fn pin_read_version(&self) -> Result<Option<Stats>> {
        let _handle = self.gate.write().await;
        self.check_open(false, "read")?;
        if self.flags.write {
            return Ok(None);
        }
        let fs = &self.filesystem;
        let _lifecycle = fs.inner.lifecycle.read().await;
        let _gate = if fs.lock_free_reads() {
            fs.read_lease(true).await?;
            None
        } else {
            let gate = fs.inner.gate.lock().await;
            if fs.inner.options.inode_updates {
                fs.refresh_selected_inode(self.inode).await?;
            } else {
                fs.validate_lease().await?;
            }
            Some(gate)
        };
        self.check_generation("fstat")?;
        if let Some(version) = self.state.download()? {
            fs.check_download_runtime()?;
            return Ok(Some(version.stats()));
        }
        let mut version = if fs.lock_free_reads()
            && let Some(node) = fs
                .inner
                .state
                .published()
                .and_then(|view| view.nodes.snapshot_node(&self.inode))
        {
            HandleVersion::from(node)
        } else {
            let state = fs.lock_state()?;
            if let Some(error) = &state.failure {
                return Err(error.clone());
            }
            if state.closed {
                return Err(FsError::new(ErrorCode::Ebadf).with_message("filesystem is closed"));
            }
            if let Some(node) = state.orphans.get(&self.inode) {
                node.clone()
            } else if let Some(node) = state.selected_inodes.get(&self.inode) {
                HandleVersion::from(node.clone())
            } else {
                state
                    .namespace
                    .nodes
                    .snapshot_node(&self.inode)
                    .ok_or_else(|| error_with_path(ErrorCode::Estale, "fstat", &self.path))?
                    .into()
            }
        };
        if !matches!(version.leaf.data, NodeData::File(_)) {
            return Ok(None);
        }
        let mut stats = version.stats();
        fs.overlay_atime(self.inode, &mut stats)?;
        self.state.version.get_or_init(|| {
            version.atime_ms = stats.atime_ms;
            let version = Arc::new(version);
            let weak = Arc::downgrade(&version);
            fs.inner
                .state
                .downloads
                .lock_recovered()
                .insert(self.fd, version);
            weak
        });
        Ok(Some(stats))
    }

    async fn read(&self, buffer: &mut [u8], position: Option<u64>) -> Result<usize> {
        if let Some(from) = position {
            let _shared = self.gate.read().await;
            self.check_open(false, "read")?;
            return self
                .filesystem
                .read_at(
                    self.inode,
                    &self.path,
                    buffer,
                    from,
                    self.state.download()?.as_ref().map(|version| &version.leaf),
                )
                .await;
        }
        let _gate = self.gate.write().await;
        let current = self.check_open(false, "read")?;
        let from = position.unwrap_or(current);
        let count = self
            .filesystem
            .read_at(
                self.inode,
                &self.path,
                buffer,
                from,
                self.state.download()?.as_ref().map(|version| &version.leaf),
            )
            .await?;
        if position.is_none() {
            let next = current
                .checked_add(
                    u64::try_from(count)
                        .map_err(|_| error_with_path(ErrorCode::Efbig, "read", &self.path))?,
                )
                .ok_or_else(|| error_with_path(ErrorCode::Efbig, "read", &self.path))?;
            self.state.position.store(next, Ordering::Release);
        }
        Ok(count)
    }

    async fn write(&self, buffer: &[u8], position: Option<u64>) -> Result<usize> {
        let _gate = self.gate.write().await;
        let current = self.check_open(true, "write")?;
        let (count, end) = self
            .filesystem
            .write_at(
                self.inode,
                &self.path,
                buffer,
                position.unwrap_or(current),
                self.flags.append,
            )
            .await?;
        if position.is_none() || self.flags.append {
            self.state.position.store(end, Ordering::Release);
        }
        Ok(count)
    }

    async fn stat(&self) -> Result<Stats> {
        self.check_generation("fstat")?;
        let closed = self.state.is_closed();
        if closed {
            return Err(error_with_path(ErrorCode::Ebadf, "fstat", &self.path));
        }
        let _gate = if self.filesystem.lock_free_reads() {
            self.filesystem.read_lease(true).await?;
            None
        } else {
            let gate = self.filesystem.inner.gate.lock().await;
            self.filesystem.validate_lease().await?;
            Some(gate)
        };
        if let Some(version) = self.state.download()? {
            self.filesystem.check_download_runtime()?;
            return Ok(version.stats());
        }
        self.filesystem.stat_inode(self.inode, "fstat", &self.path)
    }

    async fn content_tag(&self) -> Result<Option<String>> {
        self.check_generation("fstat")?;
        if self.state.is_closed() {
            return Err(error_with_path(ErrorCode::Ebadf, "fstat", &self.path));
        }
        let _gate = if self.filesystem.lock_free_reads() {
            self.filesystem.read_lease(true).await?;
            None
        } else {
            let gate = self.filesystem.inner.gate.lock().await;
            self.filesystem.validate_lease().await?;
            Some(gate)
        };
        if let Some(version) = self.state.download()? {
            self.filesystem.check_download_runtime()?;
            return Ok(layout_tag(&version.leaf));
        }
        self.filesystem
            .inode_content_tag(self.inode, "fstat", &self.path)
    }

    async fn truncate(&self, length: u64) -> Result<()> {
        let _gate = self.gate.write().await;
        self.check_open(true, "ftruncate")?;
        self.filesystem
            .truncate_inode(self.inode, &self.path, length)
            .await
    }

    async fn sync(&self) -> Result<()> {
        self.check_generation("fsync")?;
        let _gate = self.gate.write().await;
        let closed = self.state.is_closed();
        if closed {
            return Err(error_with_path(ErrorCode::Ebadf, "fsync", &self.path));
        }
        self.filesystem.sync_handle("fsync").await
    }

    async fn datasync(&self) -> Result<()> {
        self.check_generation("fdatasync")?;
        let _gate = self.gate.write().await;
        let closed = self.state.is_closed();
        if closed {
            return Err(error_with_path(ErrorCode::Ebadf, "fdatasync", &self.path));
        }
        self.filesystem.sync_handle("fdatasync").await
    }

    async fn close(&self) -> Result<()> {
        let _gate = self.gate.write().await;
        if self.filesystem.lock_free_reads() {
            // Dropping a reference publishes nothing unless it is the last
            // one to an unlinked inode, which keeps the serialized path.
            // Decide and release under one state lock so the common close
            // never waits behind a publication.
            if self.state.is_closed() {
                return Ok(());
            }
            let cell = &self.filesystem.inner.state;
            if self.state.fast_ref.load(Ordering::Acquire)
                && let Some(epoch) = cell.handle_epoch()
                && !cell.may_be_retained(self.inode)
                && cell.published().is_some_and(|namespace| {
                    namespace
                        .nodes
                        .get(&self.inode)
                        .is_some_and(|node| node.stats.nlink > 0)
                })
            {
                // Still linked and nothing retained for it: dropping the
                // reference has no other effect, provided no publication
                // read it meanwhile.
                cell.fast_refs.release(self.inode);
                if cell.handle_seq.load(Ordering::SeqCst) == epoch {
                    self.mark_closed();
                    return Ok(());
                }
                // A publication overlapped and may have kept the inode for
                // the reference just dropped. Count it again under the mutex
                // and let the serialized path below release what was kept.
                let mut filesystem = self.filesystem.lock_state()?;
                *filesystem.open_refs.entry(self.inode).or_insert(0) += 1;
                self.state.fast_ref.store(false, Ordering::Release);
            }
            let mut filesystem = self.filesystem.lock_state()?;
            let fast = self.state.fast_ref.load(Ordering::Acquire);
            let last = filesystem.open_count(self.inode) <= 1;
            let reaps = last
                && filesystem.failure.is_none()
                && !filesystem.closed
                && (filesystem.orphans.contains_key(&self.inode)
                    || filesystem
                        .namespace
                        .nodes
                        .get(&self.inode)
                        .is_some_and(|node| node.stats.nlink == 0));
            if !reaps {
                self.mark_closed();
                filesystem.release_open(self.inode, fast);
                return Ok(());
            }
        }
        if self.state.fast_ref.load(Ordering::Acquire) {
            // The serialized path releases references counted under the
            // mutex. Move this one there, adding before removing so the
            // inode never looks unreferenced.
            let mut filesystem = self.filesystem.lock_state()?;
            *filesystem.open_refs.entry(self.inode).or_insert(0) += 1;
            self.filesystem.inner.state.fast_refs.release(self.inode);
            self.state.fast_ref.store(false, Ordering::Release);
        }
        // Both gates are acquired before closing the handle. If this future
        // is canceled while waiting for either gate, a later close can retry.
        let _filesystem_gate = self.filesystem.inner.gate.lock().await;
        {
            if self.state.is_closed() {
                return Ok(());
            }
            self.mark_closed();
        }
        self.filesystem.close_inode_after_gate(self.inode).await
    }
}

/// Chunks whose boundary is final even if the uploader sends more bytes.
/// The unconsumed length gives the next window's carry without scanning
/// the content a second time or allocating a list of cuts.
struct CompleteChunks<'a> {
    cuts: Box<dyn Iterator<Item = &'a [u8]> + Send + 'a>,
    remaining: usize,
    maximum: usize,
}

impl<'a> Iterator for CompleteChunks<'a> {
    type Item = &'a [u8];

    fn next(&mut self) -> Option<Self::Item> {
        let part = self.cuts.next()?;
        if part.len() == self.remaining && part.len() < self.maximum {
            return None;
        }
        self.remaining -= part.len();
        Some(part)
    }
}

/// A whole-file replacement on the split store whose bytes arrive in pieces.
///
/// Each piece is cut into the target's chunks and stored as immutable blocks
/// as it arrives, under a short lifecycle read lock, and the layout is
/// published once on commit. The cost of a piece therefore does not grow
/// with the file, unlike a handle write, which republishes the whole layout.
/// [`StreamedWrites`] keeps the stored blocks live until the publication.
struct ChunkedStreamedWrite<M, B>
where
    M: MetadataStore + 'static,
    B: BlockStore + 'static,
{
    fs: ChunkedFs<M, B>,
    path: String,
    chunker: mount_rs_core::chunking::ChunkerConfig,
    chunk_size: usize,
    /// Uncommitted suffix, always shorter than the maximum chunk length.
    carry: Vec<u8>,
    /// Bytes written so far, `carry` included.
    length: u64,
    /// This write's entry in [`StreamedWrites`].
    id: u64,
    /// A piece failed part-way, so what was stored no longer matches
    /// `length`; the write can only be abandoned.
    broken: bool,
}

impl<M, B> ChunkedStreamedWrite<M, B>
where
    M: MetadataStore + 'static,
    B: BlockStore + 'static,
{
    fn new(
        fs: &ChunkedFs<M, B>,
        path: String,
        chunker: mount_rs_core::chunking::ChunkerConfig,
        chunk_size: usize,
    ) -> Self {
        Self {
            fs: fs.clone(),
            path,
            chunker,
            chunk_size,
            carry: Vec::new(),
            length: 0,
            id: fs.inner.streamed.register(),
            broken: false,
        }
    }

    fn too_big(&self) -> FsError {
        error_with_path(ErrorCode::Efbig, "write", &self.path)
    }

    fn check_usable(&self) -> Result<()> {
        if self.broken {
            return Err(error_with_path(ErrorCode::Eio, "write", &self.path)
                .with_message("an earlier write of this upload failed"));
        }
        Ok(())
    }

    // An empty upload or an exact sequence of whole chunks needs no
    // scratch buffer. Grow only on a split chunk and keep the capacity
    // for later splits. A short tail need not allocate a full chunk.
    fn keep_partial(&mut self, piece: &[u8]) -> Result<()> {
        let needed = self.carry.len() + piece.len();
        debug_assert!(needed <= self.chunk_size);
        if needed > self.carry.capacity() {
            // Keep the first fragment cheap. When input arrives a byte at
            // a time, avoid a realloc at every tiny power of two.
            let grow = if self.carry.is_empty() {
                needed
            } else {
                needed.max(256)
            };
            let target = grow
                .checked_next_power_of_two()
                .unwrap_or(self.chunk_size)
                .min(self.chunk_size);
            self.carry
                .try_reserve_exact(target - self.carry.len())
                .map_err(|_| error_with_path(ErrorCode::Enomem, "write", &self.path))?;
        }
        self.carry.extend_from_slice(piece);
        Ok(())
    }

    // FastCDC can decide a boundary only after seeing the following byte
    // pair or reaching the maximum. Retain a short last chunk until more
    // input arrives, so upload fragment boundaries never affect the result.
    async fn store_content_defined(&mut self, mut data: &[u8]) -> Result<Vec<BlockExtent>> {
        if data.len() < self.chunk_size - self.carry.len() {
            self.keep_partial(data)?;
            return Ok(Vec::new());
        }
        let chunker = from_config(&self.chunker)?;
        let mut offset = self.length - self.carry.len() as u64;
        let mut extents = Vec::new();
        while !data.is_empty() {
            // Borrow complete windows directly from the request. When the
            // previous piece left a suffix, only copy enough to finish it.
            let previous = self.carry.len();
            let direct = previous == 0 && data.len() >= self.chunk_size;
            let window = if direct {
                data
            } else {
                let take = (self.chunk_size - previous).min(data.len());
                self.keep_partial(&data[..take])?;
                if self.carry.len() < self.chunk_size {
                    break;
                }
                self.carry.as_slice()
            };
            let mut complete = CompleteChunks {
                cuts: chunker.chunks(window),
                remaining: window.len(),
                maximum: self.chunk_size,
            };
            append_extents(
                &mut extents,
                store_chunks(
                    self.fs.inner.blocks.as_ref(),
                    &self.path,
                    offset,
                    self.chunk_size as u64,
                    &mut complete,
                )
                .await?,
            );
            let consumed = window.len() - complete.remaining;
            drop(complete);
            debug_assert!(consumed > 0);
            offset += consumed as u64;
            if direct {
                self.keep_partial(&data[consumed..])?;
                break;
            }
            if consumed >= previous {
                // The remaining suffix belongs entirely to this piece.
                // Borrow it again so a large body can switch back to direct
                // chunking after one split across the piece boundary.
                self.carry.clear();
                data = &data[consumed - previous..];
            } else {
                self.carry.drain(..consumed);
                data = &data[self.chunk_size - previous..];
            }
        }
        Ok(extents)
    }

    /// Store `data` after what was written so far. Must run under a
    /// lifecycle read lock, which the caller holds until the stored blocks
    /// are registered.
    async fn store(&mut self, data: &[u8]) -> Result<Vec<BlockExtent>> {
        if !self.chunker.has_fixed_boundaries() {
            return self.store_content_defined(data).await;
        }
        let size = u64::try_from(self.chunk_size).map_err(|_| self.too_big())?;
        let carried = u64::try_from(self.carry.len()).map_err(|_| self.too_big())?;
        let mut file_offset = self.length - carried;
        let mut extents = Vec::new();
        let mut rest = data;
        if !self.carry.is_empty() {
            let take = (self.chunk_size - self.carry.len()).min(rest.len());
            self.keep_partial(&rest[..take])?;
            rest = &rest[take..];
            if self.carry.len() == self.chunk_size {
                extents = store_chunks(
                    self.fs.inner.blocks.as_ref(),
                    &self.path,
                    file_offset,
                    size,
                    std::iter::once(self.carry.as_slice()),
                )
                .await?;
                file_offset += size;
                self.carry.clear();
            }
        }
        let whole = rest.len() - rest.len() % self.chunk_size;
        append_extents(
            &mut extents,
            store_chunks(
                self.fs.inner.blocks.as_ref(),
                &self.path,
                file_offset,
                size,
                rest[..whole].chunks(self.chunk_size),
            )
            .await?,
        );
        self.keep_partial(&rest[whole..])?;
        Ok(extents)
    }
}

impl<M, B> Drop for ChunkedStreamedWrite<M, B>
where
    M: MetadataStore + 'static,
    B: BlockStore + 'static,
{
    fn drop(&mut self) {
        // Abandoned, failed or committed: either way nothing more of this
        // write needs protecting, and unpublished blocks are left to
        // reconciliation.
        self.fs.inner.streamed.take(self.id);
    }
}

#[async_trait]
impl<M, B> StreamedFileWrite for ChunkedStreamedWrite<M, B>
where
    M: MetadataStore + 'static,
    B: BlockStore + 'static,
{
    async fn write(&mut self, data: &[u8]) -> Result<()> {
        self.check_usable()?;
        if data.is_empty() {
            return Ok(());
        }
        let end = u64::try_from(data.len())
            .ok()
            .and_then(|added| self.length.checked_add(added))
            .ok_or_else(|| self.too_big())?;
        let fs = self.fs.clone();
        let _writers = fs.admit_reuse_writer().await;
        let _lifecycle = fs.inner.lifecycle.read().await;
        fs.health()?;
        self.broken = true;
        let extents = self.store(data).await?;
        // Registered under the lifecycle lock the blocks were stored under:
        // the next reconciliation cannot have missed them.
        fs.inner.streamed.extend(self.id, extents);
        self.length = end;
        self.broken = false;
        Ok(())
    }

    async fn write_hole(&mut self, length: u64) -> Result<()> {
        self.check_usable()?;
        if length == 0 {
            return Ok(());
        }
        if !self.chunker.has_fixed_boundaries() {
            return Err(FsError::enotsup(
                "sparse streaming with content-defined chunks",
            ));
        }
        let end = self
            .length
            .checked_add(length)
            .ok_or_else(|| self.too_big())?;
        if !self.carry.is_empty() {
            // Finish just the chunk that overlaps the preceding data.
            let head = length.min((self.chunk_size - self.carry.len()) as u64) as usize;
            self.write(&vec![0; head]).await?;
        }
        if self.length < end {
            // Whole zero chunks need no extents, regardless of the hole size.
            let tail = (end % self.chunk_size as u64) as usize;
            self.carry.resize(tail, 0);
            self.length = end;
        }
        Ok(())
    }

    async fn commit(mut self: Box<Self>) -> Result<u64> {
        self.check_usable()?;
        let fs = self.fs.clone();
        // Held through the publication, so reconciliation (which takes the
        // write side) cannot run between taking this write's blocks out of
        // the registry and publishing the layout that names them.
        let _writers = fs.admit_reuse_writer().await;
        let _lifecycle = fs.inner.lifecycle.read().await;
        fs.health()?;
        let size = u64::try_from(self.chunk_size).map_err(|_| self.too_big())?;
        let tail_offset = self.length - self.carry.len() as u64;
        let tail = if self.carry.is_empty() {
            Vec::new()
        } else if self.chunker.has_fixed_boundaries() {
            store_chunk(
                fs.inner.blocks.as_ref(),
                &self.path,
                tail_offset,
                &self.carry,
            )
            .await?
            .into_iter()
            .collect()
        } else {
            // A short final FastCDC window may contain several cuts.
            let chunker = from_config(&self.chunker)?;
            store_chunks(
                fs.inner.blocks.as_ref(),
                &self.path,
                tail_offset,
                size,
                chunker.chunks(&self.carry),
            )
            .await?
        };
        if self.length > 0 {
            fs.flush_mutation_blocks()
                .await
                .map_err(|error| with_context(error, "block-flush", Some(&self.path)))?;
        }
        let mut extents = fs.inner.streamed.take(self.id);
        append_extents(&mut extents, tail);
        let layout = FileLayout {
            chunker: self.chunker.clone(),
            extents,
        };
        fs.write_file_atomic_concurrent_replay(&self.path, None, self.length, layout)
            .await?;
        Ok(self.length)
    }
}

/// Store consecutive chunks starting at `start`, budgeting in-flight puts by
/// their maximum size. Use the actual (possibly variable) lengths for offsets.
/// All-zero chunks are left as holes, as a handle write leaves them.
async fn store_chunks<'a, B: BlockStore + ?Sized>(
    blocks: &B,
    path: &str,
    start: u64,
    size: u64,
    mut chunks: impl Iterator<Item = &'a [u8]> + Send,
) -> Result<Vec<BlockExtent>> {
    // Single-chunk writes need neither a batch nor a join future.
    if matches!(chunks.size_hint().1, Some(0 | 1)) {
        let Some(first) = chunks.next() else {
            return Ok(Vec::new());
        };
        return Ok(store_chunk(blocks, path, start, first)
            .await?
            .into_iter()
            .collect());
    }
    let mut chunks = chunks.peekable();
    let in_flight = usize::try_from(MAX_WRITE_PUT_BYTES / size.max(1))
        .unwrap_or(usize::MAX)
        .clamp(1, MAX_WRITE_PUTS);
    let mut extents = Vec::new();
    // A two-block write needs space for two futures, even when the
    // concurrency and byte limits would allow a much larger batch.
    let capacity = chunks.size_hint().1.unwrap_or(in_flight).min(in_flight);
    let mut batch = Vec::with_capacity(capacity);
    let mut file_offset = start;
    while chunks.peek().is_some() {
        for chunk in chunks.by_ref().take(in_flight) {
            // Advance by the actual length. A short final chunk can fit at
            // the maximum file offset even if a full one would overflow.
            let offset = file_offset;
            file_offset = file_offset
                .checked_add(chunk.len() as u64)
                .ok_or_else(|| error_with_path(ErrorCode::Efbig, "write", path))?;
            if chunk.iter().any(|byte| *byte != 0) {
                batch.push(ChunkPut::Pending {
                    file_offset: offset,
                    length: chunk.len() as u64,
                    put: blocks.put(chunk),
                });
            }
        }
        // Reuse one bounded list across batches. Completed calls leave
        // their result in place so out-of-order replies keep file order.
        // Propagate a failed put even when an earlier one is still pending.
        std::future::poll_fn(|cx| {
            let mut done = true;
            for entry in &mut batch {
                if entry.poll(cx, path)?.is_pending() {
                    done = false;
                }
            }
            if done {
                Poll::Ready(Ok::<_, FsError>(()))
            } else {
                Poll::Pending
            }
        })
        .await?;
        extents.extend(batch.drain(..).map(|item| match item {
            ChunkPut::Done(extent) => extent,
            ChunkPut::Pending { .. } => unreachable!("batch waited for every block"),
        }));
    }
    Ok(extents)
}

enum ChunkPut<'a> {
    Pending {
        file_offset: u64,
        length: u64,
        put: futures_util::future::BoxFuture<'a, Result<mount_rs_core::storage::BlockId>>,
    },
    Done(BlockExtent),
}

impl ChunkPut<'_> {
    fn poll(&mut self, cx: &mut Context<'_>, path: &str) -> Poll<Result<()>> {
        if let Self::Pending {
            file_offset,
            length,
            put,
        } = self
        {
            let block = std::task::ready!(put.as_mut().poll(cx))
                .map_err(|error| with_context(error, "block-put", Some(path)))?;
            *self = Self::Done(BlockExtent {
                file_offset: *file_offset,
                block,
                block_offset: 0,
                length: *length,
            });
        }
        Poll::Ready(Ok(()))
    }
}

/// Share a complete, immutable block with a provider that can retain
/// its allocation. An all-zero replacement removes the old extent.
async fn store_shared_chunk(
    writer: &dyn mount_rs_core::storage::SharedBlockWriter,
    path: &str,
    file_offset: u64,
    bytes: &Arc<Vec<u8>>,
) -> Result<Vec<BlockExtent>> {
    if bytes.iter().all(|byte| *byte == 0) {
        return Ok(Vec::new());
    }
    let block = writer
        .put_shared(bytes)
        .await
        .map_err(|error| with_context(error, "block-put", Some(path)))?;
    Ok(vec![BlockExtent {
        file_offset,
        block,
        block_offset: 0,
        length: bytes.len() as u64,
    }])
}

async fn store_chunk<B: BlockStore + ?Sized>(
    blocks: &B,
    path: &str,
    file_offset: u64,
    chunk: &[u8],
) -> Result<Option<BlockExtent>> {
    if chunk.iter().all(|byte| *byte == 0) {
        return Ok(None);
    }
    let block = blocks
        .put(chunk)
        .await
        .map_err(|error| with_context(error, "block-put", Some(path)))?;
    Ok(Some(BlockExtent {
        file_offset,
        block,
        block_offset: 0,
        length: chunk.len() as u64,
    }))
}

#[async_trait]
impl<M: MetadataStore + 'static, B: BlockStore + 'static> mount_rs_core::driver::TaggedFileWriter
    for ChunkedFs<M, B>
{
    fn overlap_replacements(&self) -> bool {
        self.inner
            .blocks
            .shared_writer()
            .is_some_and(|w| w.overlap_replacements())
    }
    async fn write_file_tagged(&self, path: &str, data: Vec<u8>) -> Result<String> {
        if self.inner.options.concurrent_writes || self.inner.options.writeback {
            return Err(FsError::enotsup("write_file_tagged"));
        }
        self.replace_owned(path, data, true)
            .await?
            .ok_or_else(|| FsError::backend("missing tag for whole-file replacement"))
    }
}

#[async_trait]
impl<M, B> FsDriver for ChunkedFs<M, B>
where
    M: MetadataStore + 'static,
    B: BlockStore + 'static,
{
    /// The stored first failure, or `EBADF` once shut down. Reads only the
    /// in-memory state; the lease worker and failed operations set it.
    fn health(&self) -> Result<()> {
        let state = self.lock_state()?;
        if let Some(error) = &state.failure {
            return Err(error.clone());
        }
        if state.closed {
            return Err(FsError::new(ErrorCode::Ebadf).with_message("filesystem is closed"));
        }
        Ok(())
    }

    /// Streams files outside the selected-inode mode; see
    /// [`ChunkedStreamedWrite`].
    async fn begin_file_write(&self, path: &str) -> Result<Option<Box<dyn StreamedFileWrite>>> {
        if self.inner.options.inode_updates {
            return Ok(None);
        }
        let normalized = normalize_path(path);
        let _lifecycle = self.inner.lifecycle.read().await;
        self.ensure_operation_lease().await?;
        // Check the target now so a request that can never succeed fails
        // before its body is stored. The commit checks it again.
        let chunker = {
            let (namespace, _) = self.read_view_at_revision()?;
            let entry = walk(&namespace, &normalized, true, "open", 0)?;
            self.require_inode_authority(&namespace, entry.node.unwrap_or(entry.parent))?;
            if let Some(inode) = entry.node {
                let node = namespace
                    .nodes
                    .get(&inode)
                    .ok_or_else(|| error_with_path(ErrorCode::Estale, "open", &entry.path))?;
                match &node.data {
                    NodeData::File(layout) => layout.chunker.clone(),
                    NodeData::Directory { .. } => {
                        return Err(error_with_path(ErrorCode::Eisdir, "open", &entry.path));
                    }
                    NodeData::Special => {
                        return Err(error_with_path(ErrorCode::Enxio, "open", &entry.path));
                    }
                    NodeData::Symlink { .. } => {
                        return Err(error_with_path(ErrorCode::Eio, "open", &entry.path));
                    }
                }
            } else {
                let parent = namespace
                    .nodes
                    .get(&entry.parent)
                    .ok_or_else(|| error_with_path(ErrorCode::Estale, "open", &entry.path))?;
                if !matches!(parent.data, NodeData::Directory { .. }) {
                    return Err(error_with_path(ErrorCode::Enotdir, "open", &entry.path));
                }
                namespace.default_chunker.clone()
            }
        };
        let chunk_size = chunker.max_chunk_size()?;
        Ok(Some(Box::new(ChunkedStreamedWrite::new(
            self, normalized, chunker, chunk_size,
        ))))
    }

    fn tagged_file_writer(&self) -> Option<&dyn mount_rs_core::driver::TaggedFileWriter> {
        if !self.inner.options.concurrent_writes && !self.inner.options.writeback {
            Some(self)
        } else {
            None
        }
    }

    fn write_file_is_atomic(&self) -> bool {
        true
    }

    fn supports_detached_handle_attributes(&self) -> bool {
        // stat_inode follows the opened inode into the orphan table.
        true
    }

    fn supports_guarded_mutations(&self) -> bool {
        true
    }

    fn supports_guarded_reads(&self) -> bool {
        true
    }

    fn stable_inode_ids(&self) -> bool {
        true
    }

    async fn guarded_read(&self, request: GuardedRead) -> Result<GuardedReadResult> {
        let _gate = if self.lock_free_reads() {
            self.read_lease(false).await?;
            None
        } else {
            let gate_profile = Span::new(Event::GateWait);
            let gate = self.inner.gate.lock().await;
            drop(gate_profile);
            self.ensure_operation_lease().await?;
            Some(gate)
        };
        // Guarded results carry stats for many inodes; when read atimes are
        // pending, fold them in through the full snapshot instead.
        let namespace = if self.inner.options.atime_policy == AtimePolicy::NoAtime
            || !self.lock_state()?.has_pending_atime()
        {
            self.read_view()?
        } else {
            Arc::new(self.snapshot()?.0)
        };
        match request {
            GuardedRead::Stat { target } => {
                let inode = check_path_guard(&namespace, &target, "guarded stat")?;
                let node = namespace
                    .nodes
                    .get(&inode)
                    .ok_or_else(|| stale_guard(&target.path, "guarded stat"))?;
                Ok(GuardedReadResult::Stat(node.stats.clone()))
            }
            GuardedRead::Lookup { parent, name } => {
                let inode = check_path_guard(&namespace, &parent, "guarded lookup")?;
                let node = namespace
                    .nodes
                    .get(&inode)
                    .ok_or_else(|| stale_guard(&parent.path, "guarded lookup"))?;
                let NodeData::Directory { entries } = &node.data else {
                    return Err(error_with_path(
                        ErrorCode::Enotdir,
                        "guarded lookup",
                        &parent.path,
                    ));
                };
                let child = match name.as_str() {
                    "." => inode,
                    ".." => walk(&namespace, &parent.path, false, "guarded lookup", 0)?.parent,
                    _ => {
                        guarded_child_path(&parent, &name, "guarded lookup")?;
                        entries
                            .iter()
                            .find(|entry| entry.name == name)
                            .map(|entry| entry.inode)
                            .ok_or_else(|| {
                                error_with_path(
                                    ErrorCode::Enoent,
                                    "guarded lookup",
                                    &format!("{}/{name}", parent.path),
                                )
                            })?
                    }
                };
                let child_node = namespace.nodes.get(&child).ok_or_else(|| {
                    stale_guard(&format!("{}/{name}", parent.path), "guarded lookup")
                })?;
                Ok(GuardedReadResult::Lookup {
                    parent: node.stats.clone(),
                    child: child_node.stats.clone(),
                })
            }
            GuardedRead::Readdir {
                directory,
                max_entries,
            } => {
                if max_entries == 0 {
                    return Err(error_with_path(
                        ErrorCode::Einval,
                        "guarded readdir",
                        &directory.path,
                    )
                    .with_message("directory entry limit must be positive"));
                }
                let inode = check_path_guard(&namespace, &directory, "guarded readdir")?;
                let node = namespace
                    .nodes
                    .get(&inode)
                    .ok_or_else(|| stale_guard(&directory.path, "guarded readdir"))?;
                let NodeData::Directory { entries } = &node.data else {
                    return Err(error_with_path(
                        ErrorCode::Enotdir,
                        "guarded readdir",
                        &directory.path,
                    ));
                };
                if entries.len() > max_entries {
                    return Err(error_with_path(
                        ErrorCode::Eoverflow,
                        "guarded readdir",
                        &directory.path,
                    )
                    .with_message("directory exceeds the configured entry limit"));
                }
                let mut result = Vec::with_capacity(entries.len());
                for entry in entries {
                    let child = namespace
                        .nodes
                        .get(&entry.inode)
                        .ok_or_else(|| stale_guard(&directory.path, "guarded readdir"))?;
                    result.push(GuardedDirectoryEntry {
                        name: entry.name.clone(),
                        stats: child.stats.clone(),
                    });
                }
                Ok(GuardedReadResult::Directory {
                    stats: node.stats.clone(),
                    entries: result,
                })
            }
            GuardedRead::Readlink { target } => {
                let inode = check_path_guard(&namespace, &target, "guarded readlink")?;
                let node = namespace
                    .nodes
                    .get(&inode)
                    .ok_or_else(|| stale_guard(&target.path, "guarded readlink"))?;
                let NodeData::Symlink { target: link } = &node.data else {
                    return Err(error_with_path(
                        ErrorCode::Einval,
                        "guarded readlink",
                        &target.path,
                    ));
                };
                Ok(GuardedReadResult::Readlink {
                    stats: node.stats.clone(),
                    target: link.clone(),
                })
            }
        }
    }

    async fn guarded_mutation(&self, request: GuardedMutation) -> Result<GuardedMutationResult> {
        match request {
            GuardedMutation::Setattr { target, change } => {
                self.mutate(|namespace| {
                    apply_guarded_setattr(
                        namespace,
                        &target,
                        change,
                        self.inner.options.concurrent_writes,
                    )
                })
                .await?;
                Ok(GuardedMutationResult::Applied)
            }
            GuardedMutation::Open {
                parent,
                name,
                observed,
                flags,
                mode,
            } => {
                let path = guarded_child_path(&parent, &name, "open")?;
                let (handle, identity) = self
                    .open_flags_inner(&path, flags, mode, Some((&parent, &name, observed)), None)
                    .await?;
                Ok(GuardedMutationResult::Opened { handle, identity })
            }
            GuardedMutation::Mkdir { parent, name, mode } => {
                let path = guarded_child_path(&parent, &name, "mkdir")?;
                let inode = self
                    .mutate(|namespace| {
                        guarded_child_entry(
                            namespace,
                            &parent,
                            &name,
                            ObservedEntry::Any,
                            "mkdir",
                        )?;
                        apply_mkdir_mutation(
                            namespace,
                            &path,
                            mode,
                            self.inner.options.concurrent_writes,
                        )
                    })
                    .await?;
                Ok(GuardedMutationResult::Created(PathIdentity {
                    dev: 0,
                    ino: inode,
                }))
            }
            GuardedMutation::Symlink {
                parent,
                name,
                target,
            } => {
                let path = guarded_child_path(&parent, &name, "symlink")?;
                let inode = self
                    .mutate(|namespace| {
                        guarded_child_entry(
                            namespace,
                            &parent,
                            &name,
                            ObservedEntry::Any,
                            "symlink",
                        )?;
                        apply_symlink_mutation(
                            namespace,
                            &target,
                            &path,
                            self.inner.options.concurrent_writes,
                        )
                    })
                    .await?;
                Ok(GuardedMutationResult::Created(PathIdentity {
                    dev: 0,
                    ino: inode,
                }))
            }
            GuardedMutation::Mknod {
                parent,
                name,
                mode,
                dev,
            } => {
                let path = guarded_child_path(&parent, &name, "mknod")?;
                let inode = self
                    .mutate(|namespace| {
                        guarded_child_entry(
                            namespace,
                            &parent,
                            &name,
                            ObservedEntry::Any,
                            "mknod",
                        )?;
                        apply_mknod_mutation(
                            namespace,
                            &path,
                            mode,
                            dev,
                            self.inner.options.concurrent_writes,
                        )
                    })
                    .await?;
                Ok(GuardedMutationResult::Created(PathIdentity {
                    dev: 0,
                    ino: inode,
                }))
            }
            GuardedMutation::Unlink {
                parent,
                name,
                entry,
            } => {
                let path = guarded_child_path(&parent, &name, "unlink")?;
                let runtime = self.clone();
                self.mutate_with_removals(|namespace, removed| {
                    guarded_child_entry(namespace, &parent, &name, entry, "unlink")?;
                    apply_unlink_mutation(&runtime, namespace, &path, removed)
                })
                .await?;
                Ok(GuardedMutationResult::Applied)
            }
            GuardedMutation::Rmdir {
                parent,
                name,
                entry,
            } => {
                let path = guarded_child_path(&parent, &name, "rmdir")?;
                let runtime = self.clone();
                self.mutate_with_removals(|namespace, removed| {
                    guarded_child_entry(namespace, &parent, &name, entry, "rmdir")?;
                    apply_rmdir_mutation(&runtime, namespace, &path, removed)
                })
                .await?;
                Ok(GuardedMutationResult::Applied)
            }
            GuardedMutation::Rename {
                from_parent,
                from_name,
                source,
                to_parent,
                to_name,
                destination,
            } => {
                let old_path = guarded_child_path(&from_parent, &from_name, "rename")?;
                let new_path = guarded_child_path(&to_parent, &to_name, "rename")?;
                let runtime = self.clone();
                self.mutate_with_removals(|namespace, removed| {
                    guarded_child_entry(namespace, &from_parent, &from_name, source, "rename")?;
                    guarded_child_entry(namespace, &to_parent, &to_name, destination, "rename")?;
                    apply_rename_mutation(&runtime, namespace, &old_path, &new_path, removed)
                })
                .await?;
                Ok(GuardedMutationResult::Applied)
            }
            GuardedMutation::Link {
                source,
                to_parent,
                to_name,
                destination,
            } => {
                let new_path = guarded_child_path(&to_parent, &to_name, "link")?;
                self.mutate(|namespace| {
                    check_path_guard(namespace, &source, "link")?;
                    guarded_child_entry(namespace, &to_parent, &to_name, destination, "link")?;
                    apply_link_mutation(
                        namespace,
                        &source.path,
                        &new_path,
                        self.inner.options.concurrent_writes,
                    )
                })
                .await?;
                Ok(GuardedMutationResult::Applied)
            }
        }
    }

    fn supports_clean_read_close(&self) -> bool {
        self.lock_free_reads()
            && self.inner.options.atime_policy == AtimePolicy::NoAtime
            && !self.inner.options.read_lease_cache_window.is_zero()
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            handles: true,
            hardlinks: true,
            symlinks: true,
            permissions: true,
            times: true,
            truncate: true,
            atomic_rename: true,
            case_sensitive: true,
            statfs: true,
            read_only: false,
            durable_writes: self.inner.metadata.durable() && self.inner.blocks.durable(),
            mknod: true,
        }
    }

    async fn stat(&self, path: &str) -> Result<Stats> {
        self.inspect_path(path, true, |inode, node| self.view_stats(inode, node))
            .await
    }

    async fn stat_with_content_tag(&self, path: &str) -> Result<(Stats, Option<String>)> {
        self.inspect_path(path, true, |inode, node| {
            Ok((self.view_stats(inode, node)?, layout_tag(node)))
        })
        .await
    }

    fn try_cached_file_snapshot(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> Result<Option<mount_rs_core::driver::CachedFileSnapshot>> {
        let Some((_lifecycle, node)) = self.file_snapshot_source(path, max_bytes)? else {
            return Ok(None);
        };
        let NodeData::File(layout) = &node.data else {
            return Ok(None);
        };
        let size = node.stats.size;
        // Do not pin a large allocation for a small slice. Let the
        // regular reader handle holes, partial blocks and long lists.
        let extents = &layout.extents;
        if extents.is_empty() || extents.len() > 8 {
            return Ok(None);
        }
        let mut end = 0;
        for e in extents {
            if e.file_offset != end || e.block_offset != 0 || e.length == 0 || e.length > size - end
            {
                return Ok(None);
            }
            end += e.length;
        }
        if end != size {
            return Ok(None);
        }
        let Some(bytes) = self.inner.blocks.try_share_blocks(extents) else {
            return Ok(None);
        };
        // Check the provider's result before exposing a complete file.
        if bytes.len() != extents.len()
            || bytes
                .iter()
                .zip(extents)
                .any(|(block, e)| block.as_ref().len() as u64 != e.length)
        {
            return Err(FsError::backend("invalid cached block lengths"));
        }
        // Expiry requires the async lease check in the normal reader.
        if !self.lease_is_cached() {
            return Ok(None);
        }
        self.check_download_runtime()?;
        Ok(Some(mount_rs_core::driver::CachedFileSnapshot {
            bytes,
            stats: node.stats.clone(),
            content_tag: layout_tag(&node),
        }))
    }

    async fn read_file_snapshot(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> Result<Option<mount_rs_core::FileReadSnapshot>> {
        let Some((_lifecycle, node)) = self.file_snapshot_source(path, max_bytes)? else {
            return Ok(None);
        };
        let NodeData::File(layout) = &node.data else {
            return Ok(None);
        };
        let size = node.stats.size;
        let mut bytes = vec![0; size as usize];
        read_layout_into(
            &self.inner.blocks,
            layout,
            size,
            0,
            &mut bytes,
            path,
            "read",
        )
        .await?;
        self.read_lease(false).await?;
        self.check_download_runtime()?;
        Ok(Some(mount_rs_core::FileReadSnapshot {
            stats: node.stats.clone(),
            content_tag: layout_tag(&node),
            bytes,
        }))
    }

    async fn content_tag(&self, path: &str) -> Result<Option<String>> {
        self.inspect_path(path, true, |_, node| Ok(layout_tag(node)))
            .await
    }

    async fn lstat(&self, path: &str) -> Result<Stats> {
        self.inspect_path(path, false, |inode, node| self.view_stats(inode, node))
            .await
    }

    async fn statfs(&self, path: &str) -> Result<StatsFs> {
        let _gate = if self.lock_free_reads() {
            self.read_lease(true).await?;
            None
        } else {
            let gate_profile = Span::new(Event::GateWait);
            let gate = self.inner.gate.lock().await;
            drop(gate_profile);
            self.validate_lease().await?;
            Some(gate)
        };
        let namespace = self.read_view()?;
        resolve(&namespace, path, true, "statfs")?;
        const BLOCKS: u64 = 1024 * 1024;
        const FILES: u64 = 1024 * 1024;
        // Match the logical mountx filesystem accounting, not the physical
        // provider's retained immutable objects or 512-byte stat.blocks units.
        let used_blocks = namespace
            .nodes
            .values()
            .filter(|node| node.stats.nlink > 0)
            .fold(0_u64, |total, node| {
                total.saturating_add(node.stats.size.div_ceil(BLOCK_SIZE))
            });
        Ok(StatsFs {
            filesystem_type: 0x0102_1994,
            block_size: BLOCK_SIZE,
            blocks: BLOCKS,
            blocks_free: BLOCKS.saturating_sub(used_blocks),
            blocks_available: BLOCKS.saturating_sub(used_blocks),
            files: FILES,
            files_free: FILES
                .saturating_sub(u64::try_from(namespace.nodes.len()).unwrap_or(u64::MAX)),
        })
    }

    async fn syncfs(&self) -> Result<()> {
        ChunkedFs::syncfs(self).await
    }

    async fn readdir(&self, path: &str) -> Result<Vec<DirEntry>> {
        self.read_directory(path, usize::MAX, None)
            .await
            .map(|(entries, _)| entries)
    }

    async fn readdir_bounded(&self, path: &str, max_entries: usize) -> Result<Vec<DirEntry>> {
        self.read_directory(path, max_entries, None)
            .await
            .map(|(entries, _)| entries)
    }

    async fn readdir_page_bounded(
        &self,
        path: &str,
        max_entries: usize,
        page: DirectoryPage<'_>,
    ) -> Result<(Vec<DirEntry>, bool)> {
        self.read_directory(path, max_entries, Some(page)).await
    }

    async fn write_file(&self, path: &str, data: &[u8]) -> Result<()> {
        self.write_file_atomic(path, ReplacementBytes::Borrowed(data), false)
            .await
            .map(|_| ())
    }

    async fn write_file_owned(&self, path: &str, data: Vec<u8>) -> Result<()> {
        self.replace_owned(path, data, false).await.map(|_| ())
    }

    async fn open(&self, path: &str, flags: &str, mode: u32) -> Result<Arc<dyn FileHandle>> {
        let parsed = OpenFlags::parse(flags, path)?;
        self.open_flags(path, parsed, mode).await
    }

    fn supports_parallel_create_entries(&self) -> bool {
        self.lock_free_reads()
            && self.inner.options.writeback
            && !self.inner.options.inode_updates
            && self.inner.options.atime_policy == AtimePolicy::NoAtime
    }

    async fn try_create_entries(
        &self,
        requests: &[CreateEntryRequest],
    ) -> Result<Option<CreatedEntries>> {
        if !self.supports_parallel_create_entries()
            || requests.is_empty()
            || requests.iter().any(|request| {
                let flags = request.flags;
                !flags.create
                    || !flags.exclusive
                    || (!flags.read && !flags.write)
                    || !flags.has_valid_truncate_access()
            })
        {
            return Ok(None);
        }
        let _gate = self.inner.gate.lock().await;
        self.ensure_operation_lease().await?;
        let (mut namespace, revision) = self.snapshot()?;
        let mut parents = BTreeMap::new();
        let mut prepared = Vec::with_capacity(requests.len());
        for request in requests {
            let result = (|| {
                let entry = walk(&namespace, &request.path, false, "open", 0)?;
                if entry.node.is_some() {
                    return Err(error_with_path(ErrorCode::Eexist, "open", &entry.path));
                }
                let fd = self.inner.state.allocate_fd()?;
                let inode = create_regular_entry(
                    &mut namespace,
                    &entry,
                    request.mode,
                    Some((request.uid, request.gid)),
                    false,
                )?;
                if entry.path == request.path
                    && let Some(parent) = request.parent()
                {
                    parents.insert(parent, entry.parent);
                }
                let stats = namespace
                    .nodes
                    .get(&inode)
                    .expect("newly created file")
                    .stats
                    .clone();
                Ok((inode, fd, stats))
            })();
            prepared.push(result);
        }
        let parents = parents
            .into_iter()
            .filter_map(|(path, inode)| {
                let node = namespace.nodes.get(&inode)?;
                Some((path.to_owned(), node.stats.clone()))
            })
            .collect();
        if prepared.iter().any(Result::is_ok) {
            self.publish_namespace(revision, namespace, false).await?;
        }
        let mut state = self.lock_state()?;
        let entries = requests
            .iter()
            .zip(prepared)
            .map(|(request, result)| {
                let (inode, fd, stats) = result?;
                Self::register_open(&mut state, inode)?;
                let handle = self.new_open_handle(inode, request.path.clone(), fd, request.flags);
                Ok(Some((handle, stats)))
            })
            .collect();
        Ok(Some(CreatedEntries { entries, parents }))
    }

    async fn try_open_with_create_owner(
        &self,
        path: &str,
        flags: OpenFlags,
        mode: u32,
        uid: u32,
        gid: u32,
    ) -> Result<Option<Arc<dyn FileHandle>>> {
        if !flags.create
            || !self.lock_free_reads()
            || (self.inner.options.writeback && !flags.exclusive)
        {
            return Ok(None);
        }
        self.open_flags_inner(path, flags, mode, None, Some((uid, gid)))
            .await
            .map(|(handle, _)| Some(handle))
    }

    async fn open_flags(
        &self,
        path: &str,
        flags: OpenFlags,
        mode: u32,
    ) -> Result<Arc<dyn FileHandle>> {
        self.open_flags_inner(path, flags, mode, None, None)
            .await
            .map(|(handle, _)| handle)
    }

    async fn mkdir(&self, path: &str, options: MkdirOptions) -> Result<Option<String>> {
        let normalized = normalize_path(path);
        self.mutate(|namespace| {
            let mode = S_IFDIR | (options.mode.unwrap_or(0o777) & !namespace.umask & 0o7777);
            if options.recursive {
                let mut current = String::from("/");
                let mut first_created = None;
                for segment in split_path(&normalized) {
                    if current != "/" {
                        current.push('/');
                    }
                    current.push_str(&segment);
                    let entry = walk(namespace, &current, true, "mkdir", 0)?;
                    if let Some(inode) = entry.node {
                        let node = namespace
                            .nodes
                            .get(&inode)
                            .ok_or_else(|| error_with_path(ErrorCode::Estale, "mkdir", &current))?;
                        if !matches!(node.data, NodeData::Directory { .. }) {
                            return Err(error_with_path(
                                if current == normalized {
                                    ErrorCode::Eexist
                                } else {
                                    ErrorCode::Enotdir
                                },
                                "mkdir",
                                &current,
                            ));
                        }
                    } else {
                        let inode = namespace.next_inode;
                        namespace.next_inode =
                            namespace.next_inode.checked_add(1).ok_or_else(|| {
                                error_with_path(ErrorCode::Eoverflow, "mkdir", &current)
                            })?;
                        namespace.nodes.insert(
                            inode,
                            new_directory_node(
                                inode,
                                mode,
                                namespace.default_uid,
                                namespace.default_gid,
                            ),
                        );
                        add_entry(
                            namespace,
                            entry.parent,
                            entry.name().to_owned(),
                            inode,
                            "mkdir",
                            &current,
                            self.inner.options.concurrent_writes,
                        )?;
                        first_created.get_or_insert(current.clone());
                    }
                }
                Ok(first_created)
            } else {
                apply_mkdir_mutation(
                    namespace,
                    &normalized,
                    mode,
                    self.inner.options.concurrent_writes,
                )
                .map(|_| None)
            }
        })
        .await
    }

    async fn rmdir(&self, path: &str) -> Result<()> {
        let normalized = normalize_path(path);
        let runtime = self.clone();
        self.mutate_with_removals(|namespace, removed| {
            apply_rmdir_mutation(&runtime, namespace, &normalized, removed)
        })
        .await
    }

    async fn unlink(&self, path: &str) -> Result<()> {
        let normalized = normalize_path(path);
        let _writers = self.admit_reuse_writer().await;
        let _lifecycle = self.inner.lifecycle.read().await;
        self.submit_unlink_mutation(normalized).await
    }

    async fn rename(&self, old_path: &str, new_path: &str) -> Result<()> {
        let old_normalized = normalize_path(old_path);
        let new_normalized = normalize_path(new_path);
        let runtime = self.clone();
        self.mutate_with_removals(|namespace, removed| {
            apply_rename_mutation(
                &runtime,
                namespace,
                &old_normalized,
                &new_normalized,
                removed,
            )
        })
        .await
    }

    async fn link(&self, existing_path: &str, new_path: &str) -> Result<()> {
        let existing = normalize_path(existing_path);
        let new_path = normalize_path(new_path);
        self.mutate(|namespace| {
            apply_link_mutation(
                namespace,
                &existing,
                &new_path,
                self.inner.options.concurrent_writes,
            )
        })
        .await
    }

    async fn symlink(&self, target: &str, path: &str) -> Result<()> {
        let normalized = normalize_path(path);
        self.mutate(|namespace| {
            apply_symlink_mutation(
                namespace,
                target,
                &normalized,
                self.inner.options.concurrent_writes,
            )
            .map(|_| ())
        })
        .await
    }

    async fn readlink(&self, path: &str) -> Result<String> {
        let _gate = if self.lock_free_reads() {
            self.read_lease(false).await?;
            None
        } else {
            let gate_profile = Span::new(Event::GateWait);
            let gate = self.inner.gate.lock().await;
            drop(gate_profile);
            self.ensure_operation_lease().await?;
            Some(gate)
        };
        let namespace = self.read_view()?;
        let normalized = normalize_path(path);
        let inode = resolve(&namespace, &normalized, false, "readlink")?;
        match &namespace
            .nodes
            .get(&inode)
            .ok_or_else(|| error_with_path(ErrorCode::Estale, "readlink", &normalized))?
            .data
        {
            NodeData::Symlink { target } => Ok(target.clone()),
            _ => Err(error_with_path(ErrorCode::Einval, "readlink", &normalized)),
        }
    }

    async fn chmod(&self, path: &str, mode: u32) -> Result<()> {
        let normalized = normalize_path(path);
        self.mutate(|namespace| {
            let inode = resolve(namespace, &normalized, true, "chmod")?;
            let node = namespace
                .nodes
                .get_mut(&inode)
                .ok_or_else(|| error_with_path(ErrorCode::Estale, "chmod", &normalized))?;
            node.stats.mode = (node.stats.mode & S_IFMT) | (mode & 0o7777);
            touch_changed(&mut node.stats, self.inner.options.concurrent_writes)?;
            Ok(())
        })
        .await
    }

    async fn chown(&self, path: &str, uid: u32, gid: u32) -> Result<()> {
        self.chown_path(path, uid, gid, true, "chown").await
    }

    async fn lchown(&self, path: &str, uid: u32, gid: u32) -> Result<()> {
        self.chown_path(path, uid, gid, false, "lchown").await
    }

    async fn truncate(&self, path: &str, length: u64) -> Result<()> {
        let normalized = normalize_path(path);
        if self.inner.options.inode_updates {
            let _lifecycle = self.inner.lifecycle.read().await;
            return self
                .truncate_selected_inode(None, &normalized, length)
                .await;
        }
        self.mutate(|namespace| {
            let inode = resolve(namespace, &normalized, true, "truncate")?;
            let node = namespace
                .nodes
                .get(&inode)
                .ok_or_else(|| error_with_path(ErrorCode::Estale, "truncate", &normalized))?;
            let layout = resized_layout(node, length, "truncate", &normalized, ErrorCode::Einval)?;
            let changed = file_after_write(
                node.stats.clone(),
                layout,
                length,
                self.inner.options.concurrent_writes,
            )?;
            namespace.nodes.insert_snapshot(inode, changed);
            Ok(())
        })
        .await
    }

    fn supports_set_times_with_stat(&self) -> bool {
        self.inner.options.atime_policy == AtimePolicy::NoAtime
    }

    async fn try_set_times_with_stat(
        &self,
        target: &PathGuard,
        atime_ms: Option<i64>,
        mtime_ms: Option<i64>,
    ) -> Result<Option<Stats>> {
        if !self.supports_set_times_with_stat() {
            return Ok(None);
        }
        self.mutate(|namespace| {
            apply_guarded_setattr(
                namespace,
                target,
                GuardedSetattr {
                    atime_ms,
                    mtime_ms,
                    ..Default::default()
                },
                self.inner.options.concurrent_writes,
            )
        })
        .await
        .map(Some)
    }

    async fn utimes(&self, path: &str, atime_ms: i64, mtime_ms: i64) -> Result<()> {
        self.utimes_path(path, atime_ms, mtime_ms, true, "utimes")
            .await
    }

    async fn lutimes(&self, path: &str, atime_ms: i64, mtime_ms: i64) -> Result<()> {
        self.utimes_path(path, atime_ms, mtime_ms, false, "lutimes")
            .await
    }

    async fn mknod(&self, path: &str, mode: u32, dev: u64) -> Result<()> {
        let normalized = normalize_path(path);
        self.mutate(|namespace| {
            apply_mknod_mutation(
                namespace,
                &normalized,
                mode,
                dev,
                self.inner.options.concurrent_writes,
            )
            .map(|_| ())
        })
        .await
    }
}

fn apply_rmdir_mutation<M, B>(
    runtime: &ChunkedFs<M, B>,
    namespace: &mut Namespace,
    path: &str,
    removed: &mut RemovedNodes,
) -> Result<()>
where
    M: MetadataStore + 'static,
    B: BlockStore + 'static,
{
    let normalized = normalize_path(path);

    let entry = walk(namespace, &normalized, false, "rmdir", 0)?;
    let inode = entry
        .node
        .ok_or_else(|| error_with_path(ErrorCode::Enoent, "rmdir", &entry.path))?;
    if inode == namespace.root {
        return Err(error_with_path(ErrorCode::Ebusy, "rmdir", &entry.path));
    }
    let node = namespace
        .nodes
        .get(&inode)
        .ok_or_else(|| error_with_path(ErrorCode::Estale, "rmdir", &entry.path))?;
    if !matches!(node.data, NodeData::Directory { .. }) {
        return Err(error_with_path(ErrorCode::Enotdir, "rmdir", &entry.path));
    }
    if let NodeData::Directory { entries } = &node.data
        && !entries.is_empty()
    {
        return Err(error_with_path(ErrorCode::Enotempty, "rmdir", &entry.path));
    }
    runtime.remove_entry(namespace, &entry, "rmdir", removed)
}

fn apply_rename_mutation<M, B>(
    runtime: &ChunkedFs<M, B>,
    namespace: &mut Namespace,
    old_path: &str,
    new_path: &str,
    removed: &mut RemovedNodes,
) -> Result<()>
where
    M: MetadataStore + 'static,
    B: BlockStore + 'static,
{
    let old_normalized = normalize_path(old_path);
    let new_normalized = normalize_path(new_path);

    let from = walk(namespace, &old_normalized, false, "rename", 0)?;
    let source = from.node.ok_or_else(|| {
        error_with_path(ErrorCode::Enoent, "rename", &old_normalized)
            .with_dest(new_normalized.clone())
    })?;
    // Resolve the destination first, as in memfs. Renaming a directory
    // to itself is a no-op even at the root, but the root can never move.
    let to = walk(namespace, &new_normalized, false, "rename", 0)?;
    if to.node == Some(source) {
        return Ok(());
    }
    if source == namespace.root {
        return Err(error_with_path(
            ErrorCode::Einval,
            "rename",
            &old_normalized,
        ));
    }
    let source_is_dir = namespace
        .nodes
        .get(&source)
        .is_some_and(|node| matches!(node.data, NodeData::Directory { .. }));
    if source_is_dir && is_path_inside(&to.path, &from.path) {
        return Err(
            error_with_path(ErrorCode::Einval, "rename", &old_normalized)
                .with_dest(new_normalized.clone()),
        );
    }
    if let Some(destination) = to.node {
        let destination_is_dir = namespace
            .nodes
            .get(&destination)
            .is_some_and(|node| matches!(node.data, NodeData::Directory { .. }));
        if source_is_dir {
            if !destination_is_dir {
                return Err(
                    error_with_path(ErrorCode::Enotdir, "rename", &old_normalized)
                        .with_dest(new_normalized.clone()),
                );
            }
            if let Some(NodeMetadata {
                data: NodeData::Directory { entries },
                ..
            }) = namespace.nodes.get(&destination)
                && !entries.is_empty()
            {
                return Err(
                    error_with_path(ErrorCode::Enotempty, "rename", &old_normalized)
                        .with_dest(new_normalized.clone()),
                );
            }
        } else if destination_is_dir {
            return Err(
                error_with_path(ErrorCode::Eisdir, "rename", &old_normalized)
                    .with_dest(new_normalized.clone()),
            );
        }
        runtime.remove_entry(namespace, &to, "rename", removed)?;
    }
    detach_entry(
        namespace,
        from.parent,
        from.name(),
        false,
        "rename",
        &from.path,
        runtime.inner.options.concurrent_writes,
    )?;
    add_entry(
        namespace,
        to.parent,
        to.name().to_owned(),
        source,
        "rename",
        &to.path,
        runtime.inner.options.concurrent_writes,
    )?;
    if let Some(node) = namespace.nodes.get_mut(&source) {
        touch_changed(&mut node.stats, runtime.inner.options.concurrent_writes)?;
    }
    Ok(())
}

fn apply_link_mutation(
    namespace: &mut Namespace,
    existing_path: &str,
    target_path: &str,
    concurrent: bool,
) -> Result<()> {
    let existing = normalize_path(existing_path);
    let new_path = normalize_path(target_path);

    let from = walk(namespace, &existing, false, "link", 0)?;
    let inode = from.node.ok_or_else(|| {
        error_with_path(ErrorCode::Enoent, "link", &from.path).with_dest(new_path.clone())
    })?;
    if namespace
        .nodes
        .get(&inode)
        .is_some_and(|node| matches!(node.data, NodeData::Directory { .. }))
    {
        return Err(
            error_with_path(ErrorCode::Eperm, "link", &from.path).with_dest(new_path.clone())
        );
    }
    let to = walk(namespace, &new_path, false, "link", 0)?;
    if to.node.is_some() {
        return Err(error_with_path(ErrorCode::Eexist, "link", &to.path));
    }
    if let Some(node) = namespace.nodes.get_mut(&inode) {
        node.stats.nlink = node
            .stats
            .nlink
            .checked_add(1)
            .ok_or_else(|| error_with_path(ErrorCode::Emlink, "link", &from.path))?;
        touch_changed(&mut node.stats, concurrent)?;
    }
    add_entry(
        namespace,
        to.parent,
        to.name().to_owned(),
        inode,
        "link",
        &to.path,
        concurrent,
    )
}

fn apply_mkdir_mutation(
    namespace: &mut Namespace,
    path: &str,
    mode: u32,
    concurrent: bool,
) -> Result<InodeId> {
    let normalized = normalize_path(path);
    let entry = walk(namespace, &normalized, false, "mkdir", 0)?;
    if entry.node.is_some() {
        return Err(error_with_path(ErrorCode::Eexist, "mkdir", &entry.path));
    }
    let inode = namespace.next_inode;
    namespace.next_inode = namespace
        .next_inode
        .checked_add(1)
        .ok_or_else(|| error_with_path(ErrorCode::Eoverflow, "mkdir", &normalized))?;
    let mode = S_IFDIR | (mode & !namespace.umask & 0o7777);
    namespace.nodes.insert(
        inode,
        new_directory_node(inode, mode, namespace.default_uid, namespace.default_gid),
    );
    add_entry(
        namespace,
        entry.parent,
        entry.name().to_owned(),
        inode,
        "mkdir",
        &entry.path,
        concurrent,
    )?;
    Ok(inode)
}

fn apply_symlink_mutation(
    namespace: &mut Namespace,
    target: &str,
    path: &str,
    concurrent: bool,
) -> Result<InodeId> {
    let normalized = normalize_path(path);

    if target.is_empty() {
        return Err(
            error_with_path(ErrorCode::Enoent, "symlink", target).with_dest(normalized.clone())
        );
    }
    let entry = walk(namespace, &normalized, false, "symlink", 0)?;
    if entry.node.is_some() {
        return Err(error_with_path(ErrorCode::Eexist, "symlink", &entry.path));
    }
    let inode = namespace.next_inode;
    namespace.next_inode = namespace
        .next_inode
        .checked_add(1)
        .ok_or_else(|| error_with_path(ErrorCode::Eoverflow, "symlink", &normalized))?;
    let timestamp = now_ms();
    namespace.nodes.insert(
        inode,
        NodeMetadata {
            stats: Stats {
                dev: 0,
                ino: inode,
                mode: mount_rs_core::types::S_IFLNK | 0o777,
                nlink: 1,
                uid: namespace.default_uid,
                gid: namespace.default_gid,
                rdev: 0,
                size: u64::try_from(target.len())
                    .map_err(|_| error_with_path(ErrorCode::Efbig, "symlink", &entry.path))?,
                blksize: BLOCK_SIZE,
                blocks: u64::try_from(target.len())
                    .map_err(|_| error_with_path(ErrorCode::Efbig, "symlink", &entry.path))?
                    .div_ceil(512),
                atime_ms: timestamp,
                mtime_ms: timestamp,
                ctime_ms: timestamp,
                birthtime_ms: timestamp,
            },
            data: NodeData::Symlink {
                target: target.to_owned(),
            },
        },
    );
    add_entry(
        namespace,
        entry.parent,
        entry.name().to_owned(),
        inode,
        "symlink",
        &entry.path,
        concurrent,
    )?;
    Ok(inode)
}

fn apply_mknod_mutation(
    namespace: &mut Namespace,
    path: &str,
    mode: u32,
    dev: u64,
    concurrent: bool,
) -> Result<InodeId> {
    let normalized = normalize_path(path);

    let entry = walk(namespace, &normalized, false, "mknod", 0)?;
    if entry.node.is_some() {
        return Err(error_with_path(ErrorCode::Eexist, "mknod", &entry.path));
    }
    let kind = FileType::from_mode(mode);
    if !kind.is_special() && kind != FileType::File {
        return Err(error_with_path(ErrorCode::Eperm, "mknod", &entry.path));
    }
    let inode = namespace.next_inode;
    namespace.next_inode = namespace
        .next_inode
        .checked_add(1)
        .ok_or_else(|| error_with_path(ErrorCode::Eoverflow, "mknod", &normalized))?;
    let timestamp = now_ms();
    let mode = kind.mode_bits() | (mode & !S_IFMT & !namespace.umask & 0o7777);
    namespace.nodes.insert(
        inode,
        NodeMetadata {
            stats: Stats {
                dev: 0,
                ino: inode,
                mode,
                nlink: 1,
                uid: namespace.default_uid,
                gid: namespace.default_gid,
                rdev: if matches!(kind, FileType::BlockDevice | FileType::CharacterDevice) {
                    dev
                } else {
                    0
                },
                size: 0,
                blksize: BLOCK_SIZE,
                blocks: 0,
                atime_ms: timestamp,
                mtime_ms: timestamp,
                ctime_ms: timestamp,
                birthtime_ms: timestamp,
            },
            data: if kind == FileType::File {
                NodeData::File(FileLayout {
                    chunker: namespace.default_chunker.clone(),
                    extents: Vec::new(),
                })
            } else {
                NodeData::Special
            },
        },
    );
    add_entry(
        namespace,
        entry.parent,
        entry.name().to_owned(),
        inode,
        "mknod",
        &entry.path,
        concurrent,
    )?;
    Ok(inode)
}

fn mutation_reply(request: MutationRequest, result: Result<MutationResult>) -> bool {
    match request {
        MutationRequest::WholeFile {
            mutation,
            reply,
            retry_busy,
            ..
        } => {
            let answer = match result {
                Ok(MutationResult::WholeFile(WholeFileMutationResult::Committed)) => {
                    Ok(WholeFileReply::Committed)
                }
                Ok(MutationResult::WholeFile(WholeFileMutationResult::Conflict)) => {
                    Ok(WholeFileReply::Replay(mutation.layout))
                }
                Err(error) if retry_busy && error.code == ErrorCode::Eagain => {
                    Ok(WholeFileReply::Replay(mutation.layout))
                }
                Err(error) => Err(error),
                Ok(MutationResult::Unit | MutationResult::RetryWrite) => {
                    Err(FsError::new(ErrorCode::Eio)
                        .with_syscall("write")
                        .with_message("mutation batch returned the wrong result type"))
                }
            };
            reply.send(answer).is_ok()
        }
        MutationRequest::WriteAt { reply, .. } | MutationRequest::Unlink { reply, .. } => {
            reply.send(result).is_ok()
        }
    }
}

/// Apply to the unpublished batch snapshot. A conflict or error must
/// leave it unchanged so that other requests can still commit.
fn apply_whole_file_mutation(
    namespace: &mut Namespace,
    current_revision: u64,
    mutation: &mut WholeFileMutation,
    options: &ChunkedOptions,
) -> Result<WholeFileMutationResult> {
    let concurrent = options.concurrent_writes;
    // An exclusive owner can reuse prepared bytes across its own revisions
    // after rechecking the path and layout below. A changed default chunker
    // on create or another owner's publication requires a full replay.
    let revision_matches = current_revision == mutation.expected_revision
        || (!concurrent
            && !options.delegated
            && (!mutation.new_inode || mutation.layout.chunker == namespace.default_chunker));
    if mutation.new_inode {
        let entry = walk(namespace, &mutation.path, true, "open", 0)?;
        if !revision_matches || entry.node.is_some() {
            return Ok(WholeFileMutationResult::Conflict);
        }
        // Earlier creates in this batch may have taken the inode that
        // was available during preparation.
        let inode = namespace.next_inode;
        let next = inode
            .checked_add(1)
            .ok_or_else(|| error_with_path(ErrorCode::Eoverflow, "open", &mutation.path))?;
        let mut node = new_file_node(
            inode,
            S_IFREG | (0o666 & !namespace.umask & 0o7777),
            namespace.default_uid,
            namespace.default_gid,
            layout_for_attempt(&mut mutation.layout, concurrent),
        );
        set_file_size(&mut node.stats, mutation.data_length);
        touch_modified(&mut node.stats, concurrent)?;
        if namespace.nodes.contains_key(&inode) {
            return Err(error_with_path(ErrorCode::Eio, "open", &mutation.path));
        }
        namespace.nodes.insert(inode, node);
        if let Err(error) = add_entry(
            namespace,
            entry.parent,
            entry.name().to_owned(),
            inode,
            "open",
            &entry.path,
            concurrent,
        ) {
            namespace.nodes.remove(&inode);
            return Err(error);
        }
        namespace.next_inode = next;
        return Ok(WholeFileMutationResult::Committed);
    }

    if !revision_matches {
        return Ok(WholeFileMutationResult::Conflict);
    }
    // A same-batch unlink or rename can leave the old inode as a concurrent
    // tombstone. Path-based writeFile must not acknowledge bytes on an inode
    // that the requested path no longer names.
    if walk(namespace, &mutation.path, true, "write", 0)
        .ok()
        .and_then(|entry| entry.node)
        != Some(mutation.inode)
    {
        return Ok(WholeFileMutationResult::Conflict);
    }
    let Some(target) = namespace.nodes.get(&mutation.inode) else {
        return Ok(WholeFileMutationResult::Conflict);
    };
    // An unconditional whole-file replacement preserves no bytes
    // from the old layout. An exclusive owner can order it after
    // another write to this very inode, using the latest attributes.
    // Checking the path above and the chunker here is essential.
    let replaces_current = !concurrent
        && !options.delegated
        && matches!(&target.data,NodeData::File(layout) if layout.chunker == mutation.layout.chunker);
    if !replaces_current
        && !mutation
            .original
            .as_ref()
            .is_some_and(|original| write_base_unchanged(target, original))
    {
        return Ok(WholeFileMutationResult::Conflict);
    }
    // Keep the up-to-date attributes, including any intervening
    // metadata changes. Neither conflict checks nor replacement
    // need to take a private copy of the old block layout.
    let mut stats = target.stats.clone();
    touch_modified(&mut stats, concurrent)?;
    set_file_size(&mut stats, mutation.data_length);
    let replacement = NodeMetadata {
        stats,
        data: NodeData::File(layout_for_attempt(&mut mutation.layout, concurrent)),
    };
    namespace.nodes.insert_snapshot(mutation.inode, replacement);
    Ok(WholeFileMutationResult::Committed)
}

fn apply_unlink_mutation<M, B>(
    runtime: &ChunkedFs<M, B>,
    namespace: &mut Namespace,
    path: &str,
    removed: &mut RemovedNodes,
) -> Result<()>
where
    M: MetadataStore + 'static,
    B: BlockStore + 'static,
{
    let entry = walk(namespace, path, false, "unlink", 0)?;
    let inode = entry
        .node
        .ok_or_else(|| error_with_path(ErrorCode::Enoent, "unlink", &entry.path))?;
    let node = namespace
        .nodes
        .get(&inode)
        .ok_or_else(|| error_with_path(ErrorCode::Estale, "unlink", &entry.path))?;
    if matches!(node.data, NodeData::Directory { .. }) {
        return Err(error_with_path(ErrorCode::Eisdir, "unlink", &entry.path));
    }
    runtime.remove_entry(namespace, &entry, "unlink", removed)
}

fn validate_checkout_path(path: &str) -> Result<()> {
    if !path.starts_with('/') || path.contains('\0') {
        return Err(FsError::new(ErrorCode::Einval)
            .with_message("checkout path must be a nonempty absolute virtual path without NUL"));
    }
    Ok(())
}

/// Construct the empty namespace used when opening a fresh volume, without
/// acquiring its writer lease or publishing it to a metadata store.
pub fn initial_namespace(options: &ChunkedOptions) -> Result<Namespace> {
    // Capture the serialized configuration once. Besides avoiding needless
    // work, this makes validation and persistence one logical decision for a
    // custom chunker whose config is computed at runtime.
    let default_chunker = options.chunker.config();
    default_chunker.validate()?;
    let timestamp = now_ms();
    let root_mode = S_IFDIR | (options.root_mode & 0o7777);
    let mut nodes = BTreeMap::new();
    nodes.insert(
        1,
        NodeMetadata {
            stats: Stats {
                dev: 0,
                ino: 1,
                mode: root_mode,
                nlink: 2,
                uid: options.uid,
                gid: options.gid,
                rdev: 0,
                size: BLOCK_SIZE,
                blksize: BLOCK_SIZE,
                blocks: BLOCK_SIZE.div_ceil(512),
                atime_ms: timestamp,
                mtime_ms: timestamp,
                ctime_ms: timestamp,
                birthtime_ms: timestamp,
            },
            data: NodeData::Directory {
                entries: Vec::new(),
            },
        },
    );
    Ok(Namespace {
        format_version: NAMESPACE_FORMAT_VERSION,
        root: 1,
        next_inode: 2,
        default_uid: options.uid,
        default_gid: options.gid,
        umask: options.umask,
        default_chunker,
        nodes: nodes.into(),
    })
}

fn new_file_node(
    inode: InodeId,
    mode: u32,
    uid: u32,
    gid: u32,
    layout: FileLayout,
) -> NodeMetadata {
    let timestamp = now_ms();
    NodeMetadata {
        stats: base_stats(inode, mode, uid, gid, 1, 0, 0),
        data: NodeData::File(layout),
    }
    .with_times(timestamp)
}

fn new_directory_node(inode: InodeId, mode: u32, uid: u32, gid: u32) -> NodeMetadata {
    let timestamp = now_ms();
    NodeMetadata {
        stats: base_stats(
            inode,
            mode,
            uid,
            gid,
            2,
            BLOCK_SIZE,
            BLOCK_SIZE.div_ceil(512),
        ),
        data: NodeData::Directory {
            entries: Vec::new(),
        },
    }
    .with_times(timestamp)
}

trait NodeMetadataTimes {
    fn with_times(self, timestamp: i64) -> Self;
}

impl NodeMetadataTimes for NodeMetadata {
    fn with_times(mut self, timestamp: i64) -> Self {
        self.stats.atime_ms = timestamp;
        self.stats.mtime_ms = timestamp;
        self.stats.ctime_ms = timestamp;
        self.stats.birthtime_ms = timestamp;
        self
    }
}

fn base_stats(
    inode: InodeId,
    mode: u32,
    uid: u32,
    gid: u32,
    nlink: u64,
    size: u64,
    blocks: u64,
) -> Stats {
    Stats {
        dev: 0,
        ino: inode,
        mode,
        nlink,
        uid,
        gid,
        rdev: 0,
        size,
        blksize: BLOCK_SIZE,
        blocks,
        atime_ms: 0,
        mtime_ms: 0,
        ctime_ms: 0,
        birthtime_ms: 0,
    }
}

fn collect_block_roots(
    namespace: &Namespace,
    live: &mut BTreeSet<mount_rs_core::storage::BlockId>,
) {
    for node in namespace.nodes.values() {
        collect_block_roots_from_node(node, live);
    }
}

fn collect_block_roots_from_node(
    node: &NodeMetadata,
    live: &mut BTreeSet<mount_rs_core::storage::BlockId>,
) {
    let NodeData::File(layout) = &node.data else {
        return;
    };
    live.extend(layout.extents.iter().map(|extent| extent.block.clone()));
}

fn set_file_size(stats: &mut Stats, size: u64) {
    stats.size = size;
    stats.blocks = size.div_ceil(512);
}

fn touch_modified(stats: &mut Stats, concurrent: bool) -> Result<()> {
    touch_modified_at(stats, now_ms(), concurrent)
}

fn touch_changed(stats: &mut Stats, concurrent: bool) -> Result<()> {
    touch_changed_at(stats, now_ms(), concurrent)
}

fn touch_changed_at(stats: &mut Stats, now: i64, concurrent: bool) -> Result<()> {
    stats.ctime_ms = if concurrent {
        next_concurrent_time(stats.ctime_ms, now, "file change time overflow")?
    } else {
        now
    };
    Ok(())
}

fn next_concurrent_time(prior: i64, now: i64, overflow_message: &str) -> Result<i64> {
    let next = prior
        .checked_add(1)
        .ok_or_else(|| FsError::new(ErrorCode::Eoverflow).with_message(overflow_message))?;
    Ok(now.max(next))
}

fn touch_modified_at(stats: &mut Stats, now: i64, concurrent: bool) -> Result<()> {
    if !concurrent {
        // Preserve the original exclusive-mode semantics, including a write
        // after explicit future utimes resetting mtime to the write time.
        stats.mtime_ms = now;
        stats.ctime_ms = now;
        return Ok(());
    }
    // Concurrent CAS writers can commit inside one millisecond or use host
    // clocks with skew. Distinct persisted mtimes prevent NFS clients from
    // treating changed data and names as an unchanged cached object.
    let next_mtime = next_concurrent_time(stats.mtime_ms, now, "file modification time overflow")?;
    let next_ctime = next_concurrent_time(stats.ctime_ms, now, "file change time overflow")?;
    stats.mtime_ms = next_mtime;
    stats.ctime_ms = next_ctime;
    Ok(())
}

fn stale_guard(path: &str, syscall: &str) -> FsError {
    error_with_path(ErrorCode::Estale, syscall, path)
        .with_message("opaque handle no longer names its original inode")
}

fn check_path_guard(namespace: &Namespace, guard: &PathGuard, syscall: &str) -> Result<InodeId> {
    let path = normalize_path(&guard.path);
    if guard.identity.ino == 0 {
        return Err(stale_guard(&path, syscall));
    }
    let inode =
        resolve(namespace, &path, false, syscall).map_err(|_| stale_guard(&path, syscall))?;
    let node = namespace
        .nodes
        .get(&inode)
        .ok_or_else(|| stale_guard(&path, syscall))?;
    if node.stats.dev != guard.identity.dev || node.stats.ino != guard.identity.ino {
        return Err(stale_guard(&path, syscall));
    }
    Ok(inode)
}

fn guarded_child_path(parent: &PathGuard, name: &str, syscall: &str) -> Result<String> {
    if name.is_empty() || name.contains('/') || name.contains('\0') || matches!(name, "." | "..") {
        return Err(error_with_path(ErrorCode::Einval, syscall, name));
    }
    Ok(normalize_path(&format!("{}/{name}", parent.path)))
}

fn check_observed_entry(
    namespace: &Namespace,
    inode: Option<InodeId>,
    observed: ObservedEntry,
    path: &str,
    syscall: &str,
) -> Result<()> {
    match observed {
        ObservedEntry::Any => Ok(()),
        ObservedEntry::Absent if inode.is_none() => Ok(()),
        ObservedEntry::Identity(identity) if identity.ino != 0 => {
            let node = inode
                .and_then(|inode| namespace.nodes.get(&inode))
                .ok_or_else(|| stale_guard(path, syscall))?;
            if node.stats.dev == identity.dev && node.stats.ino == identity.ino {
                Ok(())
            } else {
                Err(stale_guard(path, syscall))
            }
        }
        _ => Err(stale_guard(path, syscall)),
    }
}

fn guarded_child_entry(
    namespace: &Namespace,
    parent: &PathGuard,
    name: &str,
    observed: ObservedEntry,
    syscall: &str,
) -> Result<Entry<'static>> {
    let parent_inode = check_path_guard(namespace, parent, syscall)?;
    let parent_node = namespace
        .nodes
        .get(&parent_inode)
        .ok_or_else(|| stale_guard(&parent.path, syscall))?;
    if !matches!(parent_node.data, NodeData::Directory { .. }) {
        return Err(stale_guard(&parent.path, syscall));
    }
    let path = guarded_child_path(parent, name, syscall)?;
    let entry = walk(namespace, &path, false, syscall, 0)?;
    if entry.parent != parent_inode {
        return Err(stale_guard(&parent.path, syscall));
    }
    check_observed_entry(namespace, entry.node, observed, &path, syscall)?;
    Ok(entry.into_owned())
}

fn apply_guarded_setattr(
    namespace: &mut Namespace,
    target: &PathGuard,
    change: GuardedSetattr,
    concurrent: bool,
) -> Result<Stats> {
    let inode = check_path_guard(namespace, target, "setattr")?;
    let node = namespace
        .nodes
        .get(&inode)
        .ok_or_else(|| stale_guard(&target.path, "setattr"))?;
    if change
        .expected_ctime_ms
        .is_some_and(|expected| node.stats.ctime_ms != expected)
    {
        return Err(error_with_path(ErrorCode::Eagain, "setattr", &target.path)
            .with_message("change time guard does not match the current inode"));
    }
    let mut stats = node.stats.clone();
    let mut metadata_changed = false;
    if let Some(mode) = change.mode {
        stats.mode = (stats.mode & S_IFMT) | (mode & 0o7777);
        metadata_changed = true;
    }
    if let Some(uid) = change.uid
        && uid != u32::MAX
    {
        stats.uid = uid;
        metadata_changed = true;
    }
    if let Some(gid) = change.gid
        && gid != u32::MAX
    {
        stats.gid = gid;
        metadata_changed = true;
    }
    let layout = if let Some(length) = change.size {
        let layout = resized_layout(node, length, "setattr", &target.path, ErrorCode::Einval)?;
        set_file_size(&mut stats, length);
        touch_modified(&mut stats, concurrent)?;
        Some(layout)
    } else {
        None
    };
    if let Some(atime_ms) = change.atime_ms {
        stats.atime_ms = atime_ms;
        metadata_changed = true;
    }
    if let Some(mtime_ms) = change.mtime_ms {
        stats.mtime_ms = mtime_ms;
        metadata_changed = true;
    }
    if metadata_changed && layout.is_none() {
        touch_changed(&mut stats, concurrent)?;
    }
    if let Some(layout) = layout {
        namespace.nodes.insert_snapshot(
            inode,
            NodeMetadata {
                stats: stats.clone(),
                data: NodeData::File(layout),
            },
        );
    } else if metadata_changed {
        namespace
            .nodes
            .get_mut(&inode)
            .ok_or_else(|| stale_guard(&target.path, "setattr"))?
            .stats = stats.clone();
    }
    Ok(stats)
}

#[derive(Debug, Clone)]
struct Entry<'a> {
    parent: InodeId,
    node: Option<InodeId>,
    path: Cow<'a, str>,
}

impl Entry<'_> {
    fn name(&self) -> &str {
        self.path.rsplit('/').next().unwrap_or_default()
    }

    // A symlink rewrite or a guarded child lookup can outlive its local path.
    fn into_owned(self) -> Entry<'static> {
        Entry {
            parent: self.parent,
            node: self.node,
            path: Cow::Owned(self.path.into_owned()),
        }
    }
}

fn walk<'a>(
    namespace: &Namespace,
    path: &'a str,
    follow_final: bool,
    syscall: &str,
    depth: usize,
) -> Result<Entry<'a>> {
    if depth > MAX_SYMLINK_DEPTH {
        return Err(error_with_path(
            ErrorCode::Eloop,
            syscall,
            &normalize_path(path),
        ));
    }
    let normalized = normalize_path_cow(path);
    if normalized == "/" {
        return Ok(Entry {
            parent: namespace.root,
            node: Some(namespace.root),
            path: normalized,
        });
    }
    let mut current = namespace.root;
    let mut offset = 0;
    for name in normalized[1..].split('/') {
        let start = offset + 1;
        offset = start + name.len();
        let last = offset == normalized.len();
        let current_node = namespace
            .nodes
            .get(&current)
            .ok_or_else(|| error_with_path(ErrorCode::Estale, syscall, &normalized))?;
        let entries = match &current_node.data {
            NodeData::Directory { entries } => entries,
            _ => return Err(error_with_path(ErrorCode::Enotdir, syscall, &normalized)),
        };
        let Some(child) = entries
            .iter()
            .find(|entry| entry.name == name)
            .map(|entry| entry.inode)
        else {
            if last {
                return Ok(Entry {
                    parent: current,
                    node: None,
                    path: normalized,
                });
            }
            return Err(error_with_path(ErrorCode::Enoent, syscall, &normalized));
        };
        let child_node = namespace
            .nodes
            .get(&child)
            .ok_or_else(|| error_with_path(ErrorCode::Estale, syscall, &normalized))?;
        if let NodeData::Symlink { target } = &child_node.data
            && (!last || follow_final)
        {
            if target.is_empty() {
                return Err(error_with_path(ErrorCode::Enoent, syscall, &normalized));
            }
            // start includes the parent's trailing slash, offset
            // points at the next slash (or the end). Both are UTF-8
            // boundaries even when a name spans multiple bytes.
            let parent = if target.starts_with('/') {
                ""
            } else {
                &normalized[..start]
            };
            let rest = &normalized[offset..];
            let rewritten = format!("{parent}{target}{rest}");
            return walk(namespace, &rewritten, follow_final, syscall, depth + 1)
                .map(Entry::into_owned);
        }
        if last {
            return Ok(Entry {
                parent: current,
                node: Some(child),
                path: normalized,
            });
        }
        current = child;
    }
    unreachable!()
}

/// Entries of the directory at an already normalized path, bounded by
/// `max_entries` (`usize::MAX` for an unbounded listing).
fn list_directory(
    namespace: &Namespace,
    normalized: &str,
    max_entries: usize,
    page: Option<DirectoryPage<'_>>,
) -> Result<(InodeId, Vec<DirEntry>, bool)> {
    let inode = resolve(namespace, normalized, true, "scandir")?;
    let node = namespace
        .nodes
        .get(&inode)
        .ok_or_else(|| error_with_path(ErrorCode::Estale, "scandir", normalized))?;
    let NodeData::Directory { entries } = &node.data else {
        return Err(error_with_path(ErrorCode::Enotdir, "scandir", normalized));
    };
    if entries.len() > max_entries {
        return Err(error_with_path(ErrorCode::Eoverflow, "scandir", normalized)
            .with_message("directory exceeds the configured entry limit"));
    }
    let describe = |entry: &mount_rs_core::storage::DirectoryEntry| {
        namespace.nodes.get(&entry.inode).map(|node| DirEntry {
            name: entry.name.clone(),
            parent_path: normalized.to_owned(),
            file_type: FileType::from_mode(node.stats.mode),
        })
    };
    if let Some(page) = page {
        let (names, more) = page.select(entries, |entry| &entry.name);
        Ok((
            inode,
            names.into_iter().filter_map(describe).collect(),
            more,
        ))
    } else {
        Ok((inode, entries.iter().filter_map(describe).collect(), false))
    }
}

fn resolve(
    namespace: &Namespace,
    path: &str,
    follow_final: bool,
    syscall: &str,
) -> Result<InodeId> {
    let entry = walk(namespace, path, follow_final, syscall, 0)?;
    entry
        .node
        .ok_or_else(|| error_with_path(ErrorCode::Enoent, syscall, &entry.path))
}

/// Install a fresh regular file. The parent edit validates its changes
/// before insertion, so a failed create leaves the batch candidate intact.
fn create_regular_entry(
    namespace: &mut Namespace,
    entry: &Entry<'_>,
    mode: u32,
    owner: Option<(u32, u32)>,
    concurrent: bool,
) -> Result<InodeId> {
    let inode = namespace.next_inode;
    let next_inode = inode
        .checked_add(1)
        .ok_or_else(|| error_with_path(ErrorCode::Eoverflow, "open", &entry.path))?;
    let mode = S_IFREG | (mode & !namespace.umask & 0o7777);
    let (uid, gid) = owner.unwrap_or((u32::MAX, u32::MAX));
    let node = new_file_node(
        inode,
        mode,
        if uid == u32::MAX {
            namespace.default_uid
        } else {
            uid
        },
        if gid == u32::MAX {
            namespace.default_gid
        } else {
            gid
        },
        FileLayout {
            chunker: namespace.default_chunker.clone(),
            extents: Vec::new(),
        },
    );
    add_entry(
        namespace,
        entry.parent,
        entry.name().to_owned(),
        inode,
        "open",
        &entry.path,
        concurrent,
    )?;
    namespace.nodes.insert_snapshot(inode, node);
    namespace.next_inode = next_inode;
    Ok(inode)
}

fn add_entry(
    namespace: &mut Namespace,
    parent: InodeId,
    name: String,
    inode: InodeId,
    syscall: &str,
    path: &str,
    concurrent: bool,
) -> Result<()> {
    let is_directory = namespace
        .nodes
        .get(&inode)
        .is_some_and(|node| matches!(node.data, NodeData::Directory { .. }));
    let parent_node = namespace
        .nodes
        .get_mut(&parent)
        .ok_or_else(|| error_with_path(ErrorCode::Estale, syscall, path))?;
    let entries = match &mut parent_node.data {
        NodeData::Directory { entries } => entries,
        _ => return Err(error_with_path(ErrorCode::Enotdir, syscall, path)),
    };
    if entries.iter().any(|entry| entry.name == name) {
        return Err(error_with_path(ErrorCode::Eexist, syscall, path));
    }
    // Validate every fallible change before publishing a directory entry.
    // A failed batched create must leave the parent unchanged.
    let links = if is_directory {
        parent_node
            .stats
            .nlink
            .checked_add(1)
            .ok_or_else(|| error_with_path(ErrorCode::Emlink, syscall, path))?
    } else {
        parent_node.stats.nlink
    };
    touch_modified(&mut parent_node.stats, concurrent)?;
    parent_node.stats.nlink = links;
    entries.push(mount_rs_core::storage::DirectoryEntry { name, inode });
    Ok(())
}

fn detach_entry(
    namespace: &mut Namespace,
    parent: InodeId,
    name: &str,
    decrement_link: bool,
    syscall: &str,
    path: &str,
    concurrent: bool,
) -> Result<InodeId> {
    let inode = {
        let inode = namespace
            .nodes
            .get(&parent)
            .ok_or_else(|| error_with_path(ErrorCode::Estale, syscall, path))?;
        let entries = match &inode.data {
            NodeData::Directory { entries } => entries,
            _ => return Err(error_with_path(ErrorCode::Enotdir, syscall, path)),
        };
        let index = entries
            .iter()
            .position(|entry| entry.name == name)
            .ok_or_else(|| error_with_path(ErrorCode::Enoent, syscall, path))?;
        let inode = entries[index].inode;
        let is_directory = namespace
            .nodes
            .get(&inode)
            .is_some_and(|node| matches!(node.data, NodeData::Directory { .. }));

        let parent_node = namespace
            .nodes
            .get_mut(&parent)
            .ok_or_else(|| error_with_path(ErrorCode::Estale, syscall, path))?;
        let entries = match &mut parent_node.data {
            NodeData::Directory { entries } => entries,
            _ => return Err(error_with_path(ErrorCode::Enotdir, syscall, path)),
        };
        entries.remove(index);
        if is_directory {
            parent_node.stats.nlink = parent_node
                .stats
                .nlink
                .checked_sub(1)
                .ok_or_else(|| error_with_path(ErrorCode::Eio, syscall, path))?;
        }
        touch_modified(&mut parent_node.stats, concurrent)?;
        inode
    };
    if decrement_link
        && let Some(node) = namespace.nodes.get_mut(&inode)
        && !matches!(node.data, NodeData::Directory { .. })
    {
        node.stats.nlink = node
            .stats
            .nlink
            .checked_sub(1)
            .ok_or_else(|| error_with_path(ErrorCode::Eio, syscall, path))?;
        touch_changed(&mut node.stats, concurrent)?;
    }
    Ok(inode)
}

/// Retain just the surviving prefix. In particular an empty file
/// needs neither a copy of the old block IDs nor space for them.
fn resized_layout(
    node: &NodeMetadata,
    length: u64,
    syscall: &str,
    path: &str,
    special: ErrorCode,
) -> Result<FileLayout> {
    let layout = match &node.data {
        NodeData::File(layout) => layout,
        NodeData::Directory { .. } => {
            return Err(error_with_path(ErrorCode::Eisdir, syscall, path));
        }
        NodeData::Special => return Err(error_with_path(special, syscall, path)),
        NodeData::Symlink { .. } => return Err(error_with_path(ErrorCode::Eio, syscall, path)),
    };
    if length >= node.stats.size {
        return Ok(layout.clone());
    }
    let keep = layout
        .extents
        .partition_point(|extent| extent.file_offset < length);
    let mut extents = Vec::with_capacity(keep);
    for extent in &layout.extents {
        // Preserve the overflow check even for discarded ranges.
        let end = extent
            .file_offset
            .checked_add(extent.length)
            .ok_or_else(|| {
                FsError::new(ErrorCode::Eio).with_message("file extent range overflow")
            })?;
        if extent.file_offset < length && extent.length != 0 {
            extents.push(BlockExtent {
                length: end.min(length) - extent.file_offset,
                ..extent.clone()
            });
        }
    }
    Ok(FileLayout {
        chunker: layout.chunker.clone(),
        extents,
    })
}

/// Both inputs are sorted. Copy the two surviving runs once, trimming
/// extents that straddle the replaced interval (even a single extent
/// spanning both ends). Gaps in the replacement must stay holes.
fn replace_extent_range(
    extents: &[BlockExtent],
    start: u64,
    end: u64,
    replacement: Vec<BlockExtent>,
) -> Result<Vec<BlockExtent>> {
    if extents.is_empty() {
        return Ok(replacement);
    }
    let before = extents.partition_point(|extent| extent.file_offset < start);
    let after = extents.partition_point(|extent| extent.file_offset < end);
    if before == 0
        && after == extents.len()
        && extents
            .last()
            .is_some_and(|last| last.length <= end - last.file_offset)
    {
        // A complete overwrite already owns its final list of blocks.
        return Ok(replacement);
    }
    let mut kept = Vec::new();
    kept.try_reserve_exact(before + replacement.len() + (extents.len() - after) + 1)
        .map_err(|_| FsError::new(ErrorCode::Enomem).with_message("extent list is too large"))?;
    kept.extend_from_slice(&extents[..before]);
    if let Some(left) = kept.last_mut() {
        left.length = left.length.min(start - left.file_offset);
    }
    kept.extend(replacement);
    if let Some(right) = extents[..after].last() {
        let removed = end - right.file_offset;
        if removed < right.length {
            kept.push(BlockExtent {
                file_offset: end,
                block: right.block.clone(),
                block_offset: right.block_offset.checked_add(removed).ok_or_else(|| {
                    FsError::new(ErrorCode::Eio).with_message("block range overflow")
                })?,
                length: right.length - removed,
            });
        }
    }
    kept.extend_from_slice(&extents[after..]);
    Ok(kept)
}

async fn preserved_chunk<B: BlockStore + ?Sized>(
    blocks: &B,
    layout: &FileLayout,
    old_size: u64,
    start: u64,
    length: usize,
    path: &str,
) -> Result<Vec<u8>> {
    let mut chunk = Vec::new();
    chunk
        .try_reserve_exact(length)
        .map_err(|_| error_with_path(ErrorCode::Enomem, "write", path))?;
    chunk.resize(length, 0);
    let _profile = Span::new(Event::RewriteRead).units(length as u64);
    read_extents_into(
        blocks,
        &layout.extents,
        old_size,
        start,
        &mut chunk,
        path,
        "write",
    )
    .await?;
    Ok(chunk)
}

async fn read_layout_into<B: BlockStore>(
    blocks: &Arc<B>,
    layout: &FileLayout,
    file_size: u64,
    position: u64,
    buffer: &mut [u8],
    path: &str,
    syscall: &str,
) -> Result<()> {
    read_extents_into(
        blocks.as_ref(),
        &layout.extents,
        file_size,
        position,
        buffer,
        path,
        syscall,
    )
    .await
}

/// Read a range from ordered, non-overlapping extents, zero-filling holes.
/// A paged reader may supply only the extents intersecting the request.
/// Offsets are absolute within the file, even when passing a partial list.
pub async fn read_extents_into<B: BlockStore + ?Sized>(
    blocks: &B,
    extents: &[BlockExtent],
    file_size: u64,
    position: u64,
    buffer: &mut [u8],
    path: &str,
    syscall: &str,
) -> Result<()> {
    buffer.fill(0);
    let buffer_length = u64::try_from(buffer.len())
        .map_err(|_| error_with_path(ErrorCode::Efbig, syscall, path))?;
    let end = position
        .checked_add(buffer_length)
        .ok_or_else(|| error_with_path(ErrorCode::Efbig, syscall, path))?;
    // Extents are sorted and non-overlapping (namespace validation), so the
    // first one that can overlap the read is found without scanning the file.
    let first = extents
        .partition_point(|extent| extent.file_offset.saturating_add(extent.length) <= position);
    let extents = &extents[first..];
    // Keep one-block reads allocation-free here. Limit the work queued by
    // any one read, even if a provider advertises a larger preferred size.
    let batch_size = if extents
        .get(1)
        .is_some_and(|next| next.file_offset < end.min(file_size))
    {
        blocks.read_batch_size().clamp(1, 8)
    } else {
        1
    };
    let mut reads = Vec::with_capacity(if batch_size == 1 { 0 } else { batch_size });
    let mut remaining = buffer;
    let mut consumed = 0;
    for extent in extents {
        if extent.file_offset >= end {
            break;
        }
        let extent_end = extent
            .file_offset
            .checked_add(extent.length)
            .ok_or_else(|| error_with_path(ErrorCode::Eio, syscall, path))?;
        let start = position.max(extent.file_offset);
        let copy_end = end.min(extent_end).min(file_size);
        if start >= copy_end {
            continue;
        }
        let source_offset = extent
            .block_offset
            .checked_add(start - extent.file_offset)
            .ok_or_else(|| error_with_path(ErrorCode::Eio, syscall, path))?;
        let copy_length = usize::try_from(copy_end - start)
            .map_err(|_| error_with_path(ErrorCode::Efbig, syscall, path))?;
        let source_offset = usize::try_from(source_offset)
            .map_err(|_| error_with_path(ErrorCode::Eio, syscall, path))?;
        let destination_offset = usize::try_from(start - position)
            .map_err(|_| error_with_path(ErrorCode::Efbig, syscall, path))?;
        // Extents cannot overlap. Split off each disjoint destination,
        // leaving the intervening holes zeroed and out of the read batch.
        let (destination, rest) = destination_offset
            .checked_sub(consumed)
            .and_then(|gap| remaining.get_mut(gap..))
            .and_then(|tail| tail.split_at_mut_checked(copy_length))
            .ok_or_else(|| {
                error_with_path(ErrorCode::Eio, syscall, path)
                    .with_message("block extent exceeds immutable block length")
            })?;
        remaining = rest;
        consumed = destination_offset + copy_length;
        if batch_size == 1 {
            blocks
                .read_into(&extent.block, source_offset, destination)
                .await
                .map_err(|error| with_context(error, syscall, Some(path)))?;
        } else {
            reads.push(BlockRead {
                id: &extent.block,
                offset: source_offset,
                buffer: destination,
            });
            if reads.len() == batch_size {
                blocks
                    .read_batch(&mut reads)
                    .await
                    .map_err(|error| with_context(error, syscall, Some(path)))?;
                reads.clear();
            }
        }
    }
    if !reads.is_empty() {
        blocks
            .read_batch(&mut reads)
            .await
            .map_err(|error| with_context(error, syscall, Some(path)))?;
    }
    Ok(())
}

#[cfg(test)]
async fn read_layout_all<B: BlockStore>(
    blocks: &Arc<B>,
    layout: &FileLayout,
    file_size: u64,
    path: &str,
) -> Result<Vec<u8>> {
    let length =
        usize::try_from(file_size).map_err(|_| error_with_path(ErrorCode::Efbig, "write", path))?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(length)
        .map_err(|_| error_with_path(ErrorCode::Enomem, "write", path))?;
    bytes.resize(length, 0);
    read_layout_into(blocks, layout, file_size, 0, &mut bytes, path, "write").await?;
    Ok(bytes)
}

fn fixed_chunks<'a>(
    head: Option<&'a [u8]>,
    middle: &'a [u8],
    tail: Option<&'a [u8]>,
    chunk_size: usize,
) -> impl Iterator<Item = &'a [u8]> + Send {
    head.into_iter()
        .chain(middle.chunks(chunk_size))
        .chain(tail)
}

async fn rewrite_layout<B: BlockStore + ?Sized>(
    blocks: &B,
    layout: &FileLayout,
    old_size: u64,
    position: u64,
    input: &[u8],
    new_size: u64,
    path: &str,
) -> Result<FileLayout> {
    let chunk_size = fixed_chunk_size(&layout.chunker)?;
    if let Some(chunk_size) = chunk_size {
        let size = u64::try_from(chunk_size)
            .map_err(|_| error_with_path(ErrorCode::Efbig, "write", path))?;
        if input.is_empty() {
            return Ok(layout.clone());
        }
        let input_end = position
            .checked_add(input.len() as u64)
            .filter(|end| *end <= new_size)
            .ok_or_else(|| error_with_path(ErrorCode::Efbig, "write", path))?;
        let start = position - position % size;
        let last = (input_end - 1) / size * size;
        let end = last.saturating_add(size).min(new_size);

        // Only partial edge chunks need a read and a scratch buffer. A
        // write wholly inside one chunk is handled by just one edge.
        let mut middle = input;
        let mut head = if position != start {
            let length = (start.saturating_add(size).min(new_size) - start) as usize;
            let offset = (position - start) as usize;
            let (bytes, rest) = middle.split_at((length - offset).min(middle.len()));
            middle = rest;
            let mut chunk = preserved_chunk(blocks, layout, old_size, start, length, path).await?;
            let edge = &mut chunk[offset..offset + bytes.len()];
            // SQLite rollbacks can restore bytes already present in this
            // chunk. Keep its existing extents and skip a redundant upload.
            // The caller still updates metadata and runs its usual barriers.
            if middle.is_empty() && input_end <= old_size && edge == bytes {
                return Ok(layout.clone());
            }
            edge.copy_from_slice(bytes);
            Some(chunk)
        } else {
            None
        };
        let mut tail = if input_end < end && !middle.is_empty() {
            let (rest, bytes) = middle.split_at(middle.len() - (input_end - last) as usize);
            middle = rest;
            let mut chunk =
                preserved_chunk(blocks, layout, old_size, last, (end - last) as usize, path)
                    .await?;
            let edge = &mut chunk[..bytes.len()];
            if start == last && input_end <= old_size && edge == bytes {
                return Ok(layout.clone());
            }
            edge.copy_from_slice(bytes);
            Some(chunk)
        } else {
            None
        };
        // A small write inside one chunk already owns the entire updated
        // block. Give that scratch allocation to the queue and cache to
        // avoid a second copy. Full chunks borrow the caller's bytes.
        let replacement = if start == last
            && middle.is_empty()
            && let Some(writer) = blocks.shared_writer()
            && let Some(chunk) = head.take().or_else(|| tail.take())
        {
            store_shared_chunk(writer, path, start, &Arc::new(chunk)).await?
        } else {
            let chunks = fixed_chunks(head.as_deref(), middle, tail.as_deref(), chunk_size);
            store_chunks(blocks, path, start, size, chunks).await?
        };
        let extents = replace_extent_range(&layout.extents, start, end, replacement)?;
        return Ok(FileLayout {
            chunker: layout.chunker.clone(),
            extents,
        });
    }

    // With sliced writes a positional edit starts a fresh run. Keep both
    // surviving fragments by reference, including the two slices of a
    // partially overwritten block. This avoids fetching unrelated
    // payloads or materializing a sparse gap up to `position`.
    let chunker = from_config(&layout.chunker)?;
    if input.is_empty() {
        return Ok(layout.clone());
    }
    let end = position
        .checked_add(input.len() as u64)
        .filter(|end| *end <= new_size)
        .ok_or_else(|| error_with_path(ErrorCode::Efbig, "write", path))?;
    let replacement = store_chunks(
        blocks,
        path,
        position,
        layout.chunker.max_chunk_size()? as u64,
        chunker.chunks(input),
    )
    .await?;
    Ok(FileLayout {
        chunker: layout.chunker.clone(),
        extents: replace_extent_range(&layout.extents, position, end, replacement)?,
    })
}

fn fixed_chunk_size(config: &mount_rs_core::chunking::ChunkerConfig) -> Result<Option<usize>> {
    if config.algorithm != "fixed-size" {
        return Ok(None);
    }
    config.max_chunk_size().map(Some)
}

fn error_with_path(code: ErrorCode, syscall: &str, path: &str) -> FsError {
    FsError::new(code).with_syscall(syscall).with_path(path)
}

fn with_context(error: FsError, syscall: &str, path: Option<&str>) -> FsError {
    let message = error.to_string();
    let mut result = FsError::new(error.code).with_syscall(syscall);
    if let Some(path) = path {
        result = result.with_path(path);
    }
    result.with_message(message)
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn clock_skew_and_in_flight_renewal_time_cannot_extend_the_read_window() {
        let fs = ChunkedFs::open(
            MemoryMetadataStore::new(),
            MemoryBlockStore::new(),
            options("clock-test").with_read_lease_cache_window(Duration::from_secs(2)),
        )
        .await
        .unwrap();
        let mut ahead = (*fs.current_lease().unwrap()).clone();
        ahead.expires_at_ms = 3_600_000;
        let start = || super::RenewalStart {
            wall: 1000,
            ticks: super::lease_ticks_ms(),
        };
        fs.cache_lease_deadline(Some((&ahead, start())));
        assert_eq!(fs.inner.lease_trust.fence(2999), Some(ahead.fence));
        assert_eq!(fs.inner.lease_trust.fence(3000), None);
        // The provider expiry minus the five-second safety margin wins
        // if it is shorter than the allowed local interval.
        ahead.expires_at_ms = 6300;
        fs.cache_lease_deadline(Some((&ahead, start())));
        assert_eq!(fs.inner.lease_trust.fence(1299), Some(ahead.fence));
        assert_eq!(fs.inner.lease_trust.fence(1300), None);
        fs.shutdown().await.unwrap();
    }

    #[test]
    fn lease_trust_never_pairs_a_fence_with_another_leases_deadline() {
        let trust = super::LeaseTrust::default();
        assert_eq!(trust.fence(0), None);

        // Even if wall time moves back, a spent monotonic budget is final.
        trust.publish(7, 100, super::lease_ticks_ms());
        assert_eq!(trust.fence(0), None);
        trust.publish(7, 100, u64::MAX);
        assert_eq!(trust.fence(99), Some(7));
        assert_eq!(trust.fence(100), None, "the deadline itself is not trusted");

        // A renewal keeps the fence and moves the deadline.
        trust.publish(7, 200, u64::MAX);
        assert_eq!(trust.fence(150), Some(7));

        // A reader that loaded fence 7 and then stalled past a reacquire sees
        // the new deadline; the second fence load is what rejects the pair.
        let stale = trust.fence.load(std::sync::atomic::Ordering::Acquire);
        trust.publish(8, 400, u64::MAX);
        assert!(trust.is_trusted(300));
        assert_ne!(
            trust.fence.load(std::sync::atomic::Ordering::Acquire),
            stale
        );
        assert_eq!(trust.fence(300), Some(8));

        trust.withdraw();
        assert!(!trust.is_trusted(0));
        assert_eq!(trust.fence(0), None);
    }

    use super::*;
    use async_trait::async_trait;
    use mount_rs_core::storage::{LoadedMetadata, MetadataStore, NodeData, WriterLease};
    use mount_rs_memory::{ManualClock, MemoryBlockStore, MemoryMetadataStore};
    use std::future::Future;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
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
            match Future::poll(future.as_mut(), &mut context) {
                Poll::Ready(value) => return value,
                Poll::Pending => std::thread::yield_now(),
            }
        }
    }

    fn block_on_all<F: Future>(futures: Vec<Pin<Box<F>>>) -> Vec<F::Output> {
        let waker = Waker::from(Arc::new(NoopWaker));
        let mut context = Context::from_waker(&waker);
        let mut futures: Vec<_> = futures.into_iter().map(Some).collect();
        let mut results: Vec<Option<F::Output>> = (0..futures.len()).map(|_| None).collect();
        let mut remaining = futures.len();
        while remaining > 0 {
            for index in 0..futures.len() {
                let Some(future) = futures[index].as_mut() else {
                    continue;
                };
                if let Poll::Ready(value) = Future::poll(future.as_mut(), &mut context) {
                    futures[index] = None;
                    results[index] = Some(value);
                    remaining -= 1;
                }
            }
        }
        results
            .into_iter()
            .map(|result| result.expect("all futures must complete"))
            .collect()
    }

    /// A test-only shared backing: both coordinators retain the same inner
    /// in-memory block map when this wrapper is cloned.
    #[derive(Clone)]
    struct SharedTestBlockStore {
        inner: MemoryBlockStore,
        backing: Arc<Mutex<Option<ConcurrentBackingId>>>,
        preparations: Arc<AtomicUsize>,
        puts: Arc<AtomicUsize>,
        before_get: Arc<Mutex<Option<FlushHook>>>,
    }

    impl SharedTestBlockStore {
        fn new() -> Self {
            Self {
                inner: MemoryBlockStore::new(),
                backing: Arc::new(Mutex::new(None)),
                preparations: Arc::new(AtomicUsize::new(0)),
                puts: Arc::default(),
                before_get: Arc::new(Mutex::new(None)),
            }
        }
    }

    fn test_concurrent_backing() -> ConcurrentBackingId {
        ConcurrentBackingId::from_bytes([0xc1; 16]).expect("fixed nonzero backing ID")
    }

    #[async_trait]
    impl BlockStore for SharedTestBlockStore {
        fn durable(&self) -> bool {
            self.inner.durable()
        }

        async fn prepare_concurrent_backing(&self) -> Result<ConcurrentBackingId> {
            self.preparations.fetch_add(1, Ordering::SeqCst);
            Ok(*self
                .backing
                .lock()
                .expect("block authority lock")
                .get_or_insert(test_concurrent_backing()))
        }

        async fn verify_concurrent_backing(&self, expected: ConcurrentBackingId) -> Result<()> {
            if *self.backing.lock().expect("block authority lock") == Some(expected) {
                Ok(())
            } else {
                Err(FsError::new(ErrorCode::Estale))
            }
        }

        async fn put(&self, bytes: &[u8]) -> Result<mount_rs_core::storage::BlockId> {
            self.puts.fetch_add(1, Ordering::Relaxed);
            self.inner.put(bytes).await
        }

        async fn get(&self, id: &mount_rs_core::storage::BlockId) -> Result<Vec<u8>> {
            let hook = self.before_get.lock().expect("block get hook").take();
            if let Some(hook) = hook {
                hook();
            }
            self.inner.get(id).await
        }

        async fn flush(&self) -> Result<()> {
            self.inner.flush().await
        }

        async fn delete(&self, id: &mount_rs_core::storage::BlockId) -> Result<()> {
            self.inner.delete(id).await
        }
    }

    #[derive(Clone)]
    struct FaultBlockStore {
        inner: MemoryBlockStore,
        fault_code: ErrorCode,
        puts_before_failure: Arc<AtomicUsize>,
        shared_puts: Option<Arc<AtomicUsize>>,
        put_includes_flush_barrier: bool,
        pause_flush: Arc<AtomicBool>,
        fail_flush: Arc<AtomicBool>,
        gets: Arc<AtomicUsize>,
        read_batches: Arc<Mutex<Vec<usize>>>,
        reconciled: Arc<Mutex<Option<BTreeSet<mount_rs_core::storage::BlockId>>>>,
    }

    impl FaultBlockStore {
        fn new() -> Self {
            Self {
                inner: MemoryBlockStore::new(),
                fault_code: ErrorCode::Eio,
                puts_before_failure: Arc::new(AtomicUsize::new(usize::MAX)),
                shared_puts: None,
                put_includes_flush_barrier: false,
                pause_flush: Arc::new(AtomicBool::new(false)),
                fail_flush: Arc::new(AtomicBool::new(false)),
                gets: Arc::new(AtomicUsize::new(0)),
                read_batches: Arc::new(Mutex::new(Vec::new())),
                reconciled: Arc::new(Mutex::new(None)),
            }
        }
    }

    #[test]
    fn batched_reads_preserve_sparse_offsets_and_clip_both_edges() {
        let blocks = Arc::new(FaultBlockStore::new());
        let id = block_on(blocks.put(b"-ABC-")).unwrap();
        let mut layout = FileLayout {
            chunker: FixedSizeChunker::new(4).unwrap().config(),
            extents: (0..11)
                .map(|index| BlockExtent {
                    file_offset: index * 5,
                    block: id.clone(),
                    block_offset: 1,
                    length: 3,
                })
                .collect(),
        };
        let mut out = [0xff; 50];
        block_on(read_layout_into(
            &blocks, &layout, 53, 2, &mut out, "/f", "read",
        ))
        .unwrap();
        assert_eq!(out[..], b"ABC\0\0".repeat(11)[2..52]);
        assert_eq!(*blocks.read_batches.lock().unwrap(), [3, 3, 3, 2]);
        assert_eq!(blocks.gets.load(Ordering::Relaxed), 11);

        layout.extents[4].block_offset = 4;
        let err = block_on(read_layout_into(
            &blocks, &layout, 53, 2, &mut out, "/f", "read",
        ))
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::Eio);
        assert_eq!(blocks.gets.load(Ordering::Relaxed), 16);
        let mut one = [0; 3];
        block_on(read_layout_into(
            &blocks, &layout, 53, 1, &mut one, "/f", "read",
        ))
        .unwrap();
        assert_eq!(&one, b"BC\0");
        assert_eq!(*blocks.read_batches.lock().unwrap(), [3, 3, 3, 2, 3, 3]);
    }

    #[test]
    fn single_chunk_edits_share_owned_edges_and_preserve_holes_on_error() {
        let count = Arc::new(AtomicUsize::new(0));
        let blocks = FaultBlockStore {
            shared_puts: Some(count.clone()),
            ..FaultBlockStore::new()
        };
        let fs = block_on(ChunkedFs::open(
            MemoryMetadataStore::new(),
            blocks.clone(),
            ChunkedOptions::fixed("edge", 4).unwrap(),
        ))
        .unwrap();
        let file = block_on(fs.open("/file", "w+", 0o600)).unwrap();
        // The first write entirely covers the new data. The next writes
        // keep bytes on the right, on the left and across a sparse gap.
        block_on(file.write(b"abcdef", Some(0))).unwrap();
        assert_eq!(count.load(Ordering::SeqCst), 0);
        block_on(file.write(b"X", Some(4))).unwrap();
        block_on(file.write(b"Y", Some(7))).unwrap();
        block_on(file.write(b"Z", Some(10))).unwrap();
        let data = b"abcdXf\0Y\0\0Z";
        assert_eq!(block_on(fs.read_file("/file")).unwrap(), data);
        assert_eq!(count.load(Ordering::SeqCst), 3);

        // A failed shared put must never fall through to another put
        // or publish a partial layout. Erasing the last nonzero byte
        // still succeeds with no block store space.
        blocks.puts_before_failure.store(0, Ordering::SeqCst);
        let err = block_on(file.write(b"!", Some(9))).unwrap_err();
        assert_eq!(err.code, ErrorCode::Eio);
        assert_eq!(block_on(fs.read_file("/file")).unwrap(), data);
        block_on(file.write(&[0], Some(10))).unwrap();
        assert_eq!(block_on(fs.read_file("/file")).unwrap(), b"abcdXf\0Y\0\0\0");
        assert_eq!(count.load(Ordering::SeqCst), 4);
        block_on(file.close()).unwrap();
        block_on(fs.shutdown()).unwrap();
    }

    #[test]
    fn restoring_a_fixed_chunk_rejects_invalid_layout_parameters() {
        let mut config = FixedSizeChunker::new(4096).unwrap().config();
        assert_eq!(fixed_chunk_size(&config).unwrap(), Some(4096));
        config.parameters.insert("extra".to_owned(), 1);
        assert_eq!(
            fixed_chunk_size(&config).unwrap_err().code,
            ErrorCode::Einval
        );
        config.parameters.remove("extra");
        config.parameters.insert("chunk_size".to_owned(), 0);
        assert_eq!(
            fixed_chunk_size(&config).unwrap_err().code,
            ErrorCode::Einval
        );
        config.version += 1;
        assert_eq!(
            fixed_chunk_size(&config).unwrap_err().code,
            ErrorCode::Enotsup
        );
    }

    #[test]
    fn overwrite_file_preserves_ranges_and_metadata_without_flushing() {
        for chunker in [
            FixedSizeChunker::new(4).unwrap().config(),
            FastCdcChunker::new(64, 256, 1024).unwrap().config(),
        ] {
            let blocks = Arc::new(FaultBlockStore::new());
            blocks.fail_flush.store(true, Ordering::SeqCst);
            let mut node = new_file_node(
                23,
                S_IFREG | 0o640,
                42,
                43,
                FileLayout {
                    chunker,
                    extents: Vec::new(),
                },
            );
            node.stats.nlink = 2;
            block_on(overwrite_file(blocks.as_ref(), &mut node, 0, b"abcdefgh")).unwrap();
            let old = node.clone();
            block_on(overwrite_file(blocks.as_ref(), &mut node, 3, b"XY")).unwrap();
            block_on(overwrite_file(blocks.as_ref(), &mut node, 512, b"tail")).unwrap();
            let mut expected = old.stats.clone();
            expected.size = 516;
            expected.blocks = 2;
            assert!(node.stats.mtime_ms > expected.mtime_ms);
            assert!(node.stats.ctime_ms > expected.ctime_ms);
            expected.mtime_ms = node.stats.mtime_ms;
            expected.ctime_ms = node.stats.ctime_ms;
            assert_eq!(node.stats, expected);
            let read = |node: &NodeMetadata| {
                block_on(read_layout_all(
                    &blocks,
                    file_layout(node, "read", "/doc").unwrap(),
                    node.stats.size,
                    "/doc",
                ))
                .unwrap()
            };
            assert_eq!(read(&old), b"abcdefgh");
            let appended = read(&node);
            assert_eq!(&appended[..8], b"abcXYfgh");
            assert!(appended[8..512].iter().all(|b| *b == 0));
            assert_eq!(&appended[512..], b"tail");
        }
    }

    #[test]
    fn overwrite_file_rejects_errors_without_mutating_the_candidate() {
        let blocks = FaultBlockStore::new();
        let mut directory = new_directory_node(5, S_IFDIR | 0o700, 0, 0);
        assert_eq!(
            block_on(overwrite_file(&blocks, &mut directory, 0, b""))
                .unwrap_err()
                .code,
            ErrorCode::Eisdir
        );
        let mut node = new_file_node(
            10,
            S_IFREG | 0o644,
            0,
            0,
            FileLayout {
                chunker: FixedSizeChunker::new(4).unwrap().config(),
                extents: Vec::new(),
            },
        );
        let original = node.clone();
        block_on(overwrite_file(&blocks, &mut node, u64::MAX, b"")).unwrap();
        assert_eq!(node, original);
        assert_eq!(
            block_on(overwrite_file(&blocks, &mut node, u64::MAX, b"x"))
                .unwrap_err()
                .code,
            ErrorCode::Efbig
        );
        blocks.puts_before_failure.store(1, Ordering::SeqCst);
        assert_eq!(
            block_on(overwrite_file(&blocks, &mut node, 0, b"abcdefgh"))
                .unwrap_err()
                .code,
            ErrorCode::Eio
        );
        assert_eq!(node, original);
        let pending = ParkingBlockStore::new();
        pending.park_puts.store(true, Ordering::SeqCst);
        let mut write = Box::pin(overwrite_file(&pending, &mut node, 0, b"1234"));
        let waker = Waker::from(Arc::new(NoopWaker));
        assert!(
            write
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(write);
        assert_eq!(node, original);
        node.stats.ctime_ms = i64::MAX;
        let overflow = node.clone();
        assert_eq!(
            block_on(overwrite_file(&blocks, &mut node, 0, &[0]))
                .unwrap_err()
                .code,
            ErrorCode::Eoverflow
        );
        assert_eq!(node, overflow);
    }

    #[test]
    fn unchanged_fixed_edge_writes_keep_existing_extent_without_upload() {
        let blocks = FaultBlockStore::new();
        let layout = FileLayout {
            chunker: FixedSizeChunker::new(8).unwrap().config(),
            extents: vec![BlockExtent {
                file_offset: 0,
                block: block_on(blocks.put(b"abcdefgh")).unwrap(),
                block_offset: 0,
                length: 8,
            }],
        };
        blocks.puts_before_failure.store(0, Ordering::SeqCst);
        for (offset, bytes) in [(0, b"ab"), (2, b"cd")] {
            let unchanged =
                block_on(rewrite_layout(&blocks, &layout, 8, offset, bytes, 8, "/db")).unwrap();
            assert_eq!(unchanged.extents, layout.extents);
        }
        assert!(block_on(rewrite_layout(&blocks, &layout, 8, 2, b"XX", 8, "/db",)).is_err());
        assert!(block_on(rewrite_layout(&blocks, &layout, 8, 7, b"h\0", 9, "/db",)).is_err());
    }

    #[test]
    fn fastcdc_edits_reference_both_surviving_slices_without_fetching_payloads() {
        let blocks = Arc::new(FaultBlockStore::new());
        let block = block_on(blocks.put(b"_abcdefghij_")).unwrap();
        let original = FileLayout {
            chunker: FastCdcChunker::new(64, 256, 1024).unwrap().config(),
            extents: vec![BlockExtent {
                file_offset: 2,
                block: block.clone(),
                block_offset: 1,
                length: 10,
            }],
        };
        let edit = |input: &[u8]| {
            block_on(rewrite_layout(
                blocks.as_ref(),
                &original,
                14,
                5,
                input,
                14,
                "/doc",
            ))
            .unwrap()
        };
        let changed = edit(b"XYZ");
        let cleared = edit(&[0; 3]);
        assert_eq!(blocks.gets.load(Ordering::SeqCst), 0);
        assert_eq!(changed.extents.len(), 3);
        assert_eq!(cleared.extents.len(), 2);
        assert_eq!(cleared.extents[0], changed.extents[0]);
        assert_eq!(cleared.extents[1], changed.extents[2]);
        assert_eq!(cleared.extents[0].block, block);
        assert_eq!(cleared.extents[1].block, block);
        assert_eq!(cleared.extents[1].block_offset, 7);
        for (layout, expected) in [
            (&original, b"\0\0abcdefghij\0\0"),
            (&changed, b"\0\0abcXYZghij\0\0"),
            (&cleared, b"\0\0abc\0\0\0ghij\0\0"),
        ] {
            assert_eq!(
                block_on(read_layout_all(&blocks, layout, 14, "/doc")).unwrap(),
                expected.as_slice()
            );
        }
    }

    #[test]
    fn sliced_fixed_overwrite_only_stores_the_changed_page() {
        const BLOCK: usize = 64 * 1024;
        const PAGE: usize = 4096;
        let blocks = Arc::new(FaultBlockStore::new());
        let original = vec![1; BLOCK];
        let patch = vec![2; PAGE];
        let original_id = block_on(blocks.put(&original)).unwrap();
        let chunker = FixedSizeChunker::new(BLOCK)
            .unwrap()
            .with_sliced_writes()
            .config();
        let restored = from_config(&chunker).unwrap();
        assert_eq!(restored.config(), chunker);
        assert!(chunker.has_fixed_boundaries());
        let layout = FileLayout {
            chunker,
            extents: vec![BlockExtent {
                file_offset: 0,
                block: original_id.clone(),
                block_offset: 0,
                length: BLOCK as u64,
            }],
        };
        blocks.puts_before_failure.store(1, Ordering::SeqCst);
        let edited = block_on(rewrite_layout(
            blocks.as_ref(),
            &layout,
            BLOCK as u64,
            PAGE as u64,
            &patch,
            BLOCK as u64,
            "/database",
        ))
        .unwrap();
        assert_eq!(blocks.gets.load(Ordering::SeqCst), 0);
        assert_eq!(blocks.puts_before_failure.load(Ordering::SeqCst), 0);
        assert_eq!(edited.extents.len(), 3);
        assert_eq!(edited.extents[0].block, original_id);
        assert_eq!(edited.extents[2].block, original_id);
        let written = block_on(blocks.get(&edited.extents[1].block)).unwrap();
        assert_eq!(written, patch);
        let mut expected = original;
        expected[PAGE..2 * PAGE].copy_from_slice(&patch);
        assert_eq!(
            block_on(read_layout_all(&blocks, &edited, BLOCK as u64, "/database")).unwrap(),
            expected
        );
    }

    #[test]
    fn extent_compaction_resumes_across_scan_boundary_and_keeps_node_on_failure() {
        let blocks = FaultBlockStore::new();
        let block = block_on(blocks.put(b"x")).unwrap();
        let extent = |file_offset| BlockExtent {
            file_offset,
            block: block.clone(),
            block_offset: 0,
            length: 1,
        };
        let mut node = new_file_node(
            2,
            S_IFREG | 0o644,
            0,
            0,
            FileLayout {
                chunker: FastCdcChunker::new(64, 256, 1024).unwrap().config(),
                extents: (0..254)
                    .map(|index| index * 2)
                    .chain(510..518)
                    .map(extent)
                    .collect(),
            },
        );
        set_file_size(&mut node.stats, 518);
        let original = node.clone();
        let scan = block_on(compact_file_extents(&blocks, &mut node, 0)).unwrap();
        assert_eq!(scan.next_offset, Some(498));
        assert_eq!(scan.bytes, 0);
        assert_eq!(blocks.gets.load(Ordering::SeqCst), 0);
        assert_eq!(node, original);

        blocks.puts_before_failure.store(0, Ordering::SeqCst);
        assert!(block_on(compact_file_extents(&blocks, &mut node, 498)).is_err());
        assert_eq!(node, original);
        blocks.puts_before_failure.store(1, Ordering::SeqCst);
        let compacted = block_on(compact_file_extents(&blocks, &mut node, 498)).unwrap();
        assert_eq!(compacted.next_offset, None);
        assert_eq!(compacted.bytes, 8);
        assert_eq!(compacted.extents_before, 8);
        assert_eq!(compacted.extents_after, 1);
        let layout = file_layout(&node, "read", "/doc").unwrap();
        assert_eq!(layout.extents.len(), 255);
        assert_eq!(layout.extents[253].file_offset, 506);
        assert_eq!(layout.extents[254].file_offset, 510);
        assert_eq!(
            block_on(blocks.get(&layout.extents[254].block)).unwrap(),
            b"xxxxxxxx"
        );
    }

    #[test]
    fn fastcdc_sparse_write_keeps_the_full_offset_range() {
        let blocks = Arc::new(FaultBlockStore::new());
        let empty = FileLayout {
            chunker: FastCdcChunker::new(64, 256, 1024).unwrap().config(),
            extents: Vec::new(),
        };
        let write = |offset| {
            block_on(rewrite_layout(
                blocks.as_ref(),
                &empty,
                0,
                offset,
                b"tail",
                u64::MAX,
                "/doc",
            ))
        };
        assert_eq!(write(u64::MAX - 3).unwrap_err().code, ErrorCode::Efbig);
        let layout = write(u64::MAX - 4).unwrap();
        assert_eq!(layout.extents.len(), 1);
        assert_eq!(layout.extents[0].file_offset, u64::MAX - 4);
        assert_eq!(layout.extents[0].length, 4);
        assert_eq!(blocks.gets.load(Ordering::SeqCst), 0);
        let mut out = [0xff; 8];
        block_on(read_layout_into(
            &blocks,
            &layout,
            u64::MAX,
            u64::MAX - 8,
            &mut out,
            "/doc",
            "read",
        ))
        .unwrap();
        assert_eq!(&out, b"\0\0\0\0tail");
    }

    #[test]
    fn fastcdc_streamed_boundaries_survive_fragmentation_and_reopen() {
        let meta = MemoryMetadataStore::new();
        let blocks = MemoryBlockStore::new();
        let config = ChunkedOptions::fastcdc("initial", 64, 256, 1024).unwrap();
        let expected_chunker = config.chunker.config();
        let fs = block_on(ChunkedFs::open(meta.clone(), blocks.clone(), config)).unwrap();
        let mut state = 0x1234_5678_u32;
        let mut data: Vec<u8> = (0..8193)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                state as u8
            })
            .collect();
        data[1024..4608].fill(0);
        block_on(fs.write_file("/doc", &data)).unwrap();
        let layout = |fs: &ChunkedFs<MemoryMetadataStore, MemoryBlockStore>, path: &str| {
            let namespace = fs.snapshot().unwrap().0;
            let ino = walk(&namespace, path, true, "read", 0)
                .unwrap()
                .node
                .unwrap();
            file_layout(namespace.nodes.get(&ino).unwrap(), "read", path)
                .unwrap()
                .clone()
        };
        let original = layout(&fs, "/doc");
        assert_eq!(original.chunker, expected_chunker);
        assert!(original.extents.len() > 3);
        block_on(fs.shutdown()).unwrap();
        let fs = block_on(ChunkedFs::open(meta, blocks, options("reopened"))).unwrap();
        for piece in [1, 333, 1024, 1025, 4097, data.len()] {
            let mut stream = block_on(fs.begin_file_write("/other")).unwrap().unwrap();
            for bytes in data.chunks(piece) {
                block_on(stream.write(bytes)).unwrap();
            }
            assert_eq!(block_on(stream.commit()).unwrap(), data.len() as u64);
            assert_eq!(layout(&fs, "/other"), original, "piece length {piece}");
            assert_eq!(block_on(fs.read_file("/other")).unwrap(), data);
        }
        block_on(fs.shutdown()).unwrap();
    }

    #[test]
    fn fixed_rewrite_reads_only_chunks_with_preserved_bytes() {
        let mut cross_chunk_expected = vec![1; 12 * 1024];
        cross_chunk_expected[2048..2048 + 8192].fill(2);
        let cases = [
            (vec![1; 4096], 0, vec![2; 4096], vec![2; 4096], 0),
            (vec![1; 100], 0, vec![2; 100], vec![2; 100], 0),
            (vec![1; 4096], 0, vec![0; 4096], vec![0; 4096], 0),
            (vec![1, 2, 3, 4], 1, vec![9, 8], vec![1, 9, 8, 4], 1),
            (vec![1, 2], 4, vec![9, 8], vec![1, 2, 0, 0, 9, 8], 1),
            (vec![], 4, vec![9, 8], vec![0, 0, 0, 0, 9, 8], 0),
            (
                vec![1; 12 * 1024],
                2048,
                vec![2; 8192],
                cross_chunk_expected,
                2,
            ),
        ];
        for (old, position, input, expected, gets) in cases {
            let blocks = Arc::new(FaultBlockStore::new());
            let extents = old
                .chunks(4096)
                .enumerate()
                .map(|(index, chunk)| BlockExtent {
                    file_offset: (index * 4096) as u64,
                    block: block_on(blocks.put(chunk)).unwrap(),
                    block_offset: 0,
                    length: chunk.len() as u64,
                })
                .collect();
            let layout = FileLayout {
                chunker: FixedSizeChunker::new(4096).unwrap().config(),
                extents,
            };
            let rewritten = block_on(rewrite_layout(
                blocks.as_ref(),
                &layout,
                old.len() as u64,
                position,
                &input,
                expected.len() as u64,
                "/rewrite",
            ))
            .unwrap();
            assert_eq!(
                blocks.gets.load(Ordering::SeqCst),
                gets,
                "old-block reads at position {position} for {} input bytes",
                input.len()
            );
            assert_eq!(
                block_on(read_layout_all(
                    &blocks,
                    &rewritten,
                    expected.len() as u64,
                    "/rewrite",
                ))
                .unwrap(),
                expected
            );
        }
    }

    #[test]
    fn fixed_rewrites_preserve_partial_blocks_holes_and_unaligned_extents() {
        let blocks = Arc::new(MemoryBlockStore::new());
        let bytes = b"_abcdefghijklmnopq_";
        let block = block_on(blocks.put(bytes)).unwrap();
        // One nonzero block offset, spanning both edges of some replacements.
        let layout = FileLayout {
            chunker: FixedSizeChunker::new(4).unwrap().config(),
            extents: vec![BlockExtent {
                file_offset: 2,
                block,
                block_offset: 1,
                length: 17,
            }],
        };
        let mut old = vec![0; 21];
        old[2..19].copy_from_slice(&bytes[1..18]);
        for start in 0..=24 {
            for length in 1..=22 {
                let mut input = vec![0; length];
                if length > 4 {
                    input[0] = 42;
                    input[length - 1] = 99;
                }
                let mut expected = old.clone();
                expected.resize(old.len().max(start + length), 0);
                expected[start..start + length].copy_from_slice(&input);
                let size = expected.len() as u64;
                let rewritten = block_on(rewrite_layout(
                    blocks.as_ref(),
                    &layout,
                    old.len() as u64,
                    start as u64,
                    &input,
                    size,
                    "/f",
                ))
                .unwrap();
                let mut end = 0;
                for extent in &rewritten.extents {
                    assert!(extent.length > 0 && extent.file_offset >= end);
                    end = extent.file_offset + extent.length;
                    assert!(end <= size);
                }
                assert_eq!(
                    block_on(read_layout_all(&blocks, &rewritten, size, "/f")).unwrap(),
                    expected,
                    "start {start} length {length}"
                );
            }
        }
    }

    #[test]
    fn fixed_rewrite_accepts_a_short_last_chunk_at_the_largest_offset() {
        let blocks = Arc::new(MemoryBlockStore::new());
        let empty = FileLayout {
            chunker: FixedSizeChunker::new(4).unwrap().config(),
            extents: Vec::new(),
        };
        let start = u64::MAX - 7;
        let layout = block_on(rewrite_layout(
            blocks.as_ref(),
            &empty,
            0,
            start,
            b"abcdefg",
            u64::MAX,
            "/f",
        ))
        .unwrap();
        let mut bytes = [0; 7];
        block_on(read_layout_into(
            &blocks,
            &layout,
            u64::MAX,
            start,
            &mut bytes,
            "/f",
            "read",
        ))
        .unwrap();
        assert_eq!(&bytes, b"abcdefg");
        let overflow = block_on(rewrite_layout(
            blocks.as_ref(),
            &empty,
            0,
            start,
            b"abcdefgh",
            u64::MAX,
            "/f",
        ))
        .unwrap_err();
        assert_eq!(overflow.code, ErrorCode::Efbig);
    }

    #[test]
    fn out_of_order_chunk_completions_preserve_offsets_and_drop_waiters_on_error() {
        use mount_rs_core::storage::BlockId;
        struct Reordered {
            inner: MemoryBlockStore,
            active: AtomicUsize,
            finished: Mutex<Vec<u8>>,
        }
        struct Ticket<'a>(&'a AtomicUsize);
        impl Drop for Ticket<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }
        #[async_trait]
        impl BlockStore for Reordered {
            fn durable(&self) -> bool {
                false
            }
            async fn put(&self, bytes: &[u8]) -> Result<BlockId> {
                self.active.fetch_add(1, Ordering::SeqCst);
                let _ticket = Ticket(&self.active);
                match bytes[0] {
                    1 => cooperative_yield().await,
                    0xfe => std::future::pending::<()>().await,
                    0xfd | 0xff => {
                        if bytes[0] == 0xfd {
                            cooperative_yield().await;
                        }
                        return Err(FsError::new(ErrorCode::Enospc));
                    }
                    _ => {}
                }
                self.finished.lock().unwrap().push(bytes[0]);
                self.inner.put(bytes).await
            }
            async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
                self.inner.get(id).await
            }
            async fn flush(&self) -> Result<()> {
                Ok(())
            }
            async fn delete(&self, id: &BlockId) -> Result<()> {
                self.inner.delete(id).await
            }
        }
        let store = Reordered {
            inner: MemoryBlockStore::new(),
            active: AtomicUsize::new(0),
            finished: Mutex::new(Vec::new()),
        };
        let mut input = vec![0; (MAX_WRITE_PUTS + 2) * 4];
        input[0] = 1;
        input[8] = 2;
        input[MAX_WRITE_PUTS * 4] = 3;
        input.push(4);
        let extents = block_on(store_chunks(&store, "/f", 32, 4, input.chunks(4))).unwrap();
        assert_eq!(*store.finished.lock().unwrap(), [2, 1, 3, 4]);
        assert_eq!(extents.len(), 4);
        for (extent, at) in extents
            .iter()
            .zip([0, 8, MAX_WRITE_PUTS * 4, input.len() - 1])
        {
            assert_eq!(extent.file_offset, 32 + at as u64);
            let expected = &input[at..(at + 4).min(input.len())];
            assert_eq!(extent.length, expected.len() as u64);
            assert_eq!(block_on(store.get(&extent.block)).unwrap(), expected);
        }
        let waker = Waker::from(Arc::new(NoopWaker));
        let mut cx = Context::from_waker(&waker);
        // In a large ordered join, the first pending result can hide
        // an error that another provider future has already returned.
        for count in [2, 30, 31, 32, MAX_WRITE_PUTS, MAX_WRITE_PUTS + 1] {
            for bad in [1, count.min(MAX_WRITE_PUTS) - 1] {
                let mut data = vec![3; count];
                data[0] = 0xfe;
                data[bad] = 0xff;
                let mut write = Box::pin(store_chunks(&store, "/f", 0, 1, data.chunks(1)));
                let Poll::Ready(Err(error)) = write.as_mut().poll(&mut cx) else {
                    panic!("expected immediate failure with {count} chunks, error at {bad}");
                };
                assert_eq!(error.code, ErrorCode::Enospc);
                assert_eq!(store.active.load(Ordering::SeqCst), 0);
            }
        }
        // A wake from a later block should expose the error immediately
        // even if the earlier future has not woken the caller again.
        let mut delayed = [3; MAX_WRITE_PUTS];
        delayed[0] = 0xfe;
        delayed[MAX_WRITE_PUTS - 1] = 0xfd;
        let mut write = Box::pin(store_chunks(&store, "/f", 0, 1, delayed.chunks(1)));
        assert!(write.as_mut().poll(&mut cx).is_pending());
        assert_eq!(store.active.load(Ordering::SeqCst), 2);
        let Poll::Ready(Err(error)) = write.as_mut().poll(&mut cx) else {
            panic!("expected delayed failure")
        };
        assert_eq!(error.code, ErrorCode::Enospc);
        assert_eq!(store.active.load(Ordering::SeqCst), 0);

        let mut waiting = Box::pin(store_chunks(&store, "/f", 0, 1, [0xfe, 0xfe].chunks(1)));
        assert!(waiting.as_mut().poll(&mut cx).is_pending());
        assert_eq!(store.active.load(Ordering::SeqCst), 2);
        drop(waiting);
        assert_eq!(store.active.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn fixed_rewrite_overlaps_puts_within_operation_and_byte_limits() {
        for (size, limit) in [(4, MAX_WRITE_PUTS), (1024 * 1024, 8)] {
            let blocks = Arc::new(ParkingBlockStore::new());
            blocks.park_puts.store(true, Ordering::SeqCst);
            let empty = FileLayout {
                chunker: FixedSizeChunker::new(size).unwrap().config(),
                extents: Vec::new(),
            };
            let input = vec![1; (limit + 1) * size];
            let mut write = Box::pin(rewrite_layout(
                blocks.as_ref(),
                &empty,
                0,
                0,
                &input,
                input.len() as u64,
                "/f",
            ));
            let waker = Waker::from(Arc::new(NoopWaker));
            assert!(
                write
                    .as_mut()
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            assert_eq!(blocks.parked.load(Ordering::SeqCst), limit);
        }
    }

    #[test]
    #[ignore = "local timing diagnostic, run alone in release mode with --nocapture"]
    fn fixed_rewrite_profile() {
        for chunks in [1, 128, 512, 2048] {
            let blocks = Arc::new(MemoryBlockStore::new());
            let layout = FileLayout {
                chunker: FixedSizeChunker::new(4096).unwrap().config(),
                extents: Vec::new(),
            };
            let mut input = vec![1; chunks * 4096];
            for (i, chunk) in input.chunks_mut(4096).enumerate() {
                chunk[..8].copy_from_slice(&(i as u64).to_le_bytes());
            }
            let size = input.len() as u64;
            let rewrite = || {
                block_on(rewrite_layout(
                    blocks.as_ref(),
                    &layout,
                    0,
                    0,
                    &input,
                    size,
                    "/bench",
                ))
                .unwrap()
            };
            let warm = rewrite();
            assert_eq!(warm.extents.len(), chunks);
            assert_eq!(
                block_on(read_layout_all(&blocks, &warm, size, "/bench")).unwrap(),
                input
            );
            let repetitions = (128 / chunks).max(1);
            let mut samples = [Duration::ZERO; 11];
            for sample in &mut samples {
                let start = std::time::Instant::now();
                for _ in 0..repetitions {
                    std::hint::black_box(rewrite());
                }
                *sample = start.elapsed() / repetitions as u32;
            }
            samples.sort_unstable();
            eprintln!("{chunks} chunks, median per rewrite {:?}", samples[5]);
        }
    }

    type FlushHook = Box<dyn FnOnce() + Send>;
    type PreflightHook = Box<dyn FnOnce() -> Result<()> + Send>;

    #[derive(Clone)]
    struct RevisionRaceMetadata {
        state: Arc<Mutex<LoadedMetadata>>,
        mode: Arc<Mutex<ConcurrentModeState>>,
        on_flush: Arc<Mutex<Option<FlushHook>>>,
        before_publish: Arc<Mutex<Option<FlushHook>>>,
        on_preflight: Arc<Mutex<Option<PreflightHook>>>,
        loads: Arc<AtomicUsize>,
    }

    impl RevisionRaceMetadata {
        fn new() -> Self {
            Self {
                state: Arc::new(Mutex::new(LoadedMetadata {
                    revision: 0,
                    namespace: None,
                })),
                mode: Arc::new(Mutex::new(ConcurrentModeState::Legacy)),
                on_flush: Arc::new(Mutex::new(None)),
                before_publish: Arc::default(),
                on_preflight: Arc::new(Mutex::new(None)),
                loads: Arc::new(AtomicUsize::new(0)),
            }
        }

        fn on_next_flush(&self, callback: impl FnOnce() + Send + 'static) {
            *self.on_flush.lock().expect("flush hook lock") = Some(Box::new(callback));
        }

        fn on_next_preflight(&self, callback: impl FnOnce() -> Result<()> + Send + 'static) {
            *self.on_preflight.lock().expect("preflight hook lock") = Some(Box::new(callback));
        }

        fn apply_revision(&self, expected_revision: u64, namespace: Namespace) -> Result<u64> {
            namespace.validate()?;
            let mut state = self.state.lock().expect("revision state lock");
            if state.revision != expected_revision {
                return Err(FsError::new(ErrorCode::Eagain));
            }
            state.revision = state
                .revision
                .checked_add(1)
                .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
            state.namespace = Some(namespace);
            Ok(state.revision)
        }
    }

    #[async_trait]
    impl MetadataStore for RevisionRaceMetadata {
        fn durable(&self) -> bool {
            false
        }

        async fn load(&self) -> Result<LoadedMetadata> {
            self.loads.fetch_add(1, Ordering::SeqCst);
            Ok(self.state.lock().expect("revision state lock").clone())
        }

        async fn concurrent_mode_state(&self) -> Result<ConcurrentModeState> {
            Ok(*self.mode.lock().expect("concurrent mode lock"))
        }

        async fn preflight_new_bound_mode(&self) -> Result<()> {
            let hook = self
                .on_preflight
                .lock()
                .expect("preflight hook lock")
                .take();
            if let Some(hook) = hook {
                hook()?;
            }
            if *self.mode.lock().expect("concurrent mode lock") == ConcurrentModeState::Legacy {
                Ok(())
            } else {
                Err(FsError::new(ErrorCode::Ebusy))
            }
        }

        async fn prepare_bound_concurrent_mode(&self, backing: ConcurrentBackingId) -> Result<()> {
            let mut mode = self.mode.lock().expect("concurrent mode lock");
            match *mode {
                ConcurrentModeState::Legacy => {
                    *mode = ConcurrentModeState::Mrc2(backing);
                    Ok(())
                }
                ConcurrentModeState::Mrc2(current) if current == backing => Ok(()),
                ConcurrentModeState::Mrc2(_) => Err(FsError::new(ErrorCode::Estale)),
                ConcurrentModeState::Mrc1 => Err(FsError::new(ErrorCode::Ebusy)),
            }
        }

        async fn acquire_writer(&self, _owner: &str, _ttl: Duration) -> Result<WriterLease> {
            Err(FsError::new(ErrorCode::Enotsup))
        }

        async fn renew_writer(&self, _lease: &WriterLease, _ttl: Duration) -> Result<WriterLease> {
            Err(FsError::new(ErrorCode::Enotsup))
        }

        async fn release_writer(&self, _lease: &WriterLease) -> Result<()> {
            Err(FsError::new(ErrorCode::Enotsup))
        }

        async fn publish(
            &self,
            _expected_revision: u64,
            _lease: &WriterLease,
            _namespace: Namespace,
        ) -> Result<u64> {
            Err(FsError::new(ErrorCode::Enotsup))
        }

        async fn publish_bound_if_revision(
            &self,
            backing: ConcurrentBackingId,
            expected_revision: u64,
            namespace: Namespace,
        ) -> Result<u64> {
            if *self.mode.lock().expect("concurrent mode lock")
                != ConcurrentModeState::Mrc2(backing)
            {
                return Err(FsError::new(ErrorCode::Estale));
            }
            let hook = self.before_publish.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
            self.apply_revision(expected_revision, namespace)
        }

        async fn flush(&self) -> Result<()> {
            let hook = self.on_flush.lock().expect("flush hook lock").take();
            if let Some(hook) = hook {
                hook();
            }
            Ok(())
        }
    }

    #[derive(Clone)]
    struct ConditionalRevisionMetadata {
        inner: RevisionRaceMetadata,
        conditional_loads: Arc<AtomicUsize>,
        after_load: Arc<Mutex<Option<FlushHook>>>,
    }

    impl ConditionalRevisionMetadata {
        fn new() -> Self {
            Self {
                inner: RevisionRaceMetadata::new(),
                conditional_loads: Arc::new(AtomicUsize::new(0)),
                after_load: Arc::new(Mutex::new(None)),
            }
        }

        fn after_next_load(&self, callback: impl FnOnce() + Send + 'static) {
            *self.after_load.lock().expect("conditional load hook") = Some(Box::new(callback));
        }
    }

    #[async_trait]
    impl MetadataStore for ConditionalRevisionMetadata {
        fn durable(&self) -> bool {
            false
        }

        async fn load(&self) -> Result<LoadedMetadata> {
            self.inner.load().await
        }

        async fn load_if_changed(&self, known_revision: u64) -> Result<Option<LoadedMetadata>> {
            self.conditional_loads.fetch_add(1, Ordering::SeqCst);
            let loaded = {
                let state = self.inner.state.lock().expect("revision state lock");
                if known_revision != 0 && state.revision == known_revision {
                    None
                } else {
                    self.inner.loads.fetch_add(1, Ordering::SeqCst);
                    Some(state.clone())
                }
            };
            let hook = self
                .after_load
                .lock()
                .expect("conditional load hook")
                .take();
            if let Some(hook) = hook {
                hook();
            }
            Ok(loaded)
        }

        async fn concurrent_mode_state(&self) -> Result<ConcurrentModeState> {
            self.inner.concurrent_mode_state().await
        }

        async fn preflight_new_bound_mode(&self) -> Result<()> {
            self.inner.preflight_new_bound_mode().await
        }

        async fn prepare_bound_concurrent_mode(&self, backing: ConcurrentBackingId) -> Result<()> {
            self.inner.prepare_bound_concurrent_mode(backing).await
        }

        async fn acquire_writer(&self, owner: &str, ttl: Duration) -> Result<WriterLease> {
            self.inner.acquire_writer(owner, ttl).await
        }

        async fn renew_writer(&self, lease: &WriterLease, ttl: Duration) -> Result<WriterLease> {
            self.inner.renew_writer(lease, ttl).await
        }

        async fn release_writer(&self, lease: &WriterLease) -> Result<()> {
            self.inner.release_writer(lease).await
        }

        async fn publish(
            &self,
            expected_revision: u64,
            lease: &WriterLease,
            namespace: Namespace,
        ) -> Result<u64> {
            self.inner
                .publish(expected_revision, lease, namespace)
                .await
        }

        async fn publish_bound_if_revision(
            &self,
            backing: ConcurrentBackingId,
            expected_revision: u64,
            namespace: Namespace,
        ) -> Result<u64> {
            self.inner
                .publish_bound_if_revision(backing, expected_revision, namespace)
                .await
        }

        async fn flush(&self) -> Result<()> {
            self.inner.flush().await
        }
    }

    fn conditional_filesystem(
        metadata: &ConditionalRevisionMetadata,
    ) -> ChunkedFs<ConditionalRevisionMetadata, SharedTestBlockStore> {
        block_on(ChunkedFs::open(
            metadata.clone(),
            SharedTestBlockStore::new(),
            ChunkedOptions::fixed("conditional", 4)
                .expect("chunker")
                .with_concurrent_writes(true),
        ))
        .expect("open concurrent filesystem")
    }

    #[test]
    #[ignore = "run alone with MOUNT_RS_PROFILE_IO=1 and --test-threads=1"]
    fn concurrent_read_profiles_only_requested_inode() {
        assert!(profile::enabled(), "start with MOUNT_RS_PROFILE_IO=1");
        let metadata = ConditionalRevisionMetadata::new();
        let fs = conditional_filesystem(&metadata);
        let content = vec![0x5a; 128];
        for index in 0..100 {
            block_on(fs.write_file(&format!("/file-{index}"), &content)).expect("create file");
        }
        let handle = block_on(fs.open("/file-0", "r", 0)).expect("open requested file");
        let before = profile::snapshot();
        let conditional_before = metadata.conditional_loads.load(Ordering::SeqCst);
        let mut bytes = [0; 4];
        assert_eq!(block_on(handle.read(&mut bytes, Some(0))).expect("read"), 4);
        assert_eq!(bytes, [0x5a; 4]);
        let delta = profile::snapshot().delta(&before).expect("profile delta");
        let cloned_nodes: u64 = delta
            .entries
            .iter()
            .filter(|entry| entry.name == "filesystem.snapshot_nodes")
            .map(|entry| entry.units)
            .sum();
        assert!(
            cloned_nodes == 0,
            "one inode read cloned {cloned_nodes} namespace nodes"
        );
        assert_eq!(
            metadata.conditional_loads.load(Ordering::SeqCst) - conditional_before,
            2,
            "read checks metadata before and after block I/O"
        );
        block_on(handle.close()).expect("close");
        block_on(fs.shutdown()).expect("shutdown");
    }

    #[test]
    fn concurrent_read_pins_original_namespace_until_second_freshness_check() {
        let metadata = ConditionalRevisionMetadata::new();
        let fs = conditional_filesystem(&metadata);
        block_on(fs.write_file("/file", b"old-data")).expect("create original");
        let handle = block_on(fs.open("/file", "r", 0)).expect("open file");
        let inode = block_on(handle.stat()).expect("stat").ino;
        let blocks = fs.block_store();
        let replacement = block_on(blocks.put(b"new!")).expect("replacement block");
        let (mut next, revision) = fs.snapshot().expect("published namespace");
        let NodeData::File(layout) = &mut next.nodes.get_mut(&inode).expect("file inode").data
        else {
            panic!("expected file");
        };
        for extent in &mut layout.extents {
            extent.block = replacement.clone();
        }
        let original = Arc::downgrade(&fs.lock_state().expect("state").namespace);
        let during_get = original.clone();
        let remote = metadata.inner.clone();
        *blocks.before_get.lock().expect("block get hook") = Some(Box::new(move || {
            assert_eq!(
                during_get.strong_count(),
                3,
                "state, its lock-free mirror and the in-flight read own metadata"
            );
            remote
                .apply_revision(revision, next)
                .expect("remote replacement during block I/O");
        }));
        let before = metadata.conditional_loads.load(Ordering::SeqCst);
        let mut bytes = [0; 8];
        assert_eq!(
            block_on(handle.read(&mut bytes, Some(0))).expect("original read"),
            8
        );
        assert_eq!(&bytes, b"old-data");
        assert_eq!(
            metadata.conditional_loads.load(Ordering::SeqCst) - before,
            2
        );
        assert_eq!(fs.lock_state().expect("state").revision, revision + 1);
        assert!(
            original.upgrade().is_none(),
            "completed read releases old revision"
        );
        assert_eq!(
            block_on(handle.read(&mut bytes, Some(0))).expect("updated read"),
            8
        );
        assert_eq!(&bytes, b"new!new!");
        block_on(handle.close()).expect("close");
        block_on(fs.shutdown()).expect("shutdown");
    }

    #[test]
    fn concurrent_download_checks_metadata_before_and_after_reading_the_pinned_blocks() {
        let metadata = ConditionalRevisionMetadata::new();
        let fs = conditional_filesystem(&metadata);
        block_on(fs.write_file("/file", b"content")).unwrap();
        let handle = block_on(fs.open("/file", "r", 0)).unwrap();
        block_on(handle.pin_read_version()).unwrap().unwrap();
        block_on(fs.write_file("/file", b"other")).unwrap();
        for (position, expected) in [(0, b"cont".as_slice()), (4, b"ent"), (7, b"")] {
            let before = metadata.conditional_loads.load(Ordering::SeqCst);
            let mut bytes = [0; 4];
            let count = block_on(handle.read(&mut bytes, Some(position))).unwrap();
            assert_eq!(&bytes[..count], expected);
            assert_eq!(
                metadata.conditional_loads.load(Ordering::SeqCst) - before,
                2
            );
        }
        block_on(handle.close()).unwrap();
        block_on(fs.shutdown()).unwrap();
    }

    #[test]
    fn concurrent_read_checks_metadata_twice_including_eof() {
        let metadata = ConditionalRevisionMetadata::new();
        let fs = conditional_filesystem(&metadata);
        block_on(fs.write_file("/file", b"content")).expect("create file");
        let handle = block_on(fs.open("/file", "r", 0)).expect("open file");
        for (position, expected) in [(0, 4), (7, 0)] {
            let before = metadata.conditional_loads.load(Ordering::SeqCst);
            let mut bytes = [0; 4];
            assert_eq!(
                block_on(handle.read(&mut bytes, Some(position))).expect("read"),
                expected
            );
            assert_eq!(
                metadata.conditional_loads.load(Ordering::SeqCst) - before,
                2
            );
            if expected != 0 {
                assert_eq!(&bytes, b"cont");
            }
        }
        block_on(handle.close()).expect("close");
        block_on(fs.shutdown()).expect("shutdown");
    }

    #[test]
    fn concurrent_read_retains_detached_open_inode_bytes() {
        let metadata = ConditionalRevisionMetadata::new();
        let fs = conditional_filesystem(&metadata);
        block_on(fs.write_file("/file", b"content")).expect("create file");
        let handle = block_on(fs.open("/file", "r", 0)).expect("open file");
        let inode = block_on(handle.stat()).expect("stat").ino;
        // Exercise the retained detached-inode representation independently of
        // concurrent unlink's published tombstone representation.
        {
            let mut state = fs.lock_state().expect("state");
            let node = Arc::make_mut(&mut state.namespace)
                .nodes
                .remove(&inode)
                .expect("live inode");
            state.orphans.insert(inode, node);
        }
        let before = metadata.conditional_loads.load(Ordering::SeqCst);
        let mut bytes = [0; 7];
        assert_eq!(
            block_on(handle.read(&mut bytes, Some(0))).expect("orphan read"),
            7
        );
        assert_eq!(&bytes, b"content");
        assert_eq!(
            metadata.conditional_loads.load(Ordering::SeqCst) - before,
            2
        );
        block_on(handle.close()).expect("close orphan");
        block_on(fs.shutdown()).expect("shutdown");
    }

    #[test]
    fn concurrent_read_retains_failure_during_second_metadata_check() {
        for changed in [false, true] {
            let metadata = ConditionalRevisionMetadata::new();
            let fs = conditional_filesystem(&metadata);
            block_on(fs.write_file("/file", b"content")).expect("create file");
            let handle = block_on(fs.open("/file", "r", 0)).expect("open file");
            let second_check = metadata.clone();
            let failing = fs.clone();
            metadata.after_next_load(move || {
                if changed {
                    let mut remote = second_check.inner.state.lock().expect("remote state");
                    remote.revision += 1;
                    remote.namespace.as_mut().expect("namespace").default_uid = 77;
                }
                second_check.after_next_load(move || {
                    failing.fail_closed(
                        FsError::new(ErrorCode::Eio)
                            .with_message("failure during second read check"),
                    );
                });
            });
            let before = metadata.conditional_loads.load(Ordering::SeqCst);
            let mut bytes = [0; 7];
            let error = block_on(handle.read(&mut bytes, Some(0))).expect_err("second check fails");
            assert_eq!(error.code, ErrorCode::Eio);
            assert!(
                error
                    .to_string()
                    .contains("failure during second read check")
            );
            assert_eq!(&bytes, b"content", "block read precedes the second check");
            assert_eq!(
                metadata.conditional_loads.load(Ordering::SeqCst) - before,
                2
            );
            let repeated = block_on(handle.read(&mut bytes, Some(0))).expect_err("sticky failure");
            assert_eq!(repeated.code, ErrorCode::Eio);
            assert_eq!(
                metadata.conditional_loads.load(Ordering::SeqCst) - before,
                2
            );
            block_on(handle.close()).expect("close failed handle");
        }
    }

    #[test]
    fn stalled_namespace_publisher_only_releases_one_contender_per_interval() {
        let gate = PublicationGate::default();
        let owner = block_on(gate.namespace_turn()).unwrap();
        let mut first = Box::pin(gate.namespace_turn());
        let mut second = Box::pin(gate.namespace_turn());
        let mut last = Box::pin(gate.namespace_turn());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(first.as_mut().poll(&mut cx).is_pending());
        assert!(second.as_mut().poll(&mut cx).is_pending());
        assert!(last.as_mut().poll(&mut cx).is_pending());

        // All three have waited a full interval. Only the first may bypass.
        assert!(block_on(first).is_none());
        assert!(second.as_mut().poll(&mut cx).is_pending());
        assert!(last.as_mut().poll(&mut cx).is_pending());
        drop(owner);
        let Poll::Ready(Some(next)) = second.as_mut().poll(&mut cx) else {
            panic!("the oldest remaining writer lost its place");
        };
        drop(next);
        assert!(block_on(last).is_some());
    }

    #[test]
    fn refreshing_a_batch_renews_the_publishers_turn() {
        let gate = PublicationGate::default();
        let owner = block_on(gate.namespace_turn()).unwrap();
        let mut next = Box::pin(gate.namespace_turn());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(next.as_mut().poll(&mut cx).is_pending());
        gate.progress.fetch_add(1, Ordering::Relaxed);
        block_on(async_io::Timer::after(Duration::from_millis(275)));
        assert!(next.as_mut().poll(&mut cx).is_pending());
        drop(owner);
        assert!(block_on(next).is_some());
    }

    #[test]
    fn cancelling_head_namespace_waiter_hands_off_both_gates() {
        let gate = PublicationGate::default();
        let owner = block_on(gate.namespace_turn()).unwrap();
        let mut first = Box::pin(gate.namespace_turn());
        let mut second = Box::pin(gate.namespace_turn());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(first.as_mut().poll(&mut cx).is_pending());
        assert!(second.as_mut().poll(&mut cx).is_pending());
        drop(owner);
        drop(first);
        assert!(matches!(
            second.as_mut().poll(&mut cx),
            Poll::Ready(Some(_))
        ));
        assert!(gate.queue.try_lock().is_some());
        assert!(gate.owner.try_lock().is_some());
    }

    #[test]
    fn publication_turns_are_scoped_to_live_coordinators_on_one_backing() {
        let backing = ConcurrentBackingId::from_bytes([0x71; 16]).unwrap();
        let other = ConcurrentBackingId::from_bytes([0x72; 16]).unwrap();
        let turn = publication_turn(backing, None);
        let weak = Arc::downgrade(&turn);
        let guard = turn.owner.try_lock().unwrap();
        assert!(publication_turn(backing, None).owner.try_lock().is_none());
        assert!(publication_turn(other, None).owner.try_lock().is_some());
        let inode = publication_turn(backing, Some(1));
        let _inode_guard = inode.owner.try_lock().unwrap();
        assert!(
            publication_turn(backing, Some(1))
                .owner
                .try_lock()
                .is_none()
        );
        assert!(
            publication_turn(backing, Some(2))
                .owner
                .try_lock()
                .is_some()
        );
        drop(guard);
        drop(turn);
        assert!(weak.upgrade().is_none());
        assert!(publication_turn(backing, None).owner.try_lock().is_some());
    }

    #[test]
    fn namespace_edits_wait_for_the_shared_batch_turn_before_loading() {
        let metadata = ConditionalRevisionMetadata::new();
        let blocks = SharedTestBlockStore::new();
        let backing = ConcurrentBackingId::from_bytes([0x75; 16]).unwrap();
        *blocks.backing.lock().unwrap() = Some(backing);
        let fs = block_on(ChunkedFs::open(
            metadata.clone(),
            blocks,
            ChunkedOptions::fixed("namespace-turn", 4)
                .unwrap()
                .with_concurrent_writes(true),
        ))
        .unwrap();
        block_on(fs.write_file("/before", b"abc")).unwrap();
        let handle = block_on(fs.open("/before", "r+", 0)).unwrap();
        let (mut remote, revision) = fs.snapshot().unwrap();
        let inode = resolve(&remote, "/before", true, "test").unwrap();
        let layout = file_layout(remote.nodes.get(&inode).unwrap(), "test", "/before")
            .unwrap()
            .clone();

        // Hold the turn a second coordinator would take for a batch.
        let shared = publication_turn(backing, None);
        let held = block_on(shared.owner.lock());
        let loads = metadata.conditional_loads.load(Ordering::SeqCst);
        let mut rename = Box::pin(fs.rename("/before", "/after"));
        let mut replay = Box::pin(fs.write_file_atomic_concurrent_replay("/copy", None, 3, layout));
        let mut create = Box::pin(fs.open("/cancelled", "w", 0o600));
        let mut truncate = Box::pin(handle.truncate(0));
        let waker = Waker::from(Arc::new(NoopWaker));
        let mut cx = Context::from_waker(&waker);
        assert!(rename.as_mut().poll(&mut cx).is_pending());
        assert!(replay.as_mut().poll(&mut cx).is_pending());
        assert!(create.as_mut().poll(&mut cx).is_pending());
        assert!(truncate.as_mut().poll(&mut cx).is_pending());
        assert_eq!(metadata.conditional_loads.load(Ordering::SeqCst), loads);
        // A queued operation must not hold this coordinator's operation gate.
        assert!(fs.inner.gate.state.try_lock().is_some());
        drop(create);
        drop(truncate);

        // Another process can still publish. Both queued operations must
        // re-read that revision, including its unrelated metadata change.
        remote.default_uid = 987;
        metadata.inner.apply_revision(revision, remote).unwrap();
        drop(held);
        block_on(rename).unwrap();
        block_on(replay).unwrap();
        assert_eq!(block_on(fs.read_file("/after")).unwrap(), b"abc");
        assert_eq!(block_on(fs.read_file("/copy")).unwrap(), b"abc");
        let (after, next) = fs.snapshot().unwrap();
        assert_eq!(next, revision + 3);
        assert_eq!(after.default_uid, 987);
        assert_eq!(
            resolve(&after, "/cancelled", true, "test")
                .unwrap_err()
                .code,
            ErrorCode::Enoent
        );
        block_on(handle.close()).unwrap();
        block_on(fs.shutdown()).unwrap();
    }

    #[tokio::test]
    async fn concurrent_fastcdc_handle_retry_keeps_the_winners_adjacent_bytes() {
        let metadata = RevisionRaceMetadata::new();
        let blocks = SharedTestBlockStore::new();
        let fs = ChunkedFs::open(
            metadata.clone(),
            blocks,
            ChunkedOptions::fastcdc("retry", 64, 256, 1024)
                .unwrap()
                .with_concurrent_writes(true),
        )
        .await
        .unwrap();
        let file = fs.open("/file", "w+", 0o600).await.unwrap();
        file.write(b"111122223333", Some(0)).await.unwrap();
        let winner = metadata.load().await.unwrap().namespace.unwrap();
        file.write(b"aaaabbbbcccc", Some(0)).await.unwrap();
        let state = metadata.state.clone();
        *metadata.before_publish.lock().unwrap() = Some(Box::new(move || {
            let mut state = state.lock().unwrap();
            state.namespace = Some(winner);
            state.revision += 1;
        }));
        file.write(b"BBBB", Some(4)).await.unwrap();
        assert_eq!(fs.read_file("/file").await.unwrap(), b"1111BBBB3333");
        file.close().await.unwrap();
        fs.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn stalled_publication_turn_does_not_disable_independent_revision_checks() {
        let metadata = RevisionRaceMetadata::new();
        let blocks = SharedTestBlockStore::new();
        let backing = ConcurrentBackingId::from_bytes([0x76; 16]).unwrap();
        *blocks.backing.lock().unwrap() = Some(backing);
        let fs = ChunkedFs::open(
            metadata.clone(),
            blocks,
            ChunkedOptions::fixed("stalled-turn", 4)
                .unwrap()
                .with_concurrent_writes(true),
        )
        .await
        .unwrap();
        fs.write_file("/old", b"data").await.unwrap();
        let (mut winner, revision) = fs.snapshot().unwrap();
        winner.default_uid = 345;
        let remote = metadata.clone();
        *metadata.before_publish.lock().unwrap() = Some(Box::new(move || {
            remote.apply_revision(revision, winner).unwrap();
        }));

        let shared = publication_turn(backing, None);
        let held = shared.owner.lock().await;
        tokio::time::timeout(Duration::from_secs(5), fs.rename("/old", "/new"))
            .await
            .expect("a stalled peer cannot monopolize the backing")
            .unwrap();
        drop(held);
        let (current, next) = fs.snapshot().unwrap();
        assert_eq!(next, revision + 2);
        assert_eq!(current.default_uid, 345);
        assert_eq!(fs.read_file("/new").await.unwrap(), b"data");
        fs.shutdown().await.unwrap();
    }

    #[test]
    fn cancelled_publication_hands_its_grant_to_the_next_inode_writer() {
        let backing = ConcurrentBackingId::from_bytes([0x73; 16]).unwrap();
        let first = publication_turn(backing, Some(1));
        let guard = first.owner.try_lock().unwrap();
        let second = publication_turn(backing, Some(1));
        let third = publication_turn(backing, Some(1));
        let mut cancelled = Box::pin(second.owner.lock());
        let mut successor = Box::pin(third.owner.lock());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(cancelled.as_mut().poll(&mut cx).is_pending());
        assert!(successor.as_mut().poll(&mut cx).is_pending());

        drop(guard);
        // The second writer was granted the turn but has not polled it yet.
        assert!(first.owner.try_lock().is_none());
        drop(cancelled);
        let Poll::Ready(grant) = successor.as_mut().poll(&mut cx) else {
            panic!("cancelling the granted writer stranded its successor");
        };
        assert!(first.owner.try_lock().is_none());
        drop(grant);
        assert!(first.owner.try_lock().is_some());
    }

    #[test]
    fn queued_handle_checks_share_only_refreshes_started_after_arrival() {
        let metadata = ConditionalRevisionMetadata::new();
        let fs = conditional_filesystem(&metadata);
        let gate = block_on(fs.inner.gate.lock());
        let queued = std::time::Instant::now() - Duration::from_secs(1);
        let during = Arc::new(Mutex::new(None));
        let observed = during.clone();
        metadata
            .after_next_load(move || *observed.lock().unwrap() = Some(std::time::Instant::now()));
        block_on(fs.refresh_handle(1, queued)).unwrap();
        block_on(fs.refresh_handle(2, queued)).unwrap();
        assert_eq!(metadata.conditional_loads.load(Ordering::SeqCst), 1);
        let later = during.lock().unwrap().unwrap();
        block_on(fs.refresh_handle(1, later)).unwrap();
        assert_eq!(metadata.conditional_loads.load(Ordering::SeqCst), 2);
        drop(gate);
        block_on(fs.shutdown()).unwrap();
    }

    #[test]
    fn concurrent_refresh_skips_unchanged_namespace_payload() {
        let metadata = ConditionalRevisionMetadata::new();
        let fs = conditional_filesystem(&metadata);
        assert_eq!(
            metadata.inner.loads.load(Ordering::SeqCst),
            1,
            "open fully loads"
        );
        for _ in 0..3 {
            block_on(fs.refresh_concurrent_namespace()).expect("unchanged refresh");
        }
        assert_eq!(metadata.conditional_loads.load(Ordering::SeqCst), 3);
        assert_eq!(metadata.inner.loads.load(Ordering::SeqCst), 1);
        block_on(fs.shutdown()).expect("shutdown");
    }

    #[test]
    fn concurrent_refresh_reloads_changed_namespace() {
        let metadata = ConditionalRevisionMetadata::new();
        let fs = conditional_filesystem(&metadata);
        let (mut namespace, revision) = fs.snapshot().expect("snapshot");
        namespace.default_uid = 77;
        let next = metadata
            .inner
            .apply_revision(revision, namespace)
            .expect("remote commit");
        block_on(fs.refresh_concurrent_namespace()).expect("changed refresh");
        let (namespace, revision) = fs.snapshot().expect("refreshed snapshot");
        assert_eq!(revision, next);
        assert_eq!(namespace.default_uid, 77);
        assert_eq!(metadata.inner.loads.load(Ordering::SeqCst), 2);
        block_on(fs.refresh_concurrent_namespace()).expect("now unchanged");
        assert_eq!(metadata.inner.loads.load(Ordering::SeqCst), 2);
        block_on(fs.shutdown()).expect("shutdown");
    }

    #[test]
    fn concurrent_refresh_validates_changed_namespace_and_retains_failure() {
        let metadata = ConditionalRevisionMetadata::new();
        let fs = conditional_filesystem(&metadata);
        {
            let mut state = metadata.inner.state.lock().expect("revision state");
            state.revision += 1;
            state.namespace.as_mut().expect("namespace").root = 0;
        }
        let error = block_on(fs.refresh_concurrent_namespace()).expect_err("invalid changed data");
        assert_eq!(error.code, ErrorCode::Einval);
        let calls = metadata.conditional_loads.load(Ordering::SeqCst);
        let repeated = block_on(fs.refresh_concurrent_namespace()).expect_err("failure retained");
        assert_eq!(repeated.code, error.code);
        assert_eq!(metadata.conditional_loads.load(Ordering::SeqCst), calls);
    }

    #[test]
    fn concurrent_refresh_retains_failure_after_either_conditional_response() {
        for changed in [false, true] {
            let metadata = ConditionalRevisionMetadata::new();
            let fs = conditional_filesystem(&metadata);
            if changed {
                let (namespace, revision) = fs.snapshot().expect("snapshot");
                metadata
                    .inner
                    .apply_revision(revision, namespace)
                    .expect("remote commit");
            }
            let failing = fs.clone();
            metadata.after_next_load(move || {
                failing
                    .fail_closed(FsError::new(ErrorCode::Eio).with_message("failure during load"));
            });
            let error =
                block_on(fs.refresh_concurrent_namespace()).expect_err("failure after await");
            assert_eq!(error.code, ErrorCode::Eio);
            assert!(error.to_string().contains("failure during load"));
            assert_eq!(fs.lock_state().expect("state").revision, 1);
        }
    }

    #[test]
    fn concurrent_refresh_checks_closed_after_either_conditional_response() {
        for changed in [false, true] {
            let metadata = ConditionalRevisionMetadata::new();
            let fs = conditional_filesystem(&metadata);
            if changed {
                let (namespace, revision) = fs.snapshot().expect("snapshot");
                metadata
                    .inner
                    .apply_revision(revision, namespace)
                    .expect("remote commit");
            }
            let closing = fs.clone();
            metadata.after_next_load(move || closing.lock_state().expect("state").closed = true);
            let error =
                block_on(fs.refresh_concurrent_namespace()).expect_err("closed after await");
            assert_eq!(error.code, ErrorCode::Ebadf);
            assert_eq!(fs.lock_state().expect("state").revision, 1);
        }
    }

    #[test]
    fn concurrent_refresh_does_not_regress_publication_during_conditional_load() {
        for changed in [false, true] {
            let metadata = ConditionalRevisionMetadata::new();
            let fs = conditional_filesystem(&metadata);
            if changed {
                let (mut namespace, revision) = fs.snapshot().expect("snapshot");
                namespace.default_uid = 11;
                metadata
                    .inner
                    .apply_revision(revision, namespace)
                    .expect("remote commit");
            }
            let publishing = fs.clone();
            let remote = metadata.inner.clone();
            metadata.after_next_load(move || {
                let latest = remote.state.lock().expect("revision state").clone();
                let mut namespace = latest.namespace.expect("namespace");
                namespace.default_gid = 12;
                block_on(publishing.publish_namespace(latest.revision, namespace, true))
                    .expect("local publication acknowledges during load");
            });
            block_on(fs.refresh_concurrent_namespace()).expect("racing refresh");
            let (namespace, revision) = fs.snapshot().expect("snapshot");
            assert_eq!(revision, if changed { 3 } else { 2 });
            assert_eq!(namespace.default_gid, 12);
            assert_eq!(namespace.default_uid, if changed { 11 } else { 0 });
            block_on(fs.shutdown()).expect("shutdown");
        }
    }

    #[test]
    fn metadata_conditional_load_default_fully_loads_unchanged_custom_provider() {
        let metadata = RevisionRaceMetadata::new();
        let fs = block_on(ChunkedFs::open(
            metadata.clone(),
            SharedTestBlockStore::new(),
            ChunkedOptions::fixed("fallback", 4)
                .expect("chunker")
                .with_concurrent_writes(true),
        ))
        .expect("open");
        let revision = fs.snapshot().expect("snapshot").1;
        let loaded = block_on(metadata.load_if_changed(revision))
            .expect("fallback load")
            .expect("the conservative default never omits payload");
        assert_eq!(loaded.revision, revision);
        assert_eq!(metadata.loads.load(Ordering::SeqCst), 2);
        metadata
            .state
            .lock()
            .expect("revision state")
            .namespace
            .as_mut()
            .expect("namespace")
            .root = 0;
        let error = block_on(fs.refresh_concurrent_namespace())
            .expect_err("fallback validates same-revision data");
        assert_eq!(error.code, ErrorCode::Einval);
    }

    #[test]
    fn concurrent_open_recovers_when_peer_enrolls_between_inspection_and_preflight() {
        let metadata = RevisionRaceMetadata::new();
        let blocks = SharedTestBlockStore::new();
        let peer_metadata = metadata.clone();
        let peer_blocks = blocks.clone();
        metadata.on_next_preflight(move || {
            let peer = block_on(ChunkedFs::open(
                peer_metadata,
                peer_blocks,
                ChunkedOptions::fixed("enrolling-peer", 4)?.with_concurrent_writes(true),
            ))?;
            block_on(peer.write_file("/retained", b"peer bytes"))?;
            block_on(peer.shutdown())
        });

        let fs = block_on(ChunkedFs::open(
            metadata,
            blocks.clone(),
            ChunkedOptions::fixed("racing-open", 4)
                .expect("chunker")
                .with_concurrent_writes(true),
        ))
        .expect("open must verify the authority enrolled by the peer");
        let retained = block_on(fs.open("/retained", "r", 0)).expect("open the peer's file");
        let mut bytes = [0; 10];
        assert_eq!(block_on(retained.read(&mut bytes, Some(0))).unwrap(), 10);
        assert_eq!(&bytes, b"peer bytes");
        block_on(retained.close()).expect("close the peer's file");
        assert_eq!(
            blocks.preparations.load(Ordering::SeqCst),
            1,
            "only the enrolling peer may prepare a block authority"
        );
        block_on(fs.shutdown()).expect("shutdown");
    }

    fn concurrent_open_racing_enrollment_rejects_unmatched_blocks(
        selected_backing: Option<ConcurrentBackingId>,
    ) {
        let metadata = RevisionRaceMetadata::new();
        let blocks = SharedTestBlockStore::new();
        *blocks.backing.lock().expect("block authority lock") = selected_backing;
        let peer_metadata = metadata.clone();
        metadata.on_next_preflight(move || {
            let peer = block_on(ChunkedFs::open(
                peer_metadata,
                SharedTestBlockStore::new(),
                ChunkedOptions::fixed("other-backing-peer", 4)?.with_concurrent_writes(true),
            ))?;
            block_on(peer.shutdown())
        });

        let error = block_on(ChunkedFs::open(
            metadata,
            blocks.clone(),
            ChunkedOptions::fixed("unmatched-racing-open", 4)
                .expect("chunker")
                .with_concurrent_writes(true),
        ))
        .err()
        .expect("the selected blocks do not hold the peer's authority");
        assert_eq!(error.code, ErrorCode::Estale);
        assert_eq!(
            blocks.preparations.load(Ordering::SeqCst),
            0,
            "an established MRC2 authority must only be verified"
        );
        assert_eq!(
            *blocks.backing.lock().expect("block authority lock"),
            selected_backing,
            "rejected startup must preserve the selected block marker"
        );
    }

    #[test]
    fn concurrent_open_racing_enrollment_does_not_claim_missing_block_authority() {
        concurrent_open_racing_enrollment_rejects_unmatched_blocks(None);
    }

    #[test]
    fn concurrent_open_racing_enrollment_rejects_wrong_block_authority() {
        concurrent_open_racing_enrollment_rejects_unmatched_blocks(Some(
            ConcurrentBackingId::from_bytes([0xa5; 16]).expect("different backing ID"),
        ));
    }

    #[test]
    fn concurrent_open_preserves_preflight_error_without_established_mrc2() {
        for mode in [ConcurrentModeState::Legacy, ConcurrentModeState::Mrc1] {
            let metadata = RevisionRaceMetadata::new();
            let blocks = SharedTestBlockStore::new();
            let changed_metadata = metadata.clone();
            metadata.on_next_preflight(move || {
                *changed_metadata.mode.lock().expect("concurrent mode lock") = mode;
                Err(FsError::new(ErrorCode::Eperm).with_syscall("selected preflight refusal"))
            });

            let error = block_on(ChunkedFs::open(
                metadata,
                blocks.clone(),
                ChunkedOptions::fixed("refused-racing-open", 4)
                    .expect("chunker")
                    .with_concurrent_writes(true),
            ))
            .err()
            .expect("Legacy and MRC1 cannot recover a refused preflight");
            assert_eq!(error.code, ErrorCode::Eperm);
            assert_eq!(error.syscall.as_deref(), Some("selected preflight refusal"));
            assert_eq!(blocks.preparations.load(Ordering::SeqCst), 0);
        }
    }

    #[test]
    fn concurrent_ack_does_not_regress_a_newer_locally_loaded_revision() {
        let metadata = RevisionRaceMetadata::new();
        let fs = block_on(ChunkedFs::open(
            metadata.clone(),
            SharedTestBlockStore::new(),
            ChunkedOptions::fixed("race", 4)
                .expect("chunker")
                .with_concurrent_writes(true),
        ))
        .expect("open concurrent filesystem");
        let (namespace, revision) = fs.snapshot().expect("initial snapshot");
        let refreshing = fs.clone();
        let remote = metadata.clone();
        metadata.on_next_flush(move || {
            let latest = block_on(remote.load()).expect("load after local CAS");
            let newer = block_on(remote.publish_bound_if_revision(
                test_concurrent_backing(),
                latest.revision,
                latest.namespace.expect("published namespace"),
            ))
            .expect("remote writer commits a newer revision");
            block_on(refreshing.refresh_concurrent_namespace()).expect("refresh newer revision");
            assert_eq!(refreshing.snapshot().expect("newer snapshot").1, newer);
        });

        let acknowledged = block_on(fs.publish_namespace(revision, namespace, true))
            .expect("local publication acknowledges");
        assert_eq!(acknowledged, revision + 1);
        assert_eq!(
            fs.snapshot().expect("post-ack snapshot").1,
            revision + 2,
            "the older acknowledgement must not overwrite a newer remote refresh"
        );
        block_on(fs.shutdown()).expect("shutdown");
    }

    #[test]
    fn a_batch_moves_exclusive_extents_and_retains_concurrent_ones_for_cas_retry() {
        for concurrent in [false, true] {
            let options = options("batch-extents").with_concurrent_writes(concurrent);
            let mut namespace = initial_namespace(&options).unwrap();
            for new_inode in [true, false] {
                let inode = if new_inode {
                    namespace.next_inode
                } else {
                    resolve(&namespace, "/file", true, "test").unwrap()
                };
                let mut change = WholeFileMutation {
                    path: "/file".into(),
                    inode,
                    expected_revision: 1,
                    new_inode,
                    original: namespace.nodes.snapshot_node(&inode),
                    layout: FileLayout {
                        chunker: namespace.default_chunker.clone(),
                        extents: vec![BlockExtent {
                            file_offset: 0,
                            block: mount_rs_core::storage::BlockId(format!("block-{new_inode}")),
                            block_offset: 0,
                            length: 4,
                        }],
                    },
                    data_length: 4,
                };
                let prepared = change.layout.clone();
                let at = change.layout.extents.as_ptr();
                let mut retried = namespace.clone();
                assert!(matches!(
                    apply_whole_file_mutation(&mut namespace, 1, &mut change, &options).unwrap(),
                    WholeFileMutationResult::Committed
                ));
                let NodeData::File(layout) = &namespace.nodes.get(&inode).unwrap().data else {
                    panic!("missing layout")
                };
                assert_eq!(*layout, prepared);
                if concurrent {
                    assert_eq!(change.layout, prepared);
                    assert!(matches!(
                        apply_whole_file_mutation(&mut retried, 1, &mut change, &options).unwrap(),
                        WholeFileMutationResult::Committed
                    ));
                    assert_eq!(
                        retried.nodes.get(&inode).unwrap().data,
                        NodeData::File(prepared)
                    );
                } else {
                    assert_eq!(layout.extents.as_ptr(), at);
                    assert!(change.layout.extents.is_empty());
                }
            }
        }
    }

    #[test]
    fn a_full_batch_queue_only_replays_multi_writer_replacements() {
        fn check<M: MetadataStore + 'static, B: BlockStore + 'static>(
            fs: ChunkedFs<M, B>,
            concurrent: bool,
        ) {
            block_on(fs.write_file("/original", b"old")).unwrap();
            let q = &fs.inner.mutations;
            for i in 0..MAX_PENDING_MUTATIONS {
                let request = MutationRequest::Unlink {
                    path: i.to_string(),
                    reply: tokio::sync::oneshot::channel().0,
                    committed: Arc::new(AtomicBool::new(false)),
                };
                assert_eq!(q.push(request).ok(), Some(i == 0));
            }
            let result = block_on(fs.write_file("/original", b"new content"));
            if concurrent {
                result.unwrap();
                assert_eq!(read_whole(&fs, "/original"), b"new content");
            } else {
                assert_eq!(result.unwrap_err().code, ErrorCode::Eagain);
                assert_eq!(read_whole(&fs, "/original"), b"old");
            }
            assert_eq!(q.drain().count(), MAX_PENDING_MUTATIONS);
            assert!(!q.release());
            block_on(fs.write_file("/original", b"accepted")).unwrap();
            assert_eq!(read_whole(&fs, "/original"), b"accepted");
            block_on(fs.shutdown()).unwrap();
        }
        check(
            block_on(ChunkedFs::open(
                MemoryMetadataStore::new(),
                MemoryBlockStore::new(),
                options("exclusive-full"),
            ))
            .unwrap(),
            false,
        );
        check(
            block_on(ChunkedFs::open(
                RevisionRaceMetadata::new(),
                SharedTestBlockStore::new(),
                options("shared-full").with_concurrent_writes(true),
            ))
            .unwrap(),
            true,
        );
    }

    #[test]
    fn a_batch_returns_the_original_layout_only_for_replayable_results() {
        let ns = initial_namespace(&options("batch-reply")).unwrap();
        for retry_busy in [false, true] {
            for code in [
                None,
                Some(ErrorCode::Eagain),
                Some(ErrorCode::Eio),
                Some(ErrorCode::Enospc),
            ] {
                let mutation = Box::new(WholeFileMutation {
                    path: "/file".into(),
                    inode: ns.next_inode,
                    expected_revision: 7,
                    new_inode: true,
                    original: None,
                    layout: FileLayout {
                        chunker: ns.default_chunker.clone(),
                        extents: vec![BlockExtent {
                            file_offset: 0,
                            block: mount_rs_core::storage::BlockId("prepared".to_owned()),
                            block_offset: 0,
                            length: 8,
                        }],
                    },
                    data_length: 8,
                });
                let original = mutation.layout.extents.as_ptr();
                let (answer, mut rx) = tokio::sync::oneshot::channel();
                let request = MutationRequest::WholeFile {
                    mutation,
                    retry_busy,
                    reply: answer,
                    committed: Arc::new(AtomicBool::new(false)),
                };
                let result = match code {
                    None => Ok(MutationResult::WholeFile(WholeFileMutationResult::Conflict)),
                    Some(err) => Err(FsError::new(err)),
                };
                assert!(mutation_reply(request, result));
                let reply = rx.try_recv().unwrap();
                if code.is_none() || (retry_busy && code == Some(ErrorCode::Eagain)) {
                    let WholeFileReply::Replay(layout) = reply.unwrap() else {
                        panic!("lost layout")
                    };
                    assert_eq!(layout.extents.as_ptr(), original);
                    assert_eq!(layout.extents[0].block.0, "prepared");
                } else {
                    assert_eq!(reply.err().map(|e| e.code), code);
                }
            }
        }
    }

    #[test]
    fn rejected_batch_writes_leave_the_pending_directory_and_file_unchanged() {
        let options = options("rejected-batch").with_concurrent_writes(true);
        let mut namespace = initial_namespace(&options).unwrap();
        let inode = namespace.next_inode;
        let root = namespace.root;
        let mut change = WholeFileMutation {
            path: "/file".into(),
            inode,
            expected_revision: 1,
            new_inode: true,
            original: None,
            layout: FileLayout {
                chunker: namespace.default_chunker.clone(),
                extents: Vec::new(),
            },
            data_length: 0,
        };

        // Concurrent clocks must advance. Force a failure while installing
        // the new directory entry, after the inode has been allocated.
        namespace.nodes.get_mut(&root).unwrap().stats.ctime_ms = i64::MAX;
        let before = namespace.nodes.clone();
        assert!(matches!(
            apply_whole_file_mutation(&mut namespace, 1, &mut change, &options),
            Err(error) if error.is(ErrorCode::Eoverflow)
        ));
        assert_eq!(namespace.nodes, before);
        assert_eq!(namespace.next_inode, inode);

        namespace.nodes.get_mut(&root).unwrap().stats.ctime_ms = 0;
        assert!(matches!(
            apply_whole_file_mutation(&mut namespace, 1, &mut change, &options),
            Ok(WholeFileMutationResult::Committed)
        ));
        // A failed replacement must preserve that successful create,
        // including its size, times and original layout.
        let target = namespace.nodes.get_mut(&inode).unwrap();
        target.stats.ctime_ms = i64::MAX;
        change.original = Some(target.clone().into());
        change.new_inode = false;
        change.data_length = 5;
        let before = namespace.nodes.clone();
        assert!(matches!(
            apply_whole_file_mutation(&mut namespace, 1, &mut change, &options),
            Err(error) if error.is(ErrorCode::Eoverflow)
        ));
        assert_eq!(namespace.nodes, before);
        assert_eq!(namespace.next_inode, inode + 1);
        namespace.validate().unwrap();
    }

    #[tokio::test]
    async fn aligned_overwrites_preserve_other_chunks_across_cas_loss() {
        let metadata = RevisionRaceMetadata::new();
        let blocks = SharedTestBlockStore::new();
        let fs = ChunkedFs::open(
            metadata.clone(),
            blocks.clone(),
            ChunkedOptions::fixed("merge", 4)
                .unwrap()
                .with_concurrent_writes(true),
        )
        .await
        .unwrap();
        let file = fs.open("/file", "w+", 0o600).await.unwrap();
        file.write(b"111122223333", Some(0)).await.unwrap();
        let winner = metadata.load().await.unwrap().namespace.unwrap();
        for bytes in [b"BBBB", &[0; 4]] {
            file.write(b"aaaabbbbcccc", Some(0)).await.unwrap();
            let state = metadata.state.clone();
            let other = winner.clone();
            *metadata.before_publish.lock().unwrap() = Some(Box::new(move || {
                let mut state = state.lock().unwrap();
                state.namespace = Some(other);
                state.revision += 1;
            }));
            let before = blocks.puts.load(Ordering::Relaxed);
            file.write(bytes, Some(4)).await.unwrap();
            assert_eq!(
                blocks.puts.load(Ordering::Relaxed) - before,
                usize::from(bytes[0] != 0)
            );
            assert_eq!(
                fs.read_file("/file").await.unwrap(),
                [b"1111".as_slice(), bytes, b"3333"].concat()
            );
        }
        file.close().await.unwrap();
        fs.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn handle_write_reuses_blocks_only_while_the_file_base_matches() {
        let metadata = RevisionRaceMetadata::new();
        let blocks = SharedTestBlockStore::new();
        let fs = ChunkedFs::open(
            metadata.clone(),
            blocks.clone(),
            ChunkedOptions::fixed("retry", 4)
                .unwrap()
                .with_concurrent_writes(true),
        )
        .await
        .unwrap();
        let file = fs.open("/file", "w+", 0o600).await.unwrap();

        // Lose the first CAS without any change to the target inode.
        let state = metadata.state.clone();
        *metadata.before_publish.lock().unwrap() = Some(Box::new(move || {
            state.lock().unwrap().revision += 1;
        }));
        file.write(b"abcd", Some(0)).await.unwrap();
        assert_eq!(blocks.puts.load(Ordering::Relaxed), 1);

        // This time the winner changed bytes outside our partial write.
        let winner = metadata.load().await.unwrap().namespace.unwrap();
        file.write(b"1234", Some(0)).await.unwrap();
        let state = metadata.state.clone();
        *metadata.before_publish.lock().unwrap() = Some(Box::new(move || {
            let mut state = state.lock().unwrap();
            state.namespace = Some(winner);
            state.revision += 1;
        }));
        file.write(b"X", Some(1)).await.unwrap();
        assert_eq!(fs.read_file("/file").await.unwrap(), b"aXcd");
        file.close().await.unwrap();
        fs.shutdown().await.unwrap();
    }

    #[test]
    fn prepared_whole_file_mutation_conflicts_if_same_batch_unlinks_its_path() {
        let fs = block_on(ChunkedFs::open(
            RevisionRaceMetadata::new(),
            SharedTestBlockStore::new(),
            ChunkedOptions::fixed("batch-path", 4)
                .expect("chunker")
                .with_concurrent_writes(true),
        ))
        .expect("open concurrent filesystem");
        block_on(fs.write_file("/victim", b"old")).expect("create victim");
        let (mut candidate, revision) = fs.snapshot().expect("prebatch snapshot");
        let inode = resolve(&candidate, "/victim", true, "test").expect("victim inode");
        let original = candidate.nodes.get(&inode).expect("victim node").clone();
        let NodeData::File(layout) = &original.data else {
            panic!("victim must be a file")
        };
        let mut mutation = WholeFileMutation {
            path: "/victim".to_owned(),
            inode,
            expected_revision: revision,
            new_inode: false,
            original: Some(original.clone().into()),
            layout: layout.clone(),
            data_length: original.stats.size,
        };

        apply_unlink_mutation(&fs, &mut candidate, "/victim", &mut RemovedNodes::default())
            .expect("earlier batch unlink");
        assert!(
            candidate.nodes.contains_key(&inode),
            "concurrent tombstone remains"
        );
        assert!(matches!(
            apply_whole_file_mutation(&mut candidate, revision, &mut mutation, &fs.inner.options)
                .expect("prepared write outcome"),
            WholeFileMutationResult::Conflict,
        ));
        block_on(fs.shutdown()).expect("shutdown");
    }

    #[test]
    fn exclusive_write_resets_explicit_future_mtime_to_write_time() {
        let fs = block_on(ChunkedFs::open(
            MemoryMetadataStore::new(),
            MemoryBlockStore::new(),
            ChunkedOptions::fixed("legacy-mtime", 4).expect("chunker"),
        ))
        .expect("open exclusive filesystem");
        block_on(fs.write_file("/legacy", b"old")).expect("create legacy file");
        let future = now_ms()
            .checked_add(60_000)
            .expect("test timestamp fits i64");
        block_on(fs.utimes("/legacy", future, future)).expect("set explicit future mtime");
        block_on(fs.write_file("/legacy", b"new")).expect("replace file bytes");
        assert!(
            block_on(fs.stat("/legacy")).expect("legacy stat").mtime_ms < future,
            "exclusive mode keeps its original write-after-utimes timestamp semantics"
        );
        block_on(fs.shutdown()).expect("shutdown");
    }

    #[test]
    fn three_same_clock_concurrent_cas_commits_keep_distinct_mtimes() {
        let metadata = RevisionRaceMetadata::new();
        let backing = test_concurrent_backing();
        block_on(metadata.prepare_bound_concurrent_mode(backing))
            .expect("prepare bound concurrent mode");
        let options = ChunkedOptions::fixed("mtime-cas", 4).expect("chunker");
        let mut namespace = initial_namespace(&options).expect("initial namespace");
        let root = namespace.root;
        let fixed_now = 123_456_i64;
        let root_stats = &mut namespace.nodes.get_mut(&root).expect("root node").stats;
        root_stats.mtime_ms = fixed_now;
        root_stats.ctime_ms = fixed_now;
        let mut revision =
            block_on(metadata.publish_bound_if_revision(backing, 0, namespace.clone()))
                .expect("publish baseline");

        for expected in (fixed_now + 1)..=(fixed_now + 3) {
            touch_modified_at(
                &mut namespace.nodes.get_mut(&root).expect("root node").stats,
                fixed_now,
                true,
            )
            .expect("stamp one same-clock mutation");
            revision =
                block_on(metadata.publish_bound_if_revision(backing, revision, namespace.clone()))
                    .expect("publish one CAS revision");
            let loaded = block_on(metadata.load()).expect("load committed revision");
            assert_eq!(loaded.revision, revision);
            assert_eq!(
                loaded.namespace.expect("published namespace").nodes[&root]
                    .stats
                    .mtime_ms,
                expected,
                "successive same-clock revisions must not reuse an older mtime",
            );
        }
    }

    #[derive(Clone)]
    struct TestMetadataStore {
        fault_code: ErrorCode,
        inner: MemoryMetadataStore,
        loaded: Option<LoadedMetadata>,
        fail_publish: Arc<AtomicBool>,
        fail_flush: Arc<AtomicBool>,
        publish_includes_flush_barrier: bool,
    }

    #[async_trait]
    impl MetadataStore for TestMetadataStore {
        fn durable(&self) -> bool {
            self.inner.durable()
        }

        fn publish_includes_flush_barrier(&self) -> bool {
            self.publish_includes_flush_barrier
        }

        async fn load(&self) -> Result<LoadedMetadata> {
            match &self.loaded {
                Some(loaded) => Ok(loaded.clone()),
                None => self.inner.load().await,
            }
        }

        async fn acquire_writer(&self, owner: &str, ttl: Duration) -> Result<WriterLease> {
            self.inner.acquire_writer(owner, ttl).await
        }

        async fn renew_writer(&self, lease: &WriterLease, ttl: Duration) -> Result<WriterLease> {
            self.inner.renew_writer(lease, ttl).await
        }

        async fn release_writer(&self, lease: &WriterLease) -> Result<()> {
            self.inner.release_writer(lease).await
        }

        async fn publish(
            &self,
            expected_revision: u64,
            lease: &WriterLease,
            namespace: Namespace,
        ) -> Result<u64> {
            if self.fail_publish.load(Ordering::SeqCst) {
                return Err(
                    FsError::new(self.fault_code).with_message("injected metadata publish failure")
                );
            }
            self.inner
                .publish(expected_revision, lease, namespace)
                .await
        }

        async fn flush(&self) -> Result<()> {
            if self.fail_flush.load(Ordering::SeqCst) {
                return Err(
                    FsError::new(self.fault_code).with_message("injected metadata flush failure")
                );
            }
            self.inner.flush().await
        }
    }

    #[async_trait]
    impl mount_rs_core::storage::SharedBlockWriter for FaultBlockStore {
        async fn put_shared(
            &self,
            bytes: &Arc<Vec<u8>>,
        ) -> Result<mount_rs_core::storage::BlockId> {
            self.shared_puts
                .as_ref()
                .unwrap()
                .fetch_add(1, Ordering::SeqCst);
            self.put(bytes).await
        }
    }

    #[async_trait]
    impl BlockStore for FaultBlockStore {
        fn shared_writer(&self) -> Option<&dyn mount_rs_core::storage::SharedBlockWriter> {
            self.shared_puts.as_ref()?;
            Some(self)
        }

        fn durable(&self) -> bool {
            false
        }

        fn put_includes_flush_barrier(&self) -> bool {
            self.put_includes_flush_barrier
        }

        async fn put(&self, bytes: &[u8]) -> Result<mount_rs_core::storage::BlockId> {
            if self
                .puts_before_failure
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_err()
            {
                return Err(
                    FsError::new(self.fault_code).with_message("injected block put failure")
                );
            }
            self.inner.put(bytes).await
        }

        async fn get(&self, id: &mount_rs_core::storage::BlockId) -> Result<Vec<u8>> {
            self.gets.fetch_add(1, Ordering::SeqCst);
            self.inner.get(id).await
        }

        fn read_batch_size(&self) -> usize {
            3
        }

        async fn read_batch(&self, reads: &mut [BlockRead<'_>]) -> Result<()> {
            self.read_batches.lock().unwrap().push(reads.len());
            for read in reads {
                self.read_into(read.id, read.offset, read.buffer).await?;
            }
            Ok(())
        }

        async fn flush(&self) -> Result<()> {
            if self.pause_flush.load(Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }

            if self.fail_flush.load(Ordering::SeqCst) {
                return Err(
                    FsError::new(self.fault_code).with_message("injected block flush failure")
                );
            }
            self.inner.flush().await
        }

        async fn delete(&self, id: &mount_rs_core::storage::BlockId) -> Result<()> {
            self.inner.delete(id).await
        }

        async fn reconcile(
            &self,
            live: &BTreeSet<mount_rs_core::storage::BlockId>,
            _grace: Duration,
        ) -> Result<mount_rs_core::storage::BlockReconcileReport> {
            *self.reconciled.lock().unwrap() = Some(live.clone());
            Ok(mount_rs_core::storage::BlockReconcileReport {
                scanned: live.len() as u64,
                protected: live.len() as u64,
                ..Default::default()
            })
        }
    }

    #[derive(Clone)]
    struct CountingMetadataStore {
        inner: MemoryMetadataStore,
        publishes: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl MetadataStore for CountingMetadataStore {
        fn durable(&self) -> bool {
            self.inner.durable()
        }

        async fn load(&self) -> Result<LoadedMetadata> {
            self.inner.load().await
        }

        async fn acquire_writer(&self, owner: &str, ttl: Duration) -> Result<WriterLease> {
            self.inner.acquire_writer(owner, ttl).await
        }

        async fn renew_writer(&self, lease: &WriterLease, ttl: Duration) -> Result<WriterLease> {
            self.inner.renew_writer(lease, ttl).await
        }

        async fn release_writer(&self, lease: &WriterLease) -> Result<()> {
            self.inner.release_writer(lease).await
        }

        async fn publish(
            &self,
            expected_revision: u64,
            lease: &WriterLease,
            namespace: Namespace,
        ) -> Result<u64> {
            self.publishes.fetch_add(1, Ordering::SeqCst);
            self.inner
                .publish(expected_revision, lease, namespace)
                .await
        }

        async fn flush(&self) -> Result<()> {
            self.inner.flush().await
        }
    }

    #[derive(Clone)]
    struct LeaseCountingMetadataStore {
        inner: MemoryMetadataStore,
        active_renewals: Arc<AtomicUsize>,
        max_active_renewals: Arc<AtomicUsize>,
        renewals: Arc<AtomicUsize>,
    }

    impl LeaseCountingMetadataStore {
        fn new(inner: MemoryMetadataStore) -> Self {
            Self {
                inner,
                active_renewals: Arc::default(),
                max_active_renewals: Arc::default(),
                renewals: Arc::default(),
            }
        }

        fn record_max_active(&self, active: usize) {
            let mut observed = self.max_active_renewals.load(Ordering::SeqCst);
            while active > observed {
                match self.max_active_renewals.compare_exchange(
                    observed,
                    active,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                ) {
                    Ok(_) => break,
                    Err(next) => observed = next,
                }
            }
        }
    }

    #[async_trait]
    impl MetadataStore for LeaseCountingMetadataStore {
        fn durable(&self) -> bool {
            self.inner.durable()
        }

        async fn load(&self) -> Result<LoadedMetadata> {
            let loaded = self.inner.load().await?;
            cooperative_yield().await;
            Ok(loaded)
        }

        async fn acquire_writer(&self, owner: &str, ttl: Duration) -> Result<WriterLease> {
            let lease = self.inner.acquire_writer(owner, ttl).await?;
            cooperative_yield().await;
            Ok(lease)
        }

        async fn renew_writer(&self, lease: &WriterLease, ttl: Duration) -> Result<WriterLease> {
            let active = self.active_renewals.fetch_add(1, Ordering::SeqCst) + 1;
            self.record_max_active(active);
            self.renewals.fetch_add(1, Ordering::SeqCst);
            cooperative_yield().await;
            let result = self.inner.renew_writer(lease, ttl).await;
            // Model a worker that has committed but has yet to deliver
            // the new expiry to the requesting task.
            cooperative_yield().await;
            self.active_renewals.fetch_sub(1, Ordering::SeqCst);
            result
        }

        async fn release_writer(&self, lease: &WriterLease) -> Result<()> {
            cooperative_yield().await;
            self.inner.release_writer(lease).await
        }

        async fn publish(
            &self,
            expected_revision: u64,
            lease: &WriterLease,
            namespace: Namespace,
        ) -> Result<u64> {
            self.inner
                .publish(expected_revision, lease, namespace)
                .await
        }

        async fn flush(&self) -> Result<()> {
            self.inner.flush().await
        }
    }

    fn options(owner: &str) -> ChunkedOptions {
        ChunkedOptions::fixed(owner, 4)
            .unwrap()
            .with_lease_ttl(Duration::from_secs(10))
    }

    #[test]
    fn exclusive_writeback_stages_until_sync_and_shutdown() {
        let metadata = MemoryMetadataStore::new();
        let blocks = MemoryBlockStore::new();
        let fs = block_on(ChunkedFs::open(
            metadata.clone(),
            blocks.clone(),
            options("writeback").with_ownership_mode(OwnershipMode::Exclusive),
        ))
        .unwrap();
        let initial = block_on(metadata.load()).unwrap();
        block_on(fs.write_file("/file", b"first")).unwrap();
        block_on(fs.write_file("/file", b"second")).unwrap();
        assert_eq!(
            block_on(metadata.load()).unwrap().revision,
            initial.revision
        );
        let handle = block_on(fs.open("/file", "r", 0)).unwrap();
        let mut bytes = [0; 6];
        block_on(handle.read(&mut bytes, Some(0))).unwrap();
        assert_eq!(&bytes, b"second");
        block_on(handle.close()).unwrap();
        block_on(fs.syncfs()).unwrap();
        assert_eq!(
            block_on(metadata.load()).unwrap().revision,
            initial.revision + 1
        );
        block_on(fs.write_file("/later", b"shutdown")).unwrap();
        block_on(fs.shutdown()).unwrap();
        let reopened = block_on(ChunkedFs::open(metadata, blocks, options("reopen"))).unwrap();
        let handle = block_on(reopened.open("/later", "r", 0)).unwrap();
        let mut bytes = [0; 8];
        block_on(handle.read(&mut bytes, Some(0))).unwrap();
        assert_eq!(&bytes, b"shutdown");
        block_on(handle.close()).unwrap();
        block_on(reopened.shutdown()).unwrap();
    }

    #[test]
    fn exclusive_writeback_barrier_failure_and_cancellation_fail_closed() {
        for (cancel, included) in [(false, false), (true, false), (false, true), (true, true)] {
            let metadata = MemoryMetadataStore::new();
            let mut blocks = FaultBlockStore::new();
            blocks.put_includes_flush_barrier = included;
            let fs = block_on(ChunkedFs::open(
                metadata.clone(),
                blocks.clone(),
                options("barrier").with_writeback(true),
            ))
            .unwrap();
            let before = block_on(metadata.load()).unwrap().revision;
            block_on(fs.write_file("/file", b"pending")).unwrap();
            if cancel {
                blocks.pause_flush.store(true, Ordering::SeqCst);
                let mut sync = Box::pin(fs.syncfs());
                let waker = Waker::noop();
                let mut context = Context::from_waker(waker);
                assert!(matches!(sync.as_mut().poll(&mut context), Poll::Pending));
                drop(sync);
            } else {
                blocks.fail_flush.store(true, Ordering::SeqCst);
                assert_eq!(block_on(fs.syncfs()).unwrap_err().code, ErrorCode::Eio);
            }
            assert!(fs.failed());
            assert_eq!(block_on(metadata.load()).unwrap().revision, before);
            assert!(block_on(fs.write_file("/later", b"denied")).is_err());
            block_on(fs.shutdown()).unwrap();
        }
    }

    #[test]
    fn exclusive_writeback_gc_drains_and_generations_never_regress() {
        let metadata = MemoryMetadataStore::new();
        let blocks = FaultBlockStore::new();
        let fs = block_on(ChunkedFs::open(
            metadata.clone(),
            blocks.clone(),
            options("gc").with_writeback(true),
        ))
        .unwrap();
        block_on(fs.write_file("/file", b"first")).unwrap();
        block_on(fs.write_file("/file", b"second")).unwrap();
        let generation = fs.snapshot().unwrap().1;
        block_on(fs.reconcile_blocks(Duration::from_secs(60))).unwrap();
        assert_eq!(fs.snapshot().unwrap().1, generation);
        let namespace = block_on(metadata.load()).unwrap().namespace.unwrap();
        let mut durable_roots = BTreeSet::new();
        collect_block_roots(&namespace, &mut durable_roots);
        assert!(durable_roots.is_subset(blocks.reconciled.lock().unwrap().as_ref().unwrap()));
        block_on(fs.write_file("/file", b"third")).unwrap();
        assert!(fs.snapshot().unwrap().1 > generation);
        block_on(fs.shutdown()).unwrap();
    }

    #[test]
    fn exclusive_writeback_expiry_preserves_pending_state_and_takeover_fences_it() {
        for takeover in [false, true] {
            let clock = Arc::new(ManualClock::new(0));
            let metadata = MemoryMetadataStore::with_clock(clock.clone());
            let fs = block_on(ChunkedFs::open(
                metadata.clone(),
                MemoryBlockStore::new(),
                options("old")
                    .with_lease_ttl(Duration::from_secs(1))
                    .with_writeback(true),
            ))
            .unwrap();
            block_on(fs.write_file("/file", b"pending")).unwrap();
            let before = block_on(metadata.load()).unwrap().revision;
            assert!(clock.advance_ms(1_000));
            if takeover {
                let lease =
                    block_on(metadata.acquire_writer("new", Duration::from_secs(10))).unwrap();
                block_on(metadata.release_writer(&lease)).unwrap();
                assert_eq!(block_on(fs.syncfs()).unwrap_err().code, ErrorCode::Estale);
                assert!(fs.failed());
                assert_eq!(block_on(metadata.load()).unwrap().revision, before);
            } else {
                block_on(fs.syncfs()).unwrap();
                assert_eq!(block_on(metadata.load()).unwrap().revision, before + 1);
                assert_eq!(block_on(fs.stat("/file")).unwrap().size, 7);
                block_on(fs.shutdown()).unwrap();
            }
        }
    }

    #[test]
    fn exclusive_writeback_overlapping_whole_file_creates_and_namespace_ops() {
        let metadata = MemoryMetadataStore::new();
        let fs = block_on(ChunkedFs::open(
            metadata.clone(),
            MemoryBlockStore::new(),
            options("overlap").with_writeback(true),
        ))
        .unwrap();
        let before = block_on(metadata.load()).unwrap().revision;
        let futures = (0..16)
            .map(|index| {
                let fs = fs.clone();
                Box::pin(async move { fs.write_file(&format!("/file-{index}"), b"bytes").await })
            })
            .collect();
        for result in block_on_all(futures) {
            result.unwrap();
        }
        block_on(fs.rename("/file-0", "/renamed")).unwrap();
        block_on(fs.unlink("/file-1")).unwrap();
        assert_eq!(block_on(fs.stat("/renamed")).unwrap().size, 5);
        assert!(block_on(fs.stat("/file-0")).is_err());
        assert!(block_on(fs.stat("/file-1")).is_err());
        assert_eq!(block_on(metadata.load()).unwrap().revision, before);
        block_on(fs.syncfs()).unwrap();
        assert_eq!(block_on(metadata.load()).unwrap().revision, before + 1);
        block_on(fs.shutdown()).unwrap();
    }

    #[test]
    fn exclusive_writeback_overlapping_offsets_and_appends_preserve_all_writes() {
        let fs = block_on(ChunkedFs::open(
            MemoryMetadataStore::new(),
            MemoryBlockStore::new(),
            options("offsets").with_writeback(true),
        ))
        .unwrap();
        block_on(fs.write_file("/file", &[0; 64])).unwrap();
        let futures = (0..16)
            .map(|index| {
                let handle = block_on(fs.open("/file", "r+", 0)).unwrap();
                Box::pin(async move {
                    handle.write(&[index as u8 + 1; 4], Some(index * 4)).await?;
                    handle.close().await
                })
            })
            .collect();
        for result in block_on_all(futures) {
            result.unwrap();
        }
        let futures = (0..16)
            .map(|_| {
                let handle = block_on(fs.open("/file", "a", 0)).unwrap();
                Box::pin(async move {
                    handle.write(b"tail", None).await?;
                    handle.close().await
                })
            })
            .collect();
        for result in block_on_all(futures) {
            result.unwrap();
        }
        let handle = block_on(fs.open("/file", "r+", 0)).unwrap();
        let mut bytes = [0; 128];
        assert_eq!(block_on(handle.read(&mut bytes, Some(0))).unwrap(), 128);
        for index in 0..16 {
            assert_eq!(&bytes[index * 4..index * 4 + 4], &[index as u8 + 1; 4]);
        }
        assert!(bytes[64..].chunks_exact(4).all(|chunk| chunk == b"tail"));
        block_on(handle.truncate(32)).unwrap();
        block_on(handle.sync()).unwrap();
        assert_eq!(block_on(handle.stat()).unwrap().size, 32);
        block_on(handle.close()).unwrap();
        block_on(fs.shutdown()).unwrap();
    }

    #[test]
    fn exclusive_writeback_metadata_barrier_failures_fail_closed() {
        for publish_failure in [false, true] {
            let metadata = TestMetadataStore {
                fault_code: ErrorCode::Eio,
                inner: MemoryMetadataStore::new(),
                loaded: None,
                fail_publish: Arc::new(AtomicBool::new(false)),
                fail_flush: Arc::new(AtomicBool::new(false)),
                publish_includes_flush_barrier: false,
            };
            let fs = block_on(ChunkedFs::open(
                metadata.clone(),
                MemoryBlockStore::new(),
                options("metadata-barrier").with_writeback(true),
            ))
            .unwrap();
            block_on(fs.write_file("/pending", b"bytes")).unwrap();
            if publish_failure {
                metadata.fail_publish.store(true, Ordering::SeqCst);
            } else {
                metadata.fail_flush.store(true, Ordering::SeqCst);
            }
            assert_eq!(block_on(fs.syncfs()).unwrap_err().code, ErrorCode::Eio);
            assert!(fs.failed());
            assert!(block_on(fs.stat("/pending")).is_err());
            block_on(fs.shutdown()).unwrap();
        }
    }

    #[test]
    fn exclusive_writeback_sync_uses_one_forced_provider_lease_check() {
        let metadata = LeaseCountingMetadataStore::new(MemoryMetadataStore::new());
        let fs = block_on(ChunkedFs::open(
            metadata.clone(),
            MemoryBlockStore::new(),
            options("one-check").with_writeback(true),
        ))
        .unwrap();
        block_on(fs.write_file("/pending", b"bytes")).unwrap();
        let before = metadata.renewals.load(Ordering::SeqCst);
        block_on(fs.syncfs()).unwrap();
        assert_eq!(metadata.renewals.load(Ordering::SeqCst), before + 1);
        block_on(fs.shutdown()).unwrap();
    }

    #[derive(Default)]
    struct VolatileCheckpointBlocks {
        inner: MemoryBlockStore,
        pending: AtomicBool,
    }

    #[async_trait]
    impl BlockStore for VolatileCheckpointBlocks {
        fn durable(&self) -> bool {
            false
        }

        fn namespace_writeback(&self) -> Option<&dyn mount_rs_core::storage::NamespaceWriteback> {
            Some(self)
        }

        async fn put(&self, bytes: &[u8]) -> Result<mount_rs_core::storage::BlockId> {
            self.inner.put(bytes).await
        }

        async fn get(&self, id: &mount_rs_core::storage::BlockId) -> Result<Vec<u8>> {
            self.inner.get(id).await
        }

        async fn delete(&self, id: &mount_rs_core::storage::BlockId) -> Result<()> {
            self.inner.delete(id).await
        }

        async fn flush(&self) -> Result<()> {
            self.inner.flush().await
        }
    }

    #[async_trait]
    impl mount_rs_core::storage::NamespaceWriteback for VolatileCheckpointBlocks {
        fn publication_interval(&self) -> Option<Duration> {
            // Tests poll the background operation at a known point.
            None
        }

        fn supports_live_checkpoint(&self) -> bool {
            true
        }

        async fn recover(
            &self,
            _: &dyn MetadataStore,
            _: &mut WriterLease,
            _: Duration,
        ) -> Result<()> {
            Ok(())
        }

        async fn stage(&self, _: u64, _: &Namespace) -> Result<()> {
            self.pending.store(true, Ordering::SeqCst);
            Ok(())
        }

        async fn retire(&self, _: u64, _: &Namespace) -> Result<()> {
            self.pending.store(false, Ordering::SeqCst);
            Ok(())
        }
    }

    #[tokio::test]
    async fn checkpoint_keeps_new_edits_dirty_and_orders_explicit_sync() {
        let metadata = YieldingPublishMetadata {
            inner: MemoryMetadataStore::new(),
            publishing: Arc::default(),
        };
        let fs = ChunkedFs::open(
            metadata.clone(),
            VolatileCheckpointBlocks::default(),
            options("checkpoint")
                .with_atime_policy(AtimePolicy::NoAtime)
                .with_read_lease_cache_window(Duration::from_secs(2))
                .with_writeback(true),
        )
        .await
        .unwrap();
        let initial = metadata.load().await.unwrap().revision;
        fs.write_file("/before", b"captured").await.unwrap();
        metadata.publishing.store(false, Ordering::SeqCst);
        let mut checkpoint =
            std::pin::pin!(fs.checkpoint_writeback(fs.live_checkpoint_store().unwrap()));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(checkpoint.as_mut().poll(&mut cx).is_pending());
        assert!(metadata.publishing.load(Ordering::SeqCst));

        // Hold the checkpoint inside metadata publication. Ordinary writes
        // must still finish under the confirmed lease and update the next snapshot.
        tokio::time::timeout(Duration::from_millis(500), async {
            fs.rename("/before", "/after").await.unwrap();
            fs.write_file("/new", b"after capture").await.unwrap();
        })
        .await
        .unwrap();
        let mut sync = std::pin::pin!(fs.syncfs());
        assert!(sync.as_mut().poll(&mut cx).is_pending());
        checkpoint.await.unwrap();

        let first = metadata.load().await.unwrap();
        assert_eq!(first.revision, initial + 1);
        let first = first.namespace.unwrap();
        resolve(&first, "/before", false, "test").unwrap();
        assert_eq!(
            resolve(&first, "/new", false, "test").unwrap_err().code,
            ErrorCode::Enoent
        );
        assert!(fs.pending_namespace().unwrap());
        assert!(fs.block_store().pending.load(Ordering::SeqCst));
        assert!(fs.lstat("/after").await.is_ok());
        assert!(fs.lstat("/new").await.is_ok());

        sync.await.unwrap();
        let final_state = metadata.load().await.unwrap();
        assert_eq!(final_state.revision, initial + 2);
        let final_state = final_state.namespace.unwrap();
        assert_eq!(
            resolve(&final_state, "/before", false, "test")
                .unwrap_err()
                .code,
            ErrorCode::Enoent
        );
        resolve(&final_state, "/after", false, "test").unwrap();
        assert_eq!(
            fs.lstat("/new").await.unwrap().size,
            b"after capture".len() as u64
        );
        assert!(!fs.pending_namespace().unwrap());
        assert!(!fs.block_store().pending.load(Ordering::SeqCst));
        fs.shutdown().await.unwrap();
    }

    /// Parks once inside `publish`, after the driver validated its lease.
    #[derive(Clone)]
    struct YieldingPublishMetadata {
        inner: MemoryMetadataStore,
        publishing: Arc<AtomicBool>,
    }

    #[async_trait]
    impl MetadataStore for YieldingPublishMetadata {
        fn durable(&self) -> bool {
            self.inner.durable()
        }

        async fn load(&self) -> Result<LoadedMetadata> {
            self.inner.load().await
        }

        async fn acquire_writer(&self, owner: &str, ttl: Duration) -> Result<WriterLease> {
            self.inner.acquire_writer(owner, ttl).await
        }

        async fn renew_writer(&self, lease: &WriterLease, ttl: Duration) -> Result<WriterLease> {
            // Make every renewal produce a distinguishable token.
            std::thread::sleep(Duration::from_millis(2));
            self.inner.renew_writer(lease, ttl).await
        }

        async fn release_writer(&self, lease: &WriterLease) -> Result<()> {
            self.inner.release_writer(lease).await
        }

        async fn publish(
            &self,
            expected_revision: u64,
            lease: &WriterLease,
            namespace: Namespace,
        ) -> Result<u64> {
            self.publishing.store(true, Ordering::SeqCst);
            cooperative_yield().await;
            self.inner
                .publish(expected_revision, lease, namespace)
                .await
        }

        async fn flush(&self) -> Result<()> {
            self.inner.flush().await
        }
    }

    /// Delays every renewal by a settable time.
    #[derive(Clone)]
    struct SlowRenewalMetadata {
        inner: MemoryMetadataStore,
        delay_ms: Arc<std::sync::atomic::AtomicU64>,
    }

    #[async_trait]
    impl MetadataStore for SlowRenewalMetadata {
        fn durable(&self) -> bool {
            self.inner.durable()
        }

        async fn load(&self) -> Result<LoadedMetadata> {
            self.inner.load().await
        }

        async fn acquire_writer(&self, owner: &str, ttl: Duration) -> Result<WriterLease> {
            self.inner.acquire_writer(owner, ttl).await
        }

        async fn renew_writer(&self, lease: &WriterLease, ttl: Duration) -> Result<WriterLease> {
            tokio::time::sleep(Duration::from_millis(self.delay_ms.load(Ordering::SeqCst))).await;
            self.inner.renew_writer(lease, ttl).await
        }

        async fn release_writer(&self, lease: &WriterLease) -> Result<()> {
            self.inner.release_writer(lease).await
        }

        async fn publish(
            &self,
            expected_revision: u64,
            lease: &WriterLease,
            namespace: Namespace,
        ) -> Result<u64> {
            self.inner
                .publish(expected_revision, lease, namespace)
                .await
        }

        async fn flush(&self) -> Result<()> {
            self.inner.flush().await
        }
    }

    #[test]
    fn heartbeat_renewal_limit_has_a_floor_below_the_lease() {
        let ms = Duration::from_millis;
        // A short window does not make the limit shorter than a stall.
        assert_eq!(
            heartbeat_renewal_limit(ms(500), ms(2_000), ms(0)),
            ms(1_000)
        );
        assert_eq!(heartbeat_renewal_limit(ms(20), ms(80), ms(0)), ms(40));
        // Crash recovery uses an eight-second lease. The first heartbeat
        // can wait out a multi-second writer stall without losing its token.
        assert_eq!(
            heartbeat_renewal_limit(ms(2_000), ms(8_000), ms(0)),
            ms(4_000)
        );
        assert_eq!(
            heartbeat_renewal_limit(ms(2_000), ms(60_000), ms(0)),
            ms(5_000)
        );
        // A worker may wait longer for its reply, within half the TTL.
        assert_eq!(
            heartbeat_renewal_limit(ms(2_000), ms(30_000), ms(9_000)),
            ms(9_000)
        );
        assert_eq!(
            heartbeat_renewal_limit(ms(2_000), ms(30_000), Duration::MAX),
            ms(15_000)
        );
        // The default window keeps half of itself.
        assert_eq!(
            heartbeat_renewal_limit(Duration::from_secs(60), Duration::from_secs(240), ms(0)),
            Duration::from_secs(30)
        );
    }

    /// A slow first heartbeat on a reopened volume must get its exact token
    /// back. A later read or publication must not have to take over again.
    #[tokio::test]
    async fn an_eight_second_owner_survives_a_slow_first_heartbeat() {
        let metadata = SlowRenewalMetadata {
            inner: MemoryMetadataStore::new(),
            delay_ms: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        };
        let options = ChunkedOptions::fixed("reopen", 4)
            .unwrap()
            .with_lease_ttl(Duration::from_secs(8))
            .with_read_lease_cache_window(Duration::from_secs(2));
        let blocks = MemoryBlockStore::new();
        let original = ChunkedFs::open(metadata.clone(), blocks.clone(), options.clone())
            .await
            .unwrap();
        original.write_file("/file", b"whole").await.unwrap();
        original.shutdown().await.unwrap();
        let fs = ChunkedFs::open(metadata.clone(), blocks, options)
            .await
            .unwrap();
        let before = fs.current_lease().unwrap();
        metadata.delay_ms.store(1_400, Ordering::SeqCst);
        // Observe the new expiry before sending any foreground operation.
        // A foreground renewal would hide a missed heartbeat.
        tokio::time::timeout(Duration::from_secs(6), async {
            loop {
                tokio::time::sleep(Duration::from_millis(50)).await;
                let lease = fs.current_lease().unwrap();
                assert_eq!(lease.fence, before.fence);
                if lease.expires_at_ms > before.expires_at_ms {
                    break;
                }
                assert!(fs.lock_state().unwrap().failure.is_none());
            }
        })
        .await
        .expect("background renewal did not finish");
        metadata.delay_ms.store(0, Ordering::SeqCst);
        assert_eq!(fs.read_file("/file").await.unwrap(), b"whole");
        fs.write_file("/file", b"after").await.unwrap();
        assert_eq!(fs.current_lease().unwrap().fence, before.fence);
        fs.shutdown().await.unwrap();
    }

    /// A renewal that takes longer than half the heartbeat window, as when
    /// the provider waits for a lock or a slow disk, must not fail the owner
    /// closed while the lease still has most of its life; one that outlasts
    /// the limit must.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_slow_heartbeat_renewal_fails_closed_only_past_its_limit() {
        let metadata = SlowRenewalMetadata {
            inner: MemoryMetadataStore::new(),
            delay_ms: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        };
        let fs = ChunkedFs::open(
            metadata.clone(),
            MemoryBlockStore::new(),
            ChunkedOptions::fixed("slow-heartbeat", 4)
                .unwrap()
                .with_lease_ttl(Duration::from_secs(2))
                .with_read_lease_cache_window(Duration::from_millis(500)),
        )
        .await
        .unwrap();

        // Longer than half the window (250 ms), shorter than the limit.
        metadata.delay_ms.store(600, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(1_800)).await;
        fs.write_file("/still-owned", b"bytes").await.unwrap();

        // Longer than the limit: the outcome of the renewal is unknown.
        metadata.delay_ms.store(1_600, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(2_800)).await;
        let error = fs.write_file("/fenced", b"bytes").await.unwrap_err();
        assert_eq!(error.code, ErrorCode::Estale, "{error:?}");
    }

    #[test]
    fn heartbeat_renewal_cannot_replace_the_lease_during_publication() {
        let metadata = YieldingPublishMetadata {
            inner: MemoryMetadataStore::new(),
            publishing: Arc::new(AtomicBool::new(false)),
        };
        let fs = block_on(ChunkedFs::open(
            metadata.clone(),
            MemoryBlockStore::new(),
            options("heartbeat-publication"),
        ))
        .unwrap();
        let waker = Waker::from(Arc::new(NoopWaker));
        let mut context = Context::from_waker(&waker);
        metadata.publishing.store(false, Ordering::SeqCst);
        let mut publication = Box::pin(fs.mkdir("/directory", MkdirOptions::default()));
        assert!(matches!(
            Future::poll(publication.as_mut(), &mut context),
            Poll::Pending
        ));
        assert!(metadata.publishing.load(Ordering::SeqCst));
        // The idle-owner heartbeat: a forced renewal under the lease gate.
        let mut heartbeat = Box::pin(async {
            let mut pending = fs.inner.lease_gate.lock().await;
            fs.renew_lease_inner(&mut pending, true).await
        });
        assert!(
            matches!(
                Future::poll(heartbeat.as_mut(), &mut context),
                Poll::Pending
            ),
            "a renewal between lease validation and commit replaces the published token"
        );
        block_on(publication).expect("publication keeps its validated lease");
        block_on(heartbeat).expect("heartbeat renews after the commit");
        assert!(block_on(fs.stat("/directory")).unwrap().is_directory());
        block_on(fs.shutdown()).unwrap();
    }

    #[test]
    fn all_reference_pages_remain_usable_when_the_table_fills() {
        let refs = FastRefs::new();
        let mut held = BTreeSet::new();
        for inode in 1..100_000 {
            if refs.acquire(inode) {
                held.insert(inode);
            }
            if held.len() == FAST_REF_SLOTS {
                break;
            }
        }
        assert_eq!(held.len(), FAST_REF_SLOTS);
        assert!(!refs.acquire(100_001));
        assert_eq!(refs.inodes().collect::<BTreeSet<_>>(), held);
        for inode in held {
            assert_eq!(refs.count(inode), 1);
            refs.release(inode);
        }
        assert!(refs.inodes().next().is_none());
        assert!(refs.acquire(100_001));
        assert_eq!(refs.count(100_001), 1);
        refs.release(100_001);
        assert_eq!(refs.count(100_001), 0);
    }

    #[test]
    fn open_references_allocate_pages_only_when_claiming_slots() {
        let refs = FastRefs::new();
        assert_eq!(refs.count(1), 0);
        assert_eq!(refs.inodes().next(), None);
        assert!(refs.pages.iter().all(|page| page.get().is_none()));

        // Fill a window that crosses the end of the table. One more
        // colliding inode must still fall back to the locked count.
        let colliding: Vec<_> = (1..100_000)
            .filter(|&inode| FastRefs::indexes(inode).next() == Some(FAST_REF_SLOTS - 1))
            .take(FAST_REF_PROBES + 1)
            .collect();
        let (&last, first) = colliding.split_last().unwrap();
        assert_eq!(first.len(), FAST_REF_PROBES);
        for &inode in first {
            assert!(refs.acquire(inode));
            assert_eq!(refs.count(inode), 1);
        }
        assert!(!refs.acquire(last));
        assert_eq!(refs.count(last), 0);
        assert_eq!(
            refs.pages
                .iter()
                .filter(|page| page.get().is_some())
                .count(),
            2
        );
        let mut listed: Vec<_> = refs.inodes().collect();
        listed.sort_unstable();
        assert_eq!(listed, first);
        for &inode in first {
            refs.release(inode);
        }
        assert!(refs.acquire(last));
        assert_eq!(refs.inodes().collect::<Vec<_>>(), [last]);
        refs.release(last);
        assert!(refs.inodes().next().is_none());
    }

    #[test]
    fn first_opens_racing_to_install_a_reference_page_share_their_counts() {
        let refs = FastRefs::new();
        let start = std::sync::Barrier::new(FAST_REF_PROBES);
        std::thread::scope(|scope| {
            for _ in 0..FAST_REF_PROBES {
                scope.spawn(|| {
                    start.wait();
                    assert!(refs.acquire(17));
                });
            }
        });
        assert_eq!(refs.count(17), FAST_REF_PROBES as u64);
        assert_eq!(refs.inodes().collect::<BTreeSet<_>>(), BTreeSet::from([17]));
        for _ in 0..FAST_REF_PROBES {
            refs.release(17);
        }
        assert_eq!(refs.count(17), 0);
        assert!(refs.inodes().next().is_none());
    }

    #[test]
    fn open_reference_listing_follows_the_slots_in_use() {
        let refs = FastRefs::new();
        let marked = |refs: &FastRefs| -> u32 {
            refs.in_use
                .iter()
                .map(|marks| marks.0.load(Ordering::SeqCst).count_ones())
                .sum()
        };
        let listed = |refs: &FastRefs| {
            let mut inodes: Vec<_> = refs.inodes().collect();
            inodes.sort_unstable();
            inodes
        };
        assert!(listed(&refs).is_empty());
        for inode in [7, 7, 900, 123_456] {
            assert!(refs.acquire(inode));
        }
        assert_eq!(listed(&refs), [7, 900, 123_456]);
        assert_eq!(marked(&refs), 3);
        refs.release(900);
        refs.release(7);
        // A freed slot stays marked until a listing finds it empty.
        assert_eq!(marked(&refs), 3);
        assert_eq!(listed(&refs), [7, 123_456]);
        assert_eq!(marked(&refs), 2);
        refs.release(7);
        refs.release(123_456);
        assert!(listed(&refs).is_empty());
        assert_eq!(marked(&refs), 0);
        // Taking a slot again marks it again.
        assert!(refs.acquire(900));
        assert_eq!(listed(&refs), [900]);
        assert_eq!(refs.count(900), 1);
    }

    #[test]
    fn retained_filter_stays_in_step_with_the_orphans() {
        let folded = |orphans: &Orphans| {
            orphans
                .keys()
                .fold(0, |filter, inode| filter | retained_bit(*inode))
        };
        let mut orphans = Orphans::default();
        let mut random = 0x9e37_79b9_7f4a_7c15_u64;
        for step in 0..20_000 {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            // More inodes than filter bits, so bits are shared.
            let inode = random % 300;
            let node = new_directory_node(inode, 0o700, 0, 0);
            match (random >> 32) % 8 {
                0..=2 => {
                    orphans.insert(inode, node);
                }
                3 => orphans.insert_if_absent(inode, node),
                4..=6 => {
                    orphans.remove(&inode);
                }
                _ if step % 97 == 0 => orphans.clear(),
                _ => {
                    orphans.get_mut(&inode);
                }
            }
            assert_eq!(orphans.filter, folded(&orphans));
        }
    }

    #[test]
    fn pending_atime_sweeps_skip_an_empty_table() {
        let atimes = PendingAtimes::new(AtimePolicy::Strict);
        let occupied = |atimes: &PendingAtimes| atimes.occupied.load(Ordering::SeqCst);
        assert!(!occupied(&atimes));
        assert_eq!(atimes.entries().count(), 0);
        assert!(atimes.record(5, 100));
        assert!(occupied(&atimes));
        assert_eq!(atimes.entries().collect::<Vec<_>>(), [(5, 100)]);
        // A publication that does not carry the time leaves it pending.
        atimes.sweep_locked(|_, _| false);
        assert!(occupied(&atimes));
        assert_eq!(atimes.get(5), Some(100));
        atimes.sweep_locked(|_, _| true);
        assert!(!occupied(&atimes));
        assert_eq!(atimes.entries().count(), 0);
        assert_eq!(atimes.get(5), None);
        assert!(atimes.record(5, 200));
        assert!(occupied(&atimes));
        assert_eq!(atimes.get(5), Some(200));
    }

    /// Recorders race the sweep. A time carries its inode in its high
    /// digits, so one filed under another inode would show; and the latest
    /// time recorded for each inode must end up published or still pending.
    #[test]
    fn atime_recorders_racing_the_sweep_keep_every_time_with_its_inode() {
        use std::sync::atomic::AtomicI64;
        const INODES: u64 = 3000;
        const SPAN: i64 = 1 << 32;
        let atimes = PendingAtimes::new(AtimePolicy::Strict);
        let published: Vec<AtomicI64> = (0..INODES).map(|_| AtomicI64::new(0)).collect();
        // What the table had no room for, as `RuntimeState::pending_atime`.
        let overflow = std::sync::Mutex::new(HashMap::<u64, i64>::new());
        let clock = AtomicI64::new(1);
        let stop = AtomicBool::new(false);
        let check = |inode: u64, time: i64| {
            assert_eq!(time / SPAN, inode as i64, "time filed under another inode");
        };
        let latest = std::thread::scope(|scope| {
            let recorders: Vec<_> = (0..6_u64)
                .map(|thread| {
                    let (atimes, overflow, clock) = (&atimes, &overflow, &clock);
                    scope.spawn(move || {
                        let mut latest = HashMap::new();
                        let mut random = 0x9e37_79b9_7f4a_7c15_u64.wrapping_mul(thread + 1);
                        for _ in 0..60_000 {
                            random ^= random << 13;
                            random ^= random >> 7;
                            random ^= random << 17;
                            // A few hot inodes and a long tail that fills
                            // the probe windows.
                            let inode = if random & 3 == 0 {
                                random % INODES
                            } else {
                                (random >> 8) % 16
                            };
                            let time = inode as i64 * SPAN + clock.fetch_add(1, Ordering::SeqCst);
                            if !atimes.record(inode, time) {
                                let mut overflow = overflow.lock().unwrap();
                                let pending = overflow.entry(inode).or_insert(time);
                                *pending = (*pending).max(time);
                            }
                            latest.insert(inode, time);
                        }
                        latest
                    })
                })
                .collect();
            let sweeper = scope.spawn(|| {
                while !stop.load(Ordering::SeqCst) {
                    // As a publication does: capture, publish, then sweep
                    // what the publication carries.
                    for (inode, time) in atimes.entries().collect::<Vec<_>>() {
                        check(inode, time);
                        published[inode as usize].fetch_max(time, Ordering::SeqCst);
                    }
                    atimes.sweep_locked(|inode, time| {
                        check(inode, time);
                        published[inode as usize].load(Ordering::SeqCst) >= time
                    });
                }
            });
            let mut latest = HashMap::<u64, i64>::new();
            for recorder in recorders {
                for (inode, time) in recorder.join().unwrap() {
                    let entry = latest.entry(inode).or_insert(time);
                    *entry = (*entry).max(time);
                }
            }
            stop.store(true, Ordering::SeqCst);
            sweeper.join().unwrap();
            latest
        });
        let overflow = overflow.into_inner().unwrap();
        for (inode, time) in latest {
            let kept = published[inode as usize]
                .load(Ordering::SeqCst)
                .max(atimes.get(inode).unwrap_or(0))
                .max(overflow.get(&inode).copied().unwrap_or(0));
            assert!(kept >= time, "inode {inode}: lost {time}, kept {kept}");
            check(inode, kept);
        }
        // Everything left is published by one more round and then freed.
        for (inode, time) in atimes.entries().collect::<Vec<_>>() {
            check(inode, time);
        }
        atimes.sweep_locked(|_, _| true);
        assert_eq!(atimes.entries().count(), 0);
        assert!(!atimes.occupied.load(Ordering::SeqCst));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn whole_file_replacement_never_exposes_a_truncated_file() {
        const LENGTH: usize = 3000;
        let fs = ChunkedFs::open(
            MemoryMetadataStore::new(),
            MemoryBlockStore::new(),
            options("whole-file-replacement"),
        )
        .await
        .unwrap();
        assert!(fs.write_file_is_atomic());
        fs.write_file("/hot", &[b'0'; LENGTH]).await.unwrap();
        let deadline = std::time::Instant::now() + Duration::from_millis(400);
        let mut tasks = Vec::new();
        for writer in 0..4_u8 {
            let fs = fs.clone();
            tasks.push(tokio::spawn(async move {
                while std::time::Instant::now() < deadline {
                    fs.write_file("/hot", &[b'a' + writer; LENGTH])
                        .await
                        .unwrap();
                }
            }));
        }
        // Unrelated namespace changes, so that prepared replacements keep
        // finding the namespace has moved on.
        for churn in 0..2 {
            let fs = fs.clone();
            tasks.push(tokio::spawn(async move {
                let directory = format!("/churn-{churn}");
                while std::time::Instant::now() < deadline {
                    fs.mkdir(&directory, MkdirOptions::default()).await.unwrap();
                    fs.rmdir(&directory).await.unwrap();
                }
            }));
        }
        for _ in 0..2 {
            let fs = fs.clone();
            tasks.push(tokio::spawn(async move {
                while std::time::Instant::now() < deadline {
                    // Truncate-then-write would show a shorter file here.
                    assert_eq!(fs.stat("/hot").await.unwrap().size, LENGTH as u64);
                    tokio::task::yield_now().await;
                }
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
        let handle = fs.open("/hot", "r", 0).await.unwrap();
        let mut bytes = vec![0; LENGTH];
        let mut read = 0;
        while read < LENGTH {
            read += handle
                .read(&mut bytes[read..], Some(read as u64))
                .await
                .unwrap();
        }
        handle.close().await.unwrap();
        assert!(
            bytes.iter().all(|byte| *byte == bytes[0]),
            "a mixture of two bodies"
        );
        fs.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_whole_file_writers_all_make_progress() {
        let fs = ChunkedFs::open(
            MemoryMetadataStore::new(),
            MemoryBlockStore::new(),
            options("concurrent-whole-file-writers"),
        )
        .await
        .unwrap();
        let deadline = std::time::Instant::now() + Duration::from_millis(300);
        let writers: Vec<_> = (0..8_u64)
            .map(|index| {
                let fs = fs.clone();
                tokio::spawn(async move {
                    let mut written = 0_u64;
                    while std::time::Instant::now() < deadline {
                        fs.write_file(
                            &format!("/w{index}-{}", written % 4),
                            &written.to_le_bytes(),
                        )
                        .await
                        .unwrap();
                        written += 1;
                    }
                    written
                })
            })
            .collect();
        let mut counts = Vec::new();
        for writer in writers {
            counts.push(writer.await.unwrap());
        }
        // The writer whose request started the batch runner used to keep
        // serving the others for as long as they kept writing, and so
        // finished one write in the whole run.
        assert!(counts.iter().all(|count| *count >= 16), "{counts:?}");
        // Every file holds the last value its writer put there.
        for (index, count) in counts.into_iter().enumerate() {
            for slot in 0..4 {
                let last = (0..count).rev().find(|value| value % 4 == slot).unwrap();
                let handle = fs.open(&format!("/w{index}-{slot}"), "r", 0).await.unwrap();
                let mut bytes = [0; 8];
                assert_eq!(handle.read(&mut bytes, Some(0)).await.unwrap(), 8);
                assert_eq!(u64::from_le_bytes(bytes), last);
                handle.close().await.unwrap();
            }
        }
        // All of it went through the batch runner: with an exclusive owner a
        // request prepared at an older revision is rebased, not replayed
        // through a handle, so no handle was ever opened for writing.
        assert!(!fs.lock_state().unwrap().any_open());
        fs.shutdown().await.unwrap();
    }

    #[test]
    fn only_publications_that_remove_or_unlink_interrupt_lock_free_opens() {
        let fs = block_on(ChunkedFs::open(
            MemoryMetadataStore::new(),
            MemoryBlockStore::new(),
            options("quiet-publications"),
        ))
        .unwrap();
        let sequence = || fs.inner.state.handle_seq.load(Ordering::SeqCst);
        block_on(fs.write_file("/kept", b"one")).unwrap();
        block_on(fs.write_file("/gone", b"one")).unwrap();
        let kept = block_on(fs.open("/kept", "r", 0)).unwrap();
        let gone = block_on(fs.open("/gone", "r", 0)).unwrap();

        // New contents, new files and new directories settle nothing for a
        // handle, so the sequence opens and closes validate against stays put.
        let before = sequence();
        block_on(fs.write_file("/kept", b"two")).unwrap();
        block_on(fs.write_file("/new", b"new")).unwrap();
        block_on(fs.mkdir("/dir", MkdirOptions::default())).unwrap();
        assert_eq!(sequence(), before);
        let mut bytes = [0; 3];
        assert_eq!(block_on(kept.read(&mut bytes, Some(0))).unwrap(), 3);
        assert_eq!(&bytes, b"two");

        // An unlink does: the open handle keeps the file's bytes.
        block_on(fs.unlink("/gone")).unwrap();
        let after = sequence();
        assert!(after > before && after & 1 == 0);
        assert_eq!(block_on(gone.read(&mut bytes, Some(0))).unwrap(), 3);
        assert_eq!(&bytes, b"one");
        block_on(gone.close()).unwrap();
        block_on(kept.close()).unwrap();

        let (old, mut new) = {
            let state = fs.lock_state().unwrap();
            ((*state.namespace).clone(), (*state.namespace).clone())
        };
        assert!(!settles_handle_fate(&old, &new));
        let inode = *new.nodes.keys().last().unwrap();
        new.nodes.get_mut(&inode).unwrap().stats.nlink = 0;
        assert!(settles_handle_fate(&old, &new));
        assert!(!settles_handle_fate(&new, &old));
        new.nodes.remove(&inode);
        assert!(settles_handle_fate(&old, &new));
        // Too many changes to look at: answer as if one of them mattered.
        let mut busy = old.clone();
        for extra in 0..HANDLE_FATE_SCAN as u64 {
            busy.nodes
                .insert(1_000_000 + extra, old.nodes[&inode].clone());
        }
        assert!(settles_handle_fate(&old, &busy));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn lock_free_opens_and_closes_stay_consistent_with_unlinks() {
        let fs = ChunkedFs::open(
            MemoryMetadataStore::new(),
            MemoryBlockStore::new(),
            options("lock-free-handles").with_atime_policy(AtimePolicy::NoAtime),
        )
        .await
        .unwrap();
        fs.write_file("/stable", b"stable").await.unwrap();
        fs.write_file("/churn", b"churn").await.unwrap();

        // An ordinary open and close never count under the state mutex.
        let handle = fs.open("/stable", "r", 0).await.unwrap();
        let inode = handle.stat().await.unwrap().ino;
        assert!(fs.lock_state().unwrap().open_refs.is_empty());
        assert_eq!(fs.inner.state.fast_refs.count(inode), 1);
        handle.close().await.unwrap();
        assert!(!fs.lock_state().unwrap().any_open());

        // A reference taken that way still keeps an unlinked inode readable,
        // and closing it releases what the unlink retained.
        let handle = fs.open("/churn", "r", 0).await.unwrap();
        let inode = handle.stat().await.unwrap().ino;
        fs.unlink("/churn").await.unwrap();
        assert!(fs.lock_state().unwrap().orphans.contains_key(&inode));
        // A retained inode does not send other handles to the mutex.
        let other = fs.open("/stable", "r", 0).await.unwrap();
        let stable = other.stat().await.unwrap().ino;
        assert_eq!(fs.inner.state.fast_refs.count(stable), 1);
        assert!(!fs.lock_state().unwrap().open_refs.contains_key(&stable));
        other.close().await.unwrap();
        assert_eq!(fs.inner.state.fast_refs.count(stable), 0);
        assert_eq!(fs.lock_state().unwrap().open_count(inode), 1);
        let mut bytes = [0; 8];
        assert_eq!(handle.read(&mut bytes, Some(0)).await.unwrap(), 5);
        assert_eq!(&bytes[..5], b"churn");
        handle.close().await.unwrap();
        handle.close().await.unwrap();
        {
            let state = fs.lock_state().unwrap();
            assert!(state.orphans.is_empty());
            assert!(!state.any_open());
        }
        fs.write_file("/churn", b"churn").await.unwrap();

        // Opens and closes racing unlinks must agree with them: every handle
        // reads its file, and nothing stays retained once all are closed.
        // One unlinked file stays open throughout, so the race runs with an
        // inode retained the whole time.
        fs.write_file("/held", b"held").await.unwrap();
        let held = fs.open("/held", "r", 0).await.unwrap();
        fs.unlink("/held").await.unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let mut openers = Vec::new();
        for index in 0..6 {
            let fs = fs.clone();
            let stop = stop.clone();
            openers.push(tokio::spawn(async move {
                let mut opened = 0_u64;
                while !stop.load(Ordering::Relaxed) {
                    let path = if (opened + index).is_multiple_of(3) {
                        "/stable"
                    } else {
                        "/churn"
                    };
                    opened += 1;
                    match fs.open(path, "r", 0).await {
                        Ok(handle) => {
                            let mut bytes = [0; 8];
                            let count = handle.read(&mut bytes, Some(0)).await.unwrap();
                            assert!(&bytes[..count] == b"stable" || &bytes[..count] == b"churn");
                            handle.close().await.unwrap();
                        }
                        Err(error) => assert_eq!(error.code, ErrorCode::Enoent),
                    }
                    tokio::task::yield_now().await;
                }
                opened
            }));
        }
        for _ in 0..300 {
            fs.unlink("/churn").await.unwrap();
            tokio::task::yield_now().await;
            fs.write_file("/churn", b"churn").await.unwrap();
        }
        stop.store(true, Ordering::Relaxed);
        for opener in openers {
            assert!(opener.await.unwrap() > 0);
        }
        let mut bytes = [0; 8];
        assert_eq!(held.read(&mut bytes, Some(0)).await.unwrap(), 4);
        assert_eq!(&bytes[..4], b"held");
        assert_eq!(fs.lock_state().unwrap().orphans.len(), 1);
        held.close().await.unwrap();
        let state = fs.lock_state().unwrap();
        assert!(!state.any_open());
        assert!(state.orphans.is_empty());
        assert_eq!(fs.inner.state.handle_seq.load(Ordering::SeqCst) & 1, 0);
    }

    #[test]
    fn access_time_slots_follow_the_mount_policy() {
        async fn check<M: MetadataStore + 'static, B: BlockStore + 'static>(
            fs: ChunkedFs<M, B>,
            policy: AtimePolicy,
        ) {
            let atimes = &fs.inner.state.atimes;
            let slots = if policy == AtimePolicy::NoAtime {
                0
            } else {
                ATIME_SLOTS
            };
            assert_eq!(atimes.slots.len(), slots);
            fs.write_file("/file", b"contents").await.unwrap();
            let inode = fs.stat("/file").await.unwrap().ino;
            assert_eq!(fs.read_file("/file").await.unwrap(), b"contents");
            if policy == AtimePolicy::NoAtime {
                assert_eq!(atimes.get(inode), None);
                assert!(!fs.lock_state().unwrap().has_pending_atime());
            }
            assert_eq!(atimes.slots.len(), slots);
            fs.shutdown().await.unwrap();
        }
        block_on(async {
            for policy in [AtimePolicy::NoAtime, AtimePolicy::Strict] {
                let setup = || options("atime-slots").with_atime_policy(policy);
                let exclusive =
                    ChunkedFs::open(MemoryMetadataStore::new(), MemoryBlockStore::new(), setup())
                        .await
                        .unwrap();
                check(exclusive, policy).await;
                let shared = ChunkedFs::open(
                    ConditionalRevisionMetadata::new(),
                    SharedTestBlockStore::new(),
                    setup().with_concurrent_writes(true),
                )
                .await
                .unwrap();
                check(shared, policy).await;
            }
        });
    }

    #[test]
    fn strict_atime_reads_skip_the_gate_and_keep_times_a_publication_missed() {
        let metadata = MemoryMetadataStore::new();
        let fs = block_on(ChunkedFs::open(
            metadata.clone(),
            MemoryBlockStore::new(),
            options("lock-free-atime"),
        ))
        .unwrap();
        block_on(fs.write_file("/file", b"abcd")).unwrap();
        let handle = block_on(fs.open("/file", "r", 0)).unwrap();
        let before = block_on(handle.stat()).unwrap();
        let inode = before.ino;

        // A mutation in progress owns the operation gate; the read still
        // completes and records its access without the state mutex's map.
        let operation_gate = block_on(fs.inner.gate.lock());
        let waker = Waker::from(Arc::new(NoopWaker));
        let mut context = Context::from_waker(&waker);
        let mut bytes = [0; 4];
        {
            let mut read = Box::pin(handle.read(&mut bytes, Some(0)));
            assert!(matches!(
                Future::poll(read.as_mut(), &mut context),
                Poll::Ready(Ok(4))
            ));
        }
        drop(operation_gate);
        assert!(fs.lock_state().unwrap().pending_atime.is_empty());
        let recorded = fs.inner.state.atimes.get(inode).unwrap();
        assert!(recorded >= before.atime_ms);
        assert_eq!(block_on(handle.stat()).unwrap().atime_ms, recorded);

        // A publication prepared before a later access must not forget it.
        let (candidate, revision) = fs.snapshot().unwrap();
        let later = recorded + 60_000;
        assert!(fs.inner.state.atimes.record(inode, later));
        block_on(fs.publish_namespace(revision, candidate, false)).unwrap();
        assert_eq!(fs.inner.state.atimes.get(inode), Some(later));
        assert_eq!(block_on(fs.stat("/file")).unwrap().atime_ms, later);

        // The next durability boundary publishes it and frees the slot.
        block_on(fs.syncfs()).unwrap();
        assert_eq!(fs.inner.state.atimes.get(inode), None);
        assert!(!fs.lock_state().unwrap().has_pending_atime());
        let persisted = block_on(metadata.load()).unwrap().namespace.unwrap();
        assert_eq!(persisted.nodes[&inode].stats.atime_ms, later);
    }

    #[test]
    fn exclusive_reads_and_lookups_do_not_wait_for_the_operation_gate() {
        let fs = block_on(ChunkedFs::open(
            MemoryMetadataStore::new(),
            MemoryBlockStore::new(),
            options("lock-free-reads").with_atime_policy(AtimePolicy::NoAtime),
        ))
        .unwrap();
        block_on(fs.mkdir("/directory", MkdirOptions::default())).unwrap();
        block_on(fs.write_file("/directory/file", b"abcdefgh")).unwrap();
        block_on(fs.symlink("directory/file", "/link")).unwrap();
        let held = block_on(fs.open("/directory/file", "r", 0)).unwrap();
        // A publication holds both gates for its whole provider round trip.
        let operation_gate = block_on(fs.inner.gate.lock());
        let lease_gate = block_on(fs.inner.lease_gate.lock());
        let waker = Waker::from(Arc::new(NoopWaker));
        let mut context = Context::from_waker(&waker);
        macro_rules! ready {
            ($future:expr) => {{
                let mut future = Box::pin($future);
                match Future::poll(future.as_mut(), &mut context) {
                    Poll::Ready(value) => value,
                    Poll::Pending => panic!("operation waited for a serialized gate"),
                }
            }};
        }
        assert_eq!(ready!(fs.readlink("/link")).unwrap(), "directory/file");
        assert_eq!(ready!(fs.readdir("/directory")).unwrap().len(), 1);
        assert_eq!(ready!(fs.readdir_bounded("/", 2)).unwrap().len(), 2);
        let page = DirectoryPage {
            limit: 1,
            after: None,
            exclude_prefix: None,
        };
        let (entries, more) = ready!(fs.readdir_page_bounded("/", 2, page)).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].name, "directory");
        assert!(more);
        let filtered = DirectoryPage {
            exclude_prefix: Some("dir"),
            ..page
        };
        let (entries, more) = ready!(fs.readdir_page_bounded("/", 2, filtered)).unwrap();
        assert_eq!(entries[0].name, "link");
        assert!(!more);
        assert_eq!(
            ready!(fs.readdir_page_bounded("/", 1, filtered))
                .unwrap_err()
                .code,
            ErrorCode::Eoverflow
        );
        assert_eq!(
            ready!(fs.readdir_bounded("/", 1)).unwrap_err().code,
            ErrorCode::Eoverflow
        );
        let mut first = [0; 4];
        let mut second = [0; 4];
        {
            // Positional reads on one handle overlap each other.
            let mut one = Box::pin(held.read(&mut first, Some(0)));
            let mut two = Box::pin(held.read(&mut second, Some(4)));
            assert!(matches!(
                Future::poll(one.as_mut(), &mut context),
                Poll::Ready(Ok(4))
            ));
            assert!(matches!(
                Future::poll(two.as_mut(), &mut context),
                Poll::Ready(Ok(4))
            ));
        }
        assert_eq!((&first, &second), (b"abcd", b"efgh"));
        let opened = ready!(fs.open("/link", "r", 0)).unwrap();
        ready!(opened.close()).unwrap();
        assert_eq!(
            ready!(fs.open("/missing", "r", 0)).err().unwrap().code,
            ErrorCode::Enoent
        );
        ready!(fs.checked_owner_fence()).unwrap();
        drop(lease_gate);
        // Without the heartbeat window, stats keep their forced provider
        // lease check (serialized by the lease gate) but not the operation gate.
        assert_eq!(ready!(fs.stat("/link")).unwrap().size, 8);
        assert!(ready!(fs.lstat("/link")).unwrap().is_symbolic_link());
        assert_eq!(ready!(held.stat()).unwrap().size, 8);
        drop(operation_gate);
        // Mutations still serialize and remain visible to later lookups.
        block_on(fs.unlink("/directory/file")).unwrap();
        assert_eq!(
            block_on(fs.stat("/directory/file")).unwrap_err().code,
            ErrorCode::Enoent
        );
        let mut bytes = [0; 8];
        assert_eq!(block_on(held.read(&mut bytes, Some(0))).unwrap(), 8);
        assert_eq!(&bytes, b"abcdefgh");
        block_on(held.close()).unwrap();
        block_on(fs.shutdown()).unwrap();
        assert_eq!(
            block_on(fs.stat("/")).unwrap_err().code,
            ErrorCode::Ebadf,
            "a released lease must not be served from the cached deadline"
        );
    }

    #[test]
    fn shared_writeback_is_rejected() {
        let result = block_on(ChunkedFs::open(
            MemoryMetadataStore::new(),
            MemoryBlockStore::new(),
            options("invalid")
                .with_concurrent_writes(true)
                .with_writeback(true),
        ));
        assert_eq!(result.err().unwrap().code, ErrorCode::Einval);
    }

    #[test]
    fn composed_stores_keep_bytes_out_of_metadata_and_support_sparse_chunked_io() {
        let metadata = MemoryMetadataStore::new();
        let blocks = MemoryBlockStore::new();
        let filesystem = block_on(ChunkedFs::open(
            metadata.clone(),
            blocks.clone(),
            options("one"),
        ))
        .unwrap();
        let file = block_on(filesystem.open("/file", "w+", 0o640)).unwrap();
        assert_eq!(block_on(file.write(b"abcd", Some(0))).unwrap(), 4);
        assert_eq!(block_on(file.write(b"XYZ", Some(6))).unwrap(), 3);
        let mut data = [0_u8; 9];
        assert_eq!(block_on(file.read(&mut data, Some(0))).unwrap(), 9);
        assert_eq!(&data, b"abcd\0\0XYZ");
        block_on(file.close()).unwrap();

        let namespace = block_on(metadata.load()).unwrap().namespace.unwrap();
        let node = namespace
            .nodes
            .values()
            .find(|node| node.stats.ino != namespace.root)
            .unwrap();
        match &node.data {
            NodeData::File(layout) => {
                assert_eq!(layout.chunker.parameters["chunk_size"], 4);
                assert!(layout.extents.iter().all(|extent| extent.length <= 4));
            }
            _ => panic!("expected file layout"),
        }
        assert!(!filesystem.capabilities().durable_writes);
        block_on(filesystem.shutdown()).unwrap();
    }

    #[test]
    fn whole_file_write_publishes_creation_and_bytes_atomically() {
        let metadata = MemoryMetadataStore::new();
        let blocks = MemoryBlockStore::new();
        let filesystem = block_on(ChunkedFs::open(
            metadata.clone(),
            blocks.clone(),
            options("atomic-write"),
        ))
        .unwrap();
        let before = block_on(metadata.load()).unwrap().revision;

        let driver: &dyn FsDriver = &filesystem;
        block_on(driver.write_file("/atomic", b"atomic bytes")).unwrap();

        let committed = block_on(metadata.load()).unwrap();
        assert_eq!(committed.revision, before + 1);
        let file = block_on(filesystem.open("/atomic", "r", 0)).unwrap();
        let mut buffer = [0_u8; 12];
        assert_eq!(block_on(file.read(&mut buffer, Some(0))).unwrap(), 12);
        assert_eq!(&buffer, b"atomic bytes");
        block_on(file.close()).unwrap();
        block_on(filesystem.shutdown()).unwrap();

        let reopened = block_on(ChunkedFs::open(
            metadata,
            blocks,
            options("atomic-write-reopen"),
        ))
        .unwrap();
        let file = block_on(reopened.open("/atomic", "r", 0)).unwrap();
        let mut buffer = [0_u8; 12];
        assert_eq!(block_on(file.read(&mut buffer, Some(0))).unwrap(), 12);
        assert_eq!(&buffer, b"atomic bytes");
        block_on(file.close()).unwrap();
        block_on(reopened.shutdown()).unwrap();
    }

    fn handle_batch_fs() -> (
        ChunkedFs<CountingMetadataStore, FaultBlockStore>,
        Arc<AtomicUsize>,
    ) {
        let publishes = Arc::new(AtomicUsize::new(0));
        let metadata = CountingMetadataStore {
            inner: MemoryMetadataStore::new(),
            publishes: Arc::clone(&publishes),
        };
        let blocks = FaultBlockStore {
            put_includes_flush_barrier: true,
            ..FaultBlockStore::new()
        };
        let fs = block_on(ChunkedFs::open(metadata, blocks, options("handle-batch"))).unwrap();
        (fs, publishes)
    }

    #[test]
    fn overlapping_handle_writes_share_one_publication_and_keep_individual_offsets() {
        let (fs, publishes) = handle_batch_fs();
        let files: Vec<_> = (0..32)
            .map(|i| block_on(fs.open(&format!("/f{i}"), "w+", 0o600)).unwrap())
            .collect();
        let before = publishes.load(Ordering::SeqCst);
        let bytes: Vec<_> = (1..=32u8).map(|i| [i; 4]).collect();
        // The test block store completes synchronously. Hold one other
        // preparation open while the first handle submits its layout.
        let preparing = fs.begin_mutation_preparation();
        let mut writes: Vec<_> = files
            .iter()
            .zip(&bytes)
            .enumerate()
            .map(|(i, (file, data))| file.write(data, Some(i as u64)))
            .collect();
        let mut cx = Context::from_waker(Waker::noop());
        for write in &mut writes {
            assert!(write.as_mut().poll(&mut cx).is_pending());
        }
        preparing.release();
        assert_eq!(fs.inner.mutations.len.load(Ordering::Acquire), files.len());
        assert_eq!(publishes.load(Ordering::SeqCst), before);
        for write in writes {
            assert_eq!(block_on(write).unwrap(), 4);
        }
        assert_eq!(publishes.load(Ordering::SeqCst), before + 1);
        for (i, file) in files.iter().enumerate() {
            let mut data = vec![0; i + 4];
            assert_eq!(block_on(file.read(&mut data, None)).unwrap(), i + 4);
            assert_eq!(&data[..i], vec![0; i]);
            assert_eq!(&data[i..], &bytes[i]);
            block_on(file.close()).unwrap();
        }
        block_on(fs.shutdown()).unwrap();
    }

    #[test]
    fn queued_handle_conflict_recomputes_offset_and_append_through_an_alias() {
        for append in [false, true] {
            let (fs, publishes) = handle_batch_fs();
            block_on(fs.write_file("/file", b"abc")).unwrap();
            block_on(fs.link("/file", "/alias")).unwrap();
            let a = block_on(fs.open("/file", "r+", 0)).unwrap();
            let b = block_on(fs.open("/alias", if append { "a" } else { "r+" }, 0)).unwrap();
            let before = publishes.load(Ordering::SeqCst);
            let preparing = fs.begin_mutation_preparation();
            let mut first = a.write(b"XY", Some(2));
            let mut second = b.write(b"Z", Some(0));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(first.as_mut().poll(&mut cx).is_pending());
            preparing.release();
            assert!(second.as_mut().poll(&mut cx).is_pending());
            assert_eq!(fs.inner.mutations.len.load(Ordering::Acquire), 2);
            assert_eq!(block_on(first).unwrap(), 2);
            assert_eq!(block_on(second).unwrap(), 1);
            assert_eq!(publishes.load(Ordering::SeqCst), before + 2);
            let expected = if append { &b"abXYZ"[..] } else { &b"ZbXY"[..] };
            assert_eq!(block_on(fs.read_file("/alias")).unwrap(), expected);
            block_on(a.close()).unwrap();
            block_on(b.close()).unwrap();
            block_on(fs.shutdown()).unwrap();
        }
    }

    #[test]
    fn a_batched_handle_tracks_its_inode_across_unlink_and_recreate() {
        for unlink_first in [true, false] {
            let (fs, _) = handle_batch_fs();
            block_on(fs.write_file("/path", b"old")).unwrap();
            let file = block_on(fs.open("/path", "r+", 0)).unwrap();
            let mut write = file.write(b"X", Some(1));
            let mut unlink = Box::pin(fs.unlink("/path"));
            let mut cx = Context::from_waker(Waker::noop());
            let preparing = fs.begin_mutation_preparation();
            if unlink_first {
                assert!(unlink.as_mut().poll(&mut cx).is_pending());
                assert!(write.as_mut().poll(&mut cx).is_pending());
                preparing.release();
                block_on(unlink).unwrap();
                block_on(fs.write_file("/path", b"new")).unwrap();
                assert_eq!(block_on(write).unwrap(), 1);
            } else {
                assert!(write.as_mut().poll(&mut cx).is_pending());
                assert!(unlink.as_mut().poll(&mut cx).is_pending());
                preparing.release();
                assert_eq!(block_on(write).unwrap(), 1);
                block_on(unlink).unwrap();
                block_on(fs.write_file("/path", b"new")).unwrap();
            }
            let mut data = [0; 8];
            assert_eq!(block_on(file.read(&mut data, Some(0))).unwrap(), 3);
            assert_eq!(&data[..3], b"oXd");
            assert_eq!(block_on(file.stat()).unwrap().nlink, 0);
            assert_eq!(block_on(fs.read_file("/path")).unwrap(), b"new");
            block_on(file.close()).unwrap();
            block_on(fs.shutdown()).unwrap();
        }
    }

    #[test]
    fn cancellation_before_or_after_a_handle_commit_preserves_the_outcome() {
        for before in [true, false] {
            let (fs, _) = handle_batch_fs();
            block_on(fs.write_file("/keep", b"old")).unwrap();
            block_on(fs.write_file("/drop", b"old")).unwrap();
            let file = block_on(fs.open("/keep", "r+", 0)).unwrap();
            let mut first = Box::pin(fs.unlink("/drop"));
            let mut write = file.write(b"new", Some(0));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(first.as_mut().poll(&mut cx).is_pending());
            assert!(write.as_mut().poll(&mut cx).is_pending());
            assert_eq!(fs.inner.mutations.len.load(Ordering::Acquire), 2);
            if before {
                drop(write);
                block_on(first).unwrap();
                assert_eq!(block_on(fs.read_file("/keep")).unwrap(), b"old");
                fs.health().unwrap();
            } else {
                block_on(first).unwrap();
                drop(write);
                assert_eq!(fs.health().unwrap_err().code, ErrorCode::Eio);
            }
            let _ = block_on(file.close());
            block_on(fs.shutdown()).unwrap();
        }
    }

    #[test]
    fn a_handle_does_not_report_success_when_the_shared_commit_fails() {
        for fail_flush in [false, true] {
            let metadata = TestMetadataStore {
                fault_code: ErrorCode::Eio,
                inner: MemoryMetadataStore::new(),
                loaded: None,
                fail_publish: Arc::new(AtomicBool::new(false)),
                fail_flush: Arc::new(AtomicBool::new(false)),
                publish_includes_flush_barrier: false,
            };
            let blocks = FaultBlockStore {
                put_includes_flush_barrier: true,
                ..FaultBlockStore::new()
            };
            let fs = block_on(ChunkedFs::open(
                metadata.clone(),
                blocks,
                options("fail-handles"),
            ))
            .unwrap();
            let first = block_on(fs.open("/a", "w", 0o600)).unwrap();
            let second = block_on(fs.open("/b", "w", 0o600)).unwrap();
            let revision = block_on(metadata.load()).unwrap().revision;
            if fail_flush {
                metadata.fail_flush.store(true, Ordering::SeqCst);
            } else {
                metadata.fail_publish.store(true, Ordering::SeqCst);
            }
            let peer = fs.begin_mutation_preparation();
            let mut a = first.write(b"abc", Some(0));
            let mut b = second.write(b"def", Some(0));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(a.as_mut().poll(&mut cx).is_pending());
            peer.release();
            assert!(b.as_mut().poll(&mut cx).is_pending());
            assert_eq!(fs.inner.mutations.len.load(Ordering::Acquire), 2);
            assert_eq!(block_on(a).unwrap_err().code, ErrorCode::Eio);
            assert_eq!(block_on(b).unwrap_err().code, ErrorCode::Eio);
            assert_eq!(
                block_on(metadata.inner.load()).unwrap().revision,
                revision + u64::from(fail_flush)
            );
            if fail_flush {
                assert_eq!(fs.health().unwrap_err().code, ErrorCode::Eio);
            }
            metadata.fail_flush.store(false, Ordering::SeqCst);
            metadata.fail_publish.store(false, Ordering::SeqCst);
            let _ = block_on(first.close());
            let _ = block_on(second.close());
            block_on(fs.shutdown()).unwrap();
        }
    }

    #[test]
    fn a_full_mutation_queue_keeps_positional_writes_on_the_serial_path() {
        let (fs, publishes) = handle_batch_fs();
        block_on(fs.write_file("/file", b"abc")).unwrap();
        let file = block_on(fs.open("/file", "r+", 0)).unwrap();
        let before = publishes.load(Ordering::SeqCst);
        let queue = &fs.inner.mutations;
        for i in 0..MAX_PENDING_MUTATIONS {
            let request = MutationRequest::Unlink {
                path: i.to_string(),
                reply: tokio::sync::oneshot::channel().0,
                committed: Arc::new(AtomicBool::new(false)),
            };
            assert_eq!(queue.push(request).ok(), Some(i == 0));
        }
        assert_eq!(block_on(file.write(b"X", Some(1))).unwrap(), 1);
        assert_eq!(publishes.load(Ordering::SeqCst), before + 1);
        assert_eq!(queue.drain().count(), MAX_PENDING_MUTATIONS);
        assert!(!queue.release());
        assert_eq!(block_on(fs.read_file("/file")).unwrap(), b"aXc");
        block_on(file.close()).unwrap();
        block_on(fs.shutdown()).unwrap();
    }

    #[test]
    fn one_fenced_replacement_batch_keeps_the_tag_for_each_write() {
        use mount_rs_core::driver::TaggedFileWriter;
        let metadata = CountingMetadataStore {
            inner: MemoryMetadataStore::new(),
            publishes: Arc::new(0.into()),
        };
        let fs = block_on(ChunkedFs::open(
            metadata.clone(),
            MemoryBlockStore::new(),
            options("tag-batch"),
        ))
        .unwrap();
        // The in-memory store gives equal blocks equal IDs. Get the
        // expected tag for each write from a serial publication.
        let payloads: Vec<_> = (0..MUTATION_BATCH_REQUEST_TARGET)
            .map(|i| vec![1 + i as u8; i * 3])
            .collect();
        let mut tags = Vec::new();
        for body in &payloads {
            block_on(fs.write_file("/file", body)).unwrap();
            tags.push(block_on(fs.content_tag("/file")).unwrap().unwrap());
        }
        block_on(fs.write_file("/file", b"first")).unwrap();
        block_on(fs.link("/file", "/other")).unwrap();
        let before = metadata.publishes.load(Ordering::SeqCst);
        let requests = payloads
            .iter()
            .enumerate()
            .map(|(i, data)| {
                let fs = fs.clone();
                let data = data.clone();
                Box::pin(async move {
                    fs.write_file_tagged(if i % 2 == 0 { "/file" } else { "/other" }, data)
                        .await
                })
            })
            .collect();
        let replies = block_on_all(requests);
        assert_eq!(metadata.publishes.load(Ordering::SeqCst), before + 1);
        for (got, expected) in replies.into_iter().zip(&tags) {
            assert_eq!(&got.unwrap(), expected);
        }
        let final_body = block_on(fs.read_file("/other")).unwrap();
        let index = payloads
            .iter()
            .position(|data| *data == final_body)
            .unwrap();
        assert_eq!(
            block_on(fs.content_tag("/file")).unwrap().as_ref(),
            Some(&tags[index])
        );
        assert_eq!(block_on(fs.stat("/file")).unwrap().nlink, 2);
        block_on(fs.shutdown()).unwrap();
    }

    #[tokio::test]
    async fn a_replayed_replacement_uses_the_committed_chunker_for_its_tag() {
        let blocks = ParkingBlockStore::new();
        let fs = ChunkedFs::open(
            MemoryMetadataStore::new(),
            blocks.clone(),
            options("replayed-tag"),
        )
        .await
        .unwrap();
        fs.write_file("/file", b"").await.unwrap();
        let writer = fs.tagged_file_writer().unwrap();
        assert!(!writer.overlap_replacements());
        let body = b"abcdefgh";
        blocks.park_puts.store(true, Ordering::SeqCst);
        let mut request = Box::pin(writer.write_file_tagged("/file", body.to_vec()));
        let waker = Waker::from(Arc::new(NoopWaker));
        let mut cx = Context::from_waker(&waker);
        assert!(request.as_mut().poll(&mut cx).is_pending());
        assert!(blocks.parked.load(Ordering::SeqCst) > 0);
        // Change only the chunker of the empty file. Neither the path
        // nor the inode number changes, but the old layout is invalid.
        fs.mutate(|ns| {
            let inode = resolve(ns, "/file", true, "test")?;
            let NodeData::File(layout) = &mut ns.nodes.get_mut(&inode).unwrap().data else {
                panic!("missing file")
            };
            layout.chunker = ChunkedOptions::fixed("new", 8)?.chunker.config();
            Ok(())
        })
        .await
        .unwrap();
        blocks.park_puts.store(false, Ordering::SeqCst);
        let tag = request.await.unwrap();
        assert_eq!(fs.read_file("/file").await.unwrap(), body);
        assert_eq!(fs.content_tag("/file").await.unwrap(), Some(tag));
        {
            let (view, _) = fs.read_view_at_revision().unwrap();
            let inode = resolve(&view, "/file", true, "test").unwrap();
            let NodeData::File(layout) = &view.nodes[&inode].data else {
                panic!("missing file")
            };
            assert_eq!(layout.extents.len(), 1);
            assert_eq!(layout.extents[0].length, 8);
        }
        fs.shutdown().await.unwrap();
    }

    #[test]
    fn a_prepared_tag_never_acknowledges_a_failed_publication() {
        use mount_rs_core::driver::TaggedFileWriter;
        for flush in [false, true] {
            let metadata = TestMetadataStore {
                fault_code: ErrorCode::Eio,
                inner: MemoryMetadataStore::new(),
                loaded: None,
                fail_publish: Arc::new(false.into()),
                fail_flush: Arc::new(false.into()),
                publish_includes_flush_barrier: false,
            };
            let fs = block_on(ChunkedFs::open(
                metadata.clone(),
                MemoryBlockStore::new(),
                options("tag-fail"),
            ))
            .unwrap();
            block_on(fs.write_file("/file", b"original")).unwrap();
            metadata.fail_publish.store(!flush, Ordering::SeqCst);
            metadata.fail_flush.store(flush, Ordering::SeqCst);
            let err = block_on(fs.write_file_tagged("/file", b"new".to_vec())).unwrap_err();
            assert_eq!(err.code, ErrorCode::Eio);
            assert!(fs.failed());
            let loaded = block_on(metadata.inner.load()).unwrap().namespace.unwrap();
            let inode = resolve(&loaded, "/file", true, "test").unwrap();
            assert_eq!(loaded.nodes[&inode].stats.size, if flush { 3 } else { 8 });
            block_on(fs.shutdown()).unwrap();
        }
    }

    #[test]
    fn concurrent_whole_file_mutations_share_one_fenced_publication() {
        const PARTICIPANTS: usize = MUTATION_BATCH_REQUEST_TARGET;
        let metadata = CountingMetadataStore {
            inner: MemoryMetadataStore::new(),
            publishes: Arc::new(AtomicUsize::new(0)),
        };
        let blocks = MemoryBlockStore::new();
        let filesystem = block_on(ChunkedFs::open(
            metadata.clone(),
            blocks.clone(),
            options("mutation-batch"),
        ))
        .unwrap();
        for index in 0..PARTICIPANTS {
            block_on(filesystem.write_file(&format!("/file-{index}"), b"old!")).unwrap();
        }
        let before = metadata.publishes.load(Ordering::SeqCst);
        let futures = (0..PARTICIPANTS)
            .map(|index| {
                let filesystem = filesystem.clone();
                Box::pin(async move {
                    let path = format!("/file-{index}");
                    filesystem.write_file(&path, b"new!").await
                })
            })
            .collect();
        for result in block_on_all(futures) {
            result.unwrap();
        }
        assert_eq!(
            metadata.publishes.load(Ordering::SeqCst),
            before + 1,
            "concurrent whole-file mutations must share one fenced publication"
        );
        let loaded = block_on(metadata.load()).unwrap();
        let namespace = loaded.namespace.unwrap();
        for index in 0..PARTICIPANTS {
            let inode = resolve(&namespace, &format!("/file-{index}"), true, "test").unwrap();
            assert_eq!(namespace.nodes[&inode].stats.size, 4);
        }
        block_on(filesystem.shutdown()).unwrap();
    }

    #[test]
    fn a_fence_check_cannot_renew_the_token_being_released() {
        for cancel in [false, true] {
            let clock = Arc::new(ManualClock::new(10));
            let store =
                LeaseCountingMetadataStore::new(MemoryMetadataStore::with_clock(clock.clone()));
            let fs = block_on(ChunkedFs::open(
                store.clone(),
                MemoryBlockStore::new(),
                options("releasing"),
            ))
            .unwrap();
            let mut context = Context::from_waker(Waker::noop());
            let mut shutdown = Box::pin(fs.shutdown());
            // Closing the state precedes the yield in release_writer.
            for _ in 0..10 {
                assert!(shutdown.as_mut().poll(&mut context).is_pending());
                if fs.lock_state().unwrap().closed {
                    break;
                }
            }
            assert!(fs.lock_state().unwrap().closed);
            let before = store.renewals.load(Ordering::SeqCst);
            assert!(clock.advance_ms(250));
            let mut check = Box::pin(fs.checked_owner_fence());
            if cancel {
                drop(shutdown);
                assert!(block_on(check).is_err());
                block_on(fs.shutdown()).unwrap();
            } else {
                // Give an unguarded check enough polls to finish a renewal.
                let mut finished = false;
                for _ in 0..4 {
                    if let Poll::Ready(reply) = check.as_mut().poll(&mut context) {
                        assert!(reply.is_err());
                        finished = true;
                        break;
                    }
                }
                block_on(shutdown).unwrap();
                if !finished {
                    assert!(block_on(check).is_err());
                }
            }
            assert_eq!(store.renewals.load(Ordering::SeqCst), before);
            let next =
                block_on(store.inner.acquire_writer("next", Duration::from_secs(10))).unwrap();
            block_on(store.inner.release_writer(&next)).unwrap();
        }
    }

    #[test]
    fn cancelling_a_fence_check_after_provider_commit_preserves_the_lease() {
        // Poll before the provider call, after it commits, after a
        // replacement lease is acquired, and after loading its revision.
        for (polls, expired) in [(1, false), (2, false), (3, true), (4, true)] {
            for successor in [false, true] {
                let clock = Arc::new(ManualClock::new(10));
                let store =
                    LeaseCountingMetadataStore::new(MemoryMetadataStore::with_clock(clock.clone()));
                let fs = block_on(ChunkedFs::open(
                    store.clone(),
                    MemoryBlockStore::new(),
                    options("primary"),
                ))
                .unwrap();
                let old = fs.current_lease().unwrap();
                assert!(clock.advance_ms(if expired { 10_000 } else { 250 }));
                let mut context = Context::from_waker(Waker::noop());
                let mut check = Box::pin(fs.checked_owner_fence());
                for _ in 0..polls {
                    assert!(check.as_mut().poll(&mut context).is_pending());
                }
                drop(check);
                let fence = old.fence + u64::from(expired);
                if polls >= 2 {
                    assert_eq!(
                        block_on(store.inner.renew_writer(&old, Duration::from_secs(10)))
                            .unwrap_err()
                            .code,
                        ErrorCode::Estale
                    );
                }
                if expired {
                    assert_eq!(
                        block_on(store.inner.acquire_writer("other", Duration::from_secs(10)))
                            .unwrap_err()
                            .code,
                        ErrorCode::Eagain
                    );
                }
                if successor {
                    assert!(clock.advance_ms(10_001));
                    let next = block_on(
                        store
                            .inner
                            .acquire_writer("successor", Duration::from_secs(10)),
                    )
                    .unwrap();
                    assert_eq!(next.fence, fence + 1);
                    let error = block_on(fs.checked_owner_fence()).unwrap_err();
                    assert_eq!(error.code, ErrorCode::Estale);
                    assert!(block_on(fs.write_file("/blocked", b"lost")).is_err());
                    block_on(store.inner.release_writer(&next)).unwrap();
                } else {
                    assert!(clock.advance_ms(250));
                    // A second cancelled check must not lose the first
                    // operation or issue overlapping provider requests.
                    let mut second = Box::pin(fs.checked_owner_fence());
                    assert!(second.as_mut().poll(&mut context).is_pending());
                    drop(second);
                    assert_eq!(block_on(fs.checked_owner_fence()).unwrap(), fence);
                    assert_eq!(store.max_active_renewals.load(Ordering::SeqCst), 1);
                    assert_eq!(
                        fs.current_lease().unwrap().expires_at_ms,
                        old.expires_at_ms + if expired { 10_250 } else { 500 }
                    );
                    block_on(fs.write_file("/after", b"held")).unwrap();
                    block_on(fs.shutdown()).unwrap();
                    let next = block_on(
                        store
                            .inner
                            .acquire_writer("successor", Duration::from_secs(10)),
                    )
                    .unwrap();
                    assert_eq!(next.fence, fence + 1);
                    block_on(store.inner.release_writer(&next)).unwrap();
                }
            }
        }
    }

    #[test]
    fn concurrent_operation_lease_renewals_share_one_serialized_provider_call() {
        const PARTICIPANTS: usize = 16;
        let metadata = LeaseCountingMetadataStore::new(MemoryMetadataStore::new());
        let filesystem = block_on(ChunkedFs::open(
            metadata.clone(),
            MemoryBlockStore::new(),
            options("lease-renewal-gate"),
        ))
        .unwrap();
        let futures = (0..PARTICIPANTS)
            .map(|_| {
                let filesystem = filesystem.clone();
                Box::pin(async move { filesystem.ensure_operation_lease().await })
            })
            .collect();
        for result in block_on_all(futures) {
            result.unwrap();
        }
        assert_eq!(metadata.renewals.load(Ordering::SeqCst), 1);
        assert_eq!(metadata.max_active_renewals.load(Ordering::SeqCst), 1);
        block_on(filesystem.shutdown()).unwrap();
    }

    #[test]
    fn mutation_runner_waits_for_active_preparation_past_initial_idle_window() {
        let metadata = CountingMetadataStore {
            inner: MemoryMetadataStore::new(),
            publishes: Arc::new(AtomicUsize::new(0)),
        };
        let filesystem = block_on(ChunkedFs::open(
            metadata.clone(),
            MemoryBlockStore::new(),
            options("mutation-preparation-window"),
        ))
        .unwrap();
        block_on(filesystem.write_file("/file", b"old")).unwrap();
        let before = metadata.publishes.load(Ordering::SeqCst);

        // Model a peer whole-file operation that has finished its metadata
        // snapshot but is still preparing immutable blocks. The runner must
        // not publish the queued unlink merely because the initial adaptive
        // idle window has elapsed; the preparation counter is deliberately
        // held across that window.
        let preparation = filesystem.begin_mutation_preparation();
        let mut unlink = Box::pin(filesystem.unlink("/file"));
        let waker = Waker::from(Arc::new(NoopWaker));
        let mut context = Context::from_waker(&waker);
        let polls =
            (MUTATION_BATCH_INITIAL_YIELD_ROUNDS + MUTATION_BATCH_IDLE_YIELD_ROUNDS + 1) * 2;
        for _ in 0..polls {
            assert!(matches!(
                Future::poll(unlink.as_mut(), &mut context),
                Poll::Pending
            ));
            assert_eq!(metadata.publishes.load(Ordering::SeqCst), before);
        }

        preparation.release();
        assert!(block_on(unlink).is_ok());
        assert_eq!(metadata.publishes.load(Ordering::SeqCst), before + 1);
        block_on(filesystem.shutdown()).unwrap();
    }

    #[test]
    fn concurrent_whole_file_creates_rebase_inodes_in_one_publication() {
        const PARTICIPANTS: usize = MUTATION_BATCH_REQUEST_TARGET;
        let metadata = CountingMetadataStore {
            inner: MemoryMetadataStore::new(),
            publishes: Arc::new(AtomicUsize::new(0)),
        };
        let blocks = MemoryBlockStore::new();
        let filesystem = block_on(ChunkedFs::open(
            metadata.clone(),
            blocks,
            options("mutation-batch-create"),
        ))
        .unwrap();
        let before = metadata.publishes.load(Ordering::SeqCst);
        let futures = (0..PARTICIPANTS)
            .map(|index| {
                let filesystem = filesystem.clone();
                Box::pin(async move {
                    filesystem
                        .write_file(&format!("/created-{index}"), b"created")
                        .await
                })
            })
            .collect();
        for result in block_on_all(futures) {
            result.unwrap();
        }
        assert_eq!(
            metadata.publishes.load(Ordering::SeqCst),
            before + 1,
            "concurrent whole-file creates must share one fenced publication"
        );
        let loaded = block_on(metadata.load()).unwrap();
        let namespace = loaded.namespace.unwrap();
        let mut inodes = BTreeSet::new();
        for index in 0..PARTICIPANTS {
            let inode = resolve(&namespace, &format!("/created-{index}"), true, "test").unwrap();
            assert!(
                inodes.insert(inode),
                "batched creates must receive unique inodes"
            );
            assert_eq!(namespace.nodes[&inode].stats.size, 7);
        }
        block_on(filesystem.shutdown()).unwrap();
    }

    #[test]
    fn refilling_the_queue_cannot_extend_a_publication_indefinitely() {
        for n in [MAX_PENDING_MUTATIONS, 1] {
            let queue = MutationQueue::new();
            let request = |i: usize| MutationRequest::Unlink {
                path: i.to_string(),
                reply: tokio::sync::oneshot::channel().0,
                committed: Arc::new(AtomicBool::new(false)),
            };
            for i in 0..n {
                assert_eq!(queue.push(request(i)).ok(), Some(i == 0));
            }
            if n == MAX_PENDING_MUTATIONS {
                assert!(queue.push(request(n)).is_err());
            }

            // Let a producer use each newly available slot before the
            // next pop. Only the original requests belong to this batch.
            let mut batch = queue.drain();
            for i in 0..n {
                let Some(MutationRequest::Unlink { path, .. }) = batch.next() else {
                    panic!("missing request")
                };
                assert_eq!(path, i.to_string());
                assert_eq!(queue.push(request(n + i)).ok(), Some(false));
            }
            assert!(batch.next().is_none(), "a refill joined the current batch");
            assert_eq!(queue.len.load(Ordering::Acquire), n);
            assert!(queue.release());
            for (i, r) in queue.drain().enumerate() {
                let MutationRequest::Unlink { path, .. } = r else {
                    panic!("unexpected request")
                };
                assert_eq!(path, (n + i).to_string());
            }
            assert_eq!(queue.len.load(Ordering::Acquire), 0);
            assert!(!queue.release());
            assert!(queue.pending.is_empty());
        }
    }

    #[test]
    fn an_open_during_unlink_publication_gets_the_final_link_count() {
        check_open_during_unlink(false);
    }

    #[test]
    fn an_open_during_unlink_publication_keeps_the_replacement_in_the_same_batch() {
        check_open_during_unlink(true);
    }

    fn check_open_during_unlink(replace: bool) {
        let metadata = YieldingPublishMetadata {
            inner: MemoryMetadataStore::new(),
            publishing: Arc::new(AtomicBool::new(false)),
        };
        let fs = block_on(ChunkedFs::open(
            metadata.clone(),
            MemoryBlockStore::new(),
            options("open-unlink").with_atime_policy(AtimePolicy::NoAtime),
        ))
        .unwrap();
        block_on(fs.write_file("/item", b"old")).unwrap();
        let before = block_on(metadata.load()).unwrap().revision;
        metadata.publishing.store(false, Ordering::SeqCst);

        // Poll without a background runner so the open is between the
        // batch removing the leaf and publication installing its result.
        let mut cx = Context::from_waker(Waker::noop());
        let mut write = Box::pin(fs.write_file("/item", b"new data"));
        let mut unlink = Box::pin(fs.unlink("/item"));
        if replace {
            assert!(write.as_mut().poll(&mut cx).is_pending());
        }
        assert!(unlink.as_mut().poll(&mut cx).is_pending());
        for _ in 0..=MUTATION_BATCH_MAX_YIELD_ROUNDS {
            if replace {
                assert!(write.as_mut().poll(&mut cx).is_pending());
            } else {
                assert!(unlink.as_mut().poll(&mut cx).is_pending());
            }
            if metadata.publishing.load(Ordering::SeqCst) {
                break;
            }
        }
        assert!(metadata.publishing.load(Ordering::SeqCst));
        let mut open = Box::pin(fs.open("/item", "r", 0));
        let Poll::Ready(Ok(handle)) = open.as_mut().poll(&mut cx) else {
            panic!("open should see the committed file");
        };
        if replace {
            block_on(write).unwrap();
        }
        block_on(unlink).unwrap();
        assert_eq!(block_on(metadata.load()).unwrap().revision, before + 1);
        let mut buf = [0; 8];
        let n = block_on(handle.read(&mut buf, Some(0))).unwrap();
        let expected: &[u8] = if replace { b"new data" } else { b"old" };
        assert_eq!(&buf[..n], expected);
        assert_eq!(block_on(handle.stat()).unwrap().nlink, 0);
        block_on(handle.close()).unwrap();
        assert!(fs.lock_state().unwrap().orphans.is_empty());
        block_on(fs.shutdown()).unwrap();
    }

    #[test]
    fn only_still_open_inodes_become_orphans_when_a_batch_commits() {
        let meta = YieldingPublishMetadata {
            inner: MemoryMetadataStore::new(),
            publishing: Arc::new(AtomicBool::new(false)),
        };
        let fs = block_on(ChunkedFs::open(
            meta.clone(),
            MemoryBlockStore::new(),
            options("close-unlink"),
        ))
        .unwrap();
        for path in ["/first", "/second", "/closing"] {
            block_on(fs.write_file(path, path.as_bytes())).unwrap();
        }
        let first = block_on(fs.open("/first", "r", 0)).unwrap();
        let second = block_on(fs.open("/second", "r", 0)).unwrap();
        let closing = block_on(fs.open("/closing", "r", 0)).unwrap();
        let mut unlinks = ["/first", "/second", "/closing"].map(|p| Box::pin(fs.unlink(p)));
        let mut cx = Context::from_waker(Waker::noop());
        meta.publishing.store(false, Ordering::SeqCst);
        for u in &mut unlinks {
            assert!(u.as_mut().poll(&mut cx).is_pending());
        }
        for _ in 0..=MUTATION_BATCH_MAX_YIELD_ROUNDS {
            assert!(unlinks[0].as_mut().poll(&mut cx).is_pending());
            if meta.publishing.load(Ordering::SeqCst) {
                break;
            }
        }
        assert!(meta.publishing.load(Ordering::SeqCst));
        assert!(fs.lock_state().unwrap().orphans.is_empty());
        let mut close = Box::pin(closing.close());
        assert!(matches!(close.as_mut().poll(&mut cx), Poll::Ready(Ok(()))));
        for u in unlinks {
            block_on(u).unwrap();
        }
        assert_eq!(fs.lock_state().unwrap().orphans.len(), 2);
        for handle in [first, second] {
            assert_eq!(block_on(handle.stat()).unwrap().nlink, 0);
            block_on(handle.close()).unwrap();
        }
        assert!(fs.lock_state().unwrap().orphans.is_empty());
        block_on(fs.shutdown()).unwrap();
    }

    #[test]
    fn writeback_preserves_hard_links_and_handles_to_replaced_destinations() {
        let fs = block_on(ChunkedFs::open(
            MemoryMetadataStore::new(),
            MemoryBlockStore::new(),
            options("retire-destination").with_ownership_mode(OwnershipMode::Exclusive),
        ))
        .unwrap();
        block_on(fs.write_file("/file", b"first")).unwrap();
        let handle = block_on(fs.open("/file", "r", 0)).unwrap();
        block_on(fs.link("/file", "/other")).unwrap();
        let before = fs.snapshot().unwrap().0;
        let inode = block_on(handle.stat()).unwrap().ino;
        block_on(fs.unlink("/file")).unwrap();
        assert_eq!(block_on(handle.stat()).unwrap().nlink, 1);
        assert!(fs.lock_state().unwrap().orphans.is_empty());
        block_on(fs.write_file("/other", b"last")).unwrap();
        block_on(fs.write_file("/new", b"replacement")).unwrap();
        block_on(fs.rename("/new", "/other")).unwrap();
        block_on(fs.syncfs()).unwrap();
        assert_eq!(block_on(handle.stat()).unwrap().nlink, 0);
        assert_eq!(before.nodes[&inode].stats.nlink, 2);
        let mut buf = [0; 4];
        assert_eq!(block_on(handle.read(&mut buf, Some(0))).unwrap(), 4);
        assert_eq!(&buf, b"last");
        assert_eq!(block_on(fs.read_file("/other")).unwrap(), b"replacement");
        block_on(handle.close()).unwrap();
        assert!(fs.lock_state().unwrap().orphans.is_empty());
        fs.snapshot().unwrap().0.validate().unwrap();
        block_on(fs.shutdown()).unwrap();
    }

    #[test]
    fn an_unlinked_handle_keeps_access_times_raised_during_publication() {
        let metadata = YieldingPublishMetadata {
            inner: MemoryMetadataStore::new(),
            publishing: Arc::new(AtomicBool::new(false)),
        };
        let fs = block_on(ChunkedFs::open(
            metadata.clone(),
            MemoryBlockStore::new(),
            options("unlink-atime"),
        ))
        .unwrap();
        block_on(fs.write_file("/item", b"data")).unwrap();
        block_on(fs.write_file("/other", b"other")).unwrap();
        let handle = block_on(fs.open("/item", "r", 0)).unwrap();
        let stats = block_on(handle.stat()).unwrap();
        let other = block_on(fs.stat("/other")).unwrap();
        let raised = stats.atime_ms.max(other.atime_ms) + 10000;
        assert!(fs.inner.state.atimes.record(stats.ino, raised));
        assert!(fs.inner.state.atimes.record(other.ino, raised));
        metadata.publishing.store(false, Ordering::SeqCst);
        let mut unlink = Box::pin(fs.unlink("/item"));
        let mut cx = Context::from_waker(Waker::noop());
        for _ in 0..=MUTATION_BATCH_MAX_YIELD_ROUNDS {
            assert!(unlink.as_mut().poll(&mut cx).is_pending());
            if metadata.publishing.load(Ordering::SeqCst) {
                break;
            }
        }
        assert!(metadata.publishing.load(Ordering::SeqCst));
        assert!(fs.inner.state.atimes.record(stats.ino, raised + 1));
        block_on(unlink).unwrap();
        assert_eq!(block_on(handle.stat()).unwrap().atime_ms, raised + 1);
        assert_eq!(
            block_on(metadata.load()).unwrap().namespace.unwrap().nodes[&other.ino]
                .stats
                .atime_ms,
            raised
        );
        assert!(!fs.lock_state().unwrap().has_pending_atime());
        block_on(handle.close()).unwrap();
        block_on(fs.shutdown()).unwrap();
    }

    #[test]
    fn a_leader_keeps_its_receipt_while_serving_a_second_batch() {
        assert!(tokio::runtime::Handle::try_current().is_err());
        for canceled in [true, false] {
            let metadata = YieldingPublishMetadata {
                inner: MemoryMetadataStore::new(),
                publishing: Arc::new(AtomicBool::new(false)),
            };
            let fs = block_on(ChunkedFs::open(
                metadata.clone(),
                MemoryBlockStore::new(),
                options("leader-receipt"),
            ))
            .unwrap();
            block_on(fs.write_file("/first", b"a")).unwrap();
            block_on(fs.write_file("/next", b"b")).unwrap();
            let before = block_on(metadata.load()).unwrap().revision;
            let mut cx = Context::from_waker(Waker::noop());
            metadata.publishing.store(false, Ordering::SeqCst);
            let mut first = Box::pin(fs.unlink("/first"));
            for _ in 0..=MUTATION_BATCH_MAX_YIELD_ROUNDS {
                assert!(first.as_mut().poll(&mut cx).is_pending());
                if metadata.publishing.load(Ordering::SeqCst) {
                    break;
                }
            }
            assert!(metadata.publishing.load(Ordering::SeqCst));

            // Arrive too late to share the first publication. There is
            // no runtime, so the first caller cannot hand this work off.
            let mut next = Box::pin(fs.unlink("/next"));
            assert!(next.as_mut().poll(&mut cx).is_pending());
            assert!(first.as_mut().poll(&mut cx).is_pending());
            assert_eq!(block_on(metadata.load()).unwrap().revision, before + 1);
            assert_eq!(fs.inner.mutations.len.load(Ordering::Acquire), 1);

            if canceled {
                drop(first);
                assert_eq!(block_on(next).unwrap_err().code, ErrorCode::Eio);
                assert_eq!(block_on(fs.stat("/")).unwrap_err().code, ErrorCode::Eio);
            } else {
                block_on(first).unwrap();
                block_on(next).unwrap();
                block_on(fs.stat("/")).unwrap();
            }
            let after = block_on(metadata.load()).unwrap();
            assert_eq!(after.revision, before + if canceled { 1 } else { 2 });
            let ns = after.namespace.unwrap();
            assert_eq!(
                resolve(&ns, "/first", false, "lstat").unwrap_err().code,
                ErrorCode::Enoent
            );
            assert_eq!(resolve(&ns, "/next", false, "lstat").is_ok(), canceled);
            assert_eq!(fs.inner.mutations.len.load(Ordering::Acquire), 0);
            assert!(!fs.inner.mutations.running.load(Ordering::SeqCst));
            block_on(fs.shutdown()).unwrap();
        }
    }

    #[test]
    fn an_unobserved_unlink_fails_closed_only_when_it_committed() {
        #[derive(Clone, Copy, Debug, PartialEq)]
        enum Stop {
            Queued,
            Publishing,
            Sent,
            Observed,
            Missing,
        }
        use Stop::*;
        for stop in [Queued, Publishing, Sent, Observed, Missing] {
            let metadata = YieldingPublishMetadata {
                inner: MemoryMetadataStore::new(),
                publishing: Arc::new(AtomicBool::new(false)),
            };
            let fs = block_on(ChunkedFs::open(
                metadata.clone(),
                MemoryBlockStore::new(),
                options("receipts"),
            ))
            .unwrap();
            block_on(fs.write_file("/first", b"a")).unwrap();
            block_on(fs.write_file("/second", b"b")).unwrap();
            let before = block_on(metadata.load()).unwrap();
            let mut cx = Context::from_waker(Waker::noop());
            metadata.publishing.store(false, Ordering::SeqCst);
            let mut first = Box::pin(fs.unlink("/first"));
            assert!(first.as_mut().poll(&mut cx).is_pending());
            let path = if stop == Missing {
                "/absent"
            } else {
                "/second"
            };
            let mut second = Box::pin(fs.unlink(path));
            assert!(second.as_mut().poll(&mut cx).is_pending());
            assert_eq!(fs.inner.mutations.len.load(Ordering::Acquire), 2);

            if stop == Publishing {
                for _ in 0..=MUTATION_BATCH_MAX_YIELD_ROUNDS {
                    assert!(first.as_mut().poll(&mut cx).is_pending());
                    if metadata.publishing.load(Ordering::SeqCst) {
                        break;
                    }
                }
                assert!(metadata.publishing.load(Ordering::SeqCst));
            }
            match stop {
                Queued | Publishing => {
                    drop(second);
                    block_on(first).unwrap();
                }
                Sent | Missing => {
                    block_on(first).unwrap();
                    drop(second);
                }
                Observed => {
                    block_on(first).unwrap();
                    block_on(second).unwrap();
                }
            }

            let persisted = block_on(metadata.load()).unwrap();
            assert_eq!(persisted.revision, before.revision + 1);
            let ns = persisted.namespace.unwrap();
            assert_eq!(
                resolve(&ns, "/first", false, "lstat").unwrap_err().code,
                ErrorCode::Enoent
            );
            assert_eq!(
                resolve(&ns, "/second", false, "lstat").is_ok(),
                matches!(stop, Queued | Missing),
                "{stop:?}"
            );
            let status = block_on(fs.stat("/"));
            if matches!(stop, Publishing | Sent) {
                assert_eq!(status.unwrap_err().code, ErrorCode::Eio, "{stop:?}");
            } else {
                status.unwrap();
            }
            block_on(fs.shutdown()).unwrap();
        }
    }

    #[test]
    fn a_detached_runner_dropped_before_its_first_poll_releases_the_queue() {
        let metadata = MemoryMetadataStore::new();
        let fs = block_on(ChunkedFs::open(
            metadata.clone(),
            MemoryBlockStore::new(),
            options("runner-handoff"),
        ))
        .unwrap();
        block_on(fs.write_file("/file", b"old")).unwrap();
        let revision = block_on(metadata.load()).unwrap().revision;

        // The previous runner has claimed the role and will hand it
        // off. The caller waiting to unlink is a follower.
        let queue = &fs.inner.mutations;
        assert!(queue.claim());
        let mut pending = Box::pin(fs.unlink("/file"));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(pending.as_mut().poll(&mut cx).is_pending());
        assert_eq!(queue.len.load(Ordering::Acquire), 1);

        // A current-thread runtime will never poll this task. Shutting
        // it down exercises the gap between spawn and the first poll.
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let task = rt.spawn(fs.clone().detached_mutation_runner());
        drop(rt);
        assert!(task.is_finished());
        assert!(
            !queue.running.load(Ordering::SeqCst),
            "detached runner stranded its role"
        );
        assert!(queue.pending.is_empty());
        assert_eq!(queue.len.load(Ordering::Acquire), 0);
        let Poll::Ready(Err(error)) = pending.as_mut().poll(&mut cx) else {
            panic!("waiting mutation did not receive a cancellation");
        };
        assert_eq!(error.code, ErrorCode::Eio);
        drop(pending);
        assert_eq!(block_on(metadata.load()).unwrap().revision, revision);
        block_on(fs.unlink("/file")).unwrap();
        assert_eq!(block_on(metadata.load()).unwrap().revision, revision + 1);
        block_on(fs.shutdown()).unwrap();
    }

    #[test]
    fn canceling_a_runner_does_not_drain_its_successors_requests() {
        let request = |path: &str| {
            let (reply, response) = tokio::sync::oneshot::channel();
            let operation = MutationRequest::Unlink {
                path: path.into(),
                reply,
                committed: Arc::new(AtomicBool::new(false)),
            };
            (operation, response)
        };

        for round in 0..32 {
            let queue = MutationQueue::new();
            // Leave room for the next leader even if the old runner
            // still holds the reservations for the canceled requests.
            let mut waiting = Vec::new();
            for i in 0..MAX_PENDING_MUTATIONS / 2 {
                let (operation, response) = request("old");
                assert_eq!(queue.push(operation).ok(), Some(i == 0));
                waiting.push(response);
            }
            let (next, mut reply) = request("next");
            let start = std::sync::Barrier::new(2);
            let mut fresh = Vec::new();
            std::thread::scope(|scope| {
                let worker = scope.spawn(|| {
                    start.wait();
                    queue.cancel_runner();
                });
                start.wait();
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
                // Win the role before publishing. A producer racing
                // the final recheck can legitimately join the old
                // batch until the successor has claimed the queue.
                while !queue.claim() {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "cancellation left the role claimed"
                    );
                    std::hint::spin_loop();
                }
                assert_eq!(queue.push(next).ok(), Some(false));
                // A successor can drain immediately, or wait for other
                // clients before taking the first batch.
                if round % 2 == 0 {
                    worker.join().unwrap();
                }
                fresh.extend(queue.drain());
            });
            assert!(
                matches!(fresh.as_slice(), [MutationRequest::Unlink { path, .. }] if path == "next"),
                "successor lost its own request or received a canceled one"
            );
            assert!(matches!(
                reply.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty)
            ));
            for mut response in waiting {
                assert!(matches!(response.try_recv(),Ok(Err(error)) if error.code==ErrorCode::Eio));
            }
            assert!(queue.running.load(Ordering::SeqCst));
            assert_eq!(queue.len.load(Ordering::Acquire), 0);
            assert!(!queue.release());
        }
    }

    #[test]
    fn canceled_mutation_runner_releases_queued_requests_without_publishing() {
        let metadata = MemoryMetadataStore::new();
        let blocks = MemoryBlockStore::new();
        let filesystem = block_on(ChunkedFs::open(
            metadata.clone(),
            blocks,
            options("mutation-cancel"),
        ))
        .unwrap();
        block_on(filesystem.write_file("/file", b"old!")).unwrap();
        let before = block_on(metadata.load()).unwrap();

        let mut canceled = Box::pin(filesystem.write_file("/file", b"first"));
        let waker = Waker::from(Arc::new(NoopWaker));
        let mut context = Context::from_waker(&waker);
        loop {
            assert!(matches!(
                Future::poll(canceled.as_mut(), &mut context),
                Poll::Pending
            ));
            let running = filesystem.inner.mutations.running.load(Ordering::SeqCst);
            if running {
                break;
            }
        }
        drop(canceled);

        block_on(filesystem.write_file("/file", b"second")).unwrap();
        let after = block_on(metadata.load()).unwrap();
        assert_eq!(after.revision, before.revision + 1);
        let file = block_on(filesystem.open("/file", "r", 0)).unwrap();
        let mut bytes = [0_u8; 6];
        assert_eq!(block_on(file.read(&mut bytes, Some(0))).unwrap(), 6);
        assert_eq!(&bytes, b"second");
        block_on(file.close()).unwrap();
        block_on(filesystem.shutdown()).unwrap();
    }

    #[test]
    fn reads_coalesce_atime_and_eof_does_not_publish() {
        let metadata = MemoryMetadataStore::new();
        let blocks = MemoryBlockStore::new();
        let filesystem = block_on(ChunkedFs::open(
            metadata.clone(),
            blocks,
            options("lazy-atime"),
        ))
        .unwrap();
        let driver: &dyn FsDriver = &filesystem;
        block_on(driver.write_file("/read", b"read bytes")).unwrap();
        let before = block_on(metadata.load()).unwrap();

        let file = block_on(filesystem.open("/read", "r", 0)).unwrap();
        let before_stat = block_on(file.stat()).unwrap();
        let mut buffer = [0_u8; 16];
        assert_eq!(block_on(file.read(&mut buffer, Some(0))).unwrap(), 10);
        let visible = block_on(file.stat()).unwrap();
        assert!(visible.atime_ms >= before_stat.atime_ms);
        assert_eq!(block_on(metadata.load()).unwrap().revision, before.revision);

        let mut eof = [0_u8; 1];
        assert_eq!(block_on(file.read(&mut eof, Some(10))).unwrap(), 0);
        assert_eq!(block_on(metadata.load()).unwrap().revision, before.revision);

        block_on(file.sync()).unwrap();
        let synced = block_on(metadata.load()).unwrap();
        assert_eq!(synced.revision, before.revision + 1);
        let persisted_atime = synced
            .namespace
            .as_ref()
            .unwrap()
            .nodes
            .values()
            .find(|node| matches!(node.data, NodeData::File(_)))
            .unwrap()
            .stats
            .atime_ms;
        assert_eq!(persisted_atime, visible.atime_ms);
        block_on(file.close()).unwrap();
        block_on(filesystem.shutdown()).unwrap();
    }

    #[test]
    fn block_flush_failure_does_not_publish_metadata_and_retry_is_possible() {
        let metadata = MemoryMetadataStore::new();
        let blocks = FaultBlockStore::new();
        let filesystem = block_on(ChunkedFs::open(
            metadata.clone(),
            blocks.clone(),
            options("fault"),
        ))
        .unwrap();
        let file = block_on(filesystem.open("/file", "w", 0o600)).unwrap();
        blocks.fail_flush.store(true, Ordering::SeqCst);
        let before = block_on(metadata.load()).unwrap().revision;
        assert_eq!(
            block_on(file.write(b"data", Some(0))).unwrap_err().code,
            ErrorCode::Eio
        );
        assert_eq!(block_on(metadata.load()).unwrap().revision, before);
        blocks.fail_flush.store(false, Ordering::SeqCst);
        assert_eq!(block_on(file.write(b"data", Some(0))).unwrap(), 4);
        block_on(file.close()).unwrap();
    }

    #[test]
    fn block_put_failure_does_not_acknowledge_or_publish_a_partial_write() {
        let metadata = MemoryMetadataStore::new();
        let blocks = FaultBlockStore::new();
        let filesystem = block_on(ChunkedFs::open(
            metadata.clone(),
            blocks.clone(),
            options("put-fault"),
        ))
        .unwrap();
        let invalid = block_on(filesystem.reconcile_blocks(Duration::ZERO)).unwrap_err();
        assert_eq!(invalid.code, ErrorCode::Einval);
        assert!(blocks.reconciled.lock().unwrap().is_none());

        let file = block_on(filesystem.open("/file", "w+", 0o600)).unwrap();
        let before = block_on(metadata.load()).unwrap().revision;

        blocks.puts_before_failure.store(0, Ordering::SeqCst);
        let error = block_on(file.write(b"data", Some(0))).unwrap_err();
        assert_eq!(error.code, ErrorCode::Eio);
        assert_eq!(block_on(metadata.load()).unwrap().revision, before);
        assert_eq!(block_on(file.stat()).unwrap().size, 0);

        blocks
            .puts_before_failure
            .store(usize::MAX, Ordering::SeqCst);
        assert_eq!(block_on(file.write(b"data", Some(0))).unwrap(), 4);

        // Fail in the second batch, after the first 64 puts succeeded.
        let before = block_on(metadata.load()).unwrap().revision;
        let replacement = vec![42; (MAX_WRITE_PUTS + 1) * 4];
        blocks
            .puts_before_failure
            .store(MAX_WRITE_PUTS, Ordering::SeqCst);
        let error = block_on(file.write(&replacement, Some(0))).unwrap_err();
        assert_eq!(error.code, ErrorCode::Eio);
        assert_eq!(block_on(metadata.load()).unwrap().revision, before);
        assert_eq!(block_on(file.stat()).unwrap().size, 4);
        let mut retained = [0; 4];
        assert_eq!(block_on(file.read(&mut retained, Some(0))).unwrap(), 4);
        assert_eq!(&retained, b"data");

        blocks
            .puts_before_failure
            .store(usize::MAX, Ordering::SeqCst);
        assert_eq!(
            block_on(file.write(&replacement, Some(0))).unwrap(),
            replacement.len()
        );
        block_on(file.close()).unwrap();
        block_on(filesystem.shutdown()).unwrap();
    }

    /// A block store whose reconciliation deletes every block outside the
    /// live set at once, however new: the strictest reclamation a provider
    /// with a grace period could perform once the period has passed.
    #[derive(Clone, Default)]
    struct ReclaimingBlockStore {
        inner: MemoryBlockStore,
        stored: Arc<Mutex<BTreeSet<mount_rs_core::storage::BlockId>>>,
        fail_put: Arc<AtomicBool>,
    }

    impl ReclaimingBlockStore {
        fn stored(&self) -> usize {
            self.stored.lock().unwrap().len()
        }
    }

    #[async_trait]
    impl BlockStore for ReclaimingBlockStore {
        fn durable(&self) -> bool {
            false
        }

        async fn put(&self, bytes: &[u8]) -> Result<mount_rs_core::storage::BlockId> {
            if self.fail_put.load(Ordering::SeqCst) {
                return Err(FsError::new(ErrorCode::Eio).with_message("injected block put failure"));
            }
            let id = self.inner.put(bytes).await?;
            self.stored.lock().unwrap().insert(id.clone());
            Ok(id)
        }

        async fn get(&self, id: &mount_rs_core::storage::BlockId) -> Result<Vec<u8>> {
            self.inner.get(id).await
        }

        async fn flush(&self) -> Result<()> {
            self.inner.flush().await
        }

        async fn delete(&self, id: &mount_rs_core::storage::BlockId) -> Result<()> {
            self.stored.lock().unwrap().remove(id);
            self.inner.delete(id).await
        }

        async fn reconcile(
            &self,
            live: &BTreeSet<mount_rs_core::storage::BlockId>,
            _grace: Duration,
        ) -> Result<mount_rs_core::storage::BlockReconcileReport> {
            let stored = self.stored.lock().unwrap().clone();
            let mut report = mount_rs_core::storage::BlockReconcileReport::default();
            for id in stored {
                report.scanned += 1;
                if live.contains(&id) {
                    report.protected += 1;
                } else {
                    self.delete(&id).await?;
                    report.deleted += 1;
                }
            }
            Ok(report)
        }
    }

    fn read_whole<M, B>(fs: &ChunkedFs<M, B>, path: &str) -> Vec<u8>
    where
        M: MetadataStore + 'static,
        B: BlockStore + 'static,
    {
        block_on(async {
            let file = fs.open(path, "r", 0).await.unwrap();
            let mut out = Vec::new();
            let mut buffer = [0_u8; 64];
            loop {
                let count = file
                    .read(&mut buffer, Some(out.len() as u64))
                    .await
                    .unwrap();
                if count == 0 {
                    break;
                }
                out.extend_from_slice(&buffer[..count]);
            }
            file.close().await.unwrap();
            out
        })
    }

    /// The blocks a file of `content` needs with the 4-byte test chunks.
    fn needed_blocks(content: &[u8]) -> usize {
        content
            .chunks(4)
            .filter(|chunk| chunk.iter().any(|byte| *byte != 0))
            .collect::<BTreeSet<_>>()
            .len()
    }

    fn reclaim<M, B>(fs: &ChunkedFs<M, B>)
    where
        M: MetadataStore + 'static,
        B: BlockStore + 'static,
    {
        block_on(fs.reconcile_blocks(Duration::from_secs(60))).unwrap();
    }

    #[test]
    fn reconciliation_keeps_each_download_version_until_its_last_close_or_drop() {
        let blocks = ReclaimingBlockStore::default();
        let fs = block_on(ChunkedFs::open(
            MemoryMetadataStore::new(),
            blocks.clone(),
            options("download-roots"),
        ))
        .unwrap();
        block_on(fs.write_file("/doc", b"original")).unwrap();
        let a = block_on(fs.open("/doc", "r", 0)).unwrap();
        let b = block_on(fs.open("/doc", "r", 0)).unwrap();
        for handle in [&a, &b] {
            block_on(handle.pin_read_version()).unwrap().unwrap();
        }
        let layout = Arc::downgrade(&fs.inner.state.downloads.lock_recovered()[&a.fd().unwrap()]);
        let mut data = [0; 4];
        assert_eq!(block_on(a.read(&mut data, None)).unwrap(), 4);
        assert_eq!(&data, b"orig");
        block_on(fs.write_file("/doc", b"middle")).unwrap();
        let middle = block_on(fs.open("/doc", "r", 0)).unwrap();
        block_on(middle.pin_read_version()).unwrap().unwrap();
        block_on(fs.write_file("/doc", b"last")).unwrap();
        reclaim(&fs);
        assert_eq!(blocks.stored(), 5, "two old versions plus the new file");
        assert_eq!(block_on(a.read(&mut data, None)).unwrap(), 4);
        assert_eq!(&data, b"inal");
        block_on(a.close()).unwrap();
        assert!(
            layout.upgrade().is_none(),
            "closed handle still owns its layout"
        );
        reclaim(&fs);
        assert_eq!(blocks.stored(), 5, "second reader still holds the original");
        block_on(b.close()).unwrap();
        reclaim(&fs);
        assert_eq!(blocks.stored(), 3, "close releases the version before drop");
        assert_eq!(block_on(middle.read(&mut data, None)).unwrap(), 4);
        assert_eq!(&data, b"midd");
        drop(middle);
        reclaim(&fs);
        assert_eq!(blocks.stored(), 1);
        assert!(!fs.lock_state().unwrap().any_open());
        assert!(fs.inner.state.downloads.lock_recovered().is_empty());
        assert_eq!(read_whole(&fs, "/doc"), b"last");
        block_on(fs.shutdown()).unwrap();
    }

    #[test]
    fn download_keeps_the_access_time_selected_with_its_metadata() {
        let fs = block_on(ChunkedFs::open(
            MemoryMetadataStore::new(),
            MemoryBlockStore::new(),
            options("download-times"),
        ))
        .unwrap();
        block_on(fs.write_file("/doc", b"old")).unwrap();
        let handle = block_on(fs.open("/doc", "r", 0)).unwrap();
        let first = block_on(handle.pin_read_version()).unwrap().unwrap();
        block_on(fs.write_file("/doc", b"new")).unwrap();
        let later = first.atime_ms + 123_456;
        assert!(fs.inner.state.atimes.record(first.ino, later));
        assert_eq!(block_on(fs.stat("/doc")).unwrap().atime_ms, later);
        assert_eq!(block_on(handle.stat()).unwrap(), first);
        assert_eq!(block_on(handle.pin_read_version()).unwrap().unwrap(), first);
        block_on(handle.close()).unwrap();
        block_on(fs.shutdown()).unwrap();
    }

    #[test]
    fn download_descriptor_exhaustion_precedes_any_create_or_truncate() {
        let fs = block_on(ChunkedFs::open(
            MemoryMetadataStore::new(),
            MemoryBlockStore::new(),
            options("download-write-fds"),
        ))
        .unwrap();
        block_on(fs.write_file("/doc", b"old")).unwrap();
        let before = block_on(fs.stat("/doc")).unwrap();
        fs.inner.state.next_fd.0.store(u64::MAX, Ordering::Relaxed);
        for path in ["/doc", "/new"] {
            let err = block_on(fs.open(path, "w", 0o644))
                .err()
                .expect("exhausted");
            assert_eq!(err.code, ErrorCode::Emfile);
            assert_eq!(block_on(fs.stat("/doc")).unwrap(), before);
            assert_eq!(
                block_on(fs.stat("/new")).unwrap_err().code,
                ErrorCode::Enoent
            );
        }
        assert!(!fs.lock_state().unwrap().any_open());
        block_on(fs.shutdown()).unwrap();
    }

    #[test]
    fn download_descriptor_exhaustion_cannot_wrap_or_leak_a_reference() {
        let fs = block_on(ChunkedFs::open(
            MemoryMetadataStore::new(),
            MemoryBlockStore::new(),
            options("download-fds"),
        ))
        .unwrap();
        block_on(fs.write_file("/doc", b"old")).unwrap();
        fs.inner.state.next_fd.0.store(u64::MAX, Ordering::Relaxed);
        for _ in 0..2 {
            let error = block_on(fs.open("/doc", "r", 0)).err().expect("exhausted");
            assert_eq!(error.code, ErrorCode::Emfile);
            assert!(!fs.lock_state().unwrap().any_open());
        }
        block_on(fs.shutdown()).unwrap();
    }

    #[test]
    fn streamed_scratch_only_grows_for_partial_chunks_and_is_reused() {
        // Crossing the boundary of a non-power-of-two chunk must cap growth.
        let size = 60 * 1024 + 1;
        let opts = ChunkedOptions::fixed("stream-scratch", size).unwrap();
        let chunker = opts.chunker.config();
        let fs = block_on(ChunkedFs::open(
            MemoryMetadataStore::new(),
            MemoryBlockStore::new(),
            opts,
        ))
        .unwrap();
        let mut write = Box::new(ChunkedStreamedWrite::new(
            &fs,
            "/aligned".into(),
            chunker,
            size,
        ));
        assert_eq!(write.carry.capacity(), 0);
        let first = vec![13; size];
        block_on(write.write(&first)).unwrap();
        block_on(write.write(&[])).unwrap();
        assert_eq!(write.carry.capacity(), 0);
        block_on(write.write(&[8; 17])).unwrap();
        assert_eq!(write.carry.len(), 17);
        assert!(write.carry.capacity() < size);
        block_on(write.write(&first[17..])).unwrap();
        assert!(write.carry.is_empty());
        assert_eq!(write.carry.capacity(), size);
        let allocation = write.carry.as_ptr();
        block_on(write.write(&[9; 11])).unwrap();
        assert_eq!(write.carry.as_ptr(), allocation);
        assert_eq!(block_on(write.commit()).unwrap(), (size * 2 + 11) as u64);
        let mut expected = first.clone();
        expected.extend([8; 17]);
        expected.extend_from_slice(&first[17..]);
        expected.extend([9; 11]);
        assert_eq!(read_whole(&fs, "/aligned"), expected);
        block_on(fs.shutdown()).unwrap();
    }

    #[test]
    fn the_upload_keeps_the_first_allocated_extent_list() {
        let blocks = MemoryBlockStore::new();
        let uploads = StreamedWrites::default();
        let id = uploads.register();
        let first = block_on(store_chunks(&blocks, "/move", 0, 4, b"abcdefgh".chunks(4))).unwrap();
        let allocation = first.as_ptr();
        uploads.extend(id, Vec::new());
        uploads.extend(id, first);
        uploads.extend(id, Vec::new());
        let mut live = BTreeSet::new();
        uploads.collect_roots(&mut live);
        assert_eq!(live.len(), 2);
        let mut kept = uploads.take(id);
        assert_eq!(kept.as_ptr(), allocation);
        append_extents(
            &mut kept,
            block_on(store_chunks(&blocks, "/move", 8, 4, b"ij".chunks(4))).unwrap(),
        );
        assert_eq!(
            kept.iter()
                .map(|e| (e.file_offset, e.length))
                .collect::<Vec<_>>(),
            [(0, 4), (4, 4), (8, 2)]
        );
    }

    #[test]
    fn a_streamed_write_publishes_the_whole_file_once() {
        let metadata = MemoryMetadataStore::new();
        let blocks = ReclaimingBlockStore::default();
        let fs = block_on(ChunkedFs::open(
            metadata.clone(),
            blocks.clone(),
            options("stream-once"),
        ))
        .unwrap();
        block_on(fs.write_file("/doc", b"original")).unwrap();
        let before = block_on(metadata.load()).unwrap().revision;

        let mut write = block_on(fs.begin_file_write("/doc")).unwrap().unwrap();
        // Pieces that split chunks, an empty piece and two all-zero chunks.
        let pieces: [&[u8]; 5] = [b"abc", b"defgh", b"", &[0; 8], b"ijklmnopq"];
        let mut expected = Vec::new();
        for piece in pieces {
            block_on(write.write(piece)).unwrap();
            expected.extend_from_slice(piece);
            assert_eq!(read_whole(&fs, "/doc"), b"original");
            assert_eq!(block_on(metadata.load()).unwrap().revision, before);
        }
        assert_eq!(block_on(write.commit()).unwrap(), expected.len() as u64);
        assert_eq!(block_on(metadata.load()).unwrap().revision, before + 1);
        assert_eq!(read_whole(&fs, "/doc"), expected);
        assert_eq!(
            block_on(fs.stat("/doc")).unwrap().size,
            expected.len() as u64
        );

        // The zero chunks are holes and the old content's blocks are gone.
        reclaim(&fs);
        assert_eq!(blocks.stored(), needed_blocks(&expected));

        // An empty upload creates an empty file.
        let write = block_on(fs.begin_file_write("/empty")).unwrap().unwrap();
        assert_eq!(block_on(write.commit()).unwrap(), 0);
        assert_eq!(read_whole(&fs, "/empty"), b"");
        block_on(fs.shutdown()).unwrap();
    }

    #[test]
    fn sparse_streamed_write_preserves_unaligned_edges_of_a_large_hole() {
        let blocks = ReclaimingBlockStore::default();
        let fs = block_on(ChunkedFs::open(
            MemoryMetadataStore::new(),
            blocks.clone(),
            options("stream-sparse"),
        ))
        .unwrap();
        let tail = (10u64 << 40) - 3;
        let mut write = block_on(fs.begin_file_write("/image")).unwrap().unwrap();
        block_on(write.write(b"abc")).unwrap();
        block_on(write.write_hole(2)).unwrap();
        block_on(write.write(b"d")).unwrap();
        block_on(write.write_hole(tail - 6)).unwrap();
        block_on(write.write(b"xyz")).unwrap();
        block_on(write.write_hole(5)).unwrap();
        let size = block_on(write.commit()).unwrap();
        assert_eq!(size, tail + 8);

        let image = block_on(fs.open("/image", "r", 0)).unwrap();
        let mut start = [0xff; 8];
        assert_eq!(block_on(image.read(&mut start, Some(0))).unwrap(), 8);
        assert_eq!(&start, b"abc\0\0d\0\0");
        let mut middle = [0xff; 16];
        assert_eq!(
            block_on(image.read(&mut middle, Some(tail / 2))).unwrap(),
            16
        );
        assert_eq!(middle, [0; 16]);
        let mut end = [0xff; 12];
        assert_eq!(block_on(image.read(&mut end, Some(tail - 4))).unwrap(), 12);
        assert_eq!(&end, b"\0\0\0\0xyz\0\0\0\0\0");
        block_on(image.close()).unwrap();
        assert!(blocks.stored() <= 3);
        block_on(fs.shutdown()).unwrap();
    }

    #[test]
    fn abandoned_or_failed_streamed_writes_leave_the_target_and_no_blocks() {
        let metadata = MemoryMetadataStore::new();
        let blocks = ReclaimingBlockStore::default();
        let fs = block_on(ChunkedFs::open(
            metadata.clone(),
            blocks.clone(),
            options("stream-abandon"),
        ))
        .unwrap();
        block_on(fs.write_file("/doc", b"original")).unwrap();
        let before = block_on(metadata.load()).unwrap().revision;

        // Abandoned part-way.
        let mut write = block_on(fs.begin_file_write("/doc")).unwrap().unwrap();
        block_on(write.write(b"0123456789abcdef")).unwrap();
        drop(write);
        assert_eq!(read_whole(&fs, "/doc"), b"original");
        reclaim(&fs);
        assert_eq!(blocks.stored(), needed_blocks(b"original"));

        // A failed piece leaves the write unusable.
        let mut write = block_on(fs.begin_file_write("/doc")).unwrap().unwrap();
        block_on(write.write(b"ABCDEFGH")).unwrap();
        blocks.fail_put.store(true, Ordering::SeqCst);
        assert_eq!(
            block_on(write.write(b"IJKLMNOP")).unwrap_err().code,
            ErrorCode::Eio
        );
        blocks.fail_put.store(false, Ordering::SeqCst);
        assert_eq!(
            block_on(write.write(b"QRST")).unwrap_err().code,
            ErrorCode::Eio
        );
        assert_eq!(block_on(write.commit()).unwrap_err().code, ErrorCode::Eio);
        assert_eq!(read_whole(&fs, "/doc"), b"original");
        assert_eq!(block_on(metadata.load()).unwrap().revision, before);
        reclaim(&fs);
        assert_eq!(blocks.stored(), needed_blocks(b"original"));

        // Targets that can never be written fail before any body is stored.
        block_on(fs.mkdir("/dir", MkdirOptions::default())).unwrap();
        assert_eq!(
            block_on(fs.begin_file_write("/dir")).err().unwrap().code,
            ErrorCode::Eisdir
        );
        assert_eq!(
            block_on(fs.begin_file_write("/missing/doc"))
                .err()
                .unwrap()
                .code,
            ErrorCode::Enoent
        );
        block_on(fs.shutdown()).unwrap();
    }

    #[test]
    fn reconciliation_during_a_streamed_write_keeps_its_blocks() {
        let blocks = ReclaimingBlockStore::default();
        let fs = block_on(ChunkedFs::open(
            MemoryMetadataStore::new(),
            blocks.clone(),
            options("stream-reconcile"),
        ))
        .unwrap();
        // An unreferenced block the upload will store again: its put finds
        // the block already present, and only the pin keeps it.
        block_on(fs.write_file("/old", b"XXXX")).unwrap();
        block_on(fs.unlink("/old")).unwrap();

        let mut write = block_on(fs.begin_file_write("/new")).unwrap().unwrap();
        block_on(write.write(b"XXXXAAAABB")).unwrap();
        // Reconciliation runs between pieces: the upload holds no lock then.
        reclaim(&fs);
        assert_eq!(blocks.stored(), 2);
        block_on(write.write(b"BBCCCCD")).unwrap();
        reclaim(&fs);
        assert_eq!(blocks.stored(), 4);
        // A syncfs between pieces does not wait for the upload either.
        block_on(fs.syncfs()).unwrap();
        // Commit stores the short final chunk.
        assert_eq!(block_on(write.commit()).unwrap(), 17);
        reclaim(&fs);
        assert_eq!(read_whole(&fs, "/new"), b"XXXXAAAABBBBCCCCD");
        assert_eq!(blocks.stored(), 5);
        block_on(fs.shutdown()).unwrap();
    }

    #[test]
    fn page_scans_share_the_namespace_but_include_selected_inode_changes() {
        let fs = block_on(ChunkedFs::open(
            MemoryMetadataStore::new(),
            MemoryBlockStore::new(),
            options("scan-overlay"),
        ))
        .unwrap();
        block_on(fs.write_file("/file", b"old")).unwrap();
        let old = fs.read_view().unwrap();
        let stats = block_on(fs.stat("/file")).unwrap();
        block_on(fs.write_file("/file", b"new")).unwrap();
        assert_eq!(block_on(fs.stat("/file")).unwrap().ino, stats.ino);
        {
            let _lifecycle = block_on(fs.inner.lifecycle.write());
            let _gate = block_on(fs.inner.gate.lock());
            let later = stats.atime_ms + 123_456;
            assert!(fs.inner.state.atimes.record(stats.ino, later));
            let (shared, revision) = fs.locked_read_view().unwrap();
            {
                let state = fs.lock_state().unwrap();
                assert!(Arc::ptr_eq(&state.namespace, &shared));
                assert_eq!(state.revision, revision);
            }
            let mut current = BTreeSet::new();
            collect_block_roots(&shared, &mut current);
            assert_eq!(fs.block_roots().unwrap(), (revision, current.clone()));
            let mut selected = BTreeSet::new();
            collect_block_roots(&old, &mut selected);
            assert_eq!(selected.len(), 1);
            assert_ne!(current, selected);
            let overlay = old.nodes.snapshot_node(&stats.ino).unwrap();
            fs.lock_state()
                .unwrap()
                .selected_inodes
                .insert(stats.ino, overlay);
            assert_eq!(fs.block_roots().unwrap(), (revision, selected));
            let (view, _) = fs.locked_read_view().unwrap();
            assert!(std::ptr::eq(
                &view.nodes[&stats.ino],
                &old.nodes[&stats.ino]
            ));
            let (next, _, _) = fs.batch_snapshot().unwrap();
            assert!(std::ptr::eq(
                &next.nodes[&stats.ino],
                &old.nodes[&stats.ino]
            ));
            fs.lock_state().unwrap().selected_inodes.clear();
            assert_eq!(fs.inner.state.atimes.get(stats.ino), Some(later));
        }
        assert_eq!(read_whole(&fs, "/file"), b"new");
        block_on(fs.shutdown()).unwrap();
    }

    #[test]
    fn reconciliation_protects_committed_and_open_unlinked_block_roots() {
        let metadata = MemoryMetadataStore::new();
        let blocks = FaultBlockStore::new();
        let filesystem = block_on(ChunkedFs::open(
            metadata,
            blocks.clone(),
            options("reconcile-roots"),
        ))
        .unwrap();
        let file = block_on(filesystem.open("/file", "w+", 0o600)).unwrap();
        block_on(file.write(b"data", Some(0))).unwrap();
        block_on(filesystem.unlink("/file")).unwrap();

        let report = block_on(filesystem.reconcile_blocks(Duration::from_secs(60))).unwrap();
        assert_eq!(report.scanned, 1);
        assert_eq!(report.protected, 1);
        let roots = blocks.reconciled.lock().unwrap().clone().unwrap();
        assert_eq!(roots.len(), 1);

        block_on(file.close()).unwrap();
        block_on(filesystem.shutdown()).unwrap();
    }

    #[test]
    fn metadata_publish_failure_leaves_blocks_unreferenced_and_fails_closed() {
        let metadata = TestMetadataStore {
            fault_code: ErrorCode::Eio,
            inner: MemoryMetadataStore::new(),
            loaded: None,
            fail_publish: Arc::new(AtomicBool::new(false)),
            fail_flush: Arc::new(AtomicBool::new(false)),
            publish_includes_flush_barrier: false,
        };
        let filesystem = block_on(ChunkedFs::open(
            metadata.clone(),
            MemoryBlockStore::new(),
            options("publish-fault"),
        ))
        .unwrap();
        let file = block_on(filesystem.open("/file", "w+", 0o600)).unwrap();
        let before = block_on(metadata.inner.load()).unwrap().revision;
        metadata.fail_publish.store(true, Ordering::SeqCst);

        let error = block_on(file.write(b"data", Some(0))).unwrap_err();
        assert_eq!(error.code, ErrorCode::Eio);
        assert!(filesystem.failed());
        let loaded = block_on(metadata.inner.load()).unwrap();
        assert_eq!(loaded.revision, before);
        let inode = loaded
            .namespace
            .as_ref()
            .unwrap()
            .nodes
            .values()
            .find(|node| node.stats.ino != 1)
            .unwrap();
        assert_eq!(inode.stats.size, 0);
        block_on(filesystem.shutdown()).unwrap();
    }

    #[test]
    fn failed_shutdown_releases_lease_when_pending_atime_cannot_publish() {
        let metadata = TestMetadataStore {
            fault_code: ErrorCode::Eio,
            inner: MemoryMetadataStore::new(),
            loaded: None,
            fail_publish: Arc::new(AtomicBool::new(false)),
            fail_flush: Arc::new(AtomicBool::new(false)),
            publish_includes_flush_barrier: false,
        };
        let blocks = MemoryBlockStore::new();
        let filesystem = block_on(ChunkedFs::open(
            metadata.clone(),
            blocks.clone(),
            options("failed-shutdown-atime"),
        ))
        .unwrap();
        let driver: &dyn FsDriver = &filesystem;
        block_on(driver.write_file("/file", b"baseline")).unwrap();
        let file = block_on(filesystem.open("/file", "r+", 0)).unwrap();
        let mut buffer = [0_u8; 8];
        assert_eq!(block_on(file.read(&mut buffer, Some(0))).unwrap(), 8);

        metadata.fail_publish.store(true, Ordering::SeqCst);
        assert_eq!(
            block_on(file.write(b"attempted", Some(0)))
                .unwrap_err()
                .code,
            ErrorCode::Eio
        );
        assert!(filesystem.failed());
        metadata.fail_publish.store(false, Ordering::SeqCst);
        block_on(file.close()).unwrap();
        block_on(filesystem.shutdown())
            .expect("a failed filesystem must release its lease during shutdown");

        let reopened = block_on(ChunkedFs::open(
            metadata,
            blocks,
            options("failed-shutdown-atime-reopen"),
        ))
        .expect("shutdown must release the failed instance lease");
        block_on(reopened.shutdown()).unwrap();
    }

    #[test]
    fn metadata_flush_failure_reports_uncertain_commit_and_fails_closed() {
        let metadata = TestMetadataStore {
            fault_code: ErrorCode::Eio,
            inner: MemoryMetadataStore::new(),
            loaded: None,
            fail_publish: Arc::new(AtomicBool::new(false)),
            fail_flush: Arc::new(AtomicBool::new(false)),
            publish_includes_flush_barrier: false,
        };
        let filesystem = block_on(ChunkedFs::open(
            metadata.clone(),
            MemoryBlockStore::new(),
            options("metadata-flush-fault"),
        ))
        .unwrap();
        let file = block_on(filesystem.open("/file", "w+", 0o600)).unwrap();
        let before = block_on(metadata.inner.load()).unwrap().revision;
        metadata.fail_flush.store(true, Ordering::SeqCst);

        let error = block_on(file.write(b"data", Some(0))).unwrap_err();
        assert_eq!(error.code, ErrorCode::Eio);
        assert!(filesystem.failed());
        let loaded = block_on(metadata.inner.load()).unwrap();
        assert_eq!(loaded.revision, before + 1);
        let inode = loaded
            .namespace
            .as_ref()
            .unwrap()
            .nodes
            .values()
            .find(|node| node.stats.ino != 1)
            .unwrap();
        assert_eq!(inode.stats.size, 4);
        loaded.validate().unwrap();
        block_on(filesystem.shutdown()).unwrap();
    }

    #[test]
    fn put_barrier_skips_only_implicit_block_flushes() {
        for included in [false, true] {
            let metadata = MemoryMetadataStore::new();
            let mut blocks = FaultBlockStore::new();
            blocks.put_includes_flush_barrier = included;
            let filesystem = block_on(ChunkedFs::open(
                metadata.clone(),
                blocks.clone(),
                options("put-barrier").with_atime_policy(AtimePolicy::NoAtime),
            ))
            .unwrap();
            let before = block_on(metadata.load()).unwrap().revision;
            blocks.fail_flush.store(true, Ordering::SeqCst);
            let written = block_on(filesystem.write_file("/file", b"data"));
            if included {
                written.unwrap();
                let file = block_on(filesystem.open("/file", "r", 0)).unwrap();
                let mut data = [0; 4];
                assert_eq!(block_on(file.read(&mut data, Some(0))).unwrap(), data.len());
                assert_eq!(&data, b"data");
                block_on(file.close()).unwrap();
            } else {
                assert_eq!(written.unwrap_err().code, ErrorCode::Eio);
            }
            assert_eq!(
                block_on(metadata.load()).unwrap().revision,
                before + u64::from(included)
            );
            assert_eq!(
                block_on(filesystem.syncfs()).unwrap_err().code,
                ErrorCode::Eio
            );
            blocks.fail_flush.store(false, Ordering::SeqCst);
            let _ = block_on(filesystem.shutdown());
        }
    }

    #[test]
    fn open_sets_the_owner_in_the_creation_revision_only() {
        block_on(async {
            let metadata = MemoryMetadataStore::new();
            let fs = ChunkedFs::open(
                metadata.clone(),
                MemoryBlockStore::new(),
                options("create-owner").with_atime_policy(AtimePolicy::NoAtime),
            )
            .await
            .unwrap();
            let before = metadata.load().await.unwrap().revision;
            let path = "/new";
            let flags = OpenFlags::parse("wx+", path).unwrap();
            let file = fs
                .try_open_with_create_owner(path, flags, 0o600, 31, 42)
                .await
                .unwrap()
                .unwrap();
            let first = metadata.load().await.unwrap();
            assert_eq!(first.revision, before + 1);
            let stat = file.stat().await.unwrap();
            assert_eq!((stat.uid, stat.gid), (31, 42));
            let ns = first.namespace.unwrap();
            let persisted = &ns.nodes.get(&stat.ino).unwrap().stats;
            assert_eq!((persisted.uid, persisted.gid), (31, 42));
            assert_eq!(file.write(b"data", Some(0)).await.unwrap(), 4);
            file.close().await.unwrap();

            let current = metadata.load().await.unwrap().revision;
            let err = fs
                .try_open_with_create_owner(path, flags, 0o777, 51, 62)
                .await
                .err()
                .unwrap();
            assert_eq!(err.code, ErrorCode::Eexist);
            assert!(
                fs.try_open_with_create_owner(path, OpenFlags::READ_ONLY, 0, 51, 62)
                    .await
                    .unwrap()
                    .is_none()
            );
            let append = OpenFlags::parse("a", path).unwrap();
            let handle = fs
                .try_open_with_create_owner(path, append, 0o777, 51, 62)
                .await
                .unwrap()
                .unwrap();
            handle.close().await.unwrap();
            assert_eq!(metadata.load().await.unwrap().revision, current);
            assert_eq!(fs.read_file(path).await.unwrap(), b"data");
            let truncate = OpenFlags::parse("w", path).unwrap();
            let handle = fs
                .try_open_with_create_owner(path, truncate, 0o777, 51, 62)
                .await
                .unwrap()
                .unwrap();
            let reopened = handle.stat().await.unwrap();
            assert_eq!((reopened.uid, reopened.gid, reopened.size), (31, 42, 0));
            handle.close().await.unwrap();
            assert_eq!(metadata.load().await.unwrap().revision, current + 1);

            let other = fs
                .try_open_with_create_owner("/other", flags, 0o600, u32::MAX, 77)
                .await
                .unwrap()
                .unwrap();
            let stat = other.stat().await.unwrap();
            assert_eq!((stat.uid, stat.gid), (ns.default_uid, 77));
            other.close().await.unwrap();
            fs.shutdown().await.unwrap();
        });
    }

    #[test]
    fn buffered_exclusive_create_assigns_owner_before_publication() {
        block_on(async {
            let metadata = MemoryMetadataStore::new();
            let fs = ChunkedFs::open(
                metadata.clone(),
                MemoryBlockStore::new(),
                options("buffered-create-owner").with_writeback(true),
            )
            .await
            .unwrap();
            let before = metadata.load().await.unwrap().revision;
            let flags = OpenFlags::parse("wx+", "/new").unwrap();
            let handle = fs
                .try_open_with_create_owner("/new", flags, 0o600, 31, 42)
                .await
                .unwrap()
                .unwrap();
            let stat = handle.stat().await.unwrap();
            assert_eq!((stat.uid, stat.gid), (31, 42));
            assert_eq!(metadata.load().await.unwrap().revision, before);
            handle.sync().await.unwrap();
            let published = metadata.load().await.unwrap();
            assert_eq!(published.revision, before + 1);
            let namespace = published.namespace.unwrap();
            let persisted = &namespace.nodes.get(&stat.ino).unwrap().stats;
            assert_eq!((persisted.uid, persisted.gid), (31, 42));
            handle.close().await.unwrap();
            fs.shutdown().await.unwrap();
        });
    }

    #[test]
    fn exclusive_create_batch_publishes_once_and_keeps_individual_errors() {
        block_on(async {
            let metadata = MemoryMetadataStore::new();
            let fs = ChunkedFs::open(
                metadata.clone(),
                MemoryBlockStore::new(),
                options("buffered-create-batch")
                    .with_writeback(true)
                    .with_atime_policy(AtimePolicy::NoAtime),
            )
            .await
            .unwrap();
            fs.mkdir("/dir", MkdirOptions::default()).await.unwrap();
            fs.write_file("/dir/existing", b"keep").await.unwrap();
            let original = fs.lstat("/dir/existing").await.unwrap();
            let (_, generation) = fs.snapshot().unwrap();
            let persisted = metadata.load().await.unwrap().revision;
            let request = |path: &str| CreateEntryRequest {
                path: path.to_owned(),
                flags: OpenFlags::parse("wx+", path).unwrap(),
                mode: 0o640,
                uid: 23,
                gid: 42,
            };
            let batch = fs
                .try_create_entries(&[
                    request("/dir/first"),
                    request("/dir/existing"),
                    request("/missing/leaf"),
                    request("/dir/last"),
                ])
                .await
                .unwrap()
                .unwrap();
            assert_eq!(fs.snapshot().unwrap().1, generation + 1);
            assert_eq!(metadata.load().await.unwrap().revision, persisted);
            assert_eq!(
                batch.parents,
                BTreeMap::from([("/dir".into(), fs.lstat("/dir").await.unwrap())])
            );
            for (index, path) in [(0, "/dir/first"), (3, "/dir/last")] {
                let (handle, stats) = batch.entries[index]
                    .as_ref()
                    .ok()
                    .and_then(Option::as_ref)
                    .unwrap();
                assert_eq!(*stats, fs.lstat(path).await.unwrap());
                assert_eq!(*stats, handle.stat().await.unwrap());
                assert_eq!((stats.uid, stats.gid, stats.mode & 0o777), (23, 42, 0o640));
                assert_eq!(
                    handle.write(path.as_bytes(), Some(0)).await.unwrap(),
                    path.len()
                );
            }
            assert_eq!(
                batch.entries[1].as_ref().err().unwrap().code,
                ErrorCode::Eexist
            );
            assert_eq!(
                batch.entries[2].as_ref().err().unwrap().code,
                ErrorCode::Enoent
            );
            assert_eq!(fs.lstat("/dir/existing").await.unwrap(), original);
            fs.syncfs().await.unwrap();
            assert_eq!(metadata.load().await.unwrap().revision, persisted + 1);
            for entry in batch
                .entries
                .into_iter()
                .filter_map(|result| result.ok().flatten())
            {
                entry.0.close().await.unwrap();
            }
            fs.shutdown().await.unwrap();
        });
    }

    #[test]
    fn handle_create_and_remove_use_the_put_barrier_but_handle_sync_still_flushes() {
        for included in [false, true] {
            let metadata = MemoryMetadataStore::new();
            let mut blocks = FaultBlockStore::new();
            blocks.put_includes_flush_barrier = included;
            let fs = block_on(ChunkedFs::open(
                metadata.clone(),
                blocks.clone(),
                options("open-barrier").with_atime_policy(AtimePolicy::NoAtime),
            ))
            .unwrap();
            let before = block_on(metadata.load()).unwrap().revision;
            blocks.fail_flush.store(true, Ordering::SeqCst);
            let created = block_on(fs.open("/file", "w+", 0o600));
            if included {
                let file = created.unwrap();
                assert_eq!(block_on(file.write(b"data", Some(0))).unwrap(), 4);
                assert_eq!(block_on(file.sync()).unwrap_err().code, ErrorCode::Eio);
                block_on(file.close()).unwrap();
                block_on(fs.unlink("/file")).unwrap();
                assert_eq!(
                    block_on(fs.stat("/file")).unwrap_err().code,
                    ErrorCode::Enoent
                );
            } else {
                assert_eq!(created.err().unwrap().code, ErrorCode::Eio);
                assert_eq!(block_on(metadata.load()).unwrap().revision, before);
            }
            blocks.fail_flush.store(false, Ordering::SeqCst);
            block_on(fs.shutdown()).unwrap();
        }
    }

    #[test]
    fn publish_barrier_capability_skips_redundant_flush_but_syncfs_still_checks_it() {
        let metadata = TestMetadataStore {
            fault_code: ErrorCode::Eio,
            inner: MemoryMetadataStore::new(),
            loaded: None,
            fail_publish: Arc::new(AtomicBool::new(false)),
            fail_flush: Arc::new(AtomicBool::new(false)),
            publish_includes_flush_barrier: true,
        };
        let filesystem = block_on(ChunkedFs::open(
            metadata.clone(),
            MemoryBlockStore::new(),
            options("publish-barrier-capability"),
        ))
        .unwrap();
        let before = block_on(metadata.inner.load()).unwrap().revision;
        metadata.fail_flush.store(true, Ordering::SeqCst);

        block_on(filesystem.write_file("/file", b"data")).unwrap();
        assert!(!filesystem.failed());
        assert_eq!(
            block_on(metadata.inner.load()).unwrap().revision,
            before + 1
        );

        let error = block_on(filesystem.syncfs()).unwrap_err();
        assert_eq!(error.code, ErrorCode::Eio);
        assert!(filesystem.failed());
        let _ = block_on(filesystem.shutdown());
    }

    #[test]
    fn fixed_size_rewrites_fetch_only_affected_chunks_and_bound_sparse_offsets() {
        let metadata = MemoryMetadataStore::new();
        let blocks = FaultBlockStore::new();
        let filesystem = block_on(ChunkedFs::open(
            metadata,
            blocks.clone(),
            options("bounded-io"),
        ))
        .unwrap();
        let file = block_on(filesystem.open("/file", "w+", 0o600)).unwrap();
        assert_eq!(block_on(file.write(b"aaaa", Some(0))).unwrap(), 4);
        assert_eq!(block_on(file.write(b"bbbb", Some(4))).unwrap(), 4);

        blocks.gets.store(0, Ordering::SeqCst);
        let mut one = [0_u8; 1];
        assert_eq!(block_on(file.read(&mut one, Some(0))).unwrap(), 1);
        assert_eq!(blocks.gets.load(Ordering::SeqCst), 1);

        blocks.gets.store(0, Ordering::SeqCst);
        assert_eq!(block_on(file.write(b"Z", Some(0))).unwrap(), 1);
        assert_eq!(
            blocks.gets.load(Ordering::SeqCst),
            1,
            "partial overwrite must fetch only its affected chunk"
        );
        blocks.gets.store(0, Ordering::SeqCst);
        let mut untouched = [0_u8; 4];
        assert_eq!(block_on(file.read(&mut untouched, Some(4))).unwrap(), 4);
        assert_eq!(&untouched, b"bbbb");
        assert_eq!(
            blocks.gets.load(Ordering::SeqCst),
            1,
            "the untouched chunk remains readable as a separate extent"
        );

        blocks.gets.store(0, Ordering::SeqCst);
        let sparse_offset = 1_u64 << 40;
        assert_eq!(block_on(file.write(b"x", Some(sparse_offset))).unwrap(), 1);
        assert_eq!(
            blocks.gets.load(Ordering::SeqCst),
            0,
            "a sparse write into an empty chunk must not scan the file"
        );
        assert_eq!(block_on(file.stat()).unwrap().size, sparse_offset + 1);
        block_on(file.close()).unwrap();
        block_on(filesystem.shutdown()).unwrap();
    }

    #[test]
    fn missing_referenced_block_fails_a_lazy_read() {
        let metadata = MemoryMetadataStore::new();
        let blocks = MemoryBlockStore::new();
        let filesystem = block_on(ChunkedFs::open(
            metadata.clone(),
            blocks.clone(),
            options("missing-block"),
        ))
        .unwrap();
        let file = block_on(filesystem.open("/file", "w+", 0o600)).unwrap();
        block_on(file.write(b"data", Some(0))).unwrap();

        let namespace = block_on(metadata.load()).unwrap().namespace.unwrap();
        let block = namespace
            .nodes
            .values()
            .find_map(|node| match &node.data {
                NodeData::File(layout) => layout.extents.first().map(|extent| extent.block.clone()),
                _ => None,
            })
            .expect("the write should publish one referenced block");
        block_on(blocks.delete(&block)).unwrap();

        let mut buffer = [0_u8; 4];
        let error = block_on(file.read(&mut buffer, Some(0))).unwrap_err();
        assert_eq!(error.code, ErrorCode::Enoent);
        assert_eq!(error.syscall.as_deref(), Some("read"));
        assert_eq!(error.path.as_deref(), Some("/file"));
        block_on(file.close()).unwrap();
        block_on(filesystem.shutdown()).unwrap();
    }

    #[test]
    fn open_releases_exact_latest_lease_on_validation_and_initial_flush_failures() {
        let invalid = TestMetadataStore {
            fault_code: ErrorCode::Eio,
            inner: MemoryMetadataStore::new(),
            loaded: Some(LoadedMetadata {
                revision: 0,
                namespace: Some(initial_namespace(&options("invalid-load")).unwrap()),
            }),
            fail_publish: Arc::new(AtomicBool::new(false)),
            fail_flush: Arc::new(AtomicBool::new(false)),
            publish_includes_flush_barrier: false,
        };
        let result = block_on(ChunkedFs::open(
            invalid.clone(),
            MemoryBlockStore::new(),
            options("invalid-load"),
        ));
        assert_eq!(
            result.err().expect("invalid metadata must fail").code,
            ErrorCode::Einval
        );
        let replacement = block_on(
            invalid
                .inner
                .acquire_writer("replacement", Duration::from_secs(10)),
        )
        .expect("validation failure must release the acquired lease");
        block_on(invalid.inner.release_writer(&replacement)).unwrap();

        let flush_failure = TestMetadataStore {
            fault_code: ErrorCode::Eio,
            inner: MemoryMetadataStore::new(),
            loaded: None,
            fail_publish: Arc::new(AtomicBool::new(false)),
            fail_flush: Arc::new(AtomicBool::new(true)),
            publish_includes_flush_barrier: false,
        };
        let result = block_on(ChunkedFs::open(
            flush_failure.clone(),
            MemoryBlockStore::new(),
            options("initial-flush"),
        ));
        assert_eq!(
            result.err().expect("initial metadata flush must fail").code,
            ErrorCode::Eio
        );
        let replacement = block_on(
            flush_failure
                .inner
                .acquire_writer("replacement", Duration::from_secs(10)),
        )
        .expect("initial flush failure must release the renewed lease");
        block_on(flush_failure.inner.release_writer(&replacement)).unwrap();
    }

    #[test]
    fn download_keeps_size_tag_and_cursor_across_replacement_and_unlink() {
        let fs = block_on(ChunkedFs::open(
            MemoryMetadataStore::new(),
            MemoryBlockStore::new(),
            options("download"),
        ))
        .unwrap();
        block_on(fs.write_file("/file", b"original")).unwrap();
        let pinned = block_on(fs.open("/file", "r", 0)).unwrap();
        let live = block_on(fs.open("/file", "r+", 0)).unwrap();
        assert!(block_on(live.pin_read_version()).unwrap().is_none());
        let first = block_on(pinned.pin_read_version()).unwrap().unwrap();
        let tag = block_on(pinned.content_tag()).unwrap().unwrap();
        let mut bytes = [0; 8];
        assert_eq!(block_on(pinned.read(&mut bytes[..3], None)).unwrap(), 3);
        assert_eq!(&bytes[..3], b"ori");
        block_on(live.write(b"new!", Some(0))).unwrap();
        block_on(live.truncate(4)).unwrap();
        assert_eq!(block_on(live.read(&mut bytes, None)).unwrap(), 4);
        assert_eq!(&bytes[..4], b"new!");
        assert_ne!(block_on(live.content_tag()).unwrap().unwrap(), tag);
        block_on(fs.unlink("/file")).unwrap();
        block_on(live.close()).unwrap();
        assert_eq!(
            block_on(pinned.pin_read_version()).unwrap().unwrap().size,
            first.size
        );
        assert_eq!(block_on(pinned.stat()).unwrap().size, 8);
        assert_eq!(block_on(pinned.content_tag()).unwrap().unwrap(), tag);
        assert_eq!(block_on(pinned.read(&mut bytes, Some(1))).unwrap(), 7);
        assert_eq!(&bytes[..7], b"riginal");
        assert_eq!(block_on(pinned.read(&mut bytes, None)).unwrap(), 5);
        assert_eq!(&bytes[..5], b"ginal");
        assert_eq!(block_on(pinned.read(&mut bytes, None)).unwrap(), 0);
        block_on(pinned.close()).unwrap();
        assert_eq!(
            block_on(pinned.pin_read_version()).unwrap_err().code,
            ErrorCode::Ebadf
        );
        assert_eq!(
            block_on(pinned.read(&mut bytes, None)).unwrap_err().code,
            ErrorCode::Ebadf
        );
        block_on(fs.shutdown()).unwrap();
    }

    #[test]
    fn removed_directory_survives_only_for_its_open_handles() {
        let fs = block_on(ChunkedFs::open(
            MemoryMetadataStore::new(),
            MemoryBlockStore::new(),
            options("open-directory"),
        ))
        .unwrap();
        block_on(fs.mkdir("/dir", MkdirOptions::default())).unwrap();
        let handle = block_on(fs.open("/dir", "r", 0)).unwrap();
        let original = block_on(handle.stat()).unwrap();
        assert_eq!(original.nlink, 2);
        block_on(fs.rmdir("/dir")).unwrap();
        block_on(fs.mkdir("/dir", MkdirOptions::default())).unwrap();
        let detached = block_on(handle.stat()).unwrap();
        assert_eq!(detached.ino, original.ino);
        assert_eq!(detached.nlink, 0);
        assert_ne!(block_on(fs.stat("/dir")).unwrap().ino, original.ino);
        block_on(handle.close()).unwrap();
        assert!(fs.lock_state().unwrap().orphans.is_empty());
        block_on(fs.shutdown()).unwrap();
    }

    #[test]
    fn detached_attributes_follow_the_original_inode_after_recreation() {
        let (fs, _) = handle_batch_fs();
        block_on(fs.write_file("/file", b"old")).unwrap();
        let file = block_on(fs.open("/file", "r", 0)).unwrap();
        let before = block_on(fs.lstat("/file")).unwrap();
        block_on(fs.unlink("/file")).unwrap();
        block_on(fs.write_file("/file", b"replacement")).unwrap();
        let after = block_on(file.stat()).unwrap();
        assert_ne!(block_on(fs.lstat("/file")).unwrap().ino, before.ino);
        assert_eq!((after.dev, after.ino), (before.dev, before.ino));
        assert_eq!((after.uid, after.gid), (before.uid, before.gid));
        assert_eq!((after.size, after.nlink), (3, 0));
        block_on(file.close()).unwrap();
        assert!(fs.supports_detached_handle_attributes());
        block_on(fs.shutdown()).unwrap();
    }

    #[test]
    fn unlinked_handles_share_the_layout_but_keep_their_own_versions() {
        for policy in [AtimePolicy::NoAtime, AtimePolicy::Strict] {
            let fs = block_on(ChunkedFs::open(
                MemoryMetadataStore::new(),
                MemoryBlockStore::new(),
                options("pin-after-unlink").with_atime_policy(policy),
            ))
            .unwrap();
            block_on(fs.write_file("/file", b"original")).unwrap();
            let live = block_on(fs.open("/file", "r+", 0)).unwrap();
            let pinned = block_on(fs.open("/file", "r", 0)).unwrap();
            let inode = block_on(live.stat()).unwrap().ino;
            let previous = fs.read_view().unwrap().nodes.snapshot_node(&inode).unwrap();
            let mut bytes = [0; 8];
            assert_eq!(block_on(live.read(&mut bytes, Some(0))).unwrap(), 8);
            block_on(fs.unlink("/file")).unwrap();
            let stats = block_on(pinned.pin_read_version()).unwrap().unwrap();
            assert_eq!(stats.nlink, 0);
            assert_eq!(stats.size, 8);
            {
                let state = fs.lock_state().unwrap();
                assert!(std::ptr::eq(&*previous, &*state.orphans[&inode].leaf));
                let (layout, orphan, _) = state.read_layout(inode, "/file").unwrap();
                assert!(orphan);
                let ReadLayoutSnapshot::Pinned(version) = layout else {
                    panic!("expected a shared version");
                };
                assert!(std::ptr::eq(&*previous, &*version));
            }
            assert_eq!(previous.stats.nlink, 1);
            let tag = block_on(pinned.content_tag()).unwrap().unwrap();
            block_on(fs.write_file("/file", b"unrelated")).unwrap();
            assert_eq!(block_on(live.write(b"new!", Some(0))).unwrap(), 4);
            block_on(live.truncate(4)).unwrap();
            assert_eq!(block_on(live.stat()).unwrap().nlink, 0);
            assert_eq!(block_on(live.read(&mut bytes, Some(0))).unwrap(), 4);
            assert_eq!(&bytes[..4], b"new!");
            assert_ne!(block_on(live.content_tag()).unwrap().unwrap(), tag);
            block_on(live.close()).unwrap();
            assert_eq!(block_on(pinned.stat()).unwrap(), stats);
            assert_eq!(block_on(pinned.read(&mut bytes, None)).unwrap(), 8);
            assert_eq!(&bytes, b"original");
            assert_eq!(block_on(pinned.content_tag()).unwrap().unwrap(), tag);
            block_on(pinned.close()).unwrap();
            assert!(fs.lock_state().unwrap().orphans.is_empty());
            assert_eq!(block_on(fs.read_file("/file")).unwrap(), b"unrelated");
            block_on(fs.shutdown()).unwrap();
        }
    }

    #[test]
    fn a_download_does_not_bypass_fencing() {
        let clock = Arc::new(ManualClock::new(0));
        let metadata = MemoryMetadataStore::with_clock(clock.clone());
        let fs = block_on(ChunkedFs::open(
            metadata.clone(),
            MemoryBlockStore::new(),
            options("old").with_lease_ttl(Duration::from_secs(1)),
        ))
        .unwrap();
        block_on(fs.write_file("/file", b"original")).unwrap();
        let handle = block_on(fs.open("/file", "r", 0)).unwrap();
        block_on(handle.pin_read_version()).unwrap().unwrap();
        assert!(clock.advance_ms(1_000));
        let newer = block_on(metadata.acquire_writer("new", Duration::from_secs(10))).unwrap();
        let mut buffer = [0; 4];
        assert_eq!(
            block_on(handle.read(&mut buffer, None)).unwrap_err().code,
            ErrorCode::Estale
        );
        assert!(fs.failed());
        assert_eq!(
            block_on(handle.pin_read_version()).unwrap_err().code,
            ErrorCode::Estale
        );
        assert_eq!(block_on(handle.stat()).unwrap_err().code, ErrorCode::Estale);
        assert_eq!(
            block_on(handle.content_tag()).unwrap_err().code,
            ErrorCode::Estale
        );
        block_on(handle.close()).ok();
        block_on(fs.shutdown()).ok();
        block_on(metadata.release_writer(&newer)).unwrap();
    }

    #[test]
    fn lease_loss_fails_closed_after_another_owner_fences_the_driver() {
        let clock = Arc::new(ManualClock::new(0));
        let metadata = MemoryMetadataStore::with_clock(clock.clone());
        let blocks = MemoryBlockStore::new();
        let filesystem = block_on(ChunkedFs::open(
            metadata.clone(),
            blocks,
            options("old").with_lease_ttl(Duration::from_secs(1)),
        ))
        .unwrap();
        assert!(clock.advance_ms(1_000));
        let newer = block_on(metadata.acquire_writer("new", Duration::from_secs(10))).unwrap();
        // Nothing has noticed yet: health reports what is stored, it does
        // not go and look.
        assert!(filesystem.health().is_ok());
        let file = block_on(filesystem.open("/file", "w", 0o600));
        assert_eq!(
            file.err().expect("open should be fenced").code,
            ErrorCode::Estale
        );
        assert!(filesystem.failed());
        // A readiness probe now sees what every later operation returns.
        assert_eq!(
            filesystem.health().expect_err("failed closed").code,
            ErrorCode::Estale
        );
        assert_eq!(
            block_on(filesystem.stat("/")).expect_err("fenced").code,
            ErrorCode::Estale
        );
        block_on(filesystem.shutdown()).ok();
        assert!(filesystem.health().is_err());
        assert_eq!(block_on(metadata.release_writer(&newer)).unwrap(), ());
    }

    #[test]
    fn expired_reacquire_fails_closed_after_another_owner_publishes_revision() {
        let clock = Arc::new(ManualClock::new(0));
        let metadata = MemoryMetadataStore::with_clock(clock.clone());
        let filesystem = block_on(ChunkedFs::open(
            metadata.clone(),
            MemoryBlockStore::new(),
            options("revision-old").with_lease_ttl(Duration::from_secs(1)),
        ))
        .unwrap();
        assert!(clock.advance_ms(1_000));

        let newer =
            block_on(metadata.acquire_writer("revision-new", Duration::from_secs(10))).unwrap();
        let loaded = block_on(metadata.load()).unwrap();
        let mut namespace = loaded.namespace.unwrap();
        namespace
            .nodes
            .get_mut(&namespace.root)
            .unwrap()
            .stats
            .ctime_ms = 2;
        let published = block_on(metadata.publish(loaded.revision, &newer, namespace)).unwrap();
        assert_eq!(published, loaded.revision + 1);
        block_on(metadata.release_writer(&newer)).unwrap();

        let error = block_on(filesystem.stat("/")).unwrap_err();
        assert_eq!(error.code, ErrorCode::Estale);
        assert!(filesystem.failed());
    }

    #[test]
    fn idle_filesystem_reacquires_its_next_fence_without_stale_reads() {
        let clock = Arc::new(ManualClock::new(0));
        let metadata = MemoryMetadataStore::with_clock(clock.clone());
        let filesystem = block_on(ChunkedFs::open(
            metadata.clone(),
            MemoryBlockStore::new(),
            options("idle").with_lease_ttl(Duration::from_secs(1)),
        ))
        .unwrap();

        assert!(clock.advance_ms(1_000));
        assert!(block_on(filesystem.stat("/")).is_ok());
        assert!(!filesystem.failed());
        block_on(filesystem.shutdown()).unwrap();
    }

    #[test]
    fn shutdown_reacquires_its_expired_unfenced_lease_before_release() {
        let clock = Arc::new(ManualClock::new(0));
        let metadata = MemoryMetadataStore::with_clock(clock.clone());
        let filesystem = block_on(ChunkedFs::open(
            metadata.clone(),
            MemoryBlockStore::new(),
            options("shutdown-expired").with_lease_ttl(Duration::from_secs(1)),
        ))
        .unwrap();

        assert!(clock.advance_ms(1_000));
        block_on(filesystem.shutdown())
            .expect("graceful shutdown should renew an expired lease owned by this filesystem");

        let replacement = block_on(metadata.acquire_writer("replacement", Duration::from_secs(10)))
            .expect("shutdown must release its refreshed lease");
        block_on(metadata.release_writer(&replacement)).unwrap();
    }

    #[test]
    fn root_rename_checks_the_destination_without_detaching_the_root() {
        let fs = block_on(ChunkedFs::open(
            MemoryMetadataStore::new(),
            MemoryBlockStore::new(),
            options("rename-root"),
        ))
        .unwrap();
        block_on(fs.write_file("/file", b"data")).unwrap();
        block_on(fs.symlink("/file", "/alias")).unwrap();
        let before = fs.snapshot().unwrap().0;
        block_on(fs.rename("/", "/")).unwrap();
        block_on(fs.rename("/.", "/a/..")).unwrap();
        for (path, code) in [
            ("/missing/child", ErrorCode::Enoent),
            ("/file/child", ErrorCode::Enotdir),
            ("/alias/child", ErrorCode::Enotdir),
            ("/new", ErrorCode::Einval),
            ("/file", ErrorCode::Einval),
        ] {
            assert_eq!(
                block_on(fs.rename("/", path)).unwrap_err().code,
                code,
                "{path}"
            );
        }
        let after = fs.snapshot().unwrap().0;
        assert_eq!(after.root, before.root);
        assert_eq!(after.next_inode, before.next_inode);
        assert_eq!(after.nodes, before.nodes);
    }

    #[tokio::test]
    async fn walking_symlinks_preserves_utf8_parents_and_remaining_components() {
        let fs = ChunkedFs::open(
            MemoryMetadataStore::new(),
            MemoryBlockStore::new(),
            options("walk-utf8"),
        )
        .await
        .unwrap();
        fs.mkdir(
            "/β/dir",
            MkdirOptions {
                recursive: true,
                mode: None,
            },
        )
        .await
        .unwrap();
        fs.write_file("/β/dir/é", b"data").await.unwrap();
        fs.symlink("β", "/root-link").await.unwrap();
        fs.symlink("../β/dir/", "/β/🦀").await.unwrap();
        fs.symlink("/β/🦀", "/β/absolute").await.unwrap();
        let inode = fs.stat("/β/dir/é").await.unwrap().ino;
        let (namespace, _) = fs.snapshot().unwrap();
        for (path, name) in [("/", ""), ("/β/dir/é", "é"), ("/β/missing", "missing")] {
            let entry = walk(&namespace, path, true, "stat", 0).unwrap();
            assert_eq!(entry.name(), name);
            assert!(matches!(entry.path, Cow::Borrowed(_)));
        }
        let entry = walk(&namespace, "/root-link/🦀/é", true, "stat", 0).unwrap();
        assert_eq!(entry.node, Some(inode));
        assert_eq!(entry.path, "/β/dir/é");
        assert_eq!(entry.name(), "é");
        assert!(matches!(entry.path, Cow::Owned(_)));
        for path in ["/root-link/🦀/é", "//β/absolute/./é", "/β/🦀/é"] {
            assert_eq!(fs.stat(path).await.unwrap().ino, inode, "{path}");
        }
        assert!(fs.lstat("/β/🦀").await.unwrap().is_symbolic_link());
        fs.write_file("/root-link/absolute/new", b"x")
            .await
            .unwrap();
        assert!(fs.stat("/β/dir/new").await.unwrap().is_file());
        fs.symlink("cycle", "/β/cycle").await.unwrap();
        assert_eq!(
            fs.stat("/β/cycle/é").await.unwrap_err().code,
            ErrorCode::Eloop
        );
        fs.shutdown().await.unwrap();
    }

    #[test]
    fn directories_links_symlinks_and_handle_positions_follow_core_semantics() {
        let filesystem = block_on(ChunkedFs::open(
            MemoryMetadataStore::new(),
            MemoryBlockStore::new(),
            options("semantics"),
        ))
        .unwrap();
        assert_eq!(
            block_on(filesystem.mkdir(
                "/a/b",
                MkdirOptions {
                    recursive: true,
                    mode: Some(0o750)
                }
            ))
            .unwrap(),
            Some("/a".to_owned())
        );
        let file = block_on(filesystem.open("/a/b/file", "w+", 0o640)).unwrap();
        block_on(file.write(b"hello", None)).unwrap();
        let mut bytes = [0_u8; 2];
        assert_eq!(block_on(file.read(&mut bytes, Some(1))).unwrap(), 2);
        assert_eq!(&bytes, b"el");
        block_on(filesystem.link("/a/b/file", "/a/link")).unwrap();
        block_on(filesystem.symlink("b/file", "/a/sym")).unwrap();
        assert!(block_on(filesystem.stat("/a/sym")).unwrap().is_file());
        assert!(
            block_on(filesystem.lstat("/a/sym"))
                .unwrap()
                .is_symbolic_link()
        );
        block_on(file.close()).unwrap();
        assert_eq!(block_on(filesystem.readdir("/a/b")).unwrap().len(), 1);
    }

    #[test]
    fn canceled_exclusive_close_can_retry_and_reap_an_unlinked_inode() {
        let metadata = MemoryMetadataStore::new();
        let filesystem = block_on(ChunkedFs::open(
            metadata.clone(),
            MemoryBlockStore::new(),
            options("canceled-exclusive-close"),
        ))
        .expect("open exclusive filesystem");
        let handle = block_on(filesystem.open("/file", "w+", 0o600)).expect("open file");
        let inode = block_on(handle.stat()).expect("fstat before unlink").ino;
        block_on(filesystem.unlink("/file")).expect("unlink open file");
        assert_eq!(
            filesystem.lock_state().unwrap().open_refs.get(&inode),
            Some(&1)
        );
        assert!(
            filesystem
                .lock_state()
                .unwrap()
                .orphans
                .contains_key(&inode)
        );
        assert!(
            !block_on(metadata.load())
                .unwrap()
                .namespace
                .unwrap()
                .nodes
                .contains_key(&inode)
        );

        let filesystem_gate = block_on(filesystem.inner.gate.lock());
        let waker = Waker::from(Arc::new(NoopWaker));
        let mut context = Context::from_waker(&waker);
        let mut interrupted = Box::pin(handle.close());
        assert!(matches!(
            Future::poll(interrupted.as_mut(), &mut context),
            Poll::Pending
        ));
        drop(interrupted);
        drop(filesystem_gate);

        block_on(handle.close()).expect("retry interrupted close");
        assert!(
            !filesystem
                .lock_state()
                .unwrap()
                .open_refs
                .contains_key(&inode)
        );
        assert!(
            !filesystem
                .lock_state()
                .unwrap()
                .orphans
                .contains_key(&inode)
        );
        assert!(
            !block_on(metadata.load())
                .unwrap()
                .namespace
                .unwrap()
                .nodes
                .contains_key(&inode)
        );
        block_on(filesystem.shutdown()).expect("shutdown exclusive filesystem");
    }

    #[test]
    fn canceled_concurrent_close_can_retry_and_release_ref_after_remote_unlink() {
        let metadata = RevisionRaceMetadata::new();
        let blocks = SharedTestBlockStore::new();
        let first = block_on(ChunkedFs::open(
            metadata.clone(),
            blocks.clone(),
            ChunkedOptions::fixed("canceled-concurrent-a", 4)
                .expect("chunker")
                .with_concurrent_writes(true),
        ))
        .expect("open first concurrent coordinator");
        let second = block_on(ChunkedFs::open(
            metadata,
            blocks,
            ChunkedOptions::fixed("canceled-concurrent-b", 4)
                .expect("chunker")
                .with_concurrent_writes(true),
        ))
        .expect("open second concurrent coordinator");
        let handle = block_on(first.open("/file", "w+", 0o600)).expect("open file");
        let inode = block_on(handle.stat())
            .expect("fstat before remote unlink")
            .ino;
        block_on(second.unlink("/file")).expect("remote unlink");
        assert_eq!(
            block_on(handle.stat()).expect("open orphan fstat").ino,
            inode
        );
        assert_eq!(first.lock_state().unwrap().open_refs.get(&inode), Some(&1));
        assert_eq!(
            first
                .lock_state()
                .unwrap()
                .namespace
                .nodes
                .get(&inode)
                .expect("concurrent tombstone")
                .stats
                .nlink,
            0
        );

        let filesystem_gate = block_on(first.inner.gate.lock());
        let waker = Waker::from(Arc::new(NoopWaker));
        let mut context = Context::from_waker(&waker);
        let mut interrupted = Box::pin(handle.close());
        assert!(matches!(
            Future::poll(interrupted.as_mut(), &mut context),
            Poll::Pending
        ));
        drop(interrupted);
        drop(filesystem_gate);

        block_on(handle.close()).expect("retry interrupted concurrent close");
        let state = first.lock_state().unwrap();
        assert!(!state.open_refs.contains_key(&inode));
        assert_eq!(
            state
                .namespace
                .nodes
                .get(&inode)
                .expect("remote tombstone remains until distributed reclamation")
                .stats
                .nlink,
            0
        );
        drop(state);
        block_on(first.shutdown()).expect("shutdown first coordinator");
        block_on(second.shutdown()).expect("shutdown second coordinator");
    }

    /// A block store whose puts, gets or flushes wait for as long as their
    /// flag is set, so a test can hold an operation inside its block I/O.
    #[derive(Clone)]
    struct ParkingBlockStore {
        inner: MemoryBlockStore,
        park_puts: Arc<AtomicBool>,
        park_gets: Arc<AtomicBool>,
        park_flushes: Arc<AtomicBool>,
        parked: Arc<AtomicUsize>,
    }

    impl ParkingBlockStore {
        fn new() -> Self {
            Self {
                inner: MemoryBlockStore::new(),
                park_puts: Arc::new(AtomicBool::new(false)),
                park_gets: Arc::new(AtomicBool::new(false)),
                park_flushes: Arc::new(AtomicBool::new(false)),
                parked: Arc::new(AtomicUsize::new(0)),
            }
        }

        async fn park_while(&self, flag: &AtomicBool) {
            let mut counted = false;
            std::future::poll_fn(|_| {
                if !flag.load(Ordering::SeqCst) {
                    return Poll::Ready(());
                }
                if !counted {
                    counted = true;
                    self.parked.fetch_add(1, Ordering::SeqCst);
                }
                Poll::Pending
            })
            .await;
        }
    }

    #[async_trait]
    impl BlockStore for ParkingBlockStore {
        fn durable(&self) -> bool {
            self.inner.durable()
        }

        async fn put(&self, bytes: &[u8]) -> Result<mount_rs_core::storage::BlockId> {
            self.park_while(&self.park_puts).await;
            self.inner.put(bytes).await
        }

        async fn get(&self, id: &mount_rs_core::storage::BlockId) -> Result<Vec<u8>> {
            self.park_while(&self.park_gets).await;
            self.inner.get(id).await
        }

        async fn flush(&self) -> Result<()> {
            self.park_while(&self.park_flushes).await;
            self.inner.flush().await
        }

        async fn delete(&self, id: &mount_rs_core::storage::BlockId) -> Result<()> {
            self.inner.delete(id).await
        }
    }

    #[tokio::test]
    async fn a_handle_write_uses_the_current_metadata_and_retries_on_new_contents() {
        for writeback in [false, true] {
            let blocks = ParkingBlockStore::new();
            let fs = ChunkedFs::open(
                MemoryMetadataStore::new(),
                blocks.clone(),
                options("handle-replay")
                    .with_writeback(writeback)
                    .with_atime_policy(AtimePolicy::Strict),
            )
            .await
            .unwrap();
            fs.write_file("/file", b"abcd1234").await.unwrap();
            let live = fs.open("/file", "r+", 0).await.unwrap();
            let frozen = fs.open("/file", "r", 0).await.unwrap();
            let pinned = frozen.pin_read_version().await.unwrap().unwrap();
            let inode = pinned.ino;
            let waker = Waker::from(Arc::new(NoopWaker));
            let mut cx = Context::from_waker(&waker);

            blocks.park_puts.store(true, Ordering::SeqCst);
            let mut first = Box::pin(live.write(b"w", Some(1)));
            assert!(first.as_mut().poll(&mut cx).is_pending());
            assert_eq!(blocks.parked.load(Ordering::SeqCst), 1);
            fs.link("/file", "/other").await.unwrap();
            fs.chmod("/file", 0o640).await.unwrap();
            let later = pinned.atime_ms + 123_456;
            assert!(fs.inner.state.atimes.record(inode, later));
            blocks.park_puts.store(false, Ordering::SeqCst);
            assert_eq!(first.await.unwrap(), 1);
            let changed = live.stat().await.unwrap();
            assert_eq!(changed.nlink, 2);
            assert_eq!(changed.mode & 0o777, 0o640);
            assert_eq!(changed.atime_ms, later);
            assert_eq!(fs.read_file("/other").await.unwrap(), b"awcd1234");

            // The second partial write already read the old first block.
            // Rebuild it against the winner, including the new length.
            blocks.park_puts.store(true, Ordering::SeqCst);
            let mut second = Box::pin(live.write(b"x", Some(2)));
            assert!(second.as_mut().poll(&mut cx).is_pending());
            assert_eq!(blocks.parked.load(Ordering::SeqCst), 2);
            blocks.park_puts.store(false, Ordering::SeqCst);
            fs.write_file("/other", b"HELLO").await.unwrap();
            assert_eq!(second.await.unwrap(), 1);
            assert_eq!(fs.read_file("/file").await.unwrap(), b"HExLO");

            fs.unlink("/other").await.unwrap();
            blocks.park_puts.store(true, Ordering::SeqCst);
            let mut last = Box::pin(live.write(b"y", Some(3)));
            assert!(last.as_mut().poll(&mut cx).is_pending());
            assert_eq!(blocks.parked.load(Ordering::SeqCst), 3);
            fs.unlink("/file").await.unwrap();
            blocks.park_puts.store(false, Ordering::SeqCst);
            fs.write_file("/file", b"another inode").await.unwrap();
            assert_eq!(last.await.unwrap(), 1);
            assert_eq!(live.stat().await.unwrap().nlink, 0);
            let mut bytes = [0; 8];
            assert_eq!(live.read(&mut bytes, Some(0)).await.unwrap(), 5);
            assert_eq!(&bytes[..5], b"HExyO");
            assert_eq!(frozen.read(&mut bytes, Some(0)).await.unwrap(), 8);
            assert_eq!(&bytes, b"abcd1234");
            assert_eq!(fs.read_file("/file").await.unwrap(), b"another inode");
            live.close().await.unwrap();
            frozen.close().await.unwrap();
            fs.shutdown().await.unwrap();
        }
    }

    #[test]
    fn truncating_a_sparse_file_keeps_only_the_surviving_prefix() {
        let fs = block_on(ChunkedFs::open(
            MemoryMetadataStore::new(),
            MemoryBlockStore::new(),
            options("shrink"),
        ))
        .unwrap();
        block_on(fs.write_file("/file", b"abcd\0\0\0\0ijklmnop")).unwrap();
        let live = block_on(fs.open("/file", "r+", 0)).unwrap();
        let frozen = block_on(fs.open("/file", "r", 0)).unwrap();
        let old = block_on(frozen.pin_read_version()).unwrap().unwrap();
        block_on(live.truncate(10)).unwrap();
        block_on(fs.truncate("/file", 14)).unwrap();
        assert_eq!(
            block_on(fs.read_file("/file")).unwrap(),
            b"abcd\0\0\0\0ij\0\0\0\0"
        );
        block_on(fs.truncate("/file", 6)).unwrap();
        assert_eq!(block_on(fs.read_file("/file")).unwrap(), b"abcd\0\0");
        let reset = block_on(fs.open("/file", "w", 0)).unwrap();
        assert_eq!(block_on(live.stat()).unwrap().size, 0);
        {
            let ns = fs.read_view().unwrap();
            let NodeData::File(layout) = &ns.nodes[&old.ino].data else {
                panic!("file expected")
            };
            assert_eq!(layout.extents.capacity(), 0);
        }
        let mut bytes = [0; 16];
        assert_eq!(block_on(frozen.read(&mut bytes, None)).unwrap(), 16);
        assert_eq!(&bytes, b"abcd\0\0\0\0ijklmnop");
        block_on(reset.close()).unwrap();
        block_on(live.close()).unwrap();
        block_on(frozen.close()).unwrap();
        block_on(fs.shutdown()).unwrap();
    }

    fn snapshot_options() -> ChunkedOptions {
        options("snapshot")
            .with_atime_policy(AtimePolicy::NoAtime)
            .with_read_lease_cache_window(Duration::from_secs(1))
    }

    #[tokio::test]
    async fn interrupted_shutdown_keeps_the_reuse_worker_joinable_and_prevents_restart() {
        let fs = ChunkedFs::open(
            MemoryMetadataStore::new(),
            ParkingBlockStore::new(),
            snapshot_options(),
        )
        .await
        .unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        fs.start_block_reuse(rx, |_, _, _| Ok(())).unwrap();
        let waker = Waker::from(Arc::new(NoopWaker));
        let mut cx = Context::from_waker(&waker);

        // On this single-thread runtime the spawned worker cannot observe
        // the abort until we yield. Cancel shutdown while it waits to join.
        let mut interrupted = Box::pin(fs.shutdown());
        assert!(interrupted.as_mut().poll(&mut cx).is_pending());
        drop(interrupted);
        assert!(matches!(
            *fs.inner.reuse_worker.try_lock().unwrap(),
            ReuseWorker::Running(..)
        ));
        tokio::time::timeout(Duration::from_secs(2), tx.closed())
            .await
            .unwrap();

        // Pause the retry after the join, before the filesystem is closed.
        let lease_gate = fs.inner.lease_gate.lock().await;
        let mut finishing = Box::pin(fs.shutdown());
        assert!(finishing.as_mut().poll(&mut cx).is_pending());
        assert!(matches!(
            *fs.inner.reuse_worker.try_lock().unwrap(),
            ReuseWorker::Stopped
        ));
        fs.health().unwrap();
        let (_, rx) = tokio::sync::mpsc::channel(1);
        let error = fs.start_block_reuse(rx, |_, _, _| Ok(())).unwrap_err();
        assert_eq!(error.code, ErrorCode::Ebusy);
        drop(lease_gate);
        finishing.await.unwrap();
        fs.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn reuse_never_retries_a_barrier_or_publication_error() {
        for phase in ["block flush", "publish", "metadata flush"] {
            let metadata = TestMetadataStore {
                fault_code: ErrorCode::Enospc,
                inner: MemoryMetadataStore::new(),
                loaded: None,
                fail_publish: Arc::new(AtomicBool::new(false)),
                fail_flush: Arc::new(AtomicBool::new(false)),
                publish_includes_flush_barrier: false,
            };
            let blocks = FaultBlockStore {
                fault_code: ErrorCode::Enospc,
                ..FaultBlockStore::new()
            };
            let fs = ChunkedFs::open(metadata.clone(), blocks.clone(), snapshot_options())
                .await
                .unwrap();
            fs.write_file("/file", b"old").await.unwrap();
            let before = metadata.inner.load().await.unwrap().revision;
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            let scans = Arc::new(AtomicUsize::new(0));
            let count = scans.clone();
            fs.start_block_reuse(rx, move |_, _, _| {
                count.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
            .unwrap();
            let failure = match phase {
                "block flush" => &blocks.fail_flush,
                "publish" => &metadata.fail_publish,
                _ => &metadata.fail_flush,
            };
            failure.store(true, Ordering::SeqCst);
            blocks.puts_before_failure.store(2, Ordering::SeqCst);
            let error =
                tokio::time::timeout(Duration::from_secs(2), fs.write_file("/file", b"new"))
                    .await
                    .unwrap()
                    .unwrap_err();
            assert_eq!(error.code, ErrorCode::Enospc, "{phase}");
            assert_eq!(
                blocks.puts_before_failure.load(Ordering::SeqCst),
                1,
                "{phase}"
            );
            assert_eq!(scans.load(Ordering::SeqCst), 0, "{phase}");
            assert_eq!(fs.failed(), phase != "block flush", "{phase}");
            // An error from metadata flush may follow a successful
            // publish. Even in this case there is only one new revision.
            assert_eq!(
                metadata.inner.load().await.unwrap().revision,
                before + u64::from(phase == "metadata flush"),
                "{phase}"
            );
            failure.store(false, Ordering::SeqCst);
            fs.shutdown().await.unwrap();
            assert!(tx.is_closed());
        }
    }

    #[tokio::test]
    async fn waiting_for_a_download_rechecks_the_last_reader_on_close_and_drop() {
        let fs = ChunkedFs::open(
            MemoryMetadataStore::new(),
            MemoryBlockStore::new(),
            snapshot_options(),
        )
        .await
        .unwrap();
        fs.write_file("/doc", b"then").await.unwrap();
        let first = fs.open("/doc", "r", 0).await.unwrap();
        let last = fs.open("/doc", "r", 0).await.unwrap();
        for file in [&first, &last] {
            file.pin_read_version().await.unwrap().unwrap();
        }
        let state = &fs.inner.state;
        assert!(!state.older_download());
        fs.write_file("/doc", b"now").await.unwrap();
        let current = fs.open("/doc", "r", 0).await.unwrap();
        current.pin_read_version().await.unwrap().unwrap();
        assert!(state.older_download());
        let mut wait = std::pin::pin!(state.let_downloads_close(Duration::from_secs(60)));
        assert!(futures_lite::future::poll_once(&mut wait).await.is_none());
        first.close().await.unwrap();
        assert!(futures_lite::future::poll_once(&mut wait).await.is_none());
        let mut buf = [0; 4];
        assert_eq!(last.read(&mut buf, None).await.unwrap(), 4);
        assert_eq!(&buf, b"then");
        drop(last);
        // The second version still has a reader but no older blocks.
        assert!(futures_lite::future::poll_once(&mut wait).await.is_some());
        assert!(!state.older_download());
        current.close().await.unwrap();
        fs.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_slow_reader_stays_a_root_even_if_the_full_drive_cannot_wait() {
        let blocks = FaultBlockStore {
            fault_code: ErrorCode::Enospc,
            ..FaultBlockStore::new()
        };
        let fs = ChunkedFs::open(
            MemoryMetadataStore::new(),
            blocks.clone(),
            snapshot_options(),
        )
        .await
        .unwrap();
        fs.write_file("/doc", b"old").await.unwrap();
        let held = fs.open("/doc", "r", 0).await.unwrap();
        held.pin_read_version().await.unwrap().unwrap();
        fs.write_file("/doc", b"cur").await.unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let scans = Arc::new(AtomicUsize::new(0));
        let count = scans.clone();
        let budget = blocks.puts_before_failure.clone();
        fs.start_block_reuse(rx, move |_, _, live| {
            let round = count.fetch_add(1, Ordering::SeqCst);
            assert_eq!(live.len(), if round < 2 { 2 } else { 1 });
            if round == 2 {
                budget.store(1, Ordering::SeqCst);
            }
            Ok(())
        })
        .unwrap();
        tx.try_send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while scans.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await
            }
        })
        .await
        .unwrap();
        assert!(fs.inner.state.download_closed.get().is_none());
        blocks.puts_before_failure.store(0, Ordering::SeqCst);
        let refused = tokio::time::timeout(Duration::from_secs(2), fs.write_file("/doc", b"new"))
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(refused.code, ErrorCode::Enospc);
        assert_eq!(scans.load(Ordering::SeqCst), 2);
        assert!(fs.inner.state.download_closed.get().is_some());
        let mut buf = [0; 3];
        assert_eq!(held.read(&mut buf, None).await.unwrap(), 3);
        assert_eq!(&buf, b"old");
        held.close().await.unwrap();
        fs.write_file("/doc", b"new").await.unwrap();
        assert_eq!(scans.load(Ordering::SeqCst), 3);
        assert_eq!(fs.read_file("/doc").await.unwrap(), b"new");
        fs.shutdown().await.unwrap();
        assert!(tx.is_closed());
    }

    #[tokio::test]
    async fn full_replacement_retries_unpublished_blocks_only_once_after_a_scan() {
        for (code, make_space, ok) in [
            (ErrorCode::Enospc, true, true),
            (ErrorCode::Enospc, false, false),
            (ErrorCode::Eio, true, false),
        ] {
            let blocks = FaultBlockStore {
                fault_code: code,
                ..FaultBlockStore::new()
            };
            let fs = ChunkedFs::open(
                MemoryMetadataStore::new(),
                blocks.clone(),
                snapshot_options(),
            )
            .await
            .unwrap();
            fs.write_file("/target", b"old").await.unwrap();
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            let scans = Arc::new(AtomicUsize::new(0));
            let count = scans.clone();
            let budget = blocks.puts_before_failure.clone();
            fs.start_block_reuse(rx, move |_, _, live| {
                // A failed second put must leave the seed as the sole root.
                assert_eq!(live.len(), 1);
                count.fetch_add(1, Ordering::SeqCst);
                if make_space {
                    budget.store(usize::MAX, Ordering::SeqCst);
                }
                Ok(())
            })
            .unwrap();
            blocks.puts_before_failure.store(1, Ordering::SeqCst);
            let result = tokio::time::timeout(
                Duration::from_secs(2),
                fs.write_file("/target", b"abcdefgh"),
            )
            .await
            .unwrap();
            if ok {
                result.unwrap()
            } else {
                assert_eq!(result.unwrap_err().code, code)
            }
            assert_eq!(
                scans.load(Ordering::SeqCst),
                usize::from(code == ErrorCode::Enospc)
            );
            let expected: &[u8] = if ok { b"abcdefgh" } else { b"old" };
            assert_eq!(
                fs.read_file_snapshot("/target", 12)
                    .await
                    .unwrap()
                    .unwrap()
                    .bytes,
                expected
            );
            fs.shutdown().await.unwrap();
            assert!(tx.is_closed());
        }
    }

    #[tokio::test]
    async fn a_full_drive_never_strands_writers_when_the_scan_worker_stops() {
        for shutdown in [true, false] {
            let blocks = FaultBlockStore {
                fault_code: ErrorCode::Enospc,
                ..FaultBlockStore::new()
            };
            let fs = ChunkedFs::open(
                MemoryMetadataStore::new(),
                blocks.clone(),
                snapshot_options(),
            )
            .await
            .unwrap();
            fs.write_file("/old", b"old").await.unwrap();
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            let scans = Arc::new(AtomicUsize::new(0));
            let count = scans.clone();
            fs.start_block_reuse(rx, move |_, _, _| {
                count.fetch_add(1, Ordering::SeqCst);
                Err(FsError::new(ErrorCode::Estale))
            })
            .unwrap();
            blocks.puts_before_failure.store(0, Ordering::SeqCst);
            let waker = Waker::from(Arc::new(NoopWaker));
            let mut cx = Context::from_waker(&waker);
            let mut waiters = Vec::new();
            for _ in 0..32 {
                let mut write = Box::pin(fs.write_file("/old", b"no"));
                assert!(write.as_mut().poll(&mut cx).is_pending());
                waiters.push(write);
            }
            // Exhaustion returns the ordinary provider error immediately,
            // without waiting for the scan to make room in the queue.
            let mut extra = Box::pin(fs.write_file("/old", b"no"));
            let Poll::Ready(Err(error)) = extra.as_mut().poll(&mut cx) else {
                panic!("retry queue overflow")
            };
            assert_eq!(error.code, ErrorCode::Enospc);
            if shutdown {
                fs.shutdown().await.unwrap();
            }
            tokio::time::timeout(Duration::from_secs(2), async {
                for write in waiters {
                    assert_eq!(write.await.unwrap_err().code, ErrorCode::Enospc);
                }
            })
            .await
            .unwrap();
            assert_eq!(scans.load(Ordering::SeqCst), usize::from(!shutdown));
            if !shutdown {
                assert_eq!(
                    fs.read_file_snapshot("/old", 12)
                        .await
                        .unwrap()
                        .unwrap()
                        .bytes,
                    b"old"
                );
                fs.shutdown().await.unwrap();
            }
            assert!(tx.is_closed());
        }
    }

    #[tokio::test]
    async fn a_canceled_full_replacement_never_publishes_or_blocks_another_waiter() {
        let blocks = FaultBlockStore {
            fault_code: ErrorCode::Enospc,
            ..FaultBlockStore::new()
        };
        let fs = ChunkedFs::open(
            MemoryMetadataStore::new(),
            blocks.clone(),
            snapshot_options(),
        )
        .await
        .unwrap();
        fs.write_file("/old", b"old").await.unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let budget = blocks.puts_before_failure.clone();
        let scans = Arc::new(AtomicUsize::new(0));
        let count = scans.clone();
        fs.start_block_reuse(rx, move |_, _, live| {
            assert_eq!(live.len(), 1);
            budget.store(usize::MAX, Ordering::SeqCst);
            count.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
        .unwrap();
        blocks.puts_before_failure.store(0, Ordering::SeqCst);
        let waker = Waker::from(Arc::new(NoopWaker));
        let mut cx = Context::from_waker(&waker);
        let mut aborted = Box::pin(fs.write_file("/old", b"lost"));
        let mut next = Box::pin(fs.write_file("/new", b"kept"));
        assert!(aborted.as_mut().poll(&mut cx).is_pending());
        assert!(next.as_mut().poll(&mut cx).is_pending());
        drop(aborted);
        assert!(fs.inner.lifecycle.try_write().is_some());
        // The normal notification coalesces with both requests.
        tx.try_send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), next)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(scans.load(Ordering::SeqCst), 1);
        for (path, expected) in [("/old", b"old".as_slice()), ("/new", b"kept")] {
            assert_eq!(
                fs.read_file_snapshot(path, 8).await.unwrap().unwrap().bytes,
                expected
            );
        }
        fs.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_pending_reuse_scan_admits_reads_until_block_writers_finish() {
        let blocks = ParkingBlockStore::new();
        let fs = ChunkedFs::open(
            MemoryMetadataStore::new(),
            blocks.clone(),
            snapshot_options(),
        )
        .await
        .unwrap();
        fs.write_file("/file", b"old").await.unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let (report, mut scans) = tokio::sync::mpsc::unbounded_channel();
        fs.start_block_reuse(rx, move |_, revision, live| {
            report.send((revision, live)).unwrap();
            Ok(())
        })
        .unwrap();

        // Hold a replacement inside its first PUT. Once the scan
        // queues, later writes have to wait but GETs still see "old".
        let waker = Waker::from(Arc::new(NoopWaker));
        let mut cx = Context::from_waker(&waker);
        blocks.park_puts.store(true, Ordering::SeqCst);
        let mut write = Box::pin(fs.write_file("/file", b"new"));
        assert!(write.as_mut().poll(&mut cx).is_pending());
        assert_eq!(blocks.parked.load(Ordering::SeqCst), 1);
        tx.try_send(()).unwrap();
        let writers = fs.inner.reuse_writes.get().unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while writers.try_read().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        tx.try_send(()).unwrap();
        let mut later = Box::pin(fs.write_file("/other", b"next"));
        assert!(later.as_mut().poll(&mut cx).is_pending());
        assert_eq!(blocks.parked.load(Ordering::SeqCst), 1);
        let snapshot = fs.read_file_snapshot("/file", 8).await.unwrap().unwrap();
        assert_eq!(snapshot.bytes, b"old");

        // The scan must wait for a previously admitted read even
        // after the write has published its replacement.
        blocks.park_gets.store(true, Ordering::SeqCst);
        let mut read = Box::pin(fs.read_file_snapshot("/file", 8));
        assert!(read.as_mut().poll(&mut cx).is_pending());
        assert_eq!(blocks.parked.load(Ordering::SeqCst), 2);
        blocks.park_puts.store(false, Ordering::SeqCst);
        write.await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while fs.inner.lifecycle.try_read().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(scans.try_recv().is_err());
        blocks.park_gets.store(false, Ordering::SeqCst);
        assert_eq!(read.await.unwrap().unwrap().bytes, b"old");
        let (revision, live) = tokio::time::timeout(Duration::from_secs(2), scans.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(revision, fs.snapshot().unwrap().1);
        assert_eq!(live.len(), 1);
        assert_eq!(blocks.get(live.first().unwrap()).await.unwrap(), b"new");
        later.await.unwrap();
        // Coalesce the second request made while draining. A request
        // after publication must still run with the latest roots.
        tx.try_send(()).unwrap();
        let (next, live) = tokio::time::timeout(Duration::from_secs(2), scans.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(next, revision + 1);
        assert_eq!(live.len(), 2);
        fs.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn file_snapshot_keeps_the_layout_and_tag_across_replacement_and_unlink() {
        let blocks = ParkingBlockStore::new();
        let fs = ChunkedFs::open(
            MemoryMetadataStore::new(),
            blocks.clone(),
            snapshot_options(),
        )
        .await
        .unwrap();
        let bytes = b"before\0\0\0\0\0\0tail";
        fs.write_file("/file", bytes).await.unwrap();
        let (stats, tag) = fs.stat_with_content_tag("/file").await.unwrap();
        blocks.park_gets.store(true, Ordering::SeqCst);
        let mut read = Box::pin(fs.read_file_snapshot("/file", bytes.len()));
        let waker = Waker::from(Arc::new(NoopWaker));
        assert!(
            read.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        assert_eq!(blocks.parked.load(Ordering::SeqCst), 1);
        // Reconciliation must wait for the read, but a writer need not.
        assert!(fs.inner.lifecycle.try_write().is_none());
        fs.write_file("/file", b"after").await.unwrap();
        fs.unlink("/file").await.unwrap();
        blocks.park_gets.store(false, Ordering::SeqCst);
        let snapshot = read.await.unwrap().unwrap();
        assert_eq!(snapshot.stats, stats);
        assert_eq!(snapshot.content_tag, tag);
        assert_eq!(snapshot.bytes, bytes);
        assert!(fs.inner.lifecycle.try_write().is_some());
        fs.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn file_snapshot_releases_cancelled_reads_and_rechecks_failure_after_io() {
        let blocks = ParkingBlockStore::new();
        let clock = Arc::new(ManualClock::new(now_ms().try_into().unwrap()));
        let metadata = MemoryMetadataStore::with_clock(clock.clone());
        let ttl = Duration::from_secs(60);
        let fs = ChunkedFs::open(
            metadata.clone(),
            blocks.clone(),
            snapshot_options().with_lease_ttl(ttl),
        )
        .await
        .unwrap();
        fs.write_file("/file", b"data").await.unwrap();
        blocks.park_gets.store(true, Ordering::SeqCst);
        let waker = Waker::from(Arc::new(NoopWaker));
        let parked = || {
            let mut read = Box::pin(fs.read_file_snapshot("/file", 4));
            assert!(
                read.as_mut()
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            read
        };
        drop(parked());
        assert!(fs.inner.lifecycle.try_write().is_some());
        let read = parked();
        // The provider clock reaches expiry while our cached lease still
        // looks fresh. A heartbeat discovers the new owner during block I/O.
        assert!(clock.advance_ms(ttl.as_millis() as u64));
        let newer = metadata.acquire_writer("new", ttl).await.unwrap();
        assert_eq!(
            fs.validate_lease().await.unwrap_err().code,
            ErrorCode::Estale
        );
        blocks.park_gets.store(false, Ordering::SeqCst);
        assert_eq!(read.await.unwrap_err().code, ErrorCode::Estale);
        assert!(fs.read_file_snapshot("/file", 4).await.unwrap().is_none());
        assert_eq!(fs.lstat("/file").await.unwrap_err().code, ErrorCode::Estale);
        assert!(fs.inner.lifecycle.try_write().is_some());
        fs.shutdown().await.ok();
        metadata.release_writer(&newer).await.unwrap();
    }

    #[tokio::test]
    async fn cached_snapshots_pin_only_whole_blocks_across_replacement_and_unlink() {
        let blocks = CachedBlockStore::new(MemoryBlockStore::new(), 64, 16);
        let fs = ChunkedFs::open(
            MemoryMetadataStore::new(),
            blocks.clone(),
            snapshot_options(),
        )
        .await
        .unwrap();
        fs.write_file("/file", b"abcd1234").await.unwrap();
        fs.symlink("/file", "/alias").await.unwrap();
        for (name, max) in [("/", 8), ("/alias", 8), ("/file", 7)] {
            assert!(fs.try_cached_file_snapshot(name, max).unwrap().is_none());
        }
        let held = fs.inner.lifecycle.write().await;
        assert!(fs.try_cached_file_snapshot("/file", 8).unwrap().is_none());
        drop(held);
        let before = blocks.stats().await;
        let file = fs.try_cached_file_snapshot("/file", 8).unwrap().unwrap();
        let another = fs.try_cached_file_snapshot("/file", 8).unwrap().unwrap();
        assert_eq!(blocks.stats().await.hits - before.hits, 4);
        assert_eq!(file.bytes.len(), 2);
        for (a, b) in file.bytes.iter().zip(&another.bytes) {
            assert!(Arc::ptr_eq(&a.0, &b.0));
        }
        let regular = fs.read_file_snapshot("/file", 8).await.unwrap().unwrap();
        assert_eq!(file.content_tag, regular.content_tag);
        assert_eq!(file.stats, regular.stats);
        assert_eq!(regular.bytes, b"abcd1234");
        fs.write_file("/file", b"efgh5678").await.unwrap();
        let latest = fs.try_cached_file_snapshot("/file", 8).unwrap().unwrap();
        assert_ne!(latest.content_tag, file.content_tag);
        assert_eq!(latest.bytes[0].as_ref(), b"efgh");
        fs.truncate("/file", 6).await.unwrap();
        assert!(fs.try_cached_file_snapshot("/file", 8).unwrap().is_none());
        assert_eq!(
            fs.read_file_snapshot("/file", 8)
                .await
                .unwrap()
                .unwrap()
                .bytes,
            b"efgh56"
        );
        fs.write_file("/many", &[42; 36]).await.unwrap();
        assert!(fs.try_cached_file_snapshot("/many", 36).unwrap().is_none());
        fs.write_file("/hole", b"abcd").await.unwrap();
        fs.truncate("/hole", 8).await.unwrap();
        assert!(fs.try_cached_file_snapshot("/hole", 8).unwrap().is_none());
        fs.write_file("/file", b"short").await.unwrap();
        blocks.clear().await;
        assert!(fs.try_cached_file_snapshot("/file", 8).unwrap().is_none());
        assert_eq!(
            fs.read_file_snapshot("/file", 8)
                .await
                .unwrap()
                .unwrap()
                .bytes,
            b"short"
        );
        fs.unlink("/file").await.unwrap();
        fs.shutdown().await.unwrap();
        assert_eq!(file.bytes[0].as_ref(), b"abcd");
        assert_eq!(file.bytes[1].as_ref(), b"1234");
    }

    #[tokio::test]
    async fn shared_reads_reject_incomplete_or_misaligned_provider_results() {
        use mount_rs_core::storage::{BlockId, SharedBlock};
        struct Bad(MemoryBlockStore, bool);
        #[async_trait]
        impl BlockStore for Bad {
            fn durable(&self) -> bool {
                self.0.durable()
            }
            async fn put(&self, bytes: &[u8]) -> Result<BlockId> {
                self.0.put(bytes).await
            }
            async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
                self.0.get(id).await
            }
            async fn flush(&self) -> Result<()> {
                self.0.flush().await
            }
            async fn delete(&self, id: &BlockId) -> Result<()> {
                self.0.delete(id).await
            }
            fn try_share_blocks(&self, extents: &[BlockExtent]) -> Option<Vec<SharedBlock>> {
                assert_eq!(extents.len(), 2);
                // The total of six bytes is correct even when the two
                // block boundaries are wrong (3+3 instead of 4+2).
                Some(if self.1 {
                    vec![]
                } else {
                    vec![SharedBlock(Arc::new(vec![0; 3])); 2]
                })
            }
        }
        for empty in [false, true] {
            let fs = ChunkedFs::open(
                MemoryMetadataStore::new(),
                Bad(MemoryBlockStore::new(), empty),
                snapshot_options(),
            )
            .await
            .unwrap();
            fs.write_file("/file", b"abcdef").await.unwrap();
            assert_eq!(
                fs.try_cached_file_snapshot("/file", 6).unwrap_err().code,
                ErrorCode::Eio
            );
            assert_eq!(
                fs.read_file_snapshot("/file", 6)
                    .await
                    .unwrap()
                    .unwrap()
                    .bytes,
                b"abcdef"
            );
            fs.shutdown().await.unwrap();
        }
    }

    #[tokio::test]
    async fn shared_reads_obey_the_snapshot_lease_and_atime_rules() {
        for (options, enabled) in [
            (snapshot_options(), true),
            (
                snapshot_options().with_atime_policy(AtimePolicy::Strict),
                false,
            ),
            (
                snapshot_options().with_read_lease_cache_window(Duration::ZERO),
                false,
            ),
        ] {
            let blocks = CachedBlockStore::new(MemoryBlockStore::new(), 64, 16);
            let fs = ChunkedFs::open(MemoryMetadataStore::new(), blocks, options)
                .await
                .unwrap();
            fs.write_file("/file", b"test").await.unwrap();
            assert_eq!(
                fs.try_cached_file_snapshot("/file", 4).unwrap().is_some(),
                enabled
            );
            fs.cache_lease_deadline(None);
            assert!(fs.try_cached_file_snapshot("/file", 4).unwrap().is_none());
            fs.shutdown().await.unwrap();
        }
    }

    #[tokio::test]
    async fn file_snapshot_only_serves_eligible_files_within_the_read_budget() {
        for (opts, eligible) in [
            (snapshot_options(), true),
            (
                snapshot_options().with_atime_policy(AtimePolicy::Strict),
                false,
            ),
            (
                snapshot_options().with_read_lease_cache_window(Duration::ZERO),
                false,
            ),
        ] {
            let fs = ChunkedFs::open(MemoryMetadataStore::new(), MemoryBlockStore::new(), opts)
                .await
                .unwrap();
            fs.write_file("/file", b"data").await.unwrap();
            fs.write_file("/empty", b"").await.unwrap();
            fs.symlink("/file", "/alias").await.unwrap();
            for (path, max_bytes) in [("/", 64), ("/alias", 64), ("/file", 3)] {
                assert!(
                    fs.read_file_snapshot(path, max_bytes)
                        .await
                        .unwrap()
                        .is_none()
                );
            }
            for (path, bound) in [("/file", 4), ("/empty", 0)] {
                let result = fs.read_file_snapshot(path, bound).await.unwrap();
                assert_eq!(result.is_some(), eligible);
                if let Some(file) = result {
                    assert_eq!(file.bytes.len(), bound);
                    assert_eq!(file.stats.size, bound as u64);
                }
            }
            let held = fs.inner.lifecycle.write().await;
            assert!(fs.read_file_snapshot("/file", 4).await.unwrap().is_none());
            drop(held);
            fs.cache_lease_deadline(None);
            assert!(fs.read_file_snapshot("/file", 4).await.unwrap().is_none());
            fs.shutdown().await.unwrap();
        }
    }

    /// The operation gate (`ChunkedInner.gate`): a mutation takes its
    /// snapshot and publishes it under the gate, so a handle write that
    /// starts in between cannot publish first against the same revision.
    /// The mutation is held in the block flush that sits between its
    /// snapshot and its publication.
    #[test]
    fn a_handle_write_cannot_publish_between_a_mutations_snapshot_and_its_publication() {
        let blocks = ParkingBlockStore::new();
        let fs = block_on(ChunkedFs::open(
            MemoryMetadataStore::new(),
            blocks.clone(),
            options("gate-write-during-mutation"),
        ))
        .unwrap();
        block_on(fs.write_file("/file", b"abcd")).unwrap();
        let handle = block_on(fs.open("/file", "r+", 0)).unwrap();
        let waker = Waker::from(Arc::new(NoopWaker));
        let mut context = Context::from_waker(&waker);

        blocks.park_flushes.store(true, Ordering::SeqCst);
        let mut mutation = Box::pin(fs.mkdir("/directory", MkdirOptions::default()));
        assert!(matches!(
            Future::poll(mutation.as_mut(), &mut context),
            Poll::Pending
        ));
        // The mutation has its snapshot and has not published it.
        assert_eq!(blocks.parked.load(Ordering::SeqCst), 1);
        let mut write = Box::pin(handle.write(b"wxyz", Some(0)));
        assert!(matches!(
            Future::poll(write.as_mut(), &mut context),
            Poll::Pending
        ));
        blocks.park_flushes.store(false, Ordering::SeqCst);
        // Give the write every chance to publish before the mutation does.
        let started = Future::poll(write.as_mut(), &mut context);
        block_on(mutation).expect("a mutation that overlapped a write still commits");
        let written = match started {
            Poll::Ready(written) => written,
            Poll::Pending => block_on(write),
        };
        assert_eq!(written.expect("the write commits after the mutation"), 4);
        assert!(
            fs.lock_state().unwrap().failure.is_none(),
            "an overlapping write failed a healthy volume closed"
        );
        let mut bytes = [0; 4];
        assert_eq!(block_on(handle.read(&mut bytes, Some(0))).unwrap(), 4);
        assert_eq!(&bytes, b"wxyz");
        assert!(block_on(fs.stat("/directory")).unwrap().is_directory());
        block_on(handle.close()).unwrap();
        block_on(fs.shutdown()).unwrap();
    }

    /// The lifecycle gate (`ChunkedInner.lifecycle`): shutdown waits for a
    /// write that is still uploading its blocks, so the write publishes
    /// before the lease is released.
    #[test]
    fn shutdown_waits_for_a_write_that_is_uploading_blocks() {
        let metadata = MemoryMetadataStore::new();
        let blocks = ParkingBlockStore::new();
        let fs = block_on(ChunkedFs::open(
            metadata.clone(),
            blocks.clone(),
            options("lifecycle-drain"),
        ))
        .unwrap();
        block_on(fs.write_file("/file", b"abcd")).unwrap();
        let handle = block_on(fs.open("/file", "r+", 0)).unwrap();
        let waker = Waker::from(Arc::new(NoopWaker));
        let mut context = Context::from_waker(&waker);

        blocks.park_puts.store(true, Ordering::SeqCst);
        let mut write = Box::pin(handle.write(b"wxyz", Some(0)));
        assert!(matches!(
            Future::poll(write.as_mut(), &mut context),
            Poll::Pending
        ));
        assert_eq!(blocks.parked.load(Ordering::SeqCst), 1);
        // The write is inside its block upload, outside the operation gate.
        let mut shutdown = Box::pin(fs.shutdown());
        assert!(
            matches!(Future::poll(shutdown.as_mut(), &mut context), Poll::Pending),
            "shutdown returned while a write was still uploading its blocks"
        );
        blocks.park_puts.store(false, Ordering::SeqCst);
        assert_eq!(
            block_on(write).expect("the write publishes before shutdown releases the lease"),
            4
        );
        block_on(shutdown).unwrap();
        drop(handle);

        let reopened = block_on(ChunkedFs::open(
            metadata,
            blocks,
            options("lifecycle-drain-reopened"),
        ))
        .unwrap();
        let handle = block_on(reopened.open("/file", "r", 0)).unwrap();
        let mut bytes = [0; 4];
        assert_eq!(block_on(handle.read(&mut bytes, Some(0))).unwrap(), 4);
        assert_eq!(&bytes, b"wxyz");
        block_on(handle.close()).unwrap();
        block_on(reopened.shutdown()).unwrap();
    }

    /// The handle gate (`ChunkedHandle.gate`), cursor half: two cursor reads
    /// on one handle read consecutive ranges, never the same one.
    #[test]
    fn cursor_reads_on_one_handle_take_turns() {
        let blocks = ParkingBlockStore::new();
        let fs = block_on(ChunkedFs::open(
            MemoryMetadataStore::new(),
            blocks.clone(),
            options("handle-gate-cursor").with_atime_policy(AtimePolicy::NoAtime),
        ))
        .unwrap();
        block_on(fs.write_file("/file", b"abcdefgh")).unwrap();
        let handle = block_on(fs.open("/file", "r", 0)).unwrap();
        let waker = Waker::from(Arc::new(NoopWaker));
        let mut context = Context::from_waker(&waker);

        let (mut one, mut two) = ([0_u8; 4], [0_u8; 4]);
        blocks.park_gets.store(true, Ordering::SeqCst);
        let counts = {
            let mut first = Box::pin(handle.read(&mut one, None));
            let mut second = Box::pin(handle.read(&mut two, None));
            // The first read has loaded the cursor and is inside its block
            // read when the second one starts.
            assert!(matches!(
                Future::poll(first.as_mut(), &mut context),
                Poll::Pending
            ));
            assert_eq!(blocks.parked.load(Ordering::SeqCst), 1);
            assert!(matches!(
                Future::poll(second.as_mut(), &mut context),
                Poll::Pending
            ));
            blocks.park_gets.store(false, Ordering::SeqCst);
            block_on_all(vec![first, second])
        };
        assert!(counts.iter().all(|count| matches!(count, Ok(4))));
        assert_eq!(
            (&one, &two),
            (b"abcd", b"efgh"),
            "two cursor reads on one handle returned the same range"
        );
        assert_eq!(block_on(handle.read(&mut one, None)).unwrap(), 0);
        block_on(handle.close()).unwrap();
        block_on(fs.shutdown()).unwrap();
    }

    /// The handle gate (`ChunkedHandle.gate`), close half: two closes of one
    /// handle release one open reference, not two. The window is a few
    /// instructions inside `close` with no seam to park in, so this is a
    /// race loop: two threads close the same handle from a spinning start.
    #[test]
    fn two_closes_of_one_handle_release_one_reference() {
        let fs = block_on(ChunkedFs::open(
            MemoryMetadataStore::new(),
            MemoryBlockStore::new(),
            options("handle-gate-close").with_atime_policy(AtimePolicy::NoAtime),
        ))
        .unwrap();
        block_on(fs.write_file("/file", b"abcd")).unwrap();
        let kept = block_on(fs.open("/file", "r", 0)).unwrap();
        let inode = block_on(kept.stat()).unwrap().ino;
        for round in 0..100 {
            let closing = block_on(fs.open("/file", "r", 0)).unwrap();
            assert_eq!(fs.lock_state().unwrap().open_count(inode), 2);
            let ready = AtomicUsize::new(0);
            std::thread::scope(|scope| {
                for _ in 0..2 {
                    scope.spawn(|| {
                        ready.fetch_add(1, Ordering::SeqCst);
                        while ready.load(Ordering::SeqCst) < 2 {
                            std::hint::spin_loop();
                        }
                        block_on(closing.close()).unwrap();
                    });
                }
            });
            assert_eq!(
                fs.lock_state().unwrap().open_count(inode),
                1,
                "round {round}: two closes of one handle released the other handle's reference"
            );
        }
        let mut bytes = [0; 4];
        assert_eq!(block_on(kept.read(&mut bytes, Some(0))).unwrap(), 4);
        block_on(kept.close()).unwrap();
        assert!(!fs.lock_state().unwrap().any_open());
        block_on(fs.shutdown()).unwrap();
    }
}

#[cfg(all(test, unix))]
mod delegated_generation_tests {
    use super::*;
    use futures_lite::future::block_on;
    use mount_rs_sqlite::{SqliteBlockStore, SqliteMetadataStore};

    #[test]
    fn delegated_unlink_and_rename_leave_other_names_readable() {
        block_on(async {
            let path = std::env::temp_dir().join(format!(
                "mount-rs-grant-named-{}-{}",
                std::process::id(),
                now_ms()
            ));
            std::fs::create_dir(&path).unwrap();
            let fs = ChunkedFs::open(
                SqliteMetadataStore::open(path.join("metadata.db")).unwrap(),
                SqliteBlockStore::open(path.join("blocks.db")).unwrap(),
                ChunkedOptions::fixed("named", 4096)
                    .unwrap()
                    .with_checkout_path("/"),
            )
            .await
            .unwrap();
            fs.write_file("/kept", b"original").await.unwrap();
            let inode = fs.stat("/kept").await.unwrap().ino;
            fs.link("/kept", "/drop").await.unwrap();
            fs.unlink("/drop").await.unwrap();
            assert_eq!(fs.read_file("/kept").await.unwrap(), b"original");
            fs.link("/kept", "/replace").await.unwrap();
            fs.write_file("/new", b"new bytes").await.unwrap();
            fs.rename("/new", "/replace").await.unwrap();
            let kept = fs.stat("/kept").await.unwrap();
            assert_eq!(kept.ino, inode);
            assert_eq!(kept.nlink, 1);
            assert_eq!(fs.read_file("/kept").await.unwrap(), b"original");
            assert_eq!(fs.read_file("/replace").await.unwrap(), b"new bytes");
            fs.unlink("/kept").await.unwrap();
            fs.checkin_scope().await.unwrap();
            fs.shutdown().await.unwrap();
            drop(fs);
            std::fs::remove_dir_all(path).unwrap();
        });
    }

    #[test]
    fn generation_overflow_never_claims_or_releases_authority() {
        block_on(async {
            let path = std::env::temp_dir().join(format!(
                "mount-rs-grant-generation-{}-{}",
                std::process::id(),
                now_ms()
            ));
            std::fs::create_dir(&path).unwrap();
            let fs = ChunkedFs::open(
                SqliteMetadataStore::open(path.join("metadata.db")).unwrap(),
                SqliteBlockStore::open(path.join("blocks.db")).unwrap(),
                ChunkedOptions::fixed("overflow", 4096)
                    .unwrap()
                    .with_checkout_path("/"),
            )
            .await
            .unwrap();
            let grant = fs.delegation_status().await.unwrap().unwrap();
            fs.inner
                .delegation_generation
                .store(u64::MAX, Ordering::SeqCst);
            assert_eq!(
                fs.checkin_scope().await.unwrap_err().code,
                ErrorCode::Eoverflow
            );
            assert_eq!(
                fs.metadata_store()
                    .delegation_state()
                    .await
                    .unwrap()
                    .unwrap()
                    .grants[&grant.token.root],
                grant
            );
            fs.inner.delegation_generation.store(1, Ordering::SeqCst);
            fs.checkin_scope().await.unwrap();
            fs.inner
                .delegation_generation
                .store(u64::MAX, Ordering::SeqCst);
            assert_eq!(
                fs.checkout_scope("/").await.unwrap_err().code,
                ErrorCode::Eoverflow
            );
            assert!(
                fs.metadata_store()
                    .delegation_state()
                    .await
                    .unwrap()
                    .unwrap()
                    .grants
                    .is_empty()
            );
            fs.shutdown().await.unwrap();
            drop(fs);
            std::fs::remove_dir_all(path).unwrap();
        });
    }
    #[test]
    fn stale_local_candidate_rebases_instead_of_denied_outside_delta() {
        block_on(async {
            let path = std::env::temp_dir().join(format!(
                "mount-rs-grant-rebase-{}-{}",
                std::process::id(),
                now_ms()
            ));
            std::fs::create_dir(&path).unwrap();
            let metadata = SqliteMetadataStore::open(path.join("metadata.db")).unwrap();
            let blocks = SqliteBlockStore::open(path.join("blocks.db")).unwrap();
            let options = ChunkedOptions::fixed("bootstrap", 4096)
                .unwrap()
                .with_checkout_path("/");
            let bootstrap = ChunkedFs::open(metadata.clone(), blocks.clone(), options)
                .await
                .unwrap();
            bootstrap
                .mkdir("/a", MkdirOptions::default())
                .await
                .unwrap();
            bootstrap
                .mkdir("/b", MkdirOptions::default())
                .await
                .unwrap();
            bootstrap.checkin_scope().await.unwrap();
            let a = ChunkedFs::open(
                metadata.clone(),
                blocks.clone(),
                ChunkedOptions::fixed("a", 4096)
                    .unwrap()
                    .with_checkout_path("/a"),
            )
            .await
            .unwrap();
            let b = ChunkedFs::open(
                metadata,
                blocks,
                ChunkedOptions::fixed("b", 4096)
                    .unwrap()
                    .with_checkout_path("/b"),
            )
            .await
            .unwrap();
            let (mut candidate, revision) = a.snapshot().unwrap();
            let inode = resolve(&candidate, "/a", true, "test").unwrap();
            candidate.nodes.get_mut(&inode).unwrap().stats.mtime_ms += 1;
            b.write_file("/b/new", b"disjoint").await.unwrap();
            a.refresh_concurrent_namespace().await.unwrap();
            assert_eq!(
                a.publish_namespace_durable(revision, candidate, false, &NO_REMOVALS)
                    .await
                    .unwrap_err()
                    .code,
                ErrorCode::Eagain
            );
            a.write_file("/a/own", b"still usable").await.unwrap();
            let (mut candidate, revision) = a.snapshot().unwrap();
            candidate.nodes.get_mut(&inode).unwrap().stats.mtime_ms += 1;
            let handle = b.open("/b/new", "r+", 0).await.unwrap();
            b.unlink("/b/new").await.unwrap();
            // Authority now contains B's orphan but A has not loaded that namespace.
            assert_eq!(
                a.publish_namespace_durable(revision, candidate, false, &NO_REMOVALS)
                    .await
                    .unwrap_err()
                    .code,
                ErrorCode::Eagain
            );
            handle.close().await.unwrap();
            a.write_file("/a/own", b"still usable").await.unwrap();
            a.shutdown().await.unwrap();
            b.shutdown().await.unwrap();
            bootstrap.shutdown().await.unwrap();
            drop(a);
            drop(b);
            drop(bootstrap);
            std::fs::remove_dir_all(path).unwrap();
        });
    }
}
