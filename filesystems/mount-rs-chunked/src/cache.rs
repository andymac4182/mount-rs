//! Bounded process-local cache for immutable blocks.
use async_trait::async_trait;
use mount_rs_core::Result;
use mount_rs_core::storage::{BlockId, BlockStore};
use mount_rs_core::turn_gate::TurnGate;
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

/// Byte and entry bounds both apply. Zero for either bound disables caching.
/// Writes are acknowledged by the backing store before entering the cache;
/// flush always reaches that store. This cache does not add durability.
///
/// Each instance is scoped to exactly one backing provider/volume. All users
/// reclaiming its blocks must call this wrapper's delete, not bypass it.
/// Immutable blocks cannot be externally overwritten under an existing ID.
/// Concurrent misses for one block can share a fill when the table has a
/// slot and the cache admits the result. Cancellation releases fill ownership.
/// Waiters retry if the leader fails or the index skips the insertion.
/// Oversized blocks are not retained and therefore cannot share completed data.
/// Cache misses can overlap immutable puts and flushes. Puts and flushes go
/// straight to the backing store, as they do uncached: a flush covers every
/// put acknowledged before it was called, which is the `BlockStore`
/// contract and the backing store's to keep. Deletion and clearing wait for no backing
/// I/O and stall none: a miss or a put that overlaps a deletion of a block in
/// the same stripe is simply not cached (see `Front::deletes`), which is what
/// prevents stale repopulation. Hits do not wait for backing I/O, and they
/// share the cache index: a hit records its recency in the entry itself, so
/// concurrent hits never exclude each other. The LRU order is re-linked lazily
/// by the writers that need it (insertion and eviction).
///
/// Blocks waiting for the cache index have their own bound. At most
/// one batch of puts, up to the configured entry and byte limits,
/// can be queued in addition to resident data. When full, skip caching
/// the new copy. Backing store reads and writes still complete.
/// Use one wrapper per volume, shared by Arc.
/// The cache contents live only in memory.
pub struct CachedBlockStore<B: ?Sized> {
    backing: Arc<B>,
    max_bytes: usize,
    max_entries: usize,
    index: Arc<Index>,
    fills: Arc<Fills>,
    front: Arc<Front>,
}

impl<B: ?Sized> Clone for CachedBlockStore<B> {
    fn clone(&self) -> Self {
        Self {
            backing: self.backing.clone(),
            max_bytes: self.max_bytes,
            max_entries: self.max_entries,
            index: self.index.clone(),
            fills: self.fills.clone(),
            front: self.front.clone(),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BlockCacheStats {
    /// Reads served on the first lookup, even if the entry is later evicted.
    pub hits: u64,
    /// First lookups that missed, including those served by a concurrent fill.
    pub misses: u64,
    pub evictions: u64,
    pub resident_bytes: usize,
    pub resident_entries: usize,
    /// Completed backing gets, including failures; cancelled calls are excluded.
    pub backing_gets_completed: u64,
    pub backing_gets_failed: u64,
    pub backing_read_bytes: u64,
    /// Sum of completed backing-get durations, not wall time or a percentile.
    pub backing_get_nanoseconds: u64,
}

// Keep the block in the eviction order. The lookup index only
// needs its position. A hit looks only at the shared front table.
type Position = (u64, u64);
type Positions = BTreeMap<BlockId, Position>;
type Recency = BTreeMap<Position, Arc<Hot>>;

const FILL_SLOTS: usize = 256;
const FILL_PROBE: usize = 8;

/// One slot of the fill table: an in-flight backing read that concurrent
/// misses for a block share.
#[derive(Default)]
struct Fill {
    /// Hash of the block the slot's current sharers are reading.
    key: AtomicU64,
    /// Held exclusively by whichever miss is reading the backing store; the
    /// others queue here and find the block cached when their turn comes.
    turn: TurnGate,
    /// Misses currently using this slot. Zero means the slot is free.
    sharers: std::sync::atomic::AtomicUsize,
}

/// In-flight fills, found without a lock: a fixed table of slots probed
/// from the block's hash. After table initialization, joining or leaving
/// a fill only updates the slot's count. A miss never touches the cache
/// index to register itself, so cold reads do not stall hits on other blocks.
///
/// Sharing a fill is an optimisation, not an invariant. A miss that finds
/// its probe window full reads the backing store unshared, and two misses
/// racing a completing fill may each read once. A slot is matched by hash
/// and can change hands between a miss's look and its join, so two misses
/// for different blocks can end up taking turns in one slot; each still
/// looks for, and reads, its own block.
struct Fills {
    // A drive serving uploads and cache hits needs no backing-read
    // gates. Allocate once, on the first miss with caching enabled.
    slots: std::sync::OnceLock<Box<[Fill]>>,
    size: usize,
}

impl Fills {
    fn new(max_entries: usize) -> Self {
        // Sharing is opportunistic. Keep at least 32 slots for a burst
        // against a small cache and up to the original 256 slots for
        // larger caches. A full window only skips coalescing.
        let size = max_entries
            .saturating_mul(2)
            .clamp(32, FILL_SLOTS)
            .next_power_of_two();
        Self {
            size,
            slots: std::sync::OnceLock::new(),
        }
    }

    fn key(id: &BlockId) -> u64 {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        id.0.hash(&mut hasher);
        hasher.finish()
    }

    fn window(&self, key: u64) -> impl Iterator<Item = &Fill> {
        let start = key as usize;
        let slots = self
            .slots
            .get_or_init(|| (0..self.size).map(|_| Fill::default()).collect());
        (0..FILL_PROBE).map(move |step| &slots[start.wrapping_add(step) & (slots.len() - 1)])
    }

    fn join(&self, id: &BlockId) -> Option<FillRef<'_>> {
        let key = Self::key(id);
        // A fill for this block that still has sharers.
        for fill in self.window(key) {
            if fill.key.load(Ordering::Acquire) != key {
                continue;
            }
            let mut sharers = fill.sharers.load(Ordering::Acquire);
            while sharers != 0 {
                match fill.sharers.compare_exchange_weak(
                    sharers,
                    sharers + 1,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => return Some(FillRef { fill }),
                    Err(current) => sharers = current,
                }
            }
        }
        // Otherwise a free slot.
        for fill in self.window(key) {
            if fill
                .sharers
                .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                fill.key.store(key, Ordering::Release);
                return Some(FillRef { fill });
            }
        }
        None
    }

    #[cfg(test)]
    fn sharers(&self, id: &BlockId) -> usize {
        let key = Self::key(id);
        self.window(key)
            .find(|fill| fill.key.load(Ordering::Acquire) == key)
            .map_or(0, |fill| fill.sharers.load(Ordering::Acquire))
    }
}

/// One miss's share of a fill. The last sharer to leave frees the slot; a
/// cancelled leader leaves it in use for the misses still queued behind it.
struct FillRef<'a> {
    fill: &'a Fill,
}

impl Drop for FillRef<'_> {
    fn drop(&mut self) {
        self.fill.sharers.fetch_sub(1, Ordering::AcqRel);
    }
}

/// What a hit needs from a cached block. Shared between the index and
/// the lock-free table in front of it.
struct Hot {
    id: BlockId,
    bytes: Arc<Vec<u8>>,
    /// Epoch of the latest hit. Written at most once per epoch, so repeated
    /// hits on a hot block share its cache line without bouncing it.
    used: AtomicU64,
}

impl Hot {
    fn touch(&self, epoch: u64) {
        if self.used.load(Ordering::Relaxed) != epoch {
            self.used.store(epoch, Ordering::Relaxed);
        }
    }
}

const FRONT_PROBE: usize = 8;

/// Stripes of the delete generation; see `Front::deletes`.
const DELETE_STRIPES: usize = 64;

/// A copy of every stripe's generation, taken by a put, which does not know
/// its block's id (and so its stripe) until the backing store has answered.
type Generations = [u64; DELETE_STRIPES];

fn tail_hash(id: &BlockId) -> u64 {
    // Ids are digests or counters: their tail varies the most.
    let bytes = id.0.as_bytes();
    let tail = &bytes[bytes.len().saturating_sub(16)..];
    let hash = tail.iter().fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01b3)
    });
    hash ^ (hash >> 29)
}

// Space eight sets of counters 128 bytes apart to avoid false sharing (1 KiB total).
// A thread chooses its lane once for all caches. Threads can share a
// lane, and a task may switch lanes when it resumes on a different thread.
const READ_LANES: usize = 8;

#[derive(Default)]
#[repr(align(128))]
struct ReadLane {
    hits: AtomicU64,
    misses: AtomicU64,
    backing_gets_completed: AtomicU64,
    backing_gets_failed: AtomicU64,
    backing_read_bytes: AtomicU64,
    backing_get_nanoseconds: AtomicU64,
}

fn read_lane() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static LANE: usize = NEXT.fetch_add(1, Ordering::Relaxed) % READ_LANES;
    }
    LANE.try_with(|lane| *lane).unwrap_or(0)
}

/// Cached blocks, findable without the index lock: a fixed table of atomic
/// slots probed from the block id's hash. A hit loads one slot, compares the
/// id and copies out of the block it guards. Readers can share the
/// same block without waiting for the index.
///
/// Every cached block is published here, so a lookup that finds nothing in
/// its probe window is a miss and never consults the index. The index keeps
/// the bounds and the eviction order; whoever has the index's turn publishes
/// each entry here and retracts it before releasing its payload. When a
/// block's probe window is full, the index evicts the least recently used
/// block in that window to make room.
///
/// The counters are here for the same reason: `stats` reads them without
/// taking the index's turn.
struct Front {
    slots: Box<[arc_swap::ArcSwapOption<Hot>]>,
    /// The index's current sequence, for hits to stamp recency with.
    epoch: AtomicU64,
    /// Delete generations, striped by block id. This is what keeps a deleted
    /// block out of the cache without excluding backing I/O.
    ///
    /// Written only by whoever has the index's turn: a delete advances its
    /// block's stripe once before it calls the backing store and once after
    /// the backing store has answered (or the delete was cancelled), removing
    /// the block from the index in the same turn each time. A miss or a put
    /// reads the generation before it calls the backing store, and the entry
    /// it queues carries that reading; the index files the entry only if the
    /// stripe still has that generation.
    ///
    /// Filing and both advances happen inside the turn, so they are totally
    /// ordered. An entry whose reading predates a delete's second advance is
    /// either filed before that advance, and removed by it, or filed after
    /// it, and dropped as stale. An entry whose reading follows the second
    /// advance comes from a backing call that began after the backing delete
    /// had answered. So once a delete has returned, the cache holds nothing
    /// that was read or written before the backing store deleted the block.
    deletes: Box<[AtomicU64]>,
    // Keep the counters alive across replacements. A reader can retain
    // the old block even after a writer has removed it from the table.
    lanes: [ReadLane; READ_LANES],
    /// Written by the index after each turn.
    evictions: AtomicU64,
    resident_bytes: AtomicU64,
    resident_entries: AtomicU64,
}

impl Front {
    fn new(max_entries: usize) -> Self {
        // Four slots per entry keep nearly every probe window short of full.
        let slots = max_entries
            .saturating_mul(4)
            .clamp(64, 1 << 20)
            .next_power_of_two();
        Self {
            slots: (0..slots)
                .map(|_| arc_swap::ArcSwapOption::empty())
                .collect(),
            epoch: AtomicU64::new(0),
            deletes: (0..DELETE_STRIPES).map(|_| AtomicU64::new(0)).collect(),
            lanes: Default::default(),
            evictions: AtomicU64::new(0),
            resident_bytes: AtomicU64::new(0),
            resident_entries: AtomicU64::new(0),
        }
    }

    fn stats(&self) -> BlockCacheStats {
        let mut stats = BlockCacheStats {
            evictions: self.evictions.load(Ordering::Relaxed),
            resident_bytes: self.resident_bytes.load(Ordering::Relaxed) as usize,
            resident_entries: self.resident_entries.load(Ordering::Relaxed) as usize,
            ..BlockCacheStats::default()
        };
        for lane in &self.lanes {
            stats.hits = stats.hits.saturating_add(lane.hits.load(Ordering::Relaxed));
            stats.misses = stats
                .misses
                .saturating_add(lane.misses.load(Ordering::Relaxed));
            stats.backing_gets_completed = stats
                .backing_gets_completed
                .saturating_add(lane.backing_gets_completed.load(Ordering::Relaxed));
            stats.backing_gets_failed = stats
                .backing_gets_failed
                .saturating_add(lane.backing_gets_failed.load(Ordering::Relaxed));
            stats.backing_read_bytes = stats
                .backing_read_bytes
                .saturating_add(lane.backing_read_bytes.load(Ordering::Relaxed));
            stats.backing_get_nanoseconds = stats
                .backing_get_nanoseconds
                .saturating_add(lane.backing_get_nanoseconds.load(Ordering::Relaxed));
        }
        stats
    }

    fn window(&self, id: &BlockId) -> impl Iterator<Item = &arc_swap::ArcSwapOption<Hot>> {
        let start = tail_hash(id) as usize;
        let mask = self.slots.len() - 1;
        (0..FRONT_PROBE).map(move |step| &self.slots[start.wrapping_add(step) & mask])
    }

    fn stripe(id: &BlockId) -> usize {
        // The high bits: the low ones choose the probe window.
        (tail_hash(id) >> 32) as usize % DELETE_STRIPES
    }

    /// The block's delete generation, to be read before the backing call
    /// whose result will be queued for the index.
    fn generation(&self, id: &BlockId) -> u64 {
        self.deletes[Self::stripe(id)].load(Ordering::SeqCst)
    }

    /// Every stripe's generation, for a put: read before the backing call.
    fn generations(&self) -> Generations {
        std::array::from_fn(|stripe| self.deletes[stripe].load(Ordering::SeqCst))
    }

    /// Runs `read` on the cached block, if it is published here.
    #[inline]
    fn hit<R>(&self, id: &BlockId, count_hit: bool, read: impl FnOnce(&[u8]) -> R) -> Option<R> {
        self.with_bytes(id, count_hit, |bytes| read(bytes.as_slice()))
    }

    #[inline]
    fn with_bytes<R>(
        &self,
        id: &BlockId,
        count_hit: bool,
        read: impl FnOnce(&Arc<Vec<u8>>) -> R,
    ) -> Option<R> {
        for slot in self.window(id) {
            let hot = slot.load();
            if let Some(hot) = hot.as_deref()
                && hot.id == *id
            {
                hot.touch(self.epoch.load(Ordering::Relaxed) | 1);
                if count_hit {
                    self.lanes[read_lane()].hits.fetch_add(1, Ordering::Relaxed);
                }
                return Some(read(&hot.bytes));
            }
        }
        None
    }

    /// Index only. When the block's probe window has no free slot, returns
    /// the least recently used block in it, which the index evicts.
    fn crowded(&self, id: &BlockId) -> Option<Arc<Hot>> {
        // The index turn keeps slot membership stable. Avoid copying
        // every candidate ID, especially if a later slot turns out
        // to be free and we never evict anything.
        let mut oldest = None;
        for slot in self.window(id) {
            let hot = slot.load();
            let used = hot.as_deref()?.used.load(Ordering::Relaxed);
            if oldest.as_ref().is_none_or(|(least, _)| used < *least) {
                oldest = Some((used, slot));
            }
        }
        oldest?.1.load_full()
    }

    /// Index only, after `crowded` returned `None` for this block.
    fn publish(&self, hot: &Arc<Hot>) {
        if let Some(slot) = self.window(&hot.id).find(|slot| slot.load().is_none()) {
            slot.store(Some(Arc::clone(hot)));
        }
    }

    /// Index writers only.
    fn retract(&self, hot: &Arc<Hot>) {
        for slot in self.window(&hot.id) {
            if slot
                .load()
                .as_ref()
                .is_some_and(|held| Arc::ptr_eq(held, hot))
            {
                slot.store(None);
            }
        }
    }
}

struct State {
    entries: Positions,
    /// Eviction order by (epoch of last known use, link sequence). A key may
    /// trail its entry's `used` epoch; eviction re-links such entries before
    /// choosing a victim, so hits never write to this map.
    recency: Recency,
    front: Arc<Front>,
    /// Advances by two on each insertion, so the odd value a hit records is
    /// always newer than every link made before it. Hits only read it.
    sequence: AtomicU64,
    // The last sweep uses existing lookup counters and the insertion
    // sequence. The request path needs no clock reads or extra counters.
    idle: Option<IdleSample>,
    /// Evictions and residency are maintained under the index turn.
    stats: BlockCacheStats,
}
struct IdleSample {
    since: std::time::Instant,
    hits: u64,
    misses: u64,
    sequence: u64,
}

impl State {
    // Reuse the lookup table allocated for this drive. A default State
    // would also allocate a temporary table and discard it immediately.
    fn new(front: Arc<Front>) -> Self {
        Self {
            entries: BTreeMap::new(),
            recency: Recency::new(),
            front,
            sequence: AtomicU64::new(0),
            idle: None,
            stats: BlockCacheStats::default(),
        }
    }

    fn idle_for(&mut self, now: std::time::Instant, period: std::time::Duration) -> bool {
        if self.entries.is_empty() {
            self.idle = None;
            return false;
        }
        let stats = self.front.stats();
        let sequence = *self.sequence.get_mut();
        if let Some(previous) = &self.idle
            && previous.hits == stats.hits
            && previous.misses == stats.misses
            && previous.sequence == sequence
        {
            return now.saturating_duration_since(previous.since) >= period;
        }
        self.idle = Some(IdleSample {
            since: now,
            hits: stats.hits,
            misses: stats.misses,
            sequence,
        });
        false
    }

    fn retire(&mut self, hot: Arc<Hot>) -> Arc<Vec<u8>> {
        self.front.retract(&hot);
        self.stats.resident_bytes -= hot.bytes.len();
        self.stats.resident_entries -= 1;
        // The table's reference is gone; a hit that still guards the block
        // keeps it alive until it has copied its range.
        match Arc::try_unwrap(hot) {
            Ok(hot) => hot.bytes,
            Err(hot) => Arc::clone(&hot.bytes),
        }
    }
    fn remove(&mut self, id: &BlockId) -> Option<Arc<Vec<u8>>> {
        let position = self.entries.remove(id)?;
        let hot = self
            .recency
            .remove(&position)
            .expect("cached block has an eviction position");
        Some(self.retire(hot))
    }
    /// One phase of a delete: makes every entry for this block's stripe
    /// that is still on its way to the index stale, and removes the block.
    /// See `Front::deletes`.
    fn invalidate(&mut self, id: &BlockId) -> Option<Arc<Vec<u8>>> {
        self.front.deletes[Front::stripe(id)].fetch_add(1, Ordering::SeqCst);
        self.remove(id)
    }
    /// Empties the cache and makes every entry still on its way stale.
    fn invalidate_all(&mut self) -> (Vec<Arc<Vec<u8>>>, Positions) {
        for stripe in self.front.deletes.iter() {
            stripe.fetch_add(1, Ordering::SeqCst);
        }
        self.clear()
    }
    /// Empties the cache, returning what the caller should free once it
    /// has released the index lock.
    fn clear(&mut self) -> (Vec<Arc<Vec<u8>>>, Positions) {
        let payloads = std::mem::take(&mut self.recency)
            .into_values()
            .map(|hot| self.retire(hot))
            .collect();
        *self.sequence.get_mut() = 0;
        self.idle = None;
        self.front.epoch.store(0, Ordering::Relaxed);
        (payloads, std::mem::take(&mut self.entries))
    }
    fn next_sequence(&mut self) -> u64 {
        let sequence = self.sequence.get_mut();
        *sequence += 2;
        self.front.epoch.store(*sequence, Ordering::Relaxed);
        *sequence
    }
    /// Makes this turn's totals visible to `Front::stats`.
    fn publish_counts(&self) {
        let front = &self.front;
        front
            .evictions
            .store(self.stats.evictions, Ordering::Relaxed);
        front
            .resident_bytes
            .store(self.stats.resident_bytes as u64, Ordering::Relaxed);
        front
            .resident_entries
            .store(self.stats.resident_entries as u64, Ordering::Relaxed);
    }
    /// Removes the least recently used entry, first re-linking entries that
    /// were hit in a later epoch than the one they are filed under.
    fn evict_oldest(&mut self) -> Option<Arc<Vec<u8>>> {
        loop {
            let (key, hot) = self.recency.pop_first()?;
            let used = hot.used.load(Ordering::Relaxed);
            if used > key.0 {
                let linked = (used, self.next_sequence());
                *self
                    .entries
                    .get_mut(&hot.id)
                    .expect("cached block is indexed") = linked;
                self.recency.insert(linked, hot);
                continue;
            }
            self.entries.remove(&hot.id);
            return Some(self.retire(hot));
        }
    }
    fn insert(
        &mut self,
        id: BlockId,
        bytes: Arc<Vec<u8>>,
        max_bytes: usize,
        max_entries: usize,
    ) -> Vec<Arc<Vec<u8>>> {
        if max_entries == 0 || max_bytes == 0 || bytes.len() > max_bytes {
            return vec![bytes];
        }
        // Sequences only order entries, so restarting them needs an empty cache.
        let mut retired = Vec::new();
        if *self.sequence.get_mut() >= u64::MAX / 2 {
            retired = self.clear().0;
        }
        let sequence = self.next_sequence();
        retired.extend(self.remove(&id));
        while self.stats.resident_entries >= max_entries
            || self.stats.resident_bytes > max_bytes - bytes.len()
        {
            let Some(oldest) = self.evict_oldest() else {
                break;
            };
            retired.push(oldest);
            self.stats.evictions = self.stats.evictions.saturating_add(1);
        }
        while let Some(crowding) = self.front.crowded(&id) {
            let Some(evicted) = self.remove(&crowding.id) else {
                break;
            };
            retired.push(evicted);
            self.stats.evictions = self.stats.evictions.saturating_add(1);
        }
        self.stats.resident_bytes += bytes.len();
        self.stats.resident_entries += 1;
        let linked = (sequence, sequence);
        let hot = Arc::new(Hot {
            id: id.clone(),
            bytes,
            used: AtomicU64::new(sequence),
        });
        self.front.publish(&hot);
        self.recency.insert(linked, hot);
        self.entries.insert(id, linked);
        retired
    }
}

/// A put or completed miss tries the index once, then queues its copy
/// if space permits. Lookups and statistics read `Front` directly.
/// Only deletes and clears wait for the index. Limit how many waiting
/// entries a thread files after releasing its turn.
const SETTLE_LIMIT: usize = 4;

struct PendingFills {
    entries: crossbeam_queue::ArrayQueue<(BlockId, Arc<Vec<u8>>, u64)>,
    bytes: AtomicUsize,
}

struct Index {
    busy: std::sync::atomic::AtomicBool,
    state: std::cell::UnsafeCell<State>,
    // Only contended drives need storage for entries awaiting the index.
    arriving: std::sync::OnceLock<PendingFills>,
    sharing: AtomicUsize,
    max_bytes: usize,
    max_entries: usize,
}

// SAFETY: `state` is only reached through `Turn`, and `busy` admits one
// `Turn` at a time; `State` itself is `Send`.
unsafe impl Sync for Index {}

/// The index, for the one thread whose turn it is.
struct Turn<'a>(&'a Index);

impl std::ops::Deref for Turn<'_> {
    type Target = State;
    fn deref(&self) -> &State {
        // SAFETY: this `Turn` is the only one; see `Index::try_turn`.
        unsafe { &*self.0.state.get() }
    }
}

impl std::ops::DerefMut for Turn<'_> {
    fn deref_mut(&mut self) -> &mut State {
        // SAFETY: as in `deref`, and `&mut self` excludes other borrows.
        unsafe { &mut *self.0.state.get() }
    }
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        self.publish_counts();
        self.0.busy.store(false, Ordering::Release);
    }
}

// A cache miss should not require two independent copies of each
// queued write. Bound extra bytes held by callers waiting for the
// provider, including completed futures that have not been polled.
struct Sharing<'a> {
    total: &'a AtomicUsize,
    charge: usize,
}

impl Drop for Sharing<'_> {
    fn drop(&mut self) {
        self.total.fetch_sub(self.charge, Ordering::Relaxed);
    }
}

impl Index {
    fn reserve_share(&self, len: usize) -> Option<Sharing<'_>> {
        self.reserve_group(len, 1)
    }

    fn reserve_group(&self, len: usize, entries: usize) -> Option<Sharing<'_>> {
        // Called only for cacheable puts. Charge at least one slot, even
        // for empty data. One atomic then bounds both bytes and entries.
        let limit = self.max_entries.min(super::MAX_WRITE_PUTS);
        if limit == 0 || self.max_bytes == 0 {
            return None;
        }
        let charge = len.max(self.max_bytes.div_ceil(limit).checked_mul(entries)?);
        self.sharing
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(charge)
                    .filter(|next| *next <= self.max_bytes)
            })
            .ok()?;
        Some(Sharing {
            total: &self.sharing,
            charge,
        })
    }

    fn try_turn(&self) -> Option<Turn<'_>> {
        self.busy
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .ok()
            .map(|_| Turn(self))
    }

    /// Files up to `limit` queued entries. Returns how many it filed and
    /// what the caller should free once it has given the turn up.
    fn file_arrivals(&self, state: &mut State, limit: usize) -> (usize, Vec<Arc<Vec<u8>>>) {
        let mut retired = Vec::new();
        let Some(pending) = self.arriving.get() else {
            return (0, retired);
        };
        let mut filed = 0;
        let mut consumed = 0;
        while filed < limit.min(pending.entries.capacity())
            && let Some((id, bytes, generation)) = pending.entries.pop()
        {
            consumed += bytes.len();
            // The stripe is only written inside the turn, which this is.
            if state.front.generation(&id) == generation {
                retired.extend(state.insert(id, bytes, self.max_bytes, self.max_entries));
            } else {
                // A delete began or ended since the backing call behind
                // this entry started: it may hold a deleted block.
                retired.push(bytes);
            }
            filed += 1;
        }
        // Keep reservations until the end of the batch. Otherwise
        // more arrivals can replace those bytes while we still hold
        // all the earlier evictions in the same list.
        if consumed != 0 {
            pending.bytes.fetch_sub(consumed, Ordering::Relaxed);
        }
        (filed, retired)
    }

    /// Drain up to `SETTLE_LIMIT` entries across all turns, including
    /// when the queue holds fewer entries than that and refills between
    /// turns. Another arrival, delete or clear can pick up the rest.
    fn settle(&self) {
        let mut remaining = SETTLE_LIMIT;
        while remaining != 0 && self.has_pending() {
            let Some(mut state) = self.try_turn() else {
                return;
            };
            let (filed, retired) = self.file_arrivals(&mut state, remaining);
            drop(state);
            drop(retired);
            if filed == 0 {
                return;
            }
            remaining -= filed;
        }
    }

    /// `generation` is the block's delete generation as it was before the
    /// backing call that produced `bytes` began.
    fn insert(&self, id: BlockId, bytes: Arc<Vec<u8>>, generation: u64) {
        if !self.has_pending()
            && let Some(mut state) = self.try_turn()
        {
            // Avoid a queue and a second eviction list on the common
            // path. Check the delete generation under the same turn
            // as the insertion.
            if state.front.generation(&id) == generation {
                let retired = state.insert(id, bytes, self.max_bytes, self.max_entries);
                drop(state);
                drop(retired);
            }
        } else {
            let pending = self.arriving.get_or_init(|| PendingFills {
                entries: crossbeam_queue::ArrayQueue::new(
                    self.max_entries.min(super::MAX_WRITE_PUTS),
                ),
                bytes: AtomicUsize::new(0),
            });
            let len = bytes.len();
            // The queue publishes its contents. Only the numeric bound
            // depends on this counter. Release the reservation on a full
            // queue, even if another producer won the last slot.
            if pending
                .bytes
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                    n.checked_add(len).filter(|total| *total <= self.max_bytes)
                })
                .is_ok()
                && pending.entries.push((id, bytes, generation)).is_err()
            {
                pending.bytes.fetch_sub(len, Ordering::Relaxed);
            }
        }
        self.settle();
    }

    #[inline]
    fn has_pending(&self) -> bool {
        self.arriving
            .get()
            .is_some_and(|pending| !pending.entries.is_empty())
    }

    /// File at most one full queue before the exclusive action so
    /// sustained arrivals cannot delay a delete or clear indefinitely.
    /// A concurrent arrival that remains queued must still pass the
    /// generation check when it is filed.
    fn exclusive<R>(&self, work: impl FnOnce(&mut State) -> R) -> R {
        let state = loop {
            if let Some(state) = self.try_turn() {
                break state;
            }
            std::thread::yield_now();
        };
        self.run_turn(state, work)
    }

    fn run_turn<R>(&self, mut state: Turn<'_>, work: impl FnOnce(&mut State) -> R) -> R {
        let (_, retired) = self.file_arrivals(&mut state, usize::MAX);
        let result = work(&mut state);
        drop(state);
        drop(retired);
        self.settle();
        result
    }
}

impl<B: BlockStore> CachedBlockStore<B> {
    pub fn new(backing: B, max_bytes: usize, max_entries: usize) -> Self {
        Self::from_shared(Arc::new(backing), max_bytes, max_entries)
    }
}
impl<B: BlockStore + ?Sized> CachedBlockStore<B> {
    pub fn from_shared(backing: Arc<B>, max_bytes: usize, max_entries: usize) -> Self {
        let front = Arc::new(Front::new(max_entries));
        Self {
            backing,
            max_bytes,
            max_entries,
            index: Arc::new(Index {
                busy: std::sync::atomic::AtomicBool::new(false),
                state: std::cell::UnsafeCell::new(State::new(Arc::clone(&front))),
                arriving: std::sync::OnceLock::new(),
                sharing: AtomicUsize::new(0),
                max_bytes,
                max_entries,
            }),
            front,
            fills: Arc::new(Fills::new(max_entries)),
        }
    }
    fn cacheable(&self, bytes: &[u8]) -> bool {
        self.max_entries != 0 && self.max_bytes != 0 && bytes.len() <= self.max_bytes
    }
    /// Samples the counters without stopping readers. Fields can change
    /// during a snapshot. Read after operations finish for exact totals.
    /// Clearing the cache retains the cumulative counts.
    pub async fn stats(&self) -> BlockCacheStats {
        self.front.stats()
    }
    /// Runs `read` on a cached block. Neither a hit nor a miss touches the
    /// index.
    #[inline]
    fn lookup<R>(&self, id: &BlockId, read: impl FnOnce(&[u8]) -> R) -> Option<R> {
        let result = self.front.hit(id, true, read);
        if result.is_none() {
            self.front.lanes[read_lane()]
                .misses
                .fetch_add(1, Ordering::Relaxed);
        }
        result
    }
    /// Miss path: fetch from the backing store, sharing one fill per block.
    async fn fill<R>(
        &self,
        id: &BlockId,
        whole_block: bool,
        mut read: impl FnMut(Cow<'_, [u8]>) -> Result<R>,
    ) -> Result<R> {
        // Share one fill per block. Cancellation releases the turn so a
        // waiter can retry the provider.
        let fill = if self.max_bytes != 0 && self.max_entries != 0 {
            self.fills.join(id)
        } else {
            None
        };
        let _turn = match &fill {
            Some(share) => Some(share.fill.turn.lock().await),
            None => None,
        };
        // Another miss or put may have populated this entry while we waited.
        if let Some(result) = self
            .front
            .hit(id, false, |bytes| read(Cow::Borrowed(bytes)))
        {
            return result;
        }
        // Before the backing call: see `Front::deletes`.
        let generation = self.front.generation(id);
        let started = std::time::Instant::now();
        let result = self.backing.get(id).await;
        let elapsed = started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        let lane = &self.front.lanes[read_lane()];
        lane.backing_gets_completed.fetch_add(1, Ordering::Relaxed);
        lane.backing_get_nanoseconds
            .fetch_add(elapsed, Ordering::Relaxed);
        let bytes = result.inspect_err(|_| {
            lane.backing_gets_failed.fetch_add(1, Ordering::Relaxed);
        })?;
        lane.backing_read_bytes
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        if !self.cacheable(&bytes) {
            return read(Cow::Owned(bytes));
        }
        if whole_block {
            // A whole-block caller needs its own Vec. Give it the backing
            // buffer and allocate an exact-size copy for the cache.
            self.index
                .insert(id.clone(), Arc::new(bytes.clone()), generation);
            return read(Cow::Owned(bytes));
        }
        // Serve a range directly from the backing buffer, then move that
        // buffer into the cache. Waiters borrow the same data on their turn.
        let result = read(Cow::Borrowed(&bytes));
        // Give waiters a chance to use the entry before dropping the
        // fill's turn. A saturated index can skip the cache copy.
        // A provider may have overallocated its Vec. The cache accounts
        // by length, so it must not retain any spare capacity.
        let cached = Arc::new(bytes.into_boxed_slice().into_vec());
        self.index.insert(id.clone(), cached, generation);
        result
    }
    /// Sample activity and clear the RAM cache after a full interval
    /// with no observed lookup or insertion. Call periodically. The first
    /// observation starts the timer. Busy indexes skip this sweep.
    /// A racing read can still use an entry while it is being evicted.
    /// Returns true if this call discarded resident entries.
    pub fn clear_if_idle(&self, period: std::time::Duration) -> bool {
        self.sweep(std::time::Instant::now(), period)
    }

    fn sweep(&self, now: std::time::Instant, period: std::time::Duration) -> bool {
        let Some(turn) = self.index.try_turn() else {
            return false;
        };
        // As with an explicit clear, invalidate in-flight fills and
        // release payloads only after giving up the index turn.
        let retired = self.index.run_turn(turn, |state| {
            state.idle_for(now, period).then(|| state.invalidate_all())
        });
        retired.is_some()
    }

    /// Drops only cached copies; authoritative backing data is untouched.
    pub async fn clear(&self) {
        // A miss or a put in flight is not cached when it completes.
        let retired = self.index.exclusive(State::invalidate_all);
        // Free potentially large buffers and tree nodes after giving the
        // index's turn up.
        drop(retired);
    }
}
#[async_trait]
impl<B: BlockStore + ?Sized> mount_rs_core::storage::SharedBlockWriter for CachedBlockStore<B> {
    fn overlap_replacements(&self) -> bool {
        self.backing
            .shared_writer()
            .is_some_and(|writer| writer.overlap_replacements())
    }

    fn accepts_batches(&self) -> bool {
        self.backing
            .shared_writer()
            .is_some_and(|writer| writer.accepts_batches())
    }

    async fn try_put_batch(
        &self,
        parts: &[mount_rs_core::storage::BlockInput<'_>],
    ) -> Result<Option<Vec<BlockId>>> {
        use mount_rs_core::storage::BlockInput;
        let Some(writer) = self.backing.shared_writer() else {
            return Ok(None);
        };
        if !(2..=64).contains(&parts.len()) {
            return Ok(None);
        }
        // Share buffers only while the cache can cover every part.
        // A full cache may still submit the whole group by borrowing
        // through the provider call and copying on acknowledgement.
        let sizes = parts.iter().try_fold(0usize, |n, p| {
            self.cacheable(p.as_ref()).then_some(())?;
            n.checked_add(p.as_ref().len())
        });
        let budget = sizes.and_then(|bytes| self.index.reserve_group(bytes, parts.len()));
        let stored;
        let inputs = if budget.is_some() {
            stored = parts
                .iter()
                .map(|p| {
                    BlockInput::Shared(match p {
                        BlockInput::Shared(owner) if owner.len() == owner.capacity() => {
                            Arc::clone(owner)
                        }
                        _ => Arc::new(p.as_ref().to_vec()),
                    })
                })
                .collect::<Vec<_>>();
            &stored[..]
        } else {
            parts
        };
        let generations = self.front.generations();
        let Some(ids) = writer.try_put_batch(inputs).await? else {
            return Ok(None);
        };
        if ids.len() != parts.len() {
            return Err(mount_rs_core::FsError::backend("incomplete block group"));
        }
        for (id, part) in ids.iter().zip(inputs) {
            if !self.cacheable(part.as_ref()) {
                continue;
            }
            let bytes = match part {
                BlockInput::Shared(owner) if owner.len() == owner.capacity() => Arc::clone(owner),
                _ => Arc::new(part.as_ref().to_vec()),
            };
            self.index
                .insert(id.clone(), bytes, generations[Front::stripe(id)]);
        }
        Ok(Some(ids))
    }

    async fn put_shared(&self, bytes: &Arc<Vec<u8>>) -> Result<BlockId> {
        // Caller-owned buffers already live through the await. Share
        // only an exact allocation, never a small prefix of a large
        // request. Each pending worker still charges its own permits.
        if bytes.capacity() != bytes.len() {
            return self.put(bytes).await;
        }
        let generations = self.front.generations();
        let id = match self.backing.shared_writer() {
            Some(shared) => shared.put_shared(bytes).await?,
            None => self.backing.put(bytes).await?,
        };
        if self.cacheable(bytes) {
            self.index.insert(
                id.clone(),
                Arc::clone(bytes),
                generations[Front::stripe(&id)],
            );
        }
        Ok(id)
    }
}

#[async_trait]
impl<B: BlockStore + ?Sized> BlockStore for CachedBlockStore<B> {
    fn flush_target(&self) -> Option<mount_rs_core::storage::BlockFlushTarget> {
        self.backing.flush_target()
    }

    fn shared_writer(&self) -> Option<&dyn mount_rs_core::storage::SharedBlockWriter> {
        Some(self)
    }

    fn durable(&self) -> bool {
        self.backing.durable()
    }
    fn put_includes_flush_barrier(&self) -> bool {
        // Every put reaches the authority before it can enter the cache.
        self.backing.put_includes_flush_barrier()
    }
    async fn put(&self, bytes: &[u8]) -> Result<BlockId> {
        if !self.cacheable(bytes) {
            return self.backing.put(bytes).await;
        }
        // Snapshot the delete generations before submitting the put.
        // The block's stripe is only known once the store answers.
        let generations = self.front.generations();
        let (id, stored) = if let Some(writer) = self.backing.shared_writer()
            && let Some(_budget) = self.index.reserve_share(bytes.len())
        {
            let shared = Arc::new(bytes.to_vec());
            let id = writer.put_shared(&shared).await?;
            (id, shared)
        } else {
            // An exhausted cache budget must not delay a normal write.
            let id = self.backing.put(bytes).await?;
            (id, Arc::new(bytes.to_vec()))
        };
        self.index
            .insert(id.clone(), stored, generations[Front::stripe(&id)]);
        Ok(id)
    }
    fn try_share_blocks(
        &self,
        extents: &[mount_rs_core::storage::BlockExtent],
    ) -> Option<Vec<mount_rs_core::storage::SharedBlock>> {
        // Account for successful reads only once. A partial hit falls
        // back to the normal path, which counts each lookup itself.
        if self.max_entries == 0 || self.max_bytes == 0 || extents.is_empty() {
            return None;
        }
        let mut pinned = Vec::new();
        for extent in extents {
            if extent.block_offset != 0 {
                return None;
            }
            let bytes = self.front.with_bytes(&extent.block, false, Arc::clone)?;
            if extent.length != bytes.len() as u64 {
                return None;
            }
            if pinned.is_empty() {
                pinned.reserve_exact(extents.len())
            }
            pinned.push(mount_rs_core::storage::SharedBlock(bytes));
        }
        self.front.lanes[read_lane()]
            .hits
            .fetch_add(pinned.len() as u64, Ordering::Relaxed);
        Some(pinned)
    }

    async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
        if let Some(bytes) = self.lookup(id, <[u8]>::to_vec) {
            return Ok(bytes);
        }
        self.fill(id, true, |bytes| Ok(bytes.into_owned())).await
    }
    async fn read_into(&self, id: &BlockId, offset: usize, buffer: &mut [u8]) -> Result<()> {
        // A hit copies only the requested range out of the shared block.
        if let Some(copied) = self.lookup(id, |bytes| {
            mount_rs_core::storage::copy_block_range(bytes, offset, buffer)
        }) {
            return copied;
        }
        self.fill(id, false, |bytes| {
            mount_rs_core::storage::copy_block_range(&bytes, offset, buffer)
        })
        .await
    }
    async fn flush(&self) -> Result<()> {
        self.backing.flush().await
    }
    async fn delete(&self, id: &BlockId) -> Result<()> {
        /// The second phase, which must run however the backing call ends,
        /// cancellation included.
        struct Finish<'a>(&'a Index, &'a BlockId);
        impl Drop for Finish<'_> {
            fn drop(&mut self) {
                drop(self.0.exclusive(|state| state.invalidate(self.1)));
            }
        }
        // Evict before awaiting, so hits stop as the delete starts. Entries
        // already on their way to the index become stale.
        drop(self.index.exclusive(|state| state.invalidate(id)));
        let finish = Finish(&self.index, id);
        let result = self.backing.delete(id).await;
        // Whatever was read or written while the backing store still had
        // the block is removed or made stale here, before this returns.
        drop(finish);
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mount_rs_core::{ErrorCode, FsError};
    use mount_rs_memory::MemoryBlockStore;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    struct StalledIo {
        inner: MemoryBlockStore,
        stall: Arc<AtomicBool>,
        entered: Arc<tokio::sync::Notify>,
        resume: Arc<tokio::sync::Notify>,
    }

    #[test]
    fn small_fill_tables_share_on_collision_and_recover_after_saturation() {
        let fills = Fills::new(12);
        let ids: Vec<_> = (0..10_000)
            .map(|i| BlockId(i.to_string()))
            .filter(|id| Fills::key(id) as usize % fills.size == fills.size - 1)
            .take(FILL_PROBE + 1)
            .collect();
        let (last, colliding) = ids.split_last().unwrap();
        assert_eq!(colliding.len(), FILL_PROBE);
        let mut held: Vec<_> = colliding.iter().map(|id| fills.join(id).unwrap()).collect();
        assert!(fills.join(last).is_none());
        let waiter = fills.join(&colliding[0]).unwrap();
        assert_eq!(fills.sharers(&colliding[0]), 2);
        drop(held.remove(0));
        assert!(fills.join(last).is_none());
        drop(waiter);
        assert!(fills.join(last).is_some());
        drop(held);
        assert!(
            fills
                .window(Fills::key(last))
                .all(|fill| fill.sharers.load(Ordering::Relaxed) == 0)
        );
    }

    #[tokio::test]
    async fn idle_sweeps_respect_reads_inserts_and_explicit_clears() {
        let backing = MemoryBlockStore::new();
        let cache = CachedBlockStore::new(backing.clone(), 128, 12);
        let start = std::time::Instant::now();
        let period = std::time::Duration::from_secs(10);
        let sweep = |step: u32| cache.sweep(start + period * step, period);
        assert!(!sweep(0));
        let a = cache.put(b"old").await.unwrap();
        assert!(!sweep(1));
        assert_eq!(cache.clone().get(&a).await.unwrap(), b"old");
        assert!(!sweep(2));
        let b = cache.put(b"new").await.unwrap();
        assert!(!sweep(3));
        assert_eq!(cache.stats().await.resident_entries, 2);
        assert!(!cache.sweep(
            start + period * 4 - std::time::Duration::from_nanos(1),
            period
        ));
        assert!(sweep(4));
        assert!(!sweep(5));
        let stats = cache.stats().await;
        assert_eq!(
            (
                stats.hits,
                stats.misses,
                stats.resident_bytes,
                stats.resident_entries
            ),
            (1, 0, 0, 0)
        );
        assert_eq!(backing.get(&a).await.unwrap(), b"old");
        assert_eq!(cache.get(&b).await.unwrap(), b"new");
        assert_eq!(cache.stats().await.misses, 1);
        assert!(!sweep(6));
        // A clear can reset the insertion sequence. One new entry
        // with unchanged lookup counters must get its full interval.
        cache.clear().await;
        cache.put(b"again").await.unwrap();
        assert!(!sweep(7));
        assert!(sweep(8));
    }

    #[tokio::test]
    async fn idle_sweeps_skip_a_busy_index_and_count_pending_inserts() {
        let cache = CachedBlockStore::new(MemoryBlockStore::new(), 128, 12);
        let start = std::time::Instant::now();
        let period = std::time::Duration::from_secs(10);
        cache.put(b"first").await.unwrap();
        assert!(!cache.sweep(start, period));
        let turn = cache.index.try_turn().unwrap();
        let id = cache.put(b"second").await.unwrap();
        assert!(!cache.sweep(start + period, period));
        assert!(cache.index.has_pending());
        drop(turn);
        assert!(!cache.sweep(start + period, period));
        assert!(!cache.index.has_pending());
        assert_eq!(cache.stats().await.resident_entries, 2);
        assert!(cache.sweep(start + period * 2, period));
        assert_eq!(cache.get(&id).await.unwrap(), b"second");
    }

    #[tokio::test]
    async fn an_inflight_fill_cannot_undo_an_idle_clear() {
        let backing = MemoryBlockStore::new();
        let id = backing.put(b"late").await.unwrap();
        let entered = Arc::new(tokio::sync::Notify::new());
        let resume = Arc::new(tokio::sync::Notify::new());
        let stall = Arc::new(AtomicBool::new(false));
        let cache = CachedBlockStore::new(
            StalledIo {
                inner: backing,
                stall: stall.clone(),
                entered: entered.clone(),
                resume: resume.clone(),
            },
            128,
            12,
        );
        cache.put(b"early").await.unwrap();
        let start = std::time::Instant::now();
        let period = std::time::Duration::from_secs(10);
        assert!(!cache.sweep(start, period));
        stall.store(true, Ordering::SeqCst);
        let reader = cache.clone();
        let pending = tokio::spawn(async move { reader.get(&id).await });
        tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
            .await
            .unwrap();
        assert!(!cache.sweep(start + period, period));
        assert!(cache.sweep(start + period * 2, period));
        resume.notify_one();
        assert_eq!(pending.await.unwrap().unwrap(), b"late");
        assert_eq!(cache.stats().await.resident_entries, 0);
    }

    #[tokio::test]
    async fn only_cache_misses_need_a_fill_table() {
        let cache = CachedBlockStore::new(MemoryBlockStore::new(), 128, 12);
        let id = cache.put(b"cached").await.unwrap();
        assert_eq!(cache.get(&id).await.unwrap(), b"cached");
        let mut bytes = [0; 3];
        cache.read_into(&id, 1, &mut bytes).await.unwrap();
        assert_eq!(&bytes, b"ach");
        cache.clear().await;
        assert!(cache.fills.slots.get().is_none());

        let other = cache.clone();
        assert_eq!(other.get(&id).await.unwrap(), b"cached");
        assert_eq!(cache.fills.slots.get().unwrap().len(), 32);
        assert_eq!(cache.get(&id).await.unwrap(), b"cached");
        assert_eq!(cache.stats().await.backing_gets_completed, 1);

        let disabled = CachedBlockStore::new(MemoryBlockStore::new(), 0, 12);
        let id = disabled.put(b"uncached").await.unwrap();
        assert_eq!(disabled.get(&id).await.unwrap(), b"uncached");
        assert!(disabled.fills.slots.get().is_none());
        assert_eq!(Fills::new(usize::MAX).size, FILL_SLOTS);
    }

    #[test]
    fn a_stalled_index_bounds_queued_bytes_and_entries_without_losing_puts() {
        use futures_lite::future::block_on;

        for (limit, entries, expected) in [
            (12, 32, 3),
            (4096, 2, 2),
            (4096, 4096, crate::MAX_WRITE_PUTS),
        ] {
            let store = MemoryBlockStore::new();
            let cache = CachedBlockStore::new(store.clone(), limit, entries);
            let first = block_on(cache.put(b"live")).unwrap();
            assert!(cache.index.arriving.get().is_none());
            let hold = cache.index.try_turn().unwrap();
            let ids = {
                let barrier = std::sync::Barrier::new(8);
                let cache = &cache;
                std::thread::scope(|writers| {
                    let mut jobs = Vec::new();
                    for t in 0..8u32 {
                        let barrier = &barrier;
                        jobs.push(writers.spawn(move || {
                            barrier.wait();
                            (0..16)
                                .map(|i| {
                                    let bytes = (t * 16 + i).to_le_bytes();
                                    let id = block_on(cache.put(&bytes)).unwrap();
                                    (id, bytes)
                                })
                                .collect::<Vec<_>>()
                        }));
                    }
                    jobs.into_iter()
                        .flat_map(|j| j.join().unwrap())
                        .collect::<Vec<_>>()
                })
            };
            let pending = cache.index.arriving.get().unwrap();
            assert_eq!(pending.entries.len(), expected);
            assert_eq!(pending.bytes.load(Ordering::Relaxed), expected * 4);
            drop(hold);
            // Clear accounts for every queued entry and invalidates
            // the prior generation. Every put still reached the store.
            block_on(cache.clear());
            assert_eq!(block_on(cache.stats()).resident_entries, 0);
            assert!(pending.entries.is_empty());
            assert_eq!(pending.bytes.load(Ordering::Relaxed), 0);
            for (id, bytes) in ids {
                assert_eq!(block_on(store.get(&id)).unwrap(), bytes);
                assert_eq!(block_on(cache.get(&id)).unwrap(), bytes);
            }
            assert_eq!(block_on(cache.get(&first)).unwrap(), b"live");
        }
    }

    #[test]
    fn draining_a_batch_releases_only_its_bytes_and_rechecks_the_rest() {
        let count = SETTLE_LIMIT * 3;
        let cache = CachedBlockStore::new(MemoryBlockStore::new(), count * 4, count);
        let index = &cache.index;
        let hold = index.try_turn().unwrap();
        for key in 0..count {
            let id = BlockId(key.to_string());
            let stamp = cache.front.generation(&id);
            index.insert(id, Arc::new(vec![1; 4]), stamp);
        }
        drop(hold);
        index.settle();
        let pending = index.arriving.get().unwrap();
        let left = count - SETTLE_LIMIT;
        assert_eq!(pending.entries.len(), left);
        assert_eq!(pending.bytes.load(Ordering::Relaxed), left * 4);
        assert_eq!(cache.front.stats().resident_entries, SETTLE_LIMIT);

        // A clear invalidates both the entries already filed and the
        // remainder of the queue, including copies in other stripes.
        index.try_turn().unwrap().invalidate_all();
        index.exclusive(|state| assert!(state.entries.is_empty()));
        assert!(!index.has_pending());
        assert_eq!(pending.bytes.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn queued_entries_still_obey_invalidations_and_return_their_reservations() {
        let cache = CachedBlockStore::new(MemoryBlockStore::new(), 8, 3);
        let id = cache.put(b"x").await.unwrap();
        let index = &cache.index;
        let old = cache.front.generation(&id);
        let mut turn = index.try_turn().unwrap();
        for _ in 0..4 {
            index.insert(id.clone(), Arc::new(Vec::new()), old);
        }
        let queue = index.arriving.get().unwrap();
        assert_eq!(queue.entries.len(), 3);
        assert_eq!(queue.bytes.load(Ordering::Relaxed), 0);
        turn.invalidate(&id);
        drop(turn);
        index.settle();
        assert!(!index.has_pending());
        assert!(cache.front.hit(&id, false, <[u8]>::len).is_none());
        index.insert(id.clone(), Arc::new(vec![1; 4]), old);
        assert!(cache.front.hit(&id, false, <[u8]>::len).is_none());
        assert_eq!(cache.get(&id).await.unwrap(), b"x");
    }

    #[test]
    fn racing_readers_and_evictions_count_each_lookup_once() {
        use futures_lite::future::block_on;

        let store = MemoryBlockStore::new();
        let ids: Vec<_> = (0..16u8)
            .map(|k| block_on(store.put(&[k; 8])).unwrap())
            .collect();
        let cache = CachedBlockStore::new(store, 32, 4);
        const READERS: usize = 8;
        const READS: usize = 4096;
        let start = std::sync::Barrier::new(READERS);
        std::thread::scope(|threads| {
            for _ in 0..READERS {
                let (cache, ids, start) = (&cache, &ids, &start);
                threads.spawn(move || {
                    let mut out = [0; 8];
                    start.wait();
                    for n in 0..READS {
                        let index = n % ids.len();
                        block_on(cache.read_into(&ids[index], 0, &mut out)).unwrap();
                        assert_eq!(out, [index as u8; 8]);
                    }
                });
            }
        });
        let before = block_on(cache.stats());
        assert!(before.evictions > 0);
        assert_eq!(before.hits + before.misses, (READERS * READS) as u64);
        assert!(before.backing_gets_completed <= before.misses);
        assert_eq!(before.backing_read_bytes, before.backing_gets_completed * 8);
        block_on(cache.clear());
        let after = block_on(cache.stats());
        assert_eq!((after.hits, after.misses), (before.hits, before.misses));
        assert_eq!(after.resident_entries, 0);
    }

    #[tokio::test]
    async fn dense_batches_keep_short_tails_and_never_publish_incomplete_replies() {
        use crate::{ChunkedFs, ChunkedOptions};
        use mount_rs_core::{
            FsDriver,
            storage::{BlockInput, SharedBlockWriter},
        };
        use mount_rs_memory::MemoryMetadataStore;

        #[derive(Default)]
        struct Recorder {
            inner: MemoryBlockStore,
            groups: AtomicUsize,
            single: AtomicUsize,
            mode: AtomicUsize,
        }

        #[async_trait]
        impl BlockStore for Recorder {
            fn shared_writer(&self) -> Option<&dyn SharedBlockWriter> {
                Some(self)
            }
            fn durable(&self) -> bool {
                self.inner.durable()
            }
            async fn put(&self, bytes: &[u8]) -> Result<BlockId> {
                self.single.fetch_add(1, Ordering::Relaxed);
                self.inner.put(bytes).await
            }
            async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
                self.inner.get(id).await
            }
            async fn flush(&self) -> Result<()> {
                self.inner.flush().await
            }
            async fn delete(&self, id: &BlockId) -> Result<()> {
                self.inner.delete(id).await
            }
        }

        #[async_trait]
        impl SharedBlockWriter for Recorder {
            fn accepts_batches(&self) -> bool {
                true
            }
            async fn put_shared(&self, bytes: &Arc<Vec<u8>>) -> Result<BlockId> {
                self.put(bytes).await
            }
            async fn try_put_batch(
                &self,
                parts: &[BlockInput<'_>],
            ) -> Result<Option<Vec<BlockId>>> {
                self.groups.fetch_add(1, Ordering::Relaxed);
                let mode = self.mode.load(Ordering::Relaxed);
                if mode == 1 {
                    return Ok(None);
                }
                let mut ids = Vec::new();
                for part in parts {
                    ids.push(self.inner.put(part.as_ref()).await?);
                }
                if mode == 2 {
                    ids.pop();
                }
                if mode == 3 {
                    return Err(FsError::new(ErrorCode::Eio));
                }
                Ok(Some(ids))
            }
        }

        let store = Arc::new(Recorder::default());
        let cache = CachedBlockStore::from_shared(store.clone(), 256, 64);
        let fs = ChunkedFs::open(
            MemoryMetadataStore::new(),
            cache.clone(),
            ChunkedOptions::fixed("dense", 4).unwrap(),
        )
        .await
        .unwrap();
        fs.write_file_owned("/file", b"abcdefg".to_vec())
            .await
            .unwrap();
        assert_eq!(fs.read_file("/file").await.unwrap(), b"abcdefg");
        fs.write_file("/file", &[8; 256]).await.unwrap();
        assert_eq!(store.groups.load(Ordering::Relaxed), 2);
        assert_eq!(store.single.load(Ordering::Relaxed), 0);
        assert_eq!(fs.read_file("/file").await.unwrap(), vec![8; 256]);

        // One hole or one part past the batch limit takes the old path.
        fs.write_file("/file", b"abcd\0\0\0\0xy").await.unwrap();
        assert_eq!(fs.read_file("/file").await.unwrap(), b"abcd\0\0\0\0xy");
        assert_eq!(store.single.load(Ordering::Relaxed), 2);
        fs.write_file("/file", &[9; 257]).await.unwrap();
        assert_eq!(store.groups.load(Ordering::Relaxed), 2);
        assert_eq!(store.single.load(Ordering::Relaxed), 67);

        store.mode.store(1, Ordering::Relaxed);
        fs.write_file("/file", b"last good").await.unwrap();
        assert_eq!(store.single.load(Ordering::Relaxed), 70);
        for mode in [2, 3] {
            cache.clear().await;
            store.mode.store(mode, Ordering::Relaxed);
            let error = fs.write_file("/file", b"truncated").await.unwrap_err();
            assert_eq!(error.code, ErrorCode::Eio);
            assert_eq!(cache.stats().await.resident_entries, 0);
            assert_eq!(fs.read_file("/file").await.unwrap(), b"last good");
        }
        assert_eq!(store.single.load(Ordering::Relaxed), 70);
        assert_eq!(store.groups.load(Ordering::Relaxed), 5);
    }

    #[tokio::test]
    async fn a_pending_group_reserves_each_slot_and_releases_on_cancellation() {
        use mount_rs_core::storage::BlockInput;
        let stall = Arc::new(AtomicBool::new(true));
        let cache = CachedBlockStore::new(
            StalledIo {
                inner: MemoryBlockStore::new(),
                stall: stall.clone(),
                resume: Arc::new(tokio::sync::Notify::new()),
                entered: Arc::new(tokio::sync::Notify::new()),
            },
            16,
            4,
        );
        let writer = cache.shared_writer().unwrap();
        let parts = [
            BlockInput::Borrowed(b"x"),
            BlockInput::Borrowed(b"y"),
            BlockInput::Borrowed(b"zz"),
        ];
        let mut pending = writer.try_put_batch(&parts);
        assert!(
            futures_lite::future::poll_once(&mut pending)
                .await
                .is_none()
        );
        assert_eq!(cache.index.sharing.load(Ordering::Relaxed), 12);
        assert!(cache.index.reserve_group(2, 2).is_none());
        stall.store(false, Ordering::SeqCst);
        // The next group must proceed even without a cache reservation.
        let ids = writer.try_put_batch(&parts).await.unwrap().unwrap();
        assert_eq!(ids.len(), parts.len());
        assert_eq!(cache.index.sharing.load(Ordering::Relaxed), 12);
        drop(pending);
        assert_eq!(cache.index.sharing.load(Ordering::Relaxed), 0);
        for (part, id) in parts.iter().zip(&ids) {
            assert_eq!(cache.get(id).await.unwrap(), part.as_ref());
        }
        assert_eq!(cache.stats().await.hits, 3);
    }

    #[test]
    fn shared_write_budget_is_bounded_even_for_empty_blocks_and_large_limits() {
        for (bytes, entries) in [(1, 1), (10, 3), (1 << 20, 1000), (usize::MAX, 16)] {
            let cache = CachedBlockStore::new(MemoryBlockStore::new(), bytes, entries);
            let index = &cache.index;
            let slots = entries.min(super::super::MAX_WRITE_PUTS);
            let guards: Vec<_> = (0..=slots).filter_map(|_| index.reserve_share(0)).collect();
            assert!(!guards.is_empty() && guards.len() <= slots);
            assert!(index.reserve_share(1).is_none());
            drop(guards);
            let full = index.reserve_share(bytes).unwrap();
            assert!(index.reserve_share(0).is_none());
            drop(full);
            assert_eq!(index.sharing.load(Ordering::Relaxed), 0);
        }
    }

    #[tokio::test]
    async fn suspended_puts_cannot_block_a_cacheable_write_or_strand_shared_space() {
        let stall = Arc::new(AtomicBool::new(true));
        let resume = Arc::new(tokio::sync::Notify::new());
        let cache = CachedBlockStore::new(
            StalledIo {
                inner: MemoryBlockStore::new(),
                stall: stall.clone(),
                resume: resume.clone(),
                entered: Arc::new(tokio::sync::Notify::new()),
            },
            8,
            2,
        );
        let mut blocked = cache.put(b"first");
        assert!(
            futures_lite::future::poll_once(&mut blocked)
                .await
                .is_none()
        );
        assert_eq!(cache.index.sharing.load(Ordering::Relaxed), 5);
        assert!(cache.index.reserve_share(4).is_none());
        stall.store(false, Ordering::SeqCst);
        let id = cache.put(b"next").await.unwrap();
        assert_eq!(cache.get(&id).await.unwrap(), b"next");
        assert_eq!(cache.stats().await.hits, 1);
        assert_eq!(cache.index.sharing.load(Ordering::Relaxed), 5);
        drop(blocked);
        assert_eq!(cache.index.sharing.load(Ordering::Relaxed), 0);
        stall.store(true, Ordering::SeqCst);
        let mut put = cache.put(b"ok");
        assert!(futures_lite::future::poll_once(&mut put).await.is_none());
        assert_eq!(cache.index.sharing.load(Ordering::Relaxed), 4);
        resume.notify_one();
        put.await.unwrap();
        assert_eq!(cache.index.sharing.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn ranged_reads_copy_only_the_requested_bytes_on_hit_and_miss() {
        let backing = MemoryBlockStore::new();
        let id = backing.put(b"0123456789").await.unwrap();
        let cache = CachedBlockStore::new(backing, 64, 4);
        let mut bytes = [0; 4];
        cache.read_into(&id, 3, &mut bytes).await.unwrap();
        assert_eq!(&bytes, b"3456");
        let stats = cache.stats().await;
        assert_eq!(
            (stats.misses, stats.hits, stats.resident_entries),
            (1, 0, 1)
        );
        cache.read_into(&id, 6, &mut bytes).await.unwrap();
        assert_eq!(&bytes, b"6789");
        let stats = cache.stats().await;
        assert_eq!((stats.misses, stats.hits), (1, 1));
        assert_eq!(stats.backing_gets_completed, 1);
        for offset in [7, usize::MAX] {
            assert_eq!(
                cache
                    .read_into(&id, offset, &mut bytes)
                    .await
                    .unwrap_err()
                    .code,
                ErrorCode::Eio
            );
        }
        cache.read_into(&id, 10, &mut []).await.unwrap();
    }

    #[tokio::test]
    async fn hits_bypass_the_index_until_the_block_is_evicted_or_deleted() {
        let cache = CachedBlockStore::new(MemoryBlockStore::new(), 1024, 2);
        let first = cache.put(b"first").await.unwrap();
        let second = cache.put(b"second").await.unwrap();
        // Published blocks are read from the table, with no index access.
        assert_eq!(cache.front.hit(&first, true, <[u8]>::len), Some(5));
        let mut bytes = [0; 3];
        cache.read_into(&second, 1, &mut bytes).await.unwrap();
        assert_eq!(&bytes, b"eco");
        assert_eq!(cache.stats().await.hits, 2);

        // Eviction and deletion retract a block before its payload is freed.
        let payload = cache
            .index
            .exclusive(|state| Arc::downgrade(&state.recency[&state.entries[&second]].bytes));
        let third = cache.put(b"third").await.unwrap();
        assert!(cache.front.hit(&first, false, <[u8]>::len).is_none());
        assert_eq!(cache.front.hit(&third, false, <[u8]>::len), Some(5));
        cache.delete(&second).await.unwrap();
        assert!(cache.front.hit(&second, false, <[u8]>::len).is_none());
        assert!(payload.upgrade().is_none());
        // The evicted block is still readable, through a miss.
        cache.read_into(&first, 0, &mut bytes).await.unwrap();
        assert_eq!(&bytes, b"fir");
        let stats = cache.stats().await;
        assert_eq!((stats.misses, stats.resident_entries), (1, 2));
    }

    #[test]
    fn a_cache_starts_empty_and_shares_its_configured_front_only_with_its_index() {
        let store = Arc::new(mount_rs_memory::MemoryBlockStore::new());
        for capacity in [0, 12, 128] {
            let cache = CachedBlockStore::from_shared(Arc::clone(&store), 1024, capacity);
            let other = CachedBlockStore::from_shared(Arc::clone(&store), 1024, capacity);
            assert!(!Arc::ptr_eq(&cache.front, &other.front));
            assert!(Arc::ptr_eq(&cache.front, &cache.clone().front));
            assert_eq!(cache.front.stats(), BlockCacheStats::default());
            cache.index.exclusive(|state| {
                assert!(Arc::ptr_eq(&state.front, &cache.front));
                assert!(state.entries.is_empty());
                assert_eq!(state.sequence.load(Ordering::Relaxed), 0);
                assert_eq!(state.stats, BlockCacheStats::default());
            });
        }
    }

    #[test]
    fn every_eviction_position_has_one_live_block_even_after_relink_and_rollover() {
        let front = Arc::new(Front::new(16));
        let mut state = State::new(Arc::clone(&front));
        let keys: Vec<_> = (0..127)
            .map(|i| BlockId(format!("entry-{i:08x}")))
            .collect();
        // A short address space revisits entries, forces front collisions
        // and evicts several small blocks when a larger one arrives.
        let mut visits = 0;
        for step in 0..8192usize {
            let id = &keys[(step * 71 + step / 5) % keys.len()];
            match step % 13 {
                1 => {
                    state.invalidate(id);
                }
                12 if step.is_multiple_of(37) => {
                    state.invalidate_all();
                }
                _ => {
                    let len = if step.is_multiple_of(31) {
                        63
                    } else {
                        step % 8
                    };
                    state.insert(id.clone(), Arc::new(vec![step as u8; len]), 64, 16);
                    assert_eq!(
                        front.hit(id, false, <[u8]>::to_vec),
                        Some(vec![step as u8; len])
                    );
                }
            }
            if step.is_multiple_of(17)
                && let Some((_, hot)) = state.recency.first_key_value()
            {
                assert!(
                    front
                        .hit(&hot.id, false, |data| data == hot.bytes.as_slice())
                        .unwrap()
                );
                visits += 1;
            }
            if step % 503 == 502 {
                *state.sequence.get_mut() = u64::MAX / 2;
            }
            assert_eq!(state.entries.len(), state.recency.len());
            assert_eq!(state.stats.resident_entries, state.entries.len());
            assert!(state.stats.resident_entries <= 16);
            let mut used = 0;
            for (position, hot) in &state.recency {
                assert_eq!(state.entries[&hot.id], *position);
                assert!(
                    front
                        .hit(&hot.id, false, |data| data == hot.bytes.as_slice())
                        .unwrap()
                );
                used += hot.bytes.len();
            }
            assert_eq!(state.stats.resident_bytes, used);
            assert!(used <= 64);
        }
        assert!(visits > 100);
        state.clear();
        for id in &keys {
            assert!(front.hit(id, false, <[u8]>::len).is_none())
        }
        assert_eq!(state.stats.resident_bytes, 0);
        assert_eq!(state.stats.resident_entries, 0);
    }

    #[tokio::test]
    async fn eviction_and_replacement_return_payloads_for_unlocked_reclamation() {
        let backing = mount_rs_memory::MemoryBlockStore::new();
        let first = backing.put(b"first").await.unwrap();
        let second = backing.put(b"second").await.unwrap();
        let mut state = State::new(Arc::new(Front::new(16)));
        let bytes = Arc::new(vec![1; 8]);
        let weak = Arc::downgrade(&bytes);
        assert!(state.insert(first.clone(), bytes, 16, 1).is_empty());
        let retired = state.insert(second.clone(), Arc::new(vec![2; 8]), 16, 1);
        assert_eq!(state.stats.resident_entries, 1);
        assert_eq!(state.stats.resident_bytes, 8);
        assert_eq!(state.stats.evictions, 1);
        assert!(weak.upgrade().is_some());
        drop(retired);
        assert!(weak.upgrade().is_none());
        let old = Arc::downgrade(&state.recency[&state.entries[&second]].bytes);
        let retired = state.insert(second.clone(), Arc::new(vec![3; 4]), 16, 1);
        assert_eq!(state.stats.resident_bytes, 4);
        assert_eq!(state.stats.evictions, 1);
        assert!(old.upgrade().is_some());
        drop(retired);
        assert!(old.upgrade().is_none());
        let old = Arc::downgrade(&state.recency[&state.entries[&second]].bytes);
        let retired = state.remove(&second);
        assert_eq!(state.stats.resident_entries, 0);
        assert_eq!(state.stats.resident_bytes, 0);
        assert!(old.upgrade().is_some());
        drop(retired);
        assert!(old.upgrade().is_none());
    }

    #[tokio::test]
    async fn backing_metrics_distinguish_hits_successes_and_failures() {
        let backing = Arc::new(MemoryBlockStore::new());
        let id = backing.put(b"cold bytes").await.unwrap();
        let missing = backing.put(b"deleted").await.unwrap();
        backing.delete(&missing).await.unwrap();
        let cache = CachedBlockStore::from_shared(backing, 1024, 10);
        assert_eq!(cache.get(&id).await.unwrap(), b"cold bytes");
        let cold = cache.stats().await;
        assert_eq!(cold.backing_gets_completed, 1);
        assert_eq!(cold.backing_read_bytes, 10);
        assert_eq!(cold.backing_gets_failed, 0);
        cache.get(&id).await.unwrap();
        let warm = cache.stats().await;
        assert_eq!(warm.backing_gets_completed, cold.backing_gets_completed);
        assert_eq!(warm.backing_get_nanoseconds, cold.backing_get_nanoseconds);
        assert!(cache.get(&missing).await.is_err());
        let failed = cache.stats().await;
        assert_eq!(failed.backing_gets_completed, 2);
        assert_eq!(failed.backing_gets_failed, 1);
        assert_eq!(failed.backing_read_bytes, 10);
        assert!(failed.backing_get_nanoseconds >= cold.backing_get_nanoseconds);
    }
    #[tokio::test]
    async fn concurrent_misses_share_fill_and_cancelled_leader_releases_waiters() {
        for cancel_leader in [false, true] {
            let backing = MemoryBlockStore::new();
            let id = backing.put(b"shared").await.unwrap();
            let stall = Arc::new(AtomicBool::new(true));
            let entered = Arc::new(tokio::sync::Notify::new());
            let resume = Arc::new(tokio::sync::Notify::new());
            let cache = CachedBlockStore::new(
                StalledIo {
                    inner: backing,
                    stall: stall.clone(),
                    entered: entered.clone(),
                    resume: resume.clone(),
                },
                1024,
                16,
            );
            let worker = cache.clone();
            let key = id.clone();
            let leader = tokio::spawn(async move { worker.get(&key).await });
            entered.notified().await;
            let mut waiters = Vec::new();
            for i in 0..20 {
                let worker = cache.clone();
                let key = id.clone();
                waiters.push(tokio::spawn(async move {
                    if i % 2 == 0 {
                        return worker.get(&key).await;
                    }
                    let mut bytes = b"s....d".to_vec();
                    worker.read_into(&key, 1, &mut bytes[1..5]).await?;
                    Ok(bytes)
                }));
            }
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                while cache.stats().await.misses != 21 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            stall.store(false, Ordering::SeqCst);
            if cancel_leader {
                leader.abort();
                assert!(leader.await.unwrap_err().is_cancelled());
            } else {
                resume.notify_one();
                assert_eq!(leader.await.unwrap().unwrap(), b"shared");
            }
            for waiter in waiters {
                assert_eq!(
                    tokio::time::timeout(std::time::Duration::from_secs(2), waiter)
                        .await
                        .unwrap()
                        .unwrap()
                        .unwrap(),
                    b"shared"
                );
            }
            assert_eq!(cache.stats().await.backing_gets_completed, 1);
            assert_eq!(cache.stats().await.backing_read_bytes, 6);
            cache.index.exclusive(|state| {
                assert_eq!(state.recency[&state.entries[&id]].bytes.capacity(), 6);
            });
        }
    }

    #[tokio::test]
    async fn different_blocks_fill_concurrently() {
        let backing = MemoryBlockStore::new();
        let a = backing.put(b"a").await.unwrap();
        let b = backing.put(b"b").await.unwrap();
        let entered = Arc::new(tokio::sync::Notify::new());
        let resume = Arc::new(tokio::sync::Notify::new());
        let cache = CachedBlockStore::new(
            StalledIo {
                inner: backing,
                stall: Arc::new(AtomicBool::new(true)),
                entered: entered.clone(),
                resume: resume.clone(),
            },
            1024,
            16,
        );
        let worker = cache.clone();
        let first = tokio::spawn(async move { worker.get(&a).await });
        entered.notified().await;
        let worker = cache.clone();
        let second = tokio::spawn(async move { worker.get(&b).await });
        tokio::time::timeout(std::time::Duration::from_secs(2), entered.notified())
            .await
            .unwrap();
        resume.notify_waiters();
        assert_eq!(first.await.unwrap().unwrap(), b"a");
        assert_eq!(second.await.unwrap().unwrap(), b"b");
        assert_eq!(cache.stats().await.backing_gets_completed, 2);
    }

    impl StalledIo {
        async fn wait(&self) {
            if self.stall.load(Ordering::SeqCst) {
                self.entered.notify_one();
                self.resume.notified().await;
            }
        }
    }
    #[async_trait]
    impl mount_rs_core::storage::SharedBlockWriter for StalledIo {
        async fn try_put_batch(
            &self,
            parts: &[mount_rs_core::storage::BlockInput<'_>],
        ) -> Result<Option<Vec<BlockId>>> {
            let mut ids = Vec::new();
            for part in parts {
                ids.push(self.put(part.as_ref()).await?);
            }
            Ok(Some(ids))
        }

        async fn put_shared(&self, bytes: &Arc<Vec<u8>>) -> Result<BlockId> {
            self.put(bytes).await
        }
    }

    #[async_trait]
    impl BlockStore for StalledIo {
        fn shared_writer(&self) -> Option<&dyn mount_rs_core::storage::SharedBlockWriter> {
            Some(self)
        }

        fn durable(&self) -> bool {
            false
        }
        async fn put(&self, bytes: &[u8]) -> Result<BlockId> {
            self.wait().await;
            self.inner.put(bytes).await
        }
        async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
            self.wait().await;
            // A backing provider can return a small value in a large buffer.
            let mut bytes = self.inner.get(id).await?;
            bytes.reserve(4096);
            Ok(bytes)
        }
        async fn flush(&self) -> Result<()> {
            self.wait().await;
            Ok(())
        }
        async fn delete(&self, id: &BlockId) -> Result<()> {
            self.wait().await;
            self.inner.delete(id).await
        }
    }

    #[tokio::test]
    async fn an_owned_upload_can_become_a_single_cached_block_without_copying() {
        use crate::{ChunkedFs, ChunkedOptions};
        use mount_rs_core::FsDriver;
        use mount_rs_memory::MemoryMetadataStore;

        let cache = CachedBlockStore::new(MemoryBlockStore::new(), 16384, 16);
        let fs = ChunkedFs::open(
            MemoryMetadataStore::new(),
            cache.clone(),
            ChunkedOptions::fixed("shared", 4096).unwrap(),
        )
        .await
        .unwrap();
        for n in [1, 111, 4096] {
            cache.clear().await;
            let data = vec![7; n];
            let ptr = data.as_ptr() as usize;
            fs.write_file_owned("/one", data).await.unwrap();
            cache.index.exclusive(|state| {
                assert_eq!(state.entries.len(), 1);
                let hot = state.recency.values().next().unwrap();
                assert_eq!(hot.bytes.as_ptr() as usize, ptr);
                assert_eq!(hot.bytes.capacity(), n);
            });
            assert_eq!(fs.read_file("/one").await.unwrap(), vec![7; n]);
            // Clearing the cache must not change the authoritative bytes.
            cache.clear().await;
            assert_eq!(fs.read_file("/one").await.unwrap(), vec![7; n]);
        }
        cache.clear().await;
        let mut extra = Vec::with_capacity(1 << 18);
        extra.extend_from_slice(b"tail");
        fs.write_file_owned("/one", extra).await.unwrap();
        cache.index.exclusive(|state| {
            assert_eq!(state.recency.values().next().unwrap().bytes.capacity(), 4);
        });
        assert_eq!(fs.read_file("/one").await.unwrap(), b"tail");

        cache.clear().await;
        for bytes in [vec![0; 4096], Vec::new()] {
            fs.write_file_owned("/one", bytes.clone()).await.unwrap();
            assert_eq!(fs.read_file("/one").await.unwrap(), bytes);
            assert_eq!(cache.stats().await.resident_entries, 0);
        }
        let mut split = vec![4; 4097];
        split[4096] = 8;
        fs.write_file_owned("/one", split.clone()).await.unwrap();
        assert_eq!(cache.stats().await.resident_entries, 2);
        assert_eq!(fs.read_file("/one").await.unwrap(), split);
        fs.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_canceled_owned_upload_does_not_enter_the_cache_or_replace_the_file() {
        use crate::{ChunkedFs, ChunkedOptions};
        use mount_rs_core::FsDriver;
        use mount_rs_memory::MemoryMetadataStore;
        let stall = Arc::new(AtomicBool::new(false));
        let cache = CachedBlockStore::new(
            StalledIo {
                inner: MemoryBlockStore::new(),
                stall: stall.clone(),
                resume: Arc::new(tokio::sync::Notify::new()),
                entered: Arc::new(tokio::sync::Notify::new()),
            },
            4096,
            4,
        );
        let fs = ChunkedFs::open(
            MemoryMetadataStore::new(),
            cache.clone(),
            ChunkedOptions::fixed("drop", 4096).unwrap(),
        )
        .await
        .unwrap();
        fs.write_file_owned("/file", b"before".to_vec())
            .await
            .unwrap();
        stall.store(true, Ordering::SeqCst);
        let mut canceled = fs.write_file_owned("/file", b"after".to_vec());
        assert!(
            futures_lite::future::poll_once(&mut canceled)
                .await
                .is_none()
        );
        drop(canceled);
        stall.store(false, Ordering::SeqCst);
        assert_eq!(cache.stats().await.resident_entries, 1);
        assert_eq!(fs.read_file("/file").await.unwrap(), b"before");
        fs.write_file_owned("/file", b"done".to_vec())
            .await
            .unwrap();
        assert_eq!(fs.read_file("/file").await.unwrap(), b"done");
        fs.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn noatime_volume_serves_cached_handle_reads_during_blocked_sibling_write() {
        use crate::{AtimePolicy, ChunkedFs, ChunkedOptions};
        use mount_rs_core::FsDriver;
        use mount_rs_memory::MemoryMetadataStore;
        use std::time::Duration;

        let stall = Arc::new(AtomicBool::new(false));
        let entered = Arc::new(tokio::sync::Notify::new());
        let resume = Arc::new(tokio::sync::Notify::new());
        let cache = CachedBlockStore::new(
            StalledIo {
                inner: MemoryBlockStore::new(),
                stall: stall.clone(),
                entered: entered.clone(),
                resume: resume.clone(),
            },
            8192,
            2,
        );
        let fs = ChunkedFs::open(
            MemoryMetadataStore::new(),
            cache.clone(),
            ChunkedOptions::fixed("blocked-put", 4096)
                .unwrap()
                .with_atime_policy(AtimePolicy::NoAtime),
        )
        .await
        .unwrap();
        let sample = fs.open("/sample", "w+", 0o600).await.unwrap();
        let sibling = fs.open("/writing", "w", 0o600).await.unwrap();
        let expected = [7; 4096];
        sample.write(&expected, Some(0)).await.unwrap();
        stall.store(true, Ordering::SeqCst);
        let task = tokio::spawn(async move {
            assert_eq!(sibling.write(&[9; 4096], Some(0)).await.unwrap(), 4096);
            sibling.close().await.unwrap();
        });
        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .expect("write must reach the backing store");
        tokio::time::timeout(Duration::from_secs(2), async {
            assert_eq!(fs.stat("/sample").await.unwrap().size, 4096);
            let mut data = [0; 4096];
            assert_eq!(sample.read(&mut data, Some(0)).await.unwrap(), 4096);
            assert_eq!(data, expected);
        })
        .await
        .expect("stat and cached handle read must complete while the write is stalled");
        assert_eq!(cache.stats().await.backing_gets_completed, 0);
        assert!(!task.is_finished());
        stall.store(false, Ordering::SeqCst);
        resume.notify_one();
        task.await.unwrap();
        sample.close().await.unwrap();
        fs.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn cold_reads_do_not_wait_for_backing_put_or_flush() {
        use std::time::Duration;
        for flush in [false, true] {
            let backing = MemoryBlockStore::new();
            let cold = backing.put(b"cold").await.unwrap();
            let stall = Arc::new(AtomicBool::new(true));
            let entered = Arc::new(tokio::sync::Notify::new());
            let resume = Arc::new(tokio::sync::Notify::new());
            let cache = CachedBlockStore::new(
                StalledIo {
                    inner: backing,
                    stall: stall.clone(),
                    entered: entered.clone(),
                    resume: resume.clone(),
                },
                1024,
                16,
            );
            let worker = cache.clone();
            let task = tokio::spawn(async move {
                if flush {
                    worker.flush().await.unwrap();
                } else {
                    worker.put(b"new").await.unwrap();
                }
            });
            tokio::time::timeout(Duration::from_secs(1), entered.notified())
                .await
                .unwrap();
            // The existing operation remains blocked on resume; subsequent
            // backing gets can proceed, so only wrapper contention is tested.
            stall.store(false, Ordering::SeqCst);
            let bytes = tokio::time::timeout(Duration::from_millis(100), cache.get(&cold))
                .await
                .expect("cold read must not wait for unrelated write I/O")
                .unwrap();
            assert_eq!(bytes, b"cold");
            resume.notify_one();
            task.await.unwrap();
        }
    }

    #[tokio::test]
    async fn cache_hits_do_not_wait_for_backing_put_flush_or_miss() {
        use std::time::Duration;
        let backing = MemoryBlockStore::new();
        let cold_id = backing.put(b"cold").await.unwrap();
        let stall = Arc::new(AtomicBool::new(false));
        let entered = Arc::new(tokio::sync::Notify::new());
        let resume = Arc::new(tokio::sync::Notify::new());
        let cache = CachedBlockStore::new(
            StalledIo {
                inner: backing,
                stall: stall.clone(),
                entered: entered.clone(),
                resume: resume.clone(),
            },
            1024,
            16,
        );
        let hot_id = cache.put(b"hot").await.unwrap();
        stall.store(true, Ordering::SeqCst);
        for operation in 0..3 {
            let worker = cache.clone();
            let cold = cold_id.clone();
            let task = tokio::spawn(async move {
                match operation {
                    0 => {
                        worker.put(b"new").await.unwrap();
                    }
                    1 => {
                        worker.flush().await.unwrap();
                    }
                    _ => {
                        assert_eq!(worker.get(&cold).await.unwrap(), b"cold");
                    }
                }
            });
            tokio::time::timeout(Duration::from_secs(1), entered.notified())
                .await
                .unwrap();
            let bytes = tokio::time::timeout(Duration::from_millis(100), cache.get(&hot_id))
                .await
                .expect("warm hit must not wait for backing I/O")
                .unwrap();
            assert_eq!(bytes, b"hot");
            resume.notify_one();
            task.await.unwrap();
        }
    }

    #[tokio::test]
    async fn puts_and_a_flush_reach_the_backing_store_without_waiting_for_each_other() {
        use std::time::Duration;
        let stall = Arc::new(AtomicBool::new(true));
        let entered = Arc::new(tokio::sync::Notify::new());
        let resume = Arc::new(tokio::sync::Notify::new());
        let cache = CachedBlockStore::new(
            StalledIo {
                inner: MemoryBlockStore::new(),
                stall: stall.clone(),
                entered: entered.clone(),
                resume: resume.clone(),
            },
            1024,
            16,
        );
        let mut puts = Vec::new();
        for bytes in [b"one", b"two"] {
            let worker = cache.clone();
            puts.push(tokio::spawn(async move { worker.put(bytes).await }));
            // Each put reaches the backing store while the other is in flight.
            tokio::time::timeout(Duration::from_secs(1), entered.notified())
                .await
                .expect("puts must not serialize behind each other");
        }
        // The cache adds no ordering of its own: the flush reaches the
        // backing store, whose barrier it is, while the puts are in flight.
        let worker = cache.clone();
        let flush = tokio::spawn(async move { worker.flush().await });
        tokio::time::timeout(Duration::from_secs(1), entered.notified())
            .await
            .expect("a flush must not wait behind puts in the cache");
        stall.store(false, Ordering::SeqCst);
        for _ in 0..3 {
            resume.notify_one();
        }
        for put in puts {
            put.await.unwrap().unwrap();
        }
        flush.await.unwrap().unwrap();
    }

    /// The contract the cache passes through: a put acknowledged before a
    /// flush is called has reached the backing store by the time it runs.
    #[tokio::test]
    async fn a_flush_follows_every_put_acknowledged_before_it() {
        let stall = Arc::new(AtomicBool::new(false));
        let backing = StalledIo {
            inner: MemoryBlockStore::new(),
            stall,
            entered: Arc::new(tokio::sync::Notify::new()),
            resume: Arc::new(tokio::sync::Notify::new()),
        };
        // Too small to cache anything, so the read below is the backing store's.
        let cache = CachedBlockStore::new(backing, 1, 1);
        let id = cache.put(b"acknowledged").await.unwrap();
        cache.flush().await.unwrap();
        assert_eq!(cache.backing.inner.get(&id).await.unwrap(), b"acknowledged");
    }

    /// A backing store that can hold a get or a put after the inner store
    /// has answered it, so the answer is in flight while a delete runs.
    struct HeldAnswer {
        inner: MemoryBlockStore,
        hold: Arc<AtomicBool>,
        answered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }
    impl HeldAnswer {
        async fn held(&self) {
            if self.hold.load(Ordering::SeqCst) {
                self.answered.notify_one();
                self.release.notified().await;
            }
        }
    }
    #[async_trait]
    impl BlockStore for HeldAnswer {
        fn durable(&self) -> bool {
            false
        }
        async fn put(&self, bytes: &[u8]) -> Result<BlockId> {
            let id = self.inner.put(bytes).await;
            self.held().await;
            id
        }
        async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
            let bytes = self.inner.get(id).await;
            self.held().await;
            bytes
        }
        async fn flush(&self) -> Result<()> {
            Ok(())
        }
        async fn delete(&self, id: &BlockId) -> Result<()> {
            self.inner.delete(id).await
        }
    }

    #[tokio::test]
    async fn answer_in_flight_across_a_delete_cannot_repopulate_the_deleted_entry() {
        use std::time::Duration;
        for put in [false, true] {
            let backing = MemoryBlockStore::new();
            let id = backing.put(b"cold").await.unwrap();
            let hold = Arc::new(AtomicBool::new(true));
            let answered = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            let cache = CachedBlockStore::new(
                HeldAnswer {
                    inner: backing,
                    hold: hold.clone(),
                    answered: answered.clone(),
                    release: release.clone(),
                },
                1024,
                16,
            );
            let worker = cache.clone();
            let key = id.clone();
            // The backing store answers with the block, and the answer is
            // still on its way to the cache when the delete runs.
            let racer = tokio::spawn(async move {
                if put {
                    assert_eq!(worker.put(b"cold").await.unwrap(), key);
                } else {
                    assert_eq!(worker.get(&key).await.unwrap(), b"cold");
                }
            });
            tokio::time::timeout(Duration::from_secs(1), answered.notified())
                .await
                .unwrap();
            // The delete waits for neither the miss nor the put.
            tokio::time::timeout(Duration::from_secs(1), cache.delete(&id))
                .await
                .expect("delete must not wait for backing I/O in flight")
                .unwrap();
            hold.store(false, Ordering::SeqCst);
            release.notify_one();
            racer.await.unwrap();
            assert!(cache.front.hit(&id, false, <[u8]>::len).is_none());
            assert_eq!(cache.get(&id).await.unwrap_err().code, ErrorCode::Enoent);
            assert_eq!(cache.stats().await.resident_entries, 0);
        }
    }

    #[tokio::test]
    async fn invalidation_does_not_wait_for_shared_fills() {
        for delete in [false, true] {
            let backing = MemoryBlockStore::new();
            let id = backing.put(b"cold").await.unwrap();
            let stall = Arc::new(AtomicBool::new(true));
            let entered = Arc::new(tokio::sync::Notify::new());
            let resume = Arc::new(tokio::sync::Notify::new());
            let cache = CachedBlockStore::new(
                StalledIo {
                    inner: backing,
                    stall: stall.clone(),
                    entered: entered.clone(),
                    resume: resume.clone(),
                },
                1024,
                16,
            );
            let mut readers = Vec::new();
            for _ in 0..20 {
                let reader = cache.clone();
                let key = id.clone();
                readers.push(tokio::spawn(async move { reader.get(&key).await }));
            }
            entered.notified().await;
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                loop {
                    if cache.fills.sharers(&id) == 20 {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            // The leader is stalled in the backing store with the others
            // queued behind it; invalidation completes regardless.
            stall.store(false, Ordering::SeqCst);
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                if delete {
                    cache.delete(&id).await.unwrap();
                } else {
                    cache.clear().await;
                }
            })
            .await
            .expect("invalidation must not wait for a fill");
            resume.notify_one();
            for reader in readers {
                let read = tokio::time::timeout(std::time::Duration::from_secs(2), reader)
                    .await
                    .unwrap()
                    .unwrap();
                if delete {
                    assert_eq!(read.unwrap_err().code, ErrorCode::Enoent);
                } else {
                    assert_eq!(read.unwrap(), b"cold");
                }
            }
            if delete {
                assert_eq!(cache.stats().await.resident_entries, 0);
                assert_eq!(cache.get(&id).await.unwrap_err().code, ErrorCode::Enoent);
            } else {
                // The fill that overlapped the clear was not cached; the
                // next one in the queue read again and was.
                assert_eq!(cache.stats().await.backing_gets_completed, 2);
                assert_eq!(cache.stats().await.resident_entries, 1);
                assert_eq!(cache.get(&id).await.unwrap(), b"cold");
                assert_eq!(cache.stats().await.backing_gets_completed, 2);
            }
        }
    }

    /// A backing store whose calls yield a varying number of times before
    /// and after the inner store answers, so answers stay in flight while
    /// other calls run.
    struct Jitter {
        inner: MemoryBlockStore,
        step: std::sync::atomic::AtomicU64,
    }
    impl Jitter {
        async fn pause(&self) {
            let step = self
                .step
                .fetch_add(0x9e37_79b9_7f4a_7c15, Ordering::Relaxed);
            for _ in 0..(step >> 61) {
                tokio::task::yield_now().await;
            }
        }
    }
    #[async_trait]
    impl BlockStore for Jitter {
        fn durable(&self) -> bool {
            false
        }
        async fn put(&self, bytes: &[u8]) -> Result<BlockId> {
            self.pause().await;
            let id = self.inner.put(bytes).await;
            self.pause().await;
            id
        }
        async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
            self.pause().await;
            let bytes = self.inner.get(id).await;
            self.pause().await;
            bytes
        }
        async fn flush(&self) -> Result<()> {
            Ok(())
        }
        async fn delete(&self, id: &BlockId) -> Result<()> {
            self.pause().await;
            let deleted = self.inner.delete(id).await;
            self.pause().await;
            deleted
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn fills_and_puts_racing_deletes_never_leave_a_deleted_block_cached() {
        let inner = MemoryBlockStore::new();
        let cache = CachedBlockStore::new(
            Jitter {
                inner: inner.clone(),
                step: std::sync::atomic::AtomicU64::new(1),
            },
            1 << 20,
            64,
        );
        for round in 0..400_u32 {
            let bytes = Arc::new(format!("round {round}").into_bytes());
            let id = inner.put(&bytes).await.unwrap();
            // Unrelated traffic, some of it in the same stripe over the run.
            let other = cache
                .put(format!("other {round}").as_bytes())
                .await
                .unwrap();

            let mut early = Vec::new();
            for task in 0..6 {
                let (cache, id, bytes, other) =
                    (cache.clone(), id.clone(), bytes.clone(), other.clone());
                early.push(tokio::spawn(async move {
                    match task {
                        0 | 1 => assert_eq!(cache.put(&bytes).await.unwrap(), id),
                        2 => {
                            // Not found, or deleted before, are both fine.
                            let _ = cache.delete(&id).await;
                        }
                        3 => {
                            let _ = cache.delete(&other).await;
                        }
                        _ => {
                            if let Ok(read) = cache.get(&id).await {
                                assert_eq!(read, *bytes);
                            }
                        }
                    }
                }));
            }
            // Reads that are still in flight when the last delete runs.
            let mut readers = Vec::new();
            for _ in 0..6 {
                let (cache, id, bytes) = (cache.clone(), id.clone(), bytes.clone());
                readers.push(tokio::spawn(async move {
                    for _ in 0..3 {
                        if let Ok(read) = cache.get(&id).await {
                            assert_eq!(read, *bytes);
                        }
                    }
                }));
            }
            // Every put has returned before the last delete starts.
            for task in early {
                task.await.unwrap();
            }
            let _ = cache.delete(&id).await;
            assert!(
                cache.front.hit(&id, false, <[u8]>::len).is_none(),
                "round {round}: served after delete returned"
            );
            for reader in readers {
                reader.await.unwrap();
            }
            // With everything queued for the index filed.
            assert!(
                !cache
                    .index
                    .exclusive(|state| state.entries.contains_key(&id)),
                "round {round}: cached after delete returned"
            );
            assert!(cache.front.hit(&id, false, <[u8]>::len).is_none());
            assert_eq!(cache.get(&id).await.unwrap_err().code, ErrorCode::Enoent);
        }
        let stats = cache.stats().await;
        assert!(stats.resident_entries <= 64);
    }

    struct Faults {
        inner: MemoryBlockStore,
        fail: Arc<AtomicBool>,
    }
    #[async_trait]
    impl BlockStore for Faults {
        fn durable(&self) -> bool {
            false
        }
        async fn put(&self, b: &[u8]) -> Result<BlockId> {
            if self.fail.load(Ordering::SeqCst) {
                return Err(FsError::new(ErrorCode::Eio));
            }
            self.inner.put(b).await
        }
        async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
            self.inner.get(id).await
        }
        async fn flush(&self) -> Result<()> {
            if self.fail.load(Ordering::SeqCst) {
                return Err(FsError::new(ErrorCode::Eio));
            }
            Ok(())
        }
        async fn delete(&self, id: &BlockId) -> Result<()> {
            self.inner.delete(id).await?;
            if self.fail.load(Ordering::SeqCst) {
                return Err(FsError::new(ErrorCode::Eio));
            }
            Ok(())
        }
    }
    #[tokio::test]
    async fn writes_reach_backing_before_hits_and_flush_failure_propagates() {
        let backing = MemoryBlockStore::new();
        let fail = Arc::new(AtomicBool::new(false));
        let cache = CachedBlockStore::new(
            Faults {
                inner: backing.clone(),
                fail: fail.clone(),
            },
            10,
            10,
        );
        let id = cache.put(b"abc").await.unwrap();
        assert_eq!(backing.get(&id).await.unwrap(), b"abc");
        assert_eq!(cache.get(&id).await.unwrap(), b"abc");
        assert_eq!(cache.stats().await.hits, 1);
        fail.store(true, Ordering::SeqCst);
        assert!(cache.put(b"def").await.is_err());
        assert_eq!(cache.stats().await.resident_entries, 1);
        assert!(cache.flush().await.is_err());
        assert!(cache.delete(&id).await.is_err());
        assert!(cache.get(&id).await.is_err());
        assert_eq!(cache.stats().await.resident_entries, 0);
    }
    #[tokio::test]
    async fn lru_bounds_oversize_empty_and_clear() {
        let backing = MemoryBlockStore::new();
        let cache = CachedBlockStore::new(backing.clone(), 6, 2);
        let a = cache.put(b"aaa").await.unwrap();
        let b = cache.put(b"bbb").await.unwrap();
        cache.get(&a).await.unwrap();
        let c = cache.put(b"ccc").await.unwrap();
        assert_eq!(cache.stats().await.evictions, 1);
        cache.get(&a).await.unwrap();
        cache.get(&c).await.unwrap();
        assert_eq!(cache.stats().await.misses, 0);
        cache.get(&b).await.unwrap();
        assert_eq!(cache.stats().await.misses, 1);
        let large = cache.put(b"oversized").await.unwrap();
        cache.get(&large).await.unwrap();
        assert_eq!(cache.stats().await.resident_bytes, 6);
        cache.put(b"").await.unwrap();
        assert_eq!(cache.stats().await.resident_entries, 2);
        cache.clear().await;
        assert_eq!(cache.stats().await.resident_bytes, 0);
        assert_eq!(backing.get(&a).await.unwrap(), b"aaa");
        let disabled = CachedBlockStore::new(backing, 0, 2);
        disabled.get(&a).await.unwrap();
        assert_eq!(disabled.stats().await.resident_entries, 0);
    }
    #[tokio::test]
    async fn clones_share_cache_but_distinct_instances_do_not() {
        let backing = MemoryBlockStore::new();
        let id = backing.put(b"read-through").await.unwrap();
        let cache = CachedBlockStore::new(backing.clone(), 100, 10);
        assert_eq!(cache.get(&id).await.unwrap(), b"read-through");
        assert_eq!(cache.clone().get(&id).await.unwrap(), b"read-through");
        assert_eq!(cache.stats().await.misses, 1);
        assert_eq!(cache.stats().await.hits, 1);
        let independent = CachedBlockStore::new(backing, 100, 10);
        independent.get(&id).await.unwrap();
        assert_eq!(independent.stats().await.misses, 1);
        cache.clone().clear().await;
        assert_eq!(cache.stats().await.resident_entries, 0);
        assert_eq!(independent.stats().await.resident_entries, 1);
    }

    struct PendingDelete {
        inner: MemoryBlockStore,
        deleted: Arc<tokio::sync::Notify>,
    }
    #[async_trait]
    impl BlockStore for PendingDelete {
        fn durable(&self) -> bool {
            false
        }
        async fn put(&self, bytes: &[u8]) -> Result<BlockId> {
            self.inner.put(bytes).await
        }
        async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
            self.inner.get(id).await
        }
        async fn flush(&self) -> Result<()> {
            self.inner.flush().await
        }
        async fn delete(&self, id: &BlockId) -> Result<()> {
            self.inner.delete(id).await?;
            self.deleted.notify_one();
            std::future::pending().await
        }
    }
    #[tokio::test]
    async fn cancelled_delete_cannot_leave_stale_cache_hit() {
        let deleted = Arc::new(tokio::sync::Notify::new());
        let cache = CachedBlockStore::new(
            PendingDelete {
                inner: MemoryBlockStore::new(),
                deleted: deleted.clone(),
            },
            100,
            10,
        );
        let id = cache.put(b"cancel-delete").await.unwrap();
        let task_cache = cache.clone();
        let task_id = id.clone();
        let task = tokio::spawn(async move { task_cache.delete(&task_id).await });
        deleted.notified().await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(cache.get(&id).await.unwrap_err().code, ErrorCode::Enoent);
        assert_eq!(cache.stats().await.resident_entries, 0);
    }
}

#[cfg(test)]
mod miss_profile {
    use super::*;
    use mount_rs_memory::MemoryBlockStore;

    const RANDOM_BLOCKS: u64 = 4096;

    #[test]
    #[ignore = "diagnostic, prints timings"]
    fn profile_concurrent_misses() {
        profile_reads(8, 200_000, 1 << 20, 64, Reads::Random);
    }

    #[test]
    #[ignore = "diagnostic, run alone to measure peak process memory"]
    fn profile_small_cache_with_32_readers() {
        profile_reads(32, 32_768, 768 * 1024, 12, Reads::Random);
    }

    #[test]
    #[ignore = "diagnostic, run alone to measure shared cache hits"]
    fn profile_one_block_with_32_readers() {
        profile_reads(32, 131_072, 768 * 1024, 12, Reads::Cycle(1));
    }

    #[test]
    #[ignore = "diagnostic, run alone to measure concurrent evictions"]
    fn profile_cycling_with_32_readers() {
        profile_reads(32, 32_768, 768 * 1024, 12, Reads::Cycle(32));
    }

    #[test]
    #[ignore = "diagnostic, run alone to measure concurrent cache hits"]
    fn profile_resident_cycle_with_32_readers() {
        profile_reads(32, 131_072, 768 * 1024, 128, Reads::Cycle(32));
    }

    #[derive(Clone, Copy)]
    enum Reads {
        Random,
        Cycle(u64),
    }

    impl Reads {
        fn index(self, thread: usize, rounds: usize, step: usize) -> usize {
            match self {
                Self::Cycle(count) => step % count as usize,
                Self::Random => {
                    let mut x = (thread * rounds + step) as u64;
                    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
                    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
                    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
                    (x ^ (x >> 31)) as usize % RANDOM_BLOCKS as usize
                }
            }
        }
    }

    // Keep setup, thread creation and sorting outside the timed interval.
    fn profile_reads(threads: usize, rounds: usize, bytes: usize, entries: usize, reads: Reads) {
        use futures_lite::future::block_on;
        use std::time::Instant;

        let cache = CachedBlockStore::new(MemoryBlockStore::new(), bytes, entries);
        let (count, label) = match reads {
            Reads::Random => (RANDOM_BLOCKS, "MISSES"),
            Reads::Cycle(n) => (n, "CYCLE"),
        };
        let ids: Vec<_> = (0..count)
            .map(|i| block_on(cache.put(&i.to_le_bytes().repeat(128))).unwrap())
            .collect();
        if count > 1 {
            block_on(cache.clear());
        }

        let ready = std::sync::Barrier::new(threads + 1);
        let go = std::sync::Barrier::new(threads + 1);
        let (mut times, elapsed) = std::thread::scope(|scope| {
            let mut workers = Vec::new();
            for thread in 0..threads {
                let (cache, ids, ready, go) = (&cache, &ids, &ready, &go);
                workers.push(scope.spawn(move || {
                    let mut times = Vec::with_capacity(rounds);
                    let mut buffer = [0_u8; 64];
                    ready.wait();
                    go.wait();
                    for step in 0..rounds {
                        let start = Instant::now();
                        let index = reads.index(thread, rounds, step);
                        block_on(cache.read_into(&ids[index], 128, &mut buffer)).unwrap();
                        let expected = (index as u64).to_le_bytes();
                        assert!(buffer.chunks_exact(8).all(|word| word == expected));
                        times.push(start.elapsed().as_nanos() as u64);
                    }
                    (times, Instant::now())
                }));
            }
            ready.wait();
            let start = Instant::now();
            go.wait();
            let mut times = Vec::with_capacity(threads * rounds);
            let mut end = start;
            for worker in workers {
                let (costs, finished) = worker.join().unwrap();
                times.extend(costs);
                end = end.max(finished);
            }
            (times, end - start)
        });
        times.sort_unstable();
        let at = |fraction: f64| {
            std::time::Duration::from_nanos(times[((times.len() - 1) as f64 * fraction) as usize])
        };
        let stats = block_on(cache.stats());
        eprintln!(
            "{label} {:.0} reads/s p50 {:?} p99 {:?} p99.9 {:?} max {:?}, hits {} misses {} resident {}",
            times.len() as f64 / elapsed.as_secs_f64(),
            at(0.5),
            at(0.99),
            at(0.999),
            at(1.0),
            stats.hits,
            stats.misses,
            stats.resident_entries
        );
        assert!(stats.resident_entries <= entries);
        assert!(stats.resident_bytes <= bytes);
        assert_eq!(stats.backing_gets_failed, 0);
        assert_eq!(stats.hits + stats.misses, (threads * rounds) as u64);
        if count == 1 {
            assert_eq!(stats.misses, 0);
        }
    }
}
