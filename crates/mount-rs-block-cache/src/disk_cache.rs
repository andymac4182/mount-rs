//! Best-effort persistent cache for one immutable backing-store generation.
use crate::DiskCacheLayout;
use async_trait::async_trait;
use mount_rs_core::drain_gate::{DrainGate, OwnedDrainShared};
use mount_rs_core::storage::{BlockExtent, BlockId, BlockStore, SharedBlock, copy_block_range};
use mount_rs_core::{ErrorCode, FsError, Result};
use sha2::{Digest, Sha256};
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};
mod dispatch;
mod hot;
mod hybrid;
#[cfg(feature = "blob")]
pub(crate) mod records;
#[cfg(all(target_os = "linux", feature = "io-uring"))]
mod ring;
mod storage;
use storage::{Descriptors, Entry, Segments, Source, Writer};

/// Bytes whose record header, key, length and SHA-256 have been verified.
/// The blob policy can additionally compare the verified digest to the
/// backing ID without hashing large payloads a second time.
pub(crate) struct VerifiedRecord {
    pub(crate) bytes: Vec<u8>,
    #[cfg(feature = "blob")]
    pub(crate) sha256: [u8; 32],
}

#[derive(Clone, Default)]
struct Reader {
    reads: Arc<dispatch::Reads>,
    descriptors: Option<Arc<Descriptors>>,
    segment_bytes: u64,
    layout: DiskCacheLayout,
    hot: Option<Arc<hot::HotCache>>,
    #[cfg(all(target_os = "linux", feature = "io-uring"))]
    ring: Option<ring::Ring>,
}

use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU64, Ordering};

// Every hit shares this gate with invalidation. Spread concurrent readers
// over separate cache lines, while deletes still wait for every reader.
const IO_STRIPES: usize = crate::READ_LANES;
type CacheRead = OwnedDrainShared<IO_STRIPES>;

const MAGIC: &[u8; 8] = b"MNTCACH1";
const HEADER: usize = 80;
const MAX_PAYLOAD: usize = super::LOCAL_MAX_BLOCK_BYTES;

/// Persistent owner-local content cache, below the optional RAM cache.
/// The scope must identify the backing volume/generation, not just its owner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiskCacheOptions {
    pub root: PathBuf,
    pub scope: String,
    /// Encoded bytes, including entry headers; must be at least 80.
    pub max_bytes: u64,
    pub max_entries: usize,
}

impl DiskCacheOptions {
    /// Check the scope and limits without touching the cache directory.
    pub fn validate(&self) -> Result<()> {
        Self::validate_bounds(&self.scope, self.max_bytes, self.max_entries)
    }

    fn validate_bounds(scope: &str, max_bytes: u64, max_entries: usize) -> Result<()> {
        if scope.is_empty() || max_bytes < HEADER as u64 || max_entries == 0 {
            return Err(
                FsError::new(ErrorCode::Einval).with_message("invalid disk cache scope or bounds")
            );
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct DiskCacheStats {
    /// Actual storage format, after resolving the scope's layout on open.
    pub hybrid: bool,
    /// Completed disk critical sections, including stats/clear/delete calls.
    /// A stats snapshot excludes the critical section taking that snapshot.
    pub lock_sections: u64,
    /// Mutex waiting only, excluding worker admission and blocking dispatch.
    pub lock_wait_nanoseconds: u64,
    pub lock_wait_max_nanoseconds: u64,
    /// Operation time under the mutex, excluding this timing bookkeeping.
    pub lock_hold_nanoseconds: u64,
    pub lock_hold_max_nanoseconds: u64,
    /// Completed cache probes, including misses (not authoritative backing reads).
    pub read_probes: u64,
    /// Time awaiting a worker permit and blocking dispatch.
    /// Excludes the invalidation guard and authoritative backing I/O.
    pub read_queue_nanoseconds: u64,
    /// Subsets of read_queue_nanoseconds.
    pub read_admission_nanoseconds: u64,
    pub read_dispatch_nanoseconds: u64,
    /// Metadata, open and read, including ring or SQLite round trips.
    pub read_file_nanoseconds: u64,
    pub read_checksum_nanoseconds: u64,
    /// Hits supplied by verified in-memory copies of hybrid records.
    pub hot_hits: u64,
    pub descriptor_hits: u64,
    pub compactions: u64,
    /// Segment record bytes copied during compaction, including headers.
    pub compaction_bytes_written: u64,
    pub coalesced_reads: u64,
    pub skipped_read_fills: u64,
    /// Successful backing puts that reused an already resident immutable ID.
    pub duplicate_puts: u64,
    /// Time inside the cache probe, including file I/O, checksums and LRU updates.
    pub read_service_nanoseconds: u64,
    /// Completed fill attempts, including rejected or disabled-cache attempts.
    pub fill_attempts: u64,
    /// Admission, payload copy, worker dispatch and disk-mutex waiting.
    pub fill_wait_and_copy_nanoseconds: u64,
    /// Cache insertion, including checksum, eviction and file operations.
    pub fill_service_nanoseconds: u64,
    /// Time awaiting successful backing gets on disk misses that reached fill admission.
    pub backing_get_nanoseconds: u64,
    /// Read-miss fill admission through insertion, excluding fills after writes.
    pub read_fill_nanoseconds: u64,
    pub hits: u64,
    pub misses: u64,
    pub corruptions: u64,
    pub io_failures: u64,
    pub admission_rejections: u64,
    pub evictions: u64,
    pub resident_bytes: u64,
    pub resident_entries: usize,
    /// An I/O error disables cache access until the cache is reopened.
    pub disabled: bool,
}

/// Shared admission limits for disk caches belonging to one server.
/// Clone the same budget into every volume to bound workers and temporary fill
/// copies across those volumes. Resident cache bytes remain bounded per volume.
#[derive(Clone)]
pub struct DiskCacheBudget {
    workers: Arc<tokio::sync::Semaphore>,
    fills: Arc<tokio::sync::Semaphore>,
    fill_workers: Arc<tokio::sync::Semaphore>,
    reader: Reader,
    /// Default retention applies to hybrid segments only. Explicit limits
    /// also apply to file layouts and zero explicitly disables retention.
    retention_explicit: bool,
    background_read_fills: bool,
}
impl DiskCacheBudget {
    /// SQLite pager target for each drive opened in hybrid mode. This does
    /// not include the optional hot tier or SQLite bookkeeping.
    pub const HYBRID_PAGER_BYTES: u64 = 12 << 20;

    /// Allow a verified backing read to return after bounded fill admission.
    /// Clear and delete still wait for admitted fills before invalidating entries.
    pub fn with_background_read_fills(mut self, enabled: bool) -> Self {
        self.background_read_fills = enabled;
        self
    }
    /// Start one shared Linux read ring per budget. Explicit requests fail
    /// at setup if the feature, kernel or container does not support it.
    pub fn with_io_uring(self) -> Result<Self> {
        #[cfg(all(target_os = "linux", feature = "io-uring"))]
        {
            let mut budget = self;
            budget.reader.ring = Some(ring::Ring::start().map_err(error)?);
            Ok(budget)
        }
        #[cfg(not(all(target_os = "linux", feature = "io-uring")))]
        Err(FsError::enotsup(
            "disk io_uring requires Linux and the io-uring feature",
        ))
    }
    /// Share at most this many retained read descriptors across all drives.
    /// By default, a budget retains up to eight hybrid segment descriptors
    /// and no individual files.
    /// Passing zero disables retention. In-flight operations own separate leases.
    pub fn with_open_files(mut self, limit: usize) -> Self {
        self.retention_explicit = true;
        self.reader.descriptors = (limit != 0).then(|| Arc::new(Descriptors::new(limit)));
        self
    }
    /// Target segment size. Zero selects individual files, or automatic sizing
    /// in hybrid mode (one eighth of the drive budget, capped at 8 MiB).
    pub fn with_segment_bytes(mut self, bytes: u64) -> Self {
        self.reader.segment_bytes = bytes;
        self
    }
    /// Require hybrid storage or the per-key file layout. Without an override,
    /// new scopes use hybrid and previously written scopes keep their format.
    pub fn with_hybrid(self, enabled: bool) -> Self {
        self.with_layout(DiskCacheLayout::from_hybrid(Some(enabled)))
    }

    /// Set the on-disk format policy without changing worker or RAM limits.
    pub fn with_layout(mut self, layout: DiskCacheLayout) -> Self {
        self.reader.layout = layout;
        self
    }
    /// Optional shared byte budget for verified hybrid payloads up to 64 KiB.
    pub fn with_hot_bytes(mut self, bytes: usize) -> Self {
        self.reader.hot = (bytes != 0).then(|| Arc::new(hot::HotCache::new(bytes)));
        self
    }
    pub fn new(workers: usize, fill_copies: usize) -> Result<Self> {
        if workers == 0
            || fill_copies == 0
            || workers > tokio::sync::Semaphore::MAX_PERMITS
            || fill_copies > tokio::sync::Semaphore::MAX_PERMITS
        {
            return Err(FsError::new(ErrorCode::Einval).with_message(
                "disk cache worker and fill limits must be positive valid semaphore sizes",
            ));
        }
        Ok(Self {
            workers: Arc::new(tokio::sync::Semaphore::new(workers)),
            fills: Arc::new(tokio::sync::Semaphore::new(fill_copies)),
            background_read_fills: false,
            reader: Reader::hybrid_defaults(),
            retention_explicit: false,
            // A fill must acquire this before joining the common FIFO.
            // Leave one slot for reads/invalidation unless the budget is serial.
            fill_workers: Arc::new(tokio::sync::Semaphore::new(
                workers.saturating_sub(1).max(1),
            )),
        })
    }
}
impl Default for DiskCacheBudget {
    fn default() -> Self {
        Self::new(4, 4).expect("constant valid disk cache budget")
    }
}

// Readers retain a generation-specific recency cell across file I/O. Only
// maintenance updates index membership, under the disk writer lock.
#[derive(Default)]
struct ReadIndex {
    entries: arc_swap::ArcSwap<imbl::HashMap<Arc<str>, Arc<Entry>>>,
    segments: Option<Segments>,
    db: Option<Arc<hybrid::Database>>,
    hot: Option<Box<hot::Counters>>,
    reused: AtomicU64,
    compactions: AtomicU64,
    compaction_bytes_written: AtomicU64,
    sequence: AtomicU64,
    disabled: AtomicBool,
    hits: AtomicU64,
    misses: AtomicU64,
    queue_ns: AtomicU64,
    admission_ns: AtomicU64,
    dispatch_ns: AtomicU64,
    file_ns: AtomicU64,
    checksum_ns: AtomicU64,
    coalesced: AtomicU64,
    skipped: AtomicU64,
    duplicate_puts: AtomicU64,
    service_ns: AtomicU64,
}
impl ReadIndex {
    fn tick(&self) -> u64 {
        self.sequence
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .expect("disk cache sequence exhausted")
            + 1
    }
    // Persistent snapshots copy paths through the tree on each membership
    // change. Share the key bytes when those paths are copied.
    fn update(&self, key: &str, sequence: Option<(u64, u64, Source)>) {
        let mut entries = (**self.entries.load()).clone();
        if let Some((sequence, size, source)) = sequence {
            entries.insert(Arc::from(key), Entry::new(sequence, size, source));
        } else {
            entries.remove(key);
        }
        self.entries.store(Arc::new(entries));
    }
}
struct Disk {
    root: PathBuf,
    _lock: File,
    max_bytes: u64,
    max_entries: usize,
    // Sequence ordering is process-local; reopening starts a fresh LRU order.
    entries: BTreeMap<String, (u64, u64)>,
    recency: BTreeMap<u64, String>,
    /// Space set aside for fills whose files are being written outside the
    /// mutex. It counts against both bounds until the fill commits or fails.
    reserved_bytes: u64,
    reserved_entries: usize,
    /// Evicted entries whose files are still to be removed. Whoever evicted
    /// them removes the files after it lets go of the mutex (`with_disk`).
    evicted: Vec<String>,
    index: Arc<ReadIndex>,
    stats: DiskCacheStats,
}

fn error(message: impl ToString) -> FsError {
    FsError::new(ErrorCode::Eio).with_message(message.to_string())
}
fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}
// These keys identify locators, never payloads. A hit still needs the
// live index entry under the drive's invalidation guard.
fn encode_key(id: &BlockId) -> [u8; 64] {
    let mut encoded = [0; 64];
    hex::encode_to_slice(Sha256::digest(id.0.as_bytes()), &mut encoded)
        .expect("SHA-256 has 64 hexadecimal digits");
    encoded
}

fn valid_key(name: &str) -> bool {
    name.len() == 64
        && name
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
fn regular_options() -> OpenOptions {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    options
}
/// A change to the index that needs no answer: the second half of a fill.
type Commit = Box<dyn FnOnce(&mut Disk) + Send>;

struct Queued {
    commit: Commit,
    next: *mut Queued,
}

/// The index and the commits waiting to be applied to it. There is no lock.
///
/// One thread at a time has the turn, taken with a compare-and-swap, and
/// nothing done under it touches a file: evictions, corrupt entries and
/// invalidations only drop index entries there, and the files are removed
/// (and, for an invalidation, the directory synced) once the turn is over. A
/// commit never waits: it is pushed on a lock-free stack, and its thread
/// applies the stack if the turn is free; if it is not, whoever has the turn
/// applies it before or just after leaving. An operation that needs an
/// answer from the index (admitting a fill, statistics, invalidation) takes
/// the turn itself, yielding while another thread is inside its update.
struct Shared {
    busy: AtomicBool,
    /// Set when a turn ended in a panic, as a poisoned mutex would be.
    broken: AtomicBool,
    disk: std::cell::UnsafeCell<Disk>,
    commits: AtomicPtr<Queued>,
}

// SAFETY: `disk` is only reached through `Turn`, of which `busy` admits one
// at a time, and `Disk` and the queued commits are `Send`.
unsafe impl Send for Shared {}
unsafe impl Sync for Shared {}

struct Turn<'a>(&'a Shared);

impl std::ops::Deref for Turn<'_> {
    type Target = Disk;
    fn deref(&self) -> &Disk {
        // SAFETY: this is the only `Turn`; see `Shared::try_turn`.
        unsafe { &*self.0.disk.get() }
    }
}

impl std::ops::DerefMut for Turn<'_> {
    fn deref_mut(&mut self) -> &mut Disk {
        // SAFETY: as in `deref`, and `&mut self` excludes other borrows.
        unsafe { &mut *self.0.disk.get() }
    }
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.broken.store(true, Ordering::Release);
        }
        self.0.busy.store(false, Ordering::Release);
    }
}

impl Drop for Shared {
    fn drop(&mut self) {
        drop(self.take_commits());
    }
}

impl Shared {
    fn new(disk: Disk) -> Self {
        Self {
            busy: AtomicBool::new(false),
            broken: AtomicBool::new(false),
            disk: std::cell::UnsafeCell::new(disk),
            commits: AtomicPtr::new(std::ptr::null_mut()),
        }
    }

    fn try_turn(&self) -> Option<Turn<'_>> {
        self.busy
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .ok()
            .map(|_| Turn(self))
    }

    fn turn(&self) -> Result<Turn<'_>> {
        let mut attempts = 0_u32;
        loop {
            if self.broken.load(Ordering::Acquire) {
                return Err(error("disk cache index abandoned by a panic"));
            }
            if let Some(turn) = self.try_turn() {
                return Ok(turn);
            }
            attempts += 1;
            if attempts < 64 {
                std::hint::spin_loop();
            } else {
                std::thread::yield_now();
            }
        }
    }

    fn push(&self, commit: Commit) {
        let queued = Box::into_raw(Box::new(Queued {
            commit,
            next: std::ptr::null_mut(),
        }));
        let mut head = self.commits.load(Ordering::Acquire);
        loop {
            // SAFETY: `queued` is not shared until the exchange succeeds.
            unsafe { (*queued).next = head };
            match self.commits.compare_exchange_weak(
                head,
                queued,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(current) => head = current,
            }
        }
    }

    /// Everything queued, oldest first.
    fn take_commits(&self) -> Vec<Commit> {
        let mut head = self.commits.swap(std::ptr::null_mut(), Ordering::AcqRel);
        let mut commits = Vec::new();
        while !head.is_null() {
            // SAFETY: the swap made this thread the only owner of the list,
            // and every node came from `Box::into_raw` in `push`.
            let queued = unsafe { Box::from_raw(head) };
            head = queued.next;
            commits.push(queued.commit);
        }
        commits.reverse();
        commits
    }

    /// Ends a turn: counts it, and removes the files of what it evicted now
    /// that the index is free again.
    fn finish(&self, mut disk: Turn<'_>, wait: u64, acquired: std::time::Instant) -> Result<()> {
        let evicted = std::mem::take(&mut disk.evicted);
        let hold = u64::try_from(acquired.elapsed().as_nanos()).unwrap_or(u64::MAX);
        let stats = &mut disk.stats;
        stats.lock_sections = stats.lock_sections.saturating_add(1);
        stats.lock_wait_nanoseconds = stats.lock_wait_nanoseconds.saturating_add(wait);
        stats.lock_wait_max_nanoseconds = stats.lock_wait_max_nanoseconds.max(wait);
        stats.lock_hold_nanoseconds = stats.lock_hold_nanoseconds.saturating_add(hold);
        stats.lock_hold_max_nanoseconds = stats.lock_hold_max_nanoseconds.max(hold);
        if evicted.is_empty() {
            return Ok(());
        }
        let root = disk.root.clone();
        let db = disk.index.db.clone();
        drop(disk);
        if match db {
            Some(db) => db.remove(evicted),
            None => unlink(&root, &evicted),
        }
        .is_err()
        {
            self.turn()?.disable();
        }
        Ok(())
    }

    /// Applies queued commits unless another thread has the turn, in which
    /// case that thread does it: it looks at the queue again after leaving.
    fn settle(&self) -> Result<()> {
        while !self.commits.load(Ordering::Acquire).is_null() {
            let Some(mut disk) = self.try_turn() else {
                return Ok(());
            };
            let acquired = std::time::Instant::now();
            for commit in self.take_commits() {
                commit(&mut disk);
            }
            self.finish(disk, 0, acquired)?;
        }
        Ok(())
    }

    /// Queues a change that needs no answer. Never waits.
    fn post(&self, commit: Commit) -> Result<()> {
        self.push(commit);
        self.settle()
    }
}

fn with_disk<T>(shared: &Shared, operation: impl FnOnce(&mut Disk) -> T) -> Result<T> {
    let waiting = std::time::Instant::now();
    let mut disk = shared.turn()?;
    let acquired = std::time::Instant::now();
    // Earlier commits first: an invalidation must see every fill before it.
    for commit in shared.take_commits() {
        commit(&mut disk);
    }
    let result = operation(&mut disk);
    let wait = u64::try_from(acquired.duration_since(waiting).as_nanos()).unwrap_or(u64::MAX);
    shared.finish(disk, wait, acquired)?;
    shared.settle()?;
    Ok(result)
}
/// Removes the files of evicted entries. Needs no lock: the index stopped
/// naming them when they were evicted, so nothing opens them, and a fill
/// that brings one of them back at this moment only loses its file, which
/// the first read reports and `read_failed` drops as an ordinary miss.
fn unlink(root: &Path, keys: &[String]) -> std::io::Result<()> {
    for key in keys {
        match fs::remove_file(root.join(key)) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}
// Own the opened file while reading, independent of index eviction/unlink.
#[cfg(all(test, unix))]
fn read_file(file: File, key: &str) -> std::io::Result<Vec<u8>> {
    Reader::default().read(file, key, &ReadIndex::default(), std::time::Instant::now())
}

fn elapsed_ns(start: std::time::Instant) -> u64 {
    start.elapsed().as_nanos().try_into().unwrap_or(u64::MAX)
}

impl Reader {
    fn hybrid_defaults() -> Self {
        Self {
            descriptors: Some(Arc::new(Descriptors::new(8))),
            ..Self::default()
        }
    }

    fn lookup_key(&self, id: &BlockId) -> [u8; 64] {
        if self.hot.is_some()
            && let Some(key) = hot::recent_key(id)
        {
            return key;
        }
        encode_key(id)
    }

    fn record_hit(&self, index: &ReadIndex, entry: &Arc<Entry>, bytes: &[u8]) {
        let sequence = index.tick();
        let previous = entry.touched.fetch_max(sequence, Ordering::Relaxed);
        if let Some(hot) = &self.hot
            && index.db.is_some()
        {
            // Approximate reuse with the drive's existing eviction clock.
            // Concurrent completions can publish a newer tick first.
            hot.admit(entry, bytes, sequence.saturating_sub(previous));
        }
    }

    #[cfg(all(target_os = "linux", feature = "io-uring"))]
    fn ring_for(&self, size: usize) -> Option<&ring::Ring> {
        // Stay on the admitted worker for a batch of short reads. A ring
        // round trip per record costs more than the measured warm file I/O.
        self.ring
            .as_ref()
            .filter(|_| size > dispatch::MAX_BATCH_PAYLOAD)
    }

    fn read(
        &self,
        file: File,
        key: &str,
        index: &ReadIndex,
        started: std::time::Instant,
    ) -> std::io::Result<Vec<u8>> {
        let metadata = file.metadata()?;
        let invalid =
            || std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid cache entry");
        if !metadata.is_file()
            || !(HEADER as u64..=(HEADER + MAX_PAYLOAD) as u64).contains(&metadata.len())
        {
            return Err(invalid());
        }
        let size = metadata.len() as usize - HEADER;
        let load = || -> std::io::Result<_> {
            #[cfg(all(target_os = "linux", feature = "io-uring"))]
            if let Some(ring) = self.ring_for(size) {
                return ring.read(file, size, 0, true);
            }
            let mut file = file;
            storage::read_record(size, true, |_, bufs| file.read_vectored(bufs))
        };
        let (header, bytes) = load().map_err(|e| {
            if e.kind() == std::io::ErrorKind::UnexpectedEof {
                invalid()
            } else {
                e
            }
        })?;
        index
            .file_ns
            .fetch_add(elapsed_ns(started), Ordering::Relaxed);
        Self::verify(key, index, header, bytes).map(|record| record.bytes)
    }
    fn verify(
        key: &str,
        index: &ReadIndex,
        header: [u8; HEADER],
        bytes: Vec<u8>,
    ) -> std::io::Result<VerifiedRecord> {
        let size = bytes.len();
        let checksum = std::time::Instant::now();
        let valid = &header[..8] == MAGIC
            && header[8..40] == Sha256::digest(key.as_bytes())[..]
            && u64::from_le_bytes(header[40..48].try_into().unwrap()) == size as u64
            && header[48..] == Sha256::digest(&bytes)[..];
        index
            .checksum_ns
            .fetch_add(elapsed_ns(checksum), Ordering::Relaxed);
        if !valid {
            return Err(std::io::ErrorKind::InvalidData.into());
        }
        Ok(VerifiedRecord {
            bytes,
            #[cfg(feature = "blob")]
            sha256: header[48..].try_into().unwrap(),
        })
    }
}
// Resolve the format before deleting temporary or over-budget entries.
// A mixed or incompatible directory must fail without altering either index.
fn detect_layout(root: &Path, layout: DiskCacheLayout) -> Result<(bool, bool)> {
    let (mut catalog, mut sidecar, mut files, mut segments) = (false, false, false, false);
    for item in fs::read_dir(root).map_err(error)? {
        let item = item.map_err(error)?;
        let name = item.file_name();
        let name = name
            .to_str()
            .ok_or_else(|| error("unexpected cache filename"))?;
        if name == "lock" || name.starts_with(".cache-tmp-") {
            continue;
        }
        if valid_key(name) {
            files = true;
        } else if storage::segment_id(name).is_some() {
            segments = true;
        } else if hybrid::database_file(name, &item.path()).map_err(error)? {
            catalog |= name == hybrid::NAME;
            sidecar |= name != hybrid::NAME;
        } else {
            return Err(error("unexpected file in private cache directory"));
        }
    }
    if sidecar && !catalog {
        return Err(error("hybrid cache sidecar without a catalog"));
    }
    if (catalog && (files || layout == DiskCacheLayout::Files))
        || (files && layout == DiskCacheLayout::Hybrid)
    {
        return Err(error("disk cache layout conflict, use a fresh scope"));
    }
    let hybrid = match layout {
        DiskCacheLayout::Hybrid => true,
        DiskCacheLayout::Files => false,
        DiskCacheLayout::Auto => !files,
    };
    // Preserve packed file locators when reopening with automatic sizing.
    Ok((hybrid, layout == DiskCacheLayout::Auto && files && segments))
}

impl Disk {
    #[cfg(all(test, unix))]
    fn open(root: &Path, scope: &str, max_bytes: u64, max_entries: usize) -> Result<Self> {
        Self::open_layout(
            root,
            scope,
            max_bytes,
            max_entries,
            0,
            DiskCacheLayout::Files,
        )
    }
    fn open_layout(
        root: &Path,
        scope: &str,
        max_bytes: u64,
        max_entries: usize,
        segment_bytes: u64,
        layout: DiskCacheLayout,
    ) -> Result<Self> {
        if !cfg!(unix) {
            return Err(FsError::enotsup("disk cache directory synchronization"));
        }
        DiskCacheOptions::validate_bounds(scope, max_bytes, max_entries)?;
        let root = fs::canonicalize(root)
            .map_err(error)?
            .join(digest(scope.as_bytes()));
        match fs::create_dir(&root) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(error(e)),
        }
        if !fs::symlink_metadata(&root)
            .map_err(error)?
            .file_type()
            .is_dir()
        {
            return Err(error("disk cache scope is not a directory"));
        }
        let lock = regular_options()
            .write(true)
            .create(true)
            .truncate(false)
            .open(root.join("lock"))
            .map_err(error)?;
        if !lock.metadata().map_err(error)?.is_file() {
            return Err(error("invalid cache lock"));
        }
        lock.try_lock()
            .map_err(|_| error("disk cache directory is already owned or cannot be locked"))?;
        // Detect the layout only after taking ownership. Never silently switch
        // past an existing catalog, even if SQLite cannot open it. An inactive
        // set of files would not see later invalidations.
        let (hybrid, packed) = detect_layout(&root, layout)?;
        let segment_bytes = if (hybrid || packed) && segment_bytes == 0 {
            hybrid::segment_bytes(max_bytes)
        } else {
            segment_bytes
        };
        let writer = (segment_bytes != 0)
            .then(|| Writer::recover(&root, segment_bytes, max_bytes))
            .transpose()
            .map_err(error)?;
        let mut disk = Self {
            root,
            _lock: lock,
            max_bytes,
            max_entries,
            entries: BTreeMap::new(),
            recency: BTreeMap::new(),
            reserved_bytes: 0,
            reserved_entries: 0,
            evicted: Vec::new(),
            index: Arc::default(),
            stats: DiskCacheStats {
                hybrid,
                ..Default::default()
            },
        };
        for item in fs::read_dir(&disk.root).map_err(error)? {
            let item = item.map_err(error)?;
            let name = item
                .file_name()
                .into_string()
                .map_err(|_| error("unexpected cache filename"))?;
            if name == "lock" {
                continue;
            }
            if hybrid && hybrid::database_file(&name, &item.path()).map_err(error)? {
                continue;
            }
            if storage::segment_id(&name).is_some() {
                if writer.is_none() {
                    fs::remove_file(item.path()).map_err(error)?;
                }
                continue;
            }
            if name.starts_with(".cache-tmp-") {
                fs::remove_file(item.path()).map_err(error)?;
                continue;
            }
            if hybrid || !valid_key(&name) {
                return Err(error("unexpected file in private cache directory"));
            }
            let metadata = fs::symlink_metadata(item.path()).map_err(error)?;
            let loc = if metadata.is_file()
                && metadata.len() == 32
                && let Some(writer) = &writer
            {
                writer.lookup(&item.path()).map_err(error)?
            } else {
                None
            };
            let size = loc.as_ref().map_or(metadata.len(), |loc| loc.len);
            if !metadata.is_file()
                || size < HEADER as u64
                || size > (HEADER + MAX_PAYLOAD) as u64
                || size > max_bytes
            {
                fs::remove_file(item.path()).map_err(error)?;
                continue;
            }
            let fits = disk.make_room(size);
            unlink(&disk.root, &std::mem::take(&mut disk.evicted)).map_err(error)?;
            if fits {
                disk.record(name, size, Source::from_file(loc));
            }
        }
        if let Some(mut writer) = writer {
            if hybrid {
                let db = hybrid::Database::open(&mut disk, &writer).map_err(error)?;
                Arc::get_mut(&mut disk.index).unwrap().db = Some(db.clone());
                writer.db = Some(db);
            }
            if writer.needs_gc() {
                writer
                    .compact(&disk.root, &disk.index, false)
                    .map_err(error)?;
            }
            Arc::get_mut(&mut disk.index).unwrap().segments = Some(Segments {
                writer: mount_rs_core::park_cell::ParkCell::new(writer),
                pending: AtomicBool::new(false),
            });
        }
        Ok(disk)
    }
    fn record(&mut self, key: String, size: u64, source: Source) {
        let generation = self.index.tick();
        self.index.update(&key, Some((generation, size, source)));
        self.entries.insert(key.clone(), (size, generation));
        self.recency.insert(generation, key);
        self.stats.resident_bytes += size;
        self.stats.resident_entries = self.entries.len();
    }
    fn forget(&mut self, key: &str) {
        if let Some((size, sequence)) = self.entries.remove(key) {
            self.recency.remove(&sequence);
            self.index.update(key, None);
            self.stats.resident_bytes -= size;
        }
        self.stats.resident_entries = self.entries.len();
    }
    /// Evicts until an entry of `size` bytes fits. `false` means it cannot:
    /// what is left of the budget is reserved by fills still being written.
    /// Eviction here is the index update alone; the files go once the mutex
    /// is released, so a directory operation never holds up another fill.
    fn make_room(&mut self, size: u64) -> bool {
        let cutoff = self.index.sequence.load(Ordering::Relaxed);
        while self.entries.len() + self.reserved_entries >= self.max_entries
            || self.stats.resident_bytes + self.reserved_bytes > self.max_bytes - size
        {
            let Some((_, key)) = self.recency.first_key_value() else {
                return false;
            };
            let key = key.clone();
            // Hits publish recency without a writer. Repair stale recency order
            // lazily when this entry reaches the eviction frontier.
            let entry = self.entries.get_mut(&key).expect("indexed entry");
            let touched = self.index.entries.load()[key.as_str()]
                .touched
                .load(Ordering::Relaxed);
            if touched > entry.1 && entry.1 < cutoff {
                self.recency.remove(&entry.1);
                entry.1 = touched;
                self.recency.insert(touched, key);
                continue;
            }
            self.forget(&key);
            self.evicted.push(key);
            self.stats.evictions += 1;
        }
        true
    }
    fn disable(&mut self) {
        self.stats.io_failures += 1;
        self.index.disabled.store(true, Ordering::Release);
        self.stats.disabled = true;
    }
    fn read_failed(&mut self, key: &str, entry: &Arc<Entry>, error: std::io::Error) {
        // The worker can outlive eviction or replacement of the opened entry.
        if !self
            .index
            .entries
            .load()
            .get(key)
            .is_some_and(|current| Arc::ptr_eq(current, entry))
        {
            return;
        }
        match error.kind() {
            std::io::ErrorKind::NotFound => self.forget(key),
            std::io::ErrorKind::InvalidData => {
                self.stats.corruptions += 1;
                // The file goes once the turn is over, like an eviction's;
                // failing to remove it disables the cache there.
                self.forget(key);
                self.evicted.push(key.to_owned());
            }
            _ => self.disable(),
        }
    }
    /// First half of a fill: admit an entry of `size` bytes and set its space
    /// aside, so the file can be written without the mutex and still never
    /// take the cache over its bounds.
    fn reserve(&mut self, key: &str, size: u64) -> bool {
        if self.stats.disabled || size > (HEADER + MAX_PAYLOAD) as u64 || size > self.max_bytes {
            self.stats.admission_rejections += 1;
            return false;
        }
        // A resident copy of this block stops being served, and its file
        // stays where it is: the fill renames an identical file over it.
        self.forget(key);
        if self.make_room(size) {
            self.reserved_bytes += size;
            self.reserved_entries += 1;
            true
        } else {
            self.stats.admission_rejections += 1;
            false
        }
    }
    /// Both halves of a fill in one step. The tests that use it are Unix-only.
    #[cfg(all(test, unix))]
    fn insert(&mut self, key: String, bytes: &[u8]) {
        let size = (HEADER + bytes.len()) as u64;
        if self.reserve(&key, size) {
            let root = self.root.clone();
            if unlink(&root, &std::mem::take(&mut self.evicted)).is_err() {
                self.disable();
            }
            let written = write_entry(&root, &key, bytes);
            self.commit(key, size, written);
        }
    }
    /// Second half of a fill: index the file `write_entry` put in place, or
    /// give the reserved space back.
    fn commit(&mut self, key: String, size: u64, written: std::io::Result<()>) {
        self.commit_location(key, size, written.map(|_| Source::from_file(None)))
    }
    fn commit_location(&mut self, key: String, size: u64, written: std::io::Result<Source>) {
        self.reserved_bytes -= size;
        self.reserved_entries -= 1;
        if self.stats.disabled {
            return;
        }
        match written {
            Ok(loc) => {
                // Another fill of the same block may have committed
                // meanwhile; its file is the one just replaced.
                self.forget(&key);
                self.record(key, size, loc);
            }
            Err(_) => self.disable(),
        }
    }
}
fn encode_header(key: &str, bytes: &[u8]) -> [u8; HEADER] {
    encode_header_with_digest(key, bytes.len(), &Sha256::digest(bytes).into())
}
fn encode_header_with_digest(key: &str, size: usize, digest: &[u8; 32]) -> [u8; HEADER] {
    let mut header = [0; HEADER];
    header[..8].copy_from_slice(MAGIC);
    header[8..40].copy_from_slice(&Sha256::digest(key.as_bytes()));
    header[40..48].copy_from_slice(&(size as u64).to_le_bytes());
    header[48..].copy_from_slice(digest);
    header
}
/// Writes one cache entry and renames it into place under `key`. Needs no
/// lock. The temporary name is unique, the rename is atomic, and nothing
/// looks for the file before `Disk::commit` indexes it. Blocks are named by
/// their content, so two fills of one key rename identical files over each
/// other. An eviction of the same key between this rename and the commit
/// removes the file first; the index then names a missing file, which the
/// first read reports and `read_failed` drops as an ordinary miss.
fn write_entry(root: &Path, key: &str, bytes: &[u8]) -> std::io::Result<()> {
    let mut temp = tempfile::Builder::new()
        .prefix(".cache-tmp-")
        .tempfile_in(root)?;
    let header = encode_header(key, bytes);
    storage::write_record(temp.as_file_mut(), &header, bytes)?;
    temp.persist(root.join(key)).map_err(|e| e.error)?;
    Ok(())
}
/// Caches `bytes` under `key`, taking a turn at the index only to reserve space;
/// publishing the written file is queued; hashing and writing happen between the two.
/// `finish` runs in the last critical section this takes.
fn fill(
    disk: &Shared,
    index: &ReadIndex,
    root: &Path,
    key: String,
    bytes: Option<&[u8]>,
    finish: impl FnOnce(&mut Disk) + Send + 'static,
) -> Result<()> {
    let mut writer = index.segments.as_ref().map(|s| s.writer.lock_recovered());
    let mut finish = Some(finish);
    let size = bytes.map(|bytes| (HEADER + bytes.len()) as u64);
    let mut victims = Vec::new();
    let reserved = with_disk(disk, |disk| {
        let reserved = match size {
            Some(size) => disk.reserve(&key, size),
            None => {
                disk.stats.admission_rejections += 1;
                false
            }
        };
        // The segment writer excludes other reservations until this append
        // commits. Delete victims alongside its locator in one transaction.
        if reserved && index.db.is_some() {
            victims = std::mem::take(&mut disk.evicted);
        }
        if !reserved && let Some(finish) = finish.take() {
            finish(disk);
        }
        reserved
    })?;
    let (Some(bytes), Some(size), Some(finish), true) = (bytes, size, finish, reserved) else {
        return Ok(());
    };
    if let Some(writer) = writer.as_mut() {
        let result = writer.append(root, &key, &encode_header(&key, bytes), bytes, victims);
        return with_disk(disk, |disk| {
            disk.commit_location(key, size, result.map(|loc| Source::from_file(Some(loc))));
            finish(disk);
        });
    }
    let written = write_entry(root, &key, bytes);
    // Never waits for the index: see `Shared`.
    disk.post(Box::new(move |disk| {
        disk.commit(key, size, written);
        finish(disk);
    }))
}

// Several appends can cross the cleanup threshold in a single SQL batch.
// Keep one request per drive. Clear it even if the runtime drops a queued
// task before the exclusive lease or the blocking worker becomes available.
struct Compaction(Arc<ReadIndex>);
impl Drop for Compaction {
    fn drop(&mut self) {
        self.0
            .segments
            .as_ref()
            .unwrap()
            .pending
            .store(false, Ordering::Release);
    }
}
impl Compaction {
    fn claim(index: Arc<ReadIndex>) -> Option<Self> {
        let pending = &index.segments.as_ref()?.pending;
        if pending.swap(true, Ordering::AcqRel) {
            return None;
        }
        Some(Self(index))
    }

    // A database request can share its worker with other SQL jobs. Release
    // that admission and the shared fill lease before waiting here. Retain
    // the caller's invalidation guard and fill slots across both waits.
    async fn queued(
        self,
        disk: Arc<Shared>,
        root: Arc<PathBuf>,
        workers: Arc<tokio::sync::Semaphore>,
        held: impl Send + 'static,
    ) {
        let lease = self
            .0
            .db
            .as_ref()
            .unwrap()
            .fills
            .clone()
            .write_owned()
            .await;
        let Ok(worker) = workers.acquire_owned().await else {
            return;
        };
        self.start(disk, root, (held, lease, worker));
    }

    fn start(self, disk: Arc<Shared>, root: Arc<PathBuf>, held: impl Send + 'static) {
        tokio::task::spawn_blocking(move || {
            // Locals drop in reverse order, before the closure captures.
            // Release this worker's directory ownership before the guard
            // wakes a drain that can immediately drop and reopen the cache.
            let _held = held;
            let scope = disk;
            let index = self.0.clone();
            let mut writer = index.segments.as_ref().unwrap().writer.lock_recovered();
            // Clear the pending flag before unlocking the writer. The next
            // packed append can cross the threshold again immediately.
            let _request = self;
            if writer.needs_gc() && writer.compact(&root, &index, false).is_err() {
                let _ = with_disk(&scope, Disk::disable);
            }
        });
    }
}

type Flights = Arc<arc_swap::ArcSwap<imbl::OrdMap<String, Weak<Flight>>>>;

// Only active requests and admitted fills own a flight. Keeping the shared
// gate until the last owner drops prevents a delete crossing a published result.
struct Flight {
    key: String,
    flights: Flights,
    _guard: CacheRead,
    value: tokio::sync::OnceCell<Result<Arc<Vec<u8>>>>,
}
impl Drop for Flight {
    fn drop(&mut self) {
        // A racing miss may already have replaced our expired weak reference.
        self.flights.rcu(|map| {
            if map
                .get(&self.key)
                .is_some_and(|f| std::ptr::eq(f.as_ptr(), self))
            {
                Arc::new(map.without(&self.key))
            } else {
                map.clone()
            }
        });
    }
}
enum Fill<'a> {
    Put(&'a [u8]),
    Read(Arc<Vec<u8>>, std::time::Duration),
}

/// Persistent owner-local cache. `root` is pre-existing and application-owned;
/// `scope` must uniquely identify the immutable backing-store generation/volume.
/// Only one instance may open a scope; clones share ownership. Backing durability
/// and errors are preserved. Cache writes are atomic but intentionally not fsynced.
/// Corruption is treated as a miss; cache I/O failures disable it until reopen.
/// All authoritative reclamation must pass through this wrapper's `delete`.
/// Delete first syncs cache invalidation; failure prevents authoritative deletion.
/// Unix only currently; the directory is not a sandbox against hostile renames.
/// Four workers and four admission copies are allowed per cache. These are not
/// process-global limits; providers and concurrent requests own separate buffers.
pub struct DiskCachedBlockStore<B: ?Sized> {
    backing: Arc<B>,
    disk: Arc<Shared>,
    index: Arc<ReadIndex>,
    root: Arc<PathBuf>,
    io: Arc<DrainGate<IO_STRIPES>>,
    flights: Flights,
    workers: Arc<tokio::sync::Semaphore>,
    fills: Arc<tokio::sync::Semaphore>,
    fill_workers: Arc<tokio::sync::Semaphore>,
    reader: Reader,
    background_read_fills: bool,
    max_payload: usize,
}
impl<B: ?Sized> Clone for DiskCachedBlockStore<B> {
    fn clone(&self) -> Self {
        Self {
            backing: self.backing.clone(),
            disk: self.disk.clone(),
            root: self.root.clone(),
            index: self.index.clone(),
            io: self.io.clone(),
            workers: self.workers.clone(),
            fills: self.fills.clone(),
            fill_workers: self.fill_workers.clone(),
            reader: self.reader.clone(),
            flights: self.flights.clone(),
            background_read_fills: self.background_read_fills,
            max_payload: self.max_payload,
        }
    }
}
impl<B: BlockStore + ?Sized + 'static> DiskCachedBlockStore<B> {
    pub async fn open(
        backing: Arc<B>,
        root: impl AsRef<Path>,
        scope: &str,
        max_bytes: u64,
        max_entries: usize,
    ) -> Result<Self> {
        Self::open_with_budget(
            backing,
            root,
            scope,
            max_bytes,
            max_entries,
            DiskCacheBudget::default(),
        )
        .await
    }
    /// Open with worker/fill admission shared across a server's volumes.
    /// Each admitted fill copy is at most LOCAL_MAX_BLOCK_BYTES (16 MiB).
    pub async fn open_with_budget(
        backing: Arc<B>,
        root: impl AsRef<Path>,
        scope: &str,
        max_bytes: u64,
        max_entries: usize,
        budget: DiskCacheBudget,
    ) -> Result<Self> {
        let root = root.as_ref().to_owned();
        let scope = scope.to_owned();
        let permit = budget
            .workers
            .clone()
            .acquire_owned()
            .await
            .map_err(error)?;
        let layout = budget.reader.layout;
        let segment_bytes = budget.reader.segment_bytes;
        let mut disk = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            Disk::open_layout(&root, &scope, max_bytes, max_entries, segment_bytes, layout)
        })
        .await
        .map_err(error)??;
        let mut reader = budget.reader;
        if disk.index.db.is_none() && !budget.retention_explicit {
            reader.descriptors = None;
        }
        if disk.index.db.is_some() && reader.hot.is_some() {
            // Counters belong to this drive even if it shares the RAM budget.
            Arc::get_mut(&mut disk.index).unwrap().hot = Some(Box::default());
        }
        Ok(Self {
            backing,
            root: Arc::new(disk.root.clone()),
            index: disk.index.clone(),
            disk: Arc::new(Shared::new(disk)),
            io: Arc::new(DrainGate::striped()),
            workers: budget.workers,
            fills: budget.fills,
            fill_workers: budget.fill_workers,
            reader,
            flights: Flights::default(),
            background_read_fills: budget.background_read_fills,
            max_payload: usize::try_from(max_bytes.saturating_sub(HEADER as u64))
                .unwrap_or(usize::MAX)
                .min(MAX_PAYLOAD),
        })
    }
    // Move exclusion into the blocking worker and return it with the result.
    // Cancellation cannot release it while that worker still touches cache files.
    async fn disk<G: Send + 'static, T: Send + 'static>(
        &self,
        guard: G,
        operation: impl FnOnce(&mut Disk) -> T + Send + 'static,
    ) -> Result<(G, T)> {
        let permit = self.workers.clone().acquire_owned().await.map_err(error)?;
        let disk = self.disk.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let result = with_disk(&disk, operation)?;
            Ok((guard, result))
        })
        .await
        .map_err(error)?
    }
    /// Invalidation: drops the entries `select` names from the index, then
    /// removes their files and syncs the directory. Only the index update
    /// has the index's turn; the directory work follows it, in the same
    /// worker and so still under `guard`, which is the exclusive I/O guard:
    /// no fill can put a file back and no read can open one meanwhile. The
    /// inner result is the durable invalidation's; a failure disables the
    /// cache.
    async fn invalidate<G: Send + 'static>(
        &self,
        guard: G,
        clear: bool,
        select: impl FnOnce(&Disk) -> Vec<String> + Send + 'static,
    ) -> Result<(G, Result<()>)> {
        let permit = self.workers.clone().acquire_owned().await.map_err(error)?;
        let index = self.index.clone();
        let (disk, root) = (self.disk.clone(), self.root.clone());
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let keys = with_disk(&disk, |disk| {
                let keys = select(disk);
                for key in &keys {
                    disk.forget(key);
                }
                keys
            })?;
            let synced = match &index.db {
                Some(db) => db.invalidate(keys, clear),
                None => unlink(&root, &keys),
            }
            .and_then(|()| {
                if clear && let Some(segments) = &index.segments {
                    segments
                        .writer
                        .lock_recovered()
                        .compact(&root, &index, true)?;
                }
                File::open(&*root)?.sync_all()
            });
            if synced.is_err() {
                with_disk(&disk, Disk::disable)?;
            }
            Ok((guard, synced.map_err(error)))
        })
        .await
        .map_err(error)?
    }

    async fn read_block<T>(
        &self,
        id: &BlockId,
        consume: impl FnOnce(Cow<'_, [u8]>) -> Result<T> + Send,
    ) -> Result<T> {
        let encoded = self.reader.lookup_key(id);
        let key = std::str::from_utf8(&encoded).expect("hex is ASCII");
        let index = &self.index;
        // Borrow the gate on a hot hit to avoid updating one shared Arc
        // counter. On a miss, take a worker-owned guard and reload the
        // index in case a deletion intervened.
        if let Some(hot) = &index.hot
            && let Some(_guard) = self.io.try_read()
        {
            let queued = std::time::Instant::now();
            if !index.disabled.load(Ordering::Acquire)
                && let Some(entry) = index.entries.load().get(key)
                && let Some(slot) = entry.source.hot_slot()
                && let Some(bytes) = slot.load().as_ref()
            {
                entry.touched.fetch_max(index.tick(), Ordering::Relaxed);
                let result = consume(Cow::Borrowed(bytes));
                hot.record(1, queued);
                return result;
            }
        }
        let guard = self.io.clone().read_owned().await;
        // A cache fault is a miss. The backing store remains authoritative.
        let guard = match self.read_cached(guard, key, Reader::read).await {
            Ok((_, Some(bytes))) => return consume(Cow::Owned(bytes)),
            Ok((guard, None)) => guard,
            Err(_) => self.io.clone().read_owned().await,
        };
        let bytes = self.read_miss(guard, key, id).await?;
        match Arc::try_unwrap(bytes) {
            Ok(bytes) => consume(Cow::Owned(bytes)),
            Err(bytes) => consume(Cow::Borrowed(&bytes)),
        }
    }

    async fn read_miss(&self, guard: CacheRead, key: &str, id: &BlockId) -> Result<Arc<Vec<u8>>> {
        let key = key.to_owned();
        let mut candidate = None;
        let mut guard = Some(guard);
        let flight = loop {
            let map = self.flights.load();
            if let Some(flight) = map.get(&key).and_then(Weak::upgrade) {
                self.index.coalesced.fetch_add(1, Ordering::Relaxed);
                break flight;
            }
            let new = candidate.get_or_insert_with(|| {
                Arc::new(Flight {
                    key: key.clone(),
                    flights: self.flights.clone(),
                    _guard: guard.take().unwrap(),
                    value: tokio::sync::OnceCell::new(),
                })
            });
            let next = map.update(key.clone(), Arc::downgrade(new));
            if Arc::ptr_eq(&map, &self.flights.compare_and_swap(&map, Arc::new(next))) {
                break new.clone();
            }
        };
        drop(candidate);
        drop(guard);
        // OnceCell lets a waiter take over if the initializer is cancelled.
        let bytes = flight
            .value
            .get_or_init(|| async {
                let started = std::time::Instant::now();
                let bytes = Arc::new(self.backing.get(id).await?);
                let _ = self
                    .cache_bytes(
                        flight.clone(),
                        key,
                        Fill::Read(bytes.clone(), started.elapsed()),
                    )
                    .await;
                Ok(bytes)
            })
            .await
            .clone()?;
        drop(flight);
        Ok(bytes)
    }

    async fn read_cached(
        &self,
        guard: CacheRead,
        key: &str,
        read: impl FnOnce(
            &Reader,
            File,
            &str,
            &ReadIndex,
            std::time::Instant,
        ) -> std::io::Result<Vec<u8>>
        + Send
        + 'static,
    ) -> Result<(CacheRead, Option<Vec<u8>>)> {
        let queued = std::time::Instant::now();
        // A concurrent fill can turn this into a redundant authoritative read.
        // The caller retains the invalidation guard through the read and refill.
        let initial = self.index.entries.load().get(key).cloned();
        let Some(initial) = initial else {
            self.index.misses.fetch_add(1, Ordering::Relaxed);
            self.index.service_ns.fetch_add(
                u64::try_from(queued.elapsed().as_nanos()).unwrap_or(u64::MAX),
                Ordering::Relaxed,
            );
            return Ok((guard, None));
        };
        let index = &self.index;
        if let Some(db) = &index.db
            && let Source::Inline { row, .. } = &initial.source
            && !index.disabled.load(Ordering::Acquire)
        {
            let entry = &initial;
            let permit = db.admit(self.workers.clone()).await?;
            let started = std::time::Instant::now();
            let waited = started.duration_since(queued).as_nanos() as u64;
            index.admission_ns.fetch_add(waited, Ordering::Relaxed);
            index.queue_ns.fetch_add(waited, Ordering::Relaxed);
            let (guard, data) = db.get(*row, permit, guard, self.disk.clone()).await?;
            index
                .file_ns
                .fetch_add(elapsed_ns(started), Ordering::Relaxed);
            let result = data.and_then(|(header, data)| {
                if (data.len() + HEADER) as u64 != entry.size {
                    return Err(std::io::ErrorKind::InvalidData.into());
                }
                Reader::verify(key, index, header, data).map(|record| record.bytes)
            });
            index
                .service_ns
                .fetch_add(elapsed_ns(started), Ordering::Relaxed);
            match result {
                Ok(bytes) if !index.disabled.load(Ordering::Acquire) => {
                    self.reader.record_hit(index, entry, &bytes);
                    index.hits.fetch_add(1, Ordering::Relaxed);
                    return Ok((guard, Some(bytes)));
                }
                Err(e) => {
                    let key = key.to_owned();
                    let (guard, ()) = self
                        .disk(guard, move |disk| disk.read_failed(&key, &initial, e))
                        .await?;
                    index.misses.fetch_add(1, Ordering::Relaxed);
                    return Ok((guard, None));
                }
                _ => {
                    index.misses.fetch_add(1, Ordering::Relaxed);
                    return Ok((guard, None));
                }
            }
        }
        let key = key.to_owned();
        let small = initial.size <= (HEADER + dispatch::MAX_BATCH_PAYLOAD) as u64;
        let disk = self.disk.clone();
        let reader = self.reader.clone();
        let index = self.index.clone();
        let root = self.root.clone();
        self.reader
            .reads
            .run(self.workers.clone(), small, move |admitted| {
                let started = std::time::Instant::now();
                index.admission_ns.fetch_add(
                    admitted.duration_since(queued).as_nanos() as u64,
                    Ordering::Relaxed,
                );
                index.dispatch_ns.fetch_add(
                    started.duration_since(admitted).as_nanos() as u64,
                    Ordering::Relaxed,
                );
                let entry = index.entries.load().get(key.as_str()).cloned();
                let mut hit = None;
                if let Some(entry) = entry
                    && !index.disabled.load(Ordering::Acquire)
                {
                    let result = (|| {
                        if reader.descriptors.is_some() || !matches!(entry.source, Source::File(_))
                        {
                            return reader
                                .positioned(&root, &entry, &key, &index, started)
                                .map(|record| record.bytes);
                        }
                        let path = root.join(&key);
                        if !fs::symlink_metadata(&path)?.is_file() {
                            return Err(std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                "cache entry is not regular",
                            ));
                        }
                        read(
                            &reader,
                            regular_options().open(path)?,
                            &key,
                            &index,
                            started,
                        )
                    })();
                    match result {
                        Ok(bytes) if !index.disabled.load(Ordering::Acquire) => {
                            reader.record_hit(&index, &entry, &bytes);
                            hit = Some(bytes);
                        }
                        Err(error) => {
                            with_disk(&disk, |disk| disk.read_failed(&key, &entry, error))?;
                        }
                        Ok(_) => {}
                    }
                }
                let nanos =
                    |d: std::time::Duration| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX);
                index
                    .queue_ns
                    .fetch_add(nanos(started.duration_since(queued)), Ordering::Relaxed);
                index
                    .service_ns
                    .fetch_add(nanos(started.elapsed()), Ordering::Relaxed);
                if hit.is_some() {
                    index.hits.fetch_add(1, Ordering::Relaxed);
                } else {
                    index.misses.fetch_add(1, Ordering::Relaxed);
                }
                Ok((guard, hit))
            })
            .await
    }
    async fn cache_bytes<G: Send + 'static>(
        &self,
        guard: G,
        key: String,
        source: Fill<'_>,
    ) -> Result<()> {
        // Bound cache-owned copies before allocating, including callers queued
        // for disk workers. Authoritative provider/request buffers are separate.
        let queued = std::time::Instant::now();
        let background = self.background_read_fills && matches!(source, Fill::Read(..));
        if background && matches!(&source,Fill::Read(bytes,_) if bytes.len()>self.max_payload) {
            self.index.skipped.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }
        let permit = if background {
            let Ok(permit) = self.fills.clone().try_acquire_owned() else {
                self.index.skipped.fetch_add(1, Ordering::Relaxed);
                return Ok(());
            };
            permit
        } else {
            self.fills.clone().acquire_owned().await.map_err(error)?
        };
        let (bytes, backing_get) = match source {
            Fill::Put(bytes) => (
                (bytes.len() <= self.max_payload).then(|| Arc::new(bytes.to_vec())),
                None,
            ),
            Fill::Read(bytes, time) => (
                (bytes.len() <= self.max_payload).then_some(bytes),
                Some(time),
            ),
        };
        let finish = move |disk: &mut Disk, started: std::time::Instant| {
            let nanos = |duration: std::time::Duration| {
                u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
            };
            if let Some(elapsed) = backing_get {
                disk.stats.backing_get_nanoseconds = disk
                    .stats
                    .backing_get_nanoseconds
                    .saturating_add(nanos(elapsed));
                disk.stats.read_fill_nanoseconds = disk
                    .stats
                    .read_fill_nanoseconds
                    .saturating_add(nanos(queued.elapsed()));
            }
            disk.stats.fill_attempts = disk.stats.fill_attempts.saturating_add(1);
            disk.stats.fill_wait_and_copy_nanoseconds = disk
                .stats
                .fill_wait_and_copy_nanoseconds
                .saturating_add(nanos(started.duration_since(queued)));
            disk.stats.fill_service_nanoseconds = disk
                .stats
                .fill_service_nanoseconds
                .saturating_add(nanos(started.elapsed()));
        };
        let workers = self.workers.clone();
        let (disk, root) = (self.disk.clone(), self.root.clone());
        let index = self.index.clone();
        let fill_workers = self.fill_workers.clone();
        let work = async move {
            let lane = fill_workers.acquire_owned().await.map_err(error)?;
            // The SQL owner can append up to one default chunk per job.
            // Larger records and compaction keep their exclusive writer.
            let segment_lease = if let Some(db) = &index.db {
                if let Some(bytes) = bytes
                    .as_ref()
                    .filter(|data| data.len() <= dispatch::MAX_BATCH_PAYLOAD)
                {
                    let lease = db.fills.clone().read_owned().await;
                    let worker = db.admit(workers.clone()).await?;
                    let started = std::time::Instant::now();
                    let finish = move |state: &mut Disk| finish(state, started);
                    let held = (guard, permit, lane);
                    if bytes.len() <= hybrid::INLINE {
                        let data = hybrid::Payload::inline(&key, bytes);
                        return db
                            .fill(
                                disk,
                                key,
                                data,
                                Box::new(move |state| {
                                    let _held = (held, lease, worker);
                                    finish(state);
                                }),
                            )
                            .await;
                    }

                    let after = {
                        let (disk, root, index) = (disk.clone(), root.clone(), index.clone());
                        let runtime = tokio::runtime::Handle::current();
                        Box::new(move |collect| {
                            drop((lease, worker));
                            if collect && let Some(gc) = Compaction::claim(index) {
                                runtime.spawn(gc.queued(disk, root, workers, held));
                            }
                        })
                    };
                    let data = hybrid::Payload::Segment {
                        bytes: bytes.clone(),
                        header: encode_header(&key, bytes),
                        index: index.clone(),
                        root,
                        after,
                    };
                    return db.fill(disk, key, data, Box::new(finish)).await;
                }
                Some(db.fills.clone().write_owned().await)
            } else {
                None
            };
            let worker = workers.acquire_owned().await.map_err(error)?;
            tokio::task::spawn_blocking(move || {
                // Held until the worker is done with the cache files.
                let held = (guard, permit, worker, lane, segment_lease);
                let started = std::time::Instant::now();
                fill(
                    &disk,
                    &index,
                    &root,
                    key,
                    bytes.as_deref().map(Vec::as_slice),
                    move |disk| finish(disk, started),
                )?;
                if let Some(segments) = &index.segments
                    && segments.writer.lock_recovered().needs_gc()
                    && let Some(gc) = Compaction::claim(index.clone())
                {
                    gc.start(disk, root, held);
                }
                Ok(())
            })
            .await
            .map_err(error)?
        };
        if background {
            tokio::spawn(work);
        } else {
            work.await?;
        }
        Ok(())
    }
    pub async fn stats(&self) -> Result<DiskCacheStats> {
        Ok(self
            .disk((), |disk| {
                let mut stats = disk.stats;
                stats.hits = disk.index.hits.load(Ordering::Relaxed);
                stats.misses = disk.index.misses.load(Ordering::Relaxed);
                stats.read_queue_nanoseconds = disk.index.queue_ns.load(Ordering::Relaxed);
                stats.read_admission_nanoseconds = disk.index.admission_ns.load(Ordering::Relaxed);
                stats.read_dispatch_nanoseconds = disk.index.dispatch_ns.load(Ordering::Relaxed);
                stats.read_file_nanoseconds = disk.index.file_ns.load(Ordering::Relaxed);
                stats.read_checksum_nanoseconds = disk.index.checksum_ns.load(Ordering::Relaxed);
                stats.descriptor_hits = disk.index.reused.load(Ordering::Relaxed);
                stats.compactions = disk.index.compactions.load(Ordering::Relaxed);
                stats.compaction_bytes_written =
                    disk.index.compaction_bytes_written.load(Ordering::Relaxed);
                stats.coalesced_reads = disk.index.coalesced.load(Ordering::Relaxed);
                stats.skipped_read_fills = disk.index.skipped.load(Ordering::Relaxed);
                stats.duplicate_puts = disk.index.duplicate_puts.load(Ordering::Relaxed);
                stats.read_service_nanoseconds = disk.index.service_ns.load(Ordering::Relaxed);
                if let Some(hot) = &disk.index.hot {
                    hot.add_to(&mut stats);
                }
                stats.read_probes = stats.hits.saturating_add(stats.misses);
                stats
            })
            .await?
            .1)
    }
    /// Clear only cached copies. A failure disables cache reads/admission.
    pub async fn clear(&self) -> Result<()> {
        let guard = self.io.clone().write_owned().await;
        self.invalidate(guard, true, |disk| disk.entries.keys().cloned().collect())
            .await?
            .1
    }
}
#[async_trait]
impl<B: BlockStore + ?Sized + 'static> BlockStore for DiskCachedBlockStore<B> {
    fn repository_id(&self) -> Option<&str> {
        self.backing.repository_id()
    }

    fn uses_sha256_block_ids(&self) -> bool {
        self.backing.uses_sha256_block_ids()
    }

    fn namespace_writeback(&self) -> Option<&dyn mount_rs_core::storage::NamespaceWriteback> {
        self.backing.namespace_writeback()
    }

    fn durable(&self) -> bool {
        self.backing.durable()
    }
    fn put_includes_flush_barrier(&self) -> bool {
        // A disk fill only copies a put the backing store has acknowledged.
        self.backing.put_includes_flush_barrier()
    }
    async fn put(&self, bytes: &[u8]) -> Result<BlockId> {
        let guard = self.io.clone().read_owned().await;
        // Puts and flushes go straight to the backing store, which keeps
        // the `BlockStore` barrier: a flush covers every put acknowledged
        // before it was called.
        let id = self.backing.put(bytes).await?;
        let key = digest(id.0.as_bytes());
        // A successful put may only reuse an ID for identical bytes. Touch
        // that generation without copying, reserving or rewriting it. This
        // is only a residency hint. Reads still verify the stored record.
        if !self.index.disabled.load(Ordering::Acquire)
            && let Some(entry) = self.index.entries.load().get(key.as_str())
            && entry.size == (HEADER + bytes.len()) as u64
        {
            entry
                .touched
                .fetch_max(self.index.tick(), Ordering::Relaxed);
            self.index.duplicate_puts.fetch_add(1, Ordering::Relaxed);
            return Ok(id);
        }
        // The block is stored. A cache that cannot take a copy only costs a
        // later miss; reporting it would tell the caller a completed write
        // failed.
        let _ = self.cache_bytes(guard, key, Fill::Put(bytes)).await;
        Ok(id)
    }
    async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
        self.read_block(id, |bytes| Ok(bytes.into_owned())).await
    }

    async fn read_into(&self, id: &BlockId, offset: usize, buffer: &mut [u8]) -> Result<()> {
        self.read_block(id, |bytes| copy_block_range(&bytes, offset, buffer))
            .await
    }

    fn try_share_blocks(&self, extents: &[BlockExtent]) -> Option<Vec<SharedBlock>> {
        let hot = self.index.hot.as_ref()?;
        // Never wait behind deletion or serve a stale snapshot through a
        // pending invalidation. Successful pins outlive later eviction.
        let _guard = self.io.try_read()?;
        let index = &self.index;
        if index.disabled.load(Ordering::Acquire) {
            return None;
        }
        let started = std::time::Instant::now();
        let entries = index.entries.load();
        let pinned = crate::pin_blocks(extents, |id| {
            let key = self.reader.lookup_key(id);
            let entry = entries.get(std::str::from_utf8(&key).expect("hex is ASCII"))?;
            let bytes = entry.source.hot_slot()?.load().as_ref()?.clone();
            entry.touched.fetch_max(index.tick(), Ordering::Relaxed);
            Some(bytes)
        })?;
        hot.record(pinned.len() as u64, started);
        Some(pinned)
    }

    async fn flush(&self) -> Result<()> {
        self.backing.flush().await
    }
    async fn delete(&self, id: &BlockId) -> Result<()> {
        let guard = self.io.clone().write_owned().await;
        let key = digest(id.0.as_bytes());
        // The file is removed whether or not the index names it.
        let (_guard, invalidation) = self.invalidate(guard, false, move |_| vec![key]).await?;
        // A restart must not resurrect a cached copy of an authoritative delete.
        // If durable invalidation fails, do not start the backing deletion.
        // The exclusive guard is kept until that deletion has answered, so no
        // fill can put the file back between its removal and then.
        invalidation?;
        self.backing.delete(id).await
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    #[derive(Default)]
    struct Backing {
        data: Mutex<BTreeMap<String, Vec<u8>>>,
        gets: AtomicUsize,
        fail_put: AtomicBool,
        fail_flush: AtomicBool,
        stall_delete: AtomicBool,
        /// A get reads its answer, then waits here until resumed.
        stall_get: AtomicBool,
        get_entered: tokio::sync::Notify,
        resume_get: tokio::sync::Notify,
        deleted: tokio::sync::Notify,
        put_completed: tokio::sync::Notify,
    }
    #[async_trait]
    impl BlockStore for Backing {
        fn durable(&self) -> bool {
            true
        }
        async fn put(&self, bytes: &[u8]) -> Result<BlockId> {
            if self.fail_put.load(Ordering::SeqCst) {
                return Err(error("put failed"));
            }
            // Deliberately opaque IDs, including path separators.
            let id = format!("../../opaque/{}", digest(bytes));
            self.data.lock().unwrap().insert(id.clone(), bytes.to_vec());
            self.put_completed.notify_one();
            Ok(BlockId(id))
        }
        async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
            self.gets.fetch_add(1, Ordering::SeqCst);
            let found = self.data.lock().unwrap().get(&id.0).cloned();
            if self.stall_get.load(Ordering::SeqCst) {
                self.get_entered.notify_one();
                self.resume_get.notified().await;
            }
            found.ok_or_else(|| error("missing backing block"))
        }
        async fn flush(&self) -> Result<()> {
            if self.fail_flush.load(Ordering::SeqCst) {
                Err(error("flush failed"))
            } else {
                Ok(())
            }
        }
        async fn delete(&self, id: &BlockId) -> Result<()> {
            self.data.lock().unwrap().remove(&id.0);
            self.deleted.notify_one();
            if self.stall_delete.load(Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
            Ok(())
        }
    }
    #[tokio::test]
    async fn repeated_puts_reach_backing_and_keep_the_resident_generation_recent() {
        let root = tempfile::tempdir().unwrap();
        for (scope, hybrid, len) in [
            ("files", false, 4096),
            ("inline", true, 4096),
            ("segments", true, 65536),
        ] {
            let backing = Arc::new(Backing::default());
            let cache = DiskCachedBlockStore::open_with_budget(
                backing.clone(),
                root.path(),
                scope,
                1 << 20,
                2,
                DiskCacheBudget::new(1, 1).unwrap().with_hybrid(hybrid),
            )
            .await
            .unwrap();
            let bytes = vec![1; len];
            let first = cache.put(&bytes).await.unwrap();
            let second = cache.put(b"second").await.unwrap();
            // A duplicate must still go through the authoritative write.
            backing.fail_put.store(true, Ordering::SeqCst);
            assert!(cache.put(&bytes).await.is_err());
            backing.fail_put.store(false, Ordering::SeqCst);
            let copy = cache.fills.clone().acquire_owned().await.unwrap();
            let worker = cache.workers.clone().acquire_owned().await.unwrap();
            let same = tokio::time::timeout(std::time::Duration::from_secs(3), cache.put(&bytes))
                .await
                .expect("duplicate should need no fill or worker slot")
                .unwrap();
            assert_eq!(same, first);
            drop((worker, copy));
            let stats = cache.stats().await.unwrap();
            assert_eq!((stats.duplicate_puts, stats.fill_attempts), (1, 2));
            cache.put(b"third").await.unwrap();
            assert_eq!(cache.get(&first).await.unwrap(), bytes);
            assert_eq!(backing.gets.load(Ordering::Relaxed), 0);
            assert_eq!(cache.get(&second).await.unwrap(), b"second");
            assert_eq!(backing.gets.load(Ordering::Relaxed), 1);
            cache.clear().await.unwrap();
            assert_eq!(cache.put(&bytes).await.unwrap(), first);
            let stats = cache.stats().await.unwrap();
            assert_eq!((stats.duplicate_puts, stats.fill_attempts), (1, 5));
            assert_eq!(stats.resident_entries, 1);
        }
    }

    #[tokio::test]
    async fn defaults_use_sqlite_and_segments_and_reopen_each_existing_layout() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let open = |scope: &'static str| {
            DiskCachedBlockStore::open(backing.clone(), root.path(), scope, 1 << 20, 16)
        };
        let default = open("new").await.unwrap();
        assert!(default.stats().await.unwrap().hybrid);
        assert!(default.root.join(hybrid::NAME).is_file());
        let small = default.put(b"small").await.unwrap();
        let large = default.put(&[8; hybrid::INLINE + 1]).await.unwrap();
        {
            let entries = default.index.entries.load();
            assert!(matches!(
                entries[digest(small.0.as_bytes()).as_str()].source,
                Source::Inline { .. }
            ));
            assert!(matches!(
                entries[digest(large.0.as_bytes()).as_str()].source,
                Source::Segment { .. }
            ));
        }
        drop(default);
        let cache = open("new").await.unwrap();
        assert_eq!(cache.get(&small).await.unwrap(), b"small");
        assert_eq!(cache.get(&large).await.unwrap(), [8; hybrid::INLINE + 1]);
        assert_eq!(cache.get(&large).await.unwrap(), [8; hybrid::INLINE + 1]);
        assert_eq!(cache.stats().await.unwrap().descriptor_hits, 1);
        cache.delete(&large).await.unwrap();
        drop(cache);
        let cache = open("new").await.unwrap();
        assert_eq!(cache.stats().await.unwrap().resident_entries, 1);
        assert_eq!(backing.gets.load(Ordering::Relaxed), 0);
        assert!(cache.get(&large).await.is_err());

        // An upgrade with no explicit format must not hide an older cache
        // and leave its files available for a stale hit after rollback.
        let legacy = open_files(backing.clone(), root.path(), "old", 4096, 8)
            .await
            .unwrap();
        let id = legacy.put(b"legacy").await.unwrap();
        drop(legacy);
        let reopened = open("old").await.unwrap();
        assert!(!reopened.stats().await.unwrap().hybrid);
        assert!(reopened.reader.descriptors.is_none());
        assert!(!reopened.root.join(hybrid::NAME).exists());
        assert_eq!(reopened.get(&id).await.unwrap(), b"legacy");
        assert_eq!(reopened.stats().await.unwrap().hits, 1);
        reopened.delete(&id).await.unwrap();
        drop(reopened);
        let packed = DiskCachedBlockStore::open_with_budget(
            backing.clone(),
            root.path(),
            "packed",
            4096,
            8,
            DiskCacheBudget::default()
                .with_hybrid(false)
                .with_segment_bytes(1024),
        )
        .await
        .unwrap();
        let packed_id = packed.put(b"packed").await.unwrap();
        drop(packed);
        let packed = open("packed").await.unwrap();
        assert!(!packed.stats().await.unwrap().hybrid);
        assert_eq!(packed.get(&packed_id).await.unwrap(), b"packed");
        assert_eq!(packed.stats().await.unwrap().hits, 1);
        let old = open_files(backing, root.path(), "old", 4096, 8)
            .await
            .unwrap();
        assert!(old.get(&id).await.is_err());
    }

    #[tokio::test]
    async fn a_mixed_disk_directory_never_discards_either_layout() {
        let dir = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let cache = DiskCachedBlockStore::open(backing.clone(), dir.path(), "mixed", 8192, 4)
            .await
            .unwrap();
        let id = cache.put(b"valid").await.unwrap();
        let conflicting = cache.root.join(digest(b"old"));
        let db = cache.root.join(hybrid::NAME);
        drop(cache);
        fs::write(&conflicting, b"unchanged").unwrap();
        for layout in [
            DiskCacheLayout::Auto,
            DiskCacheLayout::Files,
            DiskCacheLayout::Hybrid,
        ] {
            let result = DiskCachedBlockStore::open_with_budget(
                backing.clone(),
                dir.path(),
                "mixed",
                8192,
                4,
                DiskCacheBudget::default().with_layout(layout),
            )
            .await;
            assert!(result.is_err());
            assert!(db.is_file());
            assert_eq!(fs::read(&conflicting).unwrap(), b"unchanged");
        }
        fs::remove_file(conflicting).unwrap();
        let cache = DiskCachedBlockStore::open(backing, dir.path(), "mixed", 8192, 4)
            .await
            .unwrap();
        assert_eq!(cache.get(&id).await.unwrap(), b"valid");
        assert_eq!(cache.stats().await.unwrap().hits, 1);
    }

    #[tokio::test]
    async fn default_hybrid_descriptor_pool_is_shared_and_can_be_disabled() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let budget = DiskCacheBudget::default();
        let open = |name: &'static str, shared| {
            DiskCachedBlockStore::open_with_budget(
                backing.clone(),
                root.path(),
                name,
                1 << 20,
                16,
                shared,
            )
        };
        let a = open("a", budget.clone()).await.unwrap();
        let b = open("b", budget.clone()).await.unwrap();
        assert!(Arc::ptr_eq(
            a.reader.descriptors.as_ref().unwrap(),
            b.reader.descriptors.as_ref().unwrap()
        ));
        let c = open("c", budget.with_open_files(0)).await.unwrap();
        assert!(c.reader.descriptors.is_none());
        assert!(c.stats().await.unwrap().hybrid);
    }

    #[tokio::test]
    async fn duplicate_put_does_not_mark_an_unread_file_verified() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let cache = open_files(backing.clone(), root.path(), "corrupt", 1024, 8)
            .await
            .unwrap();
        let id = cache.put(b"valid").await.unwrap();
        let path = cache_path(root.path(), "corrupt", &id);
        let mut record = fs::read(&path).unwrap();
        record[HEADER] ^= 1;
        fs::write(&path, record).unwrap();
        assert_eq!(cache.put(b"valid").await.unwrap(), id);
        assert_eq!(cache.get(&id).await.unwrap(), b"valid");
        assert_eq!(cache.get(&id).await.unwrap(), b"valid");
        let stats = cache.stats().await.unwrap();
        assert_eq!(
            (stats.duplicate_puts, stats.corruptions, stats.hits),
            (1, 1, 1)
        );
        assert_eq!(backing.gets.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn cancelled_hybrid_jobs_retain_scope_and_exclude_delete() {
        use std::task::{Context, Waker};
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let cache = DiskCachedBlockStore::open_with_budget(
            backing.clone(),
            root.path(),
            "cancelled",
            65536,
            8,
            DiskCacheBudget::new(2, 2).unwrap().with_hybrid(true),
        )
        .await
        .unwrap();
        let db = cache.index.db.as_ref().unwrap();
        let id = cache.put(b"hit").await.unwrap();
        let resume = db.pause().await;
        let mut read = cache.get(&id);
        assert!(
            read.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        drop(read);
        assert!(cache.io.try_write().is_none());
        resume.send(()).unwrap();
        drop(cache.io.clone().write_owned().await);

        let new = backing.put(b"queued write").await.unwrap();
        let resume = db.pause().await;
        let mut write = cache.put(b"queued write");
        assert!(
            write
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        drop(write);
        assert!(cache.io.try_write().is_none());
        assert_eq!(cache.fill_workers.available_permits(), 0);
        resume.send(()).unwrap();
        cache.delete(&new).await.unwrap();
        assert!(cache.get(&new).await.is_err());
        assert_eq!(cache.stats().await.unwrap().resident_entries, 1);
        assert_eq!(cache.fills.available_permits(), 2);
    }

    #[tokio::test]
    async fn cancelled_segment_batch_drains_before_delete_and_reopens() {
        use std::task::{Context, Waker};
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let open = || {
            DiskCachedBlockStore::open_with_budget(
                backing.clone(),
                root.path(),
                "queued-segments",
                1 << 20,
                16,
                DiskCacheBudget::default().with_hybrid(true),
            )
        };
        let cache = open().await.unwrap();
        let first = vec![1; hybrid::INLINE + 1];
        let second = vec![2; dispatch::MAX_BATCH_PAYLOAD];
        let removed = backing.put(&first).await.unwrap();
        let retained = backing.put(&second).await.unwrap();
        let small = backing.put(b"inline").await.unwrap();
        let db = cache.index.db.as_ref().unwrap();
        let resume = db.pause().await;
        // All three submissions reach the SQL queue before any can commit.
        // Cancelling the clients must leave all fill slots and guards owned.
        for bytes in [&first[..], &second, b"inline"] {
            let mut write = cache.put(bytes);
            assert!(
                write
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
        }
        assert_eq!(cache.fill_workers.available_permits(), 0);
        assert_eq!(cache.fills.available_permits(), 1);
        assert_eq!(cache.workers.available_permits(), 3);
        assert!(cache.io.try_write().is_none());
        assert!(db.fills.try_write().is_none());
        resume.send(()).unwrap();
        cache.delete(&removed).await.unwrap();
        assert_eq!(cache.fills.available_permits(), 4);
        assert_eq!(cache.stats().await.unwrap().resident_entries, 2);
        drop(cache);

        let cache = open().await.unwrap();
        assert_eq!(cache.get(&retained).await.unwrap(), second);
        assert_eq!(cache.get(&small).await.unwrap(), b"inline");
        assert_eq!(backing.gets.load(Ordering::Relaxed), 0);
        assert!(cache.get(&removed).await.is_err());
    }

    #[tokio::test]
    async fn failed_segment_append_stops_queued_writes_and_releases_reservations() {
        use std::task::{Context, Waker};
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let open = || {
            DiskCachedBlockStore::open_with_budget(
                backing.clone(),
                root.path(),
                "failed-append",
                1 << 20,
                16,
                DiskCacheBudget::default().with_hybrid(true),
            )
        };
        let cache = open().await.unwrap();
        let resume = cache.index.db.as_ref().unwrap().pause().await;
        // Force the first create_new to fail without changing permissions or
        // depending on the identity of the test process.
        let collision = cache.root.join(".segment-0000000000000001");
        fs::write(&collision, b"occupied").unwrap();
        let a = vec![1; hybrid::INLINE + 1];
        let b = vec![2; hybrid::INLINE + 1];
        let (mut first, mut second) = (cache.put(&a), cache.put(&b));
        for write in [&mut first, &mut second] {
            assert!(
                write
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
        }
        resume.send(()).unwrap();
        let (id_a, id_b) = (first.await.unwrap(), second.await.unwrap());
        let stats = cache.stats().await.unwrap();
        assert!(stats.disabled);
        assert_eq!(
            (
                stats.io_failures,
                stats.admission_rejections,
                stats.resident_entries
            ),
            (1, 1, 0)
        );
        assert_eq!(
            with_disk(&cache.disk, |state| (
                state.reserved_bytes,
                state.reserved_entries
            ))
            .unwrap(),
            (0, 0)
        );
        assert!(!cache.root.join(".segment-0000000000000002").exists());
        fs::remove_file(collision).unwrap();
        drop(cache);

        let cache = open().await.unwrap();
        assert_eq!(cache.stats().await.unwrap().resident_entries, 0);
        assert_eq!(cache.get(&id_a).await.unwrap(), a);
        assert_eq!(cache.get(&id_b).await.unwrap(), b);
        assert_eq!(backing.gets.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn queued_compaction_releases_its_claim_and_runs_with_one_worker() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let size = hybrid::INLINE + 1;
        let cache = DiskCachedBlockStore::open_with_budget(
            backing,
            root.path(),
            "single-worker",
            (size + HEADER) as u64,
            1,
            DiskCacheBudget::new(1, 1).unwrap().with_hybrid(true),
        )
        .await
        .unwrap();

        // A shutdown can discard the whole task before it is first polled.
        let queued = Compaction::claim(cache.index.clone()).unwrap().queued(
            cache.disk.clone(),
            cache.root.clone(),
            cache.workers.clone(),
            (),
        );
        assert!(Compaction::claim(cache.index.clone()).is_none());
        drop(queued);

        // The second record crosses the cleanup threshold. Reclaiming the
        // one worker while still holding its old admission would deadlock.
        cache.put(&vec![1; size]).await.unwrap();
        let new = cache.put(&vec![2; size]).await.unwrap();
        let drained = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            cache.io.clone().write_owned(),
        )
        .await
        .expect("queued compaction did not drain");
        drop(drained);
        assert_eq!(cache.stats().await.unwrap().compactions, 1);
        assert_eq!(cache.get(&new).await.unwrap(), vec![2; size]);
        assert!(Compaction::claim(cache.index.clone()).is_some());
    }

    #[test]
    fn inline_writes_do_not_wait_for_the_runtime_blocking_pool() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        rt.block_on(async {
            let root = tempfile::tempdir().unwrap();
            let cache = DiskCachedBlockStore::open_with_budget(
                Arc::new(Backing::default()),
                root.path(),
                "direct",
                65536,
                8,
                DiskCacheBudget::new(1, 1).unwrap().with_hybrid(true),
            )
            .await
            .unwrap();
            let (started, wait) = tokio::sync::oneshot::channel();
            let (resume, release) = std::sync::mpsc::channel();
            let busy = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                let _ = release.recv();
            });
            wait.await.unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(3), async {
                let id = cache.put(b"from SQL").await.unwrap();
                assert_eq!(cache.get(&id).await.unwrap(), b"from SQL");
            })
            .await
            .expect("inline jobs consumed a second worker");
            resume.send(()).unwrap();
            busy.await.unwrap();
            assert_eq!(cache.stats().await.unwrap().hits, 1);
        });
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_hybrid_reads_survive_churn_and_delete() {
        exercise_churn(
            DiskCacheBudget::new(4, 4)
                .unwrap()
                .with_hybrid(true)
                .with_hot_bytes(8192),
        )
        .await;
    }

    #[tokio::test]
    async fn hot_ranges_and_whole_pins_require_live_verified_entries() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let cache = DiskCachedBlockStore::open_with_budget(
            backing.clone(),
            root.path(),
            "pin",
            1 << 20,
            16,
            DiskCacheBudget::default()
                .with_hybrid(true)
                .with_hot_bytes(256 << 10),
        )
        .await
        .unwrap();
        let small = vec![11; 4096];
        let chunk: Vec<u8> = (0..65536).map(|i| (i % 177) as u8).collect();
        let mut extents = Vec::new();
        for bytes in [&small, &chunk] {
            let id = cache.put(bytes).await.unwrap();
            extents.push(BlockExtent {
                file_offset: extents.len() as u64 * small.len() as u64,
                block: id.clone(),
                block_offset: 0,
                length: bytes.len() as u64,
            });
            // A put has not verified the on-disk record. A mixed hit must
            // neither allocate missing bytes nor count any successful reads.
            assert!(cache.try_share_blocks(&extents).is_none());
            assert_eq!(cache.stats().await.unwrap().hot_hits, 0);
            let mut tail = [0; 17];
            cache
                .read_into(&id, bytes.len() - tail.len(), &mut tail)
                .await
                .unwrap();
            assert_eq!(&tail, &bytes[bytes.len() - tail.len()..]);
        }
        let id = &extents[1].block;
        assert!(cache.try_share_blocks(&[]).is_none());
        let mut partial = extents.clone();
        partial[1].length -= 1;
        assert!(cache.try_share_blocks(&partial).is_none());
        partial[1].block_offset = 1;
        assert!(cache.try_share_blocks(&partial).is_none());
        let exclusive = cache.io.write().await;
        assert!(cache.try_share_blocks(&extents).is_none());
        drop(exclusive);
        assert_eq!(cache.stats().await.unwrap().hits, 2);
        let pinned = cache.try_share_blocks(&extents).unwrap();
        let again = cache.try_share_blocks(&extents).unwrap();
        for (left, right) in pinned.iter().zip(&again) {
            assert!(Arc::ptr_eq(&left.0, &right.0));
        }
        let mut range = [0; 4096];
        cache.read_into(id, 12345, &mut range).await.unwrap();
        assert_eq!(range, chunk[12345..12345 + 4096]);
        let stats = cache.stats().await.unwrap();
        assert_eq!((stats.hits, stats.hot_hits, stats.misses), (7, 5, 0));
        assert_eq!(backing.gets.load(Ordering::Relaxed), 0);
        for offset in [chunk.len() - 1, usize::MAX] {
            assert_eq!(
                cache
                    .read_into(id, offset, &mut range)
                    .await
                    .unwrap_err()
                    .code,
                ErrorCode::Eio
            );
        }
        cache.delete(id).await.unwrap();
        assert!(cache.try_share_blocks(&extents).is_none());
        assert!(cache.read_into(id, 0, &mut range).await.is_err());
        assert!(cache.try_share_blocks(&extents[..1]).is_some());
        cache.clear().await.unwrap();
        assert!(cache.try_share_blocks(&extents[..1]).is_none());
        assert_eq!(pinned[0].as_ref(), small);
        assert_eq!(pinned[1].as_ref(), chunk);
    }

    #[tokio::test]
    async fn the_same_opaque_id_uses_each_stores_live_entry() {
        let root = tempfile::tempdir().unwrap();
        let budget = DiskCacheBudget::default()
            .with_hybrid(true)
            .with_hot_bytes(4096);
        let id = BlockId("tenant-relative/id".into());
        let extent = [BlockExtent {
            block: id.clone(),
            file_offset: 0,
            block_offset: 0,
            length: 1,
        }];
        let mut stores = Vec::new();
        for (scope, value) in [("a", 1), ("b", 2)] {
            let backing = Arc::new(Backing::default());
            backing
                .data
                .lock()
                .unwrap()
                .insert(id.0.clone(), vec![value]);
            let store = DiskCachedBlockStore::open_with_budget(
                backing,
                root.path(),
                scope,
                1 << 20,
                16,
                budget.clone(),
            )
            .await
            .unwrap();
            // Fill from the authority, then promote the verified disk copy.
            for _ in 0..2 {
                assert_eq!(store.get(&id).await.unwrap(), [value]);
            }
            stores.push(store);
        }
        for i in [0, 1, 0, 1] {
            let pinned = stores[i].try_share_blocks(&extent).unwrap();
            assert_eq!(pinned[0].as_ref(), [i as u8 + 1]);
        }
        stores[0].delete(&id).await.unwrap();
        assert!(stores[0].try_share_blocks(&extent).is_none());
        assert!(stores[0].get(&id).await.is_err());
        assert_eq!(stores[1].get(&id).await.unwrap(), [2]);
    }

    #[tokio::test]
    async fn hot_allowance_tracks_new_working_sets_across_scopes() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let budget = DiskCacheBudget::new(2, 2)
            .unwrap()
            .with_hybrid(true)
            .with_hot_bytes(HEADER + 1);
        let open = |scope| {
            DiskCachedBlockStore::open_with_budget(
                backing.clone(),
                root.path(),
                scope,
                65536,
                8,
                budget.clone(),
            )
        };
        let a = open("a").await.unwrap();
        let b = open("b").await.unwrap();
        let old = a.put(b"a").await.unwrap();
        let new = b.put(b"b").await.unwrap();
        assert_eq!(a.get(&old).await.unwrap(), b"a");
        assert_eq!(a.get(&old).await.unwrap(), b"a");
        // A first pass over other keys must not evict a hit.
        assert_eq!(b.get(&new).await.unwrap(), b"b");
        assert_eq!(a.get(&old).await.unwrap(), b"a");
        assert_eq!(a.stats().await.unwrap().hot_hits, 2);
        // Reuse of the new key can replace the old key without evicting it
        // from persistent storage. Both drives share the same byte limit.
        assert_eq!(b.get(&new).await.unwrap(), b"b");
        assert_eq!(b.get(&new).await.unwrap(), b"b");
        assert_eq!(b.stats().await.unwrap().hot_hits, 1);
        assert_eq!(a.get(&old).await.unwrap(), b"a");
        assert_eq!(a.stats().await.unwrap().hot_hits, 2);
        assert_eq!(backing.gets.load(Ordering::Relaxed), 0);
        b.clear().await.unwrap();
        assert_eq!(a.get(&old).await.unwrap(), b"a");
        assert_eq!(a.get(&old).await.unwrap(), b"a");
        assert_eq!(a.stats().await.unwrap().hot_hits, 3);
    }

    #[tokio::test]
    async fn hybrid_hot_tier_covers_default_chunks_and_retires_each_generation() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let bytes = vec![7; 64 << 10];
        let cache = DiskCachedBlockStore::open_with_budget(
            backing.clone(),
            root.path(),
            "medium",
            1 << 20,
            8,
            DiskCacheBudget::new(1, 1)
                .unwrap()
                .with_hybrid(true)
                .with_hot_bytes(2 * (HEADER + bytes.len())),
        )
        .await
        .unwrap();
        let id = cache.put(&bytes).await.unwrap();
        // The first read must verify a segment record before promotion.
        assert_eq!(cache.get(&id).await.unwrap(), bytes);
        assert_eq!(cache.stats().await.unwrap().hot_hits, 0);
        let worker = cache.workers.clone().acquire_owned().await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            let mut returned = cache.get(&id).await.unwrap();
            returned[0] = 3;
            assert_eq!(cache.get(&id).await.unwrap(), bytes);
        })
        .await
        .expect("hot hit should not queue a disk read");
        drop(worker);
        assert_eq!(cache.stats().await.unwrap().hot_hits, 2);

        // Even with spare RAM, larger records stay on the disk path.
        let large = vec![5; bytes.len() + 1];
        let other = cache.put(&large).await.unwrap();
        for _ in 0..3 {
            assert_eq!(cache.get(&other).await.unwrap(), large);
        }
        assert_eq!(cache.stats().await.unwrap().hot_hits, 2);
        cache.delete(&id).await.unwrap();
        assert!(cache.get(&id).await.is_err());
        assert_eq!(cache.put(&bytes).await.unwrap(), id);
        assert_eq!(cache.get(&id).await.unwrap(), bytes);
        assert_eq!(cache.stats().await.unwrap().hot_hits, 2);
        assert_eq!(cache.get(&id).await.unwrap(), bytes);
        assert_eq!(cache.stats().await.unwrap().hot_hits, 3);
        cache.clear().await.unwrap();
        assert_eq!(cache.get(&id).await.unwrap(), bytes);
        assert_eq!(backing.gets.load(Ordering::Relaxed), 2);
        assert_eq!(cache.stats().await.unwrap().hot_hits, 3);
    }

    #[tokio::test]
    async fn hot_segments_share_the_inline_budget_and_require_verification() {
        use std::os::unix::fs::FileExt;
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let bytes = vec![8; hybrid::INLINE + 1];
        let cache = DiskCachedBlockStore::open_with_budget(
            backing.clone(),
            root.path(),
            "mixed",
            1 << 20,
            8,
            DiskCacheBudget::default()
                .with_hybrid(true)
                .with_hot_bytes(HEADER + bytes.len()),
        )
        .await
        .unwrap();
        let id = cache.put(&bytes).await.unwrap();
        let loc = cache.index.entries.load()[digest(id.0.as_bytes()).as_str()].segment();
        OpenOptions::new()
            .write(true)
            .open(&loc.segment.path)
            .unwrap()
            .write_all_at(b"X", loc.offset + HEADER as u64)
            .unwrap();
        assert_eq!(cache.get(&id).await.unwrap(), bytes);
        assert_eq!(cache.stats().await.unwrap().corruptions, 1);
        assert_eq!(backing.gets.load(Ordering::Relaxed), 1);
        // A refetch repairs disk. A verified hit promotes it on the next read.
        assert_eq!(cache.get(&id).await.unwrap(), bytes);
        assert_eq!(cache.stats().await.unwrap().hot_hits, 0);
        assert_eq!(cache.get(&id).await.unwrap(), bytes);
        assert_eq!(cache.stats().await.unwrap().hot_hits, 1);

        let small = cache.put(b"x").await.unwrap();
        // One segment occupies the entire budget. The first scan gives it
        // a second chance, the next promotes the competing inline record.
        for _ in 0..3 {
            assert_eq!(cache.get(&small).await.unwrap(), b"x");
        }
        assert_eq!(cache.stats().await.unwrap().hot_hits, 2);
        assert_eq!(cache.get(&id).await.unwrap(), bytes);
        assert_eq!(cache.stats().await.unwrap().hot_hits, 2);
        assert_eq!(backing.gets.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn record_reads_retry_interruption_and_stop_at_record_boundaries() {
        let mut data = vec![2; HEADER];
        data.extend_from_slice(b"abcretained");
        let mut interrupted = false;
        let (header, bytes) = storage::read_record(3, false, |pos, bufs| {
            if !interrupted {
                interrupted = true;
                return Err(std::io::ErrorKind::Interrupted.into());
            }
            (&data[pos..pos + 7]).read_vectored(bufs)
        })
        .unwrap();
        assert!(interrupted);
        assert_eq!(header, [2; HEADER]);
        assert_eq!(bytes, b"abc");
        let err = storage::read_record(3, true, |pos, bufs| (&data[pos..]).read_vectored(bufs))
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        let err = storage::read_record(3, false, |pos, bufs| {
            (&data[pos..HEADER + 2]).read_vectored(bufs)
        })
        .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    }

    #[tokio::test]
    async fn positional_reads_detect_growth_truncation_and_allow_empty_payloads() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let cache = DiskCachedBlockStore::open_with_budget(
            backing.clone(),
            root.path(),
            "positional",
            65536,
            8,
            DiskCacheBudget::new(1, 1)
                .unwrap()
                .with_hybrid(false)
                .with_open_files(4),
        )
        .await
        .unwrap();
        let empty = cache.put(b"").await.unwrap();
        assert_eq!(cache.get(&empty).await.unwrap(), b"");
        let id = cache.put(b"verify").await.unwrap();
        let path = cache_path(root.path(), "positional", &id);
        assert_eq!(cache.get(&id).await.unwrap(), b"verify");
        OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"!")
            .unwrap();
        assert_eq!(cache.get(&id).await.unwrap(), b"verify");
        OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(HEADER as u64 + 5)
            .unwrap();
        assert_eq!(cache.get(&id).await.unwrap(), b"verify");
        assert_eq!(cache.stats().await.unwrap().corruptions, 2);
        assert_eq!(backing.gets.load(Ordering::Relaxed), 2);
    }
    #[tokio::test]
    async fn hybrid_recovers_both_layouts_and_never_resurrects_invalidations() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let budget = DiskCacheBudget::new(4, 4)
            .unwrap()
            .with_hybrid(true)
            .with_open_files(2)
            .with_hot_bytes(HEADER + 4096);
        let open = || {
            DiskCachedBlockStore::open_with_budget(
                backing.clone(),
                root.path(),
                "hybrid",
                1 << 20,
                12,
                budget.clone(),
            )
        };
        let cache = open().await.unwrap();
        let small = cache.put(&[5; 4096]).await.unwrap();
        let boundary = cache.put(&[4; hybrid::INLINE]).await.unwrap();
        let large = cache.put(&[7; hybrid::INLINE + 1]).await.unwrap();
        let path = cache.root.clone();
        use std::os::unix::fs::PermissionsExt;
        for file in [hybrid::NAME, "blocks.sqlite-wal"] {
            let mode = fs::metadata(path.join(file)).unwrap().permissions().mode();
            assert_eq!(mode & 0o077, 0);
        }
        for id in [&small, &boundary, &large] {
            assert!(!path.join(digest(id.0.as_bytes())).exists());
        }
        drop(cache);
        assert!(
            open_files(backing.clone(), root.path(), "hybrid", 1 << 20, 12)
                .await
                .is_err()
        );
        let cache = open().await.unwrap();
        for _ in 0..2 {
            assert_eq!(cache.get(&small).await.unwrap(), [5; 4096]);
            assert_eq!(cache.get(&boundary).await.unwrap(), [4; hybrid::INLINE]);
            assert_eq!(cache.get(&large).await.unwrap(), [7; hybrid::INLINE + 1]);
        }
        assert_eq!(cache.stats().await.unwrap().hot_hits, 1);
        assert_eq!(backing.gets.load(Ordering::Relaxed), 0);
        cache.delete(&small).await.unwrap();
        cache.delete(&large).await.unwrap();
        drop(cache);
        let cache = open().await.unwrap();
        assert!(cache.get(&small).await.is_err());
        assert!(cache.get(&large).await.is_err());
        assert_eq!(cache.stats().await.unwrap().resident_entries, 1);
        cache.clear().await.unwrap();
        drop(cache);
        assert_eq!(
            open()
                .await
                .unwrap()
                .stats()
                .await
                .unwrap()
                .resident_entries,
            0
        );
    }

    #[tokio::test]
    async fn immediate_hybrid_reopen_allows_retiring_sidecars_only() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let open = || {
            DiskCachedBlockStore::open_with_budget(
                backing.clone(),
                root.path(),
                "reopen",
                65536,
                8,
                DiskCacheBudget::default().with_hybrid(true),
            )
        };
        let cache = open().await.unwrap();
        let path = cache.root.clone();
        let key = cache.put(b"present").await.unwrap();
        drop(cache);
        for _ in 0..16 {
            let cache = open().await.unwrap();
            assert_eq!(cache.get(&key).await.unwrap(), b"present");
            cache.put(b"present").await.unwrap();
        }
        assert_eq!(backing.gets.load(Ordering::Relaxed), 0);
        // Simulate unlink between readdir and lstat without relying on timing.
        let gone = root.path().join("gone");
        assert!(hybrid::database_file("blocks.sqlite-wal", &gone).unwrap());
        assert!(hybrid::database_file(hybrid::NAME, &gone).is_err());
        assert!(!hybrid::database_file("unrecognized", &gone).unwrap());
        let link = root.path().join("link");
        std::os::unix::fs::symlink(path.join(hybrid::NAME), &link).unwrap();
        assert!(!hybrid::database_file("blocks.sqlite-wal", &link).unwrap());
    }

    #[tokio::test]
    async fn inline_reader_handles_empty_and_full_blobs_across_writes_and_checkpoint() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let cache = DiskCachedBlockStore::open_with_budget(
            backing.clone(),
            root.path(),
            "blob",
            65536,
            8,
            DiskCacheBudget::default().with_hybrid(true),
        )
        .await
        .unwrap();
        let empty = cache.put(b"").await.unwrap();
        let full = cache.put(&[8; hybrid::INLINE]).await.unwrap();
        for _ in 0..2 {
            for _ in 0..32 {
                assert_eq!(cache.get(&empty).await.unwrap(), b"");
                assert_eq!(cache.get(&full).await.unwrap(), [8; hybrid::INLINE]);
            }
            cache.delete(&full).await.unwrap();
            assert_eq!(cache.put(&[8; hybrid::INLINE]).await.unwrap(), full);
        }
        assert_eq!(backing.gets.load(Ordering::Relaxed), 0);
        assert_eq!(cache.stats().await.unwrap().hits, 128);
    }

    #[tokio::test]
    async fn stale_row_id_cannot_return_another_keys_verified_record() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let cache = DiskCachedBlockStore::open_with_budget(
            backing.clone(),
            root.path(),
            "lookup",
            65536,
            8,
            DiskCacheBudget::default()
                .with_hybrid(true)
                .with_hot_bytes(4096),
        )
        .await
        .unwrap();
        let id = cache.put(b"right").await.unwrap();
        let db = cache.index.db.clone().unwrap();
        // Reuse the first row number with the same length and a valid
        // checksum, as can happen to an old lookup after eviction.
        tokio::task::spawn_blocking(move || {
            db.invalidate(vec![], true).unwrap();
            let key = digest(b"another key");
            let mut other = encode_header(&key, b"wrong").to_vec();
            other.extend_from_slice(b"wrong");
            db.put(&key, other, Vec::new()).unwrap();
        })
        .await
        .unwrap();
        assert_eq!(cache.get(&id).await.unwrap(), b"right");
        assert_eq!(cache.get(&id).await.unwrap(), b"right");
        assert_eq!(cache.get(&id).await.unwrap(), b"right");
        let stats = cache.stats().await.unwrap();
        assert_eq!((stats.corruptions, stats.hot_hits), (1, 1));
        assert_eq!(backing.gets.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn inserting_a_segment_persists_all_inline_and_segment_evictions() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let open = |bytes| {
            DiskCachedBlockStore::open_with_budget(
                backing.clone(),
                root.path(),
                "replace",
                bytes,
                8,
                DiskCacheBudget::default().with_hybrid(true),
            )
        };
        let cache = open((HEADER + 40 * 1024) as u64).await.unwrap();
        let small = cache.put(&[1; 4096]).await.unwrap();
        let large = cache.put(&[2; hybrid::INLINE + 1]).await.unwrap();
        let replacement = cache.put(&[3; 40 * 1024]).await.unwrap();
        let stats = cache.stats().await.unwrap();
        assert_eq!((stats.evictions, stats.resident_entries), (2, 1));
        drop(cache);

        // Reopen with room for all three. Recovery must not hide stale rows
        // through another round of capacity eviction.
        let cache = open(1 << 20).await.unwrap();
        assert_eq!(cache.stats().await.unwrap().resident_entries, 1);
        assert_eq!(cache.get(&replacement).await.unwrap(), [3; 40 * 1024]);
        assert_eq!(backing.gets.load(Ordering::Relaxed), 0);
        assert_eq!(cache.get(&small).await.unwrap(), [1; 4096]);
        assert_eq!(cache.get(&large).await.unwrap(), [2; hybrid::INLINE + 1]);
        assert_eq!(backing.gets.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn small_hybrid_cache_only_rewrites_the_sparse_segment() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let len = hybrid::INLINE + 1;
        let record = (HEADER + len) as u64;
        let open = || {
            DiskCachedBlockStore::open_with_budget(
                backing.clone(),
                root.path(),
                "small-volume",
                16 * record,
                16,
                DiskCacheBudget::default().with_hybrid(true),
            )
        };
        let cache = open().await.unwrap();
        let mut ids = Vec::new();
        // Two records per segment. Once nine keys have been evicted,
        // the first four files are dead and the fifth has one survivor.
        for n in 0..25u8 {
            ids.push(cache.put(&vec![n; len]).await.unwrap());
        }
        drop(cache.io.clone().write_owned().await);
        let stats = cache.stats().await.unwrap();
        assert_eq!((stats.compactions, stats.evictions), (1, 9));
        assert_eq!(stats.compaction_bytes_written, record);
        assert!(!stats.disabled);
        drop(cache);
        let cache = open().await.unwrap();
        for (n, id) in ids.iter().enumerate().skip(9) {
            assert_eq!(cache.get(id).await.unwrap(), vec![n as u8; len]);
        }
        assert_eq!(backing.gets.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn hybrid_compaction_reopens_full_and_partial_locator_batches() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let len = hybrid::INLINE + 1;
        let limit = 72;
        let open = || {
            DiskCachedBlockStore::open_with_budget(
                backing.clone(),
                root.path(),
                "moves",
                ((len + HEADER) * limit) as u64,
                limit,
                DiskCacheBudget::default()
                    .with_hybrid(true)
                    .with_segment_bytes(8 << 20)
                    .with_open_files(2),
            )
        };
        let cache = open().await.unwrap();
        let mut ids = Vec::new();
        // At 109 records the only segment is over 1.5x budget. All 72 live
        // keys move, including the eight after the first group of 64.
        for n in 0..109u8 {
            ids.push(cache.put(&vec![n; len]).await.unwrap());
        }
        drop(cache.io.clone().write_owned().await);
        let stats = cache.stats().await.unwrap();
        assert_eq!((stats.compactions, stats.resident_entries), (1, limit));
        assert_eq!(
            stats.compaction_bytes_written,
            (limit * (len + HEADER)) as u64
        );
        assert!(!stats.disabled);
        drop(cache);
        let cache = open().await.unwrap();
        for (n, id) in ids.iter().enumerate().skip(ids.len() - limit) {
            assert_eq!(cache.get(id).await.unwrap(), vec![n as u8; len]);
        }
        assert_eq!(backing.gets.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn hybrid_corrupt_row_refills_and_eviction_survives_reopen() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let budget = DiskCacheBudget::new(2, 2).unwrap().with_hybrid(true);
        let open = || {
            DiskCachedBlockStore::open_with_budget(
                backing.clone(),
                root.path(),
                "sql",
                500,
                1,
                budget.clone(),
            )
        };
        let cache = open().await.unwrap();
        let id = cache.put(b"hello").await.unwrap();
        let key = digest(id.0.as_bytes());
        let db = cache.index.db.clone().unwrap();
        tokio::task::spawn_blocking(move || db.put(&key, vec![0; HEADER + 5], Vec::new()))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(cache.get(&id).await.unwrap(), b"hello");
        assert_eq!(cache.stats().await.unwrap().corruptions, 1);
        let other = cache.put(b"replacement").await.unwrap();
        drop(cache);
        let cache = open().await.unwrap();
        assert_eq!(cache.get(&other).await.unwrap(), b"replacement");
        assert_eq!(backing.gets.load(Ordering::Relaxed), 1);
        assert_eq!(cache.get(&id).await.unwrap(), b"hello");
        assert_eq!(backing.gets.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn compaction_releases_the_directory_before_signalling_drain() {
        // Sample in the guard's destructor. Waiting until the task returns
        // would miss a final reference held by the closure itself.
        struct OnRelease {
            disk: std::sync::Weak<Shared>,
            observed: Option<tokio::sync::oneshot::Sender<usize>>,
        }
        impl Drop for OnRelease {
            fn drop(&mut self) {
                let _ = self.observed.take().unwrap().send(self.disk.strong_count());
            }
        }

        for hybrid in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let cache = DiskCachedBlockStore::open_with_budget(
                Arc::new(Backing::default()),
                root.path(),
                "release",
                85000,
                8,
                DiskCacheBudget::default()
                    .with_hybrid(hybrid)
                    .with_segment_bytes(42000),
            )
            .await
            .unwrap();
            let (observed, released) = tokio::sync::oneshot::channel();
            let guard = OnRelease {
                disk: Arc::downgrade(&cache.disk),
                observed: Some(observed),
            };
            Compaction::claim(cache.index.clone()).unwrap().start(
                cache.disk.clone(),
                cache.root.clone(),
                guard,
            );
            assert_eq!(
                released.await.unwrap(),
                1,
                "only the live cache may own the directory"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn hybrid_concurrent_fills_and_segment_compaction_recover() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let budget = DiskCacheBudget::new(4, 4)
            .unwrap()
            .with_hybrid(true)
            .with_segment_bytes(42000);
        let open = || {
            DiskCachedBlockStore::open_with_budget(
                backing.clone(),
                root.path(),
                "churn",
                85000,
                5,
                budget.clone(),
            )
        };
        let cache = open().await.unwrap();
        let mut tasks = tokio::task::JoinSet::new();
        for i in 0..40u8 {
            let cache = cache.clone();
            tasks.spawn(async move {
                let data = vec![i; if i % 3 == 0 { 128 } else { 20000 }];
                cache.put(&data).await.unwrap();
            });
        }
        while let Some(r) = tasks.join_next().await {
            r.unwrap();
        }
        drop(cache.io.clone().write_owned().await);
        let stats = cache.stats().await.unwrap();
        assert!(!stats.disabled && stats.compactions > 0);
        let keys = cache.index.entries.load_full();
        drop(cache);
        let cache = open().await.unwrap();
        assert_eq!(cache.stats().await.unwrap().resident_entries, keys.len());
        let data = backing.data.lock().unwrap().clone();
        for (id, bytes) in data {
            if keys.contains_key(digest(id.as_bytes()).as_str()) {
                assert_eq!(cache.get(&BlockId(id)).await.unwrap(), bytes);
            }
        }
        assert_eq!(backing.gets.load(Ordering::Relaxed), 0);
    }
    #[tokio::test]
    async fn abandoned_index_bypasses_the_cache_but_still_refuses_delete() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let cache = DiskCachedBlockStore::open(backing.clone(), root.path(), "abandoned", 1024, 8)
            .await
            .unwrap();
        let cached = cache.put(b"before the fault").await.unwrap();
        // What a panic inside an index section leaves behind.
        cache.disk.broken.store(true, Ordering::Release);

        // A write the backing store accepted is reported as written.
        let id = cache.put(b"after the fault").await.unwrap();
        assert_eq!(backing.get(&id).await.unwrap(), b"after the fault");
        // Reads are answered by the backing store, cached before or not.
        assert_eq!(cache.get(&id).await.unwrap(), b"after the fault");
        assert_eq!(cache.get(&cached).await.unwrap(), b"before the fault");
        // Delete must invalidate the cached copy first, and cannot.
        assert!(cache.delete(&cached).await.is_err());
        assert_eq!(backing.get(&cached).await.unwrap(), b"before the fault");
    }

    #[tokio::test]
    async fn same_key_misses_share_one_get_and_cancelled_leader_can_be_replaced() {
        for cancel in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let backing = Arc::new(Backing::default());
            let id = backing.put(b"shared").await.unwrap();
            let cache = DiskCachedBlockStore::open(backing.clone(), root.path(), "shared", 1024, 8)
                .await
                .unwrap();
            backing.stall_get.store(true, Ordering::SeqCst);
            let (first, key) = (cache.clone(), id.clone());
            let leader = tokio::spawn(async move { first.get(&key).await });
            backing.get_entered.notified().await;
            let mut follower = std::pin::pin!(cache.get(&id));
            assert!(
                std::future::poll_fn(|cx| std::task::Poll::Ready(follower.as_mut().poll(cx)))
                    .await
                    .is_pending()
            );
            assert_eq!(backing.gets.load(Ordering::SeqCst), 1);
            backing.stall_get.store(false, Ordering::SeqCst);
            if cancel {
                leader.abort();
                assert!(leader.await.unwrap_err().is_cancelled());
            } else {
                backing.resume_get.notify_one();
                assert_eq!(leader.await.unwrap().unwrap(), b"shared");
            }
            assert_eq!(follower.await.unwrap(), b"shared");
            assert_eq!(
                backing.gets.load(Ordering::SeqCst),
                if cancel { 2 } else { 1 }
            );
            assert_eq!(cache.stats().await.unwrap().coalesced_reads, 1);
            assert!(cache.flights.load().is_empty());
            cache.delete(&id).await.unwrap();
            assert!(cache.get(&id).await.is_err());
        }
    }

    #[tokio::test]
    async fn saturated_background_fills_skip_copy_and_retain_foreground_capacity() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let budget = DiskCacheBudget::new(2, 1)
            .unwrap()
            .with_background_read_fills(true);
        let cache = DiskCachedBlockStore::open_with_budget(
            backing.clone(),
            root.path(),
            "lanes",
            1024,
            8,
            budget,
        )
        .await
        .unwrap();
        let hot = cache.put(b"hot").await.unwrap();
        let first = backing.put(b"first").await.unwrap();
        let second = backing.put(b"second").await.unwrap();
        let lane = cache.fill_workers.clone().acquire_owned().await.unwrap();
        assert_eq!(cache.fill_workers.available_permits(), 0);
        assert_eq!(cache.get(&first).await.unwrap(), b"first");
        assert_eq!(cache.get(&first).await.unwrap(), b"first");
        assert_eq!(cache.get(&second).await.unwrap(), b"second");
        assert_eq!(cache.get(&hot).await.unwrap(), b"hot");
        let stats = cache.stats().await.unwrap();
        assert_eq!(stats.coalesced_reads, 1);
        assert_eq!(stats.skipped_read_fills, 1);
        assert_eq!(stats.hits, 1);
        assert_eq!(
            stats.read_queue_nanoseconds,
            stats.read_admission_nanoseconds + stats.read_dispatch_nanoseconds
        );
        assert!(stats.read_file_nanoseconds > 0 && stats.read_checksum_nanoseconds > 0);
        drop(lane);
        cache.clear().await.unwrap();
        assert_eq!(cache.stats().await.unwrap().resident_entries, 0);
    }

    #[cfg(all(target_os = "linux", feature = "io-uring"))]
    #[tokio::test]
    #[ignore = "requires a Linux runner permitting io_uring_setup"]
    async fn ring_verifies_empty_and_large_entries_and_refetches_corruption() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let budget = DiskCacheBudget::default()
            .with_hybrid(false)
            .with_io_uring()
            .unwrap();
        assert!(budget.reader.ring_for(64 << 10).is_none());
        assert!(budget.reader.ring_for((64 << 10) + 1).is_some());
        let cache = DiskCachedBlockStore::open_with_budget(
            backing.clone(),
            root.path(),
            "ring",
            4 << 20,
            8,
            budget,
        )
        .await
        .unwrap();
        for bytes in [vec![], vec![42; 1 << 20]] {
            let id = cache.put(&bytes).await.unwrap();
            assert_eq!(cache.get(&id).await.unwrap(), bytes);
            let path = cache_path(root.path(), "ring", &id);
            let mut bad = fs::read(&path).unwrap();
            bad[48] ^= 1;
            fs::write(path, bad).unwrap();
            assert_eq!(cache.get(&id).await.unwrap(), bytes);
            cache.delete(&id).await.unwrap();
        }
        let stats = cache.stats().await.unwrap();
        assert_eq!(
            (stats.hits, stats.corruptions, stats.io_failures),
            (2, 2, 0)
        );
        assert_eq!(backing.gets.load(Ordering::SeqCst), 2);
    }

    #[cfg(all(target_os = "linux", feature = "io-uring"))]
    #[tokio::test]
    #[ignore = "requires a Linux runner permitting io_uring_setup"]
    async fn ring_verifies_packed_offsets_and_neighbors() {
        for layout in [DiskCacheLayout::Files, DiskCacheLayout::Auto] {
            let root = tempfile::tempdir().unwrap();
            let backing = Arc::new(Backing::default());
            let budget = DiskCacheBudget::default()
                .with_layout(layout)
                .with_open_files(1)
                .with_segment_bytes(1 << 20)
                .with_io_uring()
                .unwrap();
            let cache = DiskCachedBlockStore::open_with_budget(
                backing.clone(),
                root.path(),
                "offsets",
                1 << 20,
                8,
                budget,
            )
            .await
            .unwrap();
            assert_eq!(
                cache.stats().await.unwrap().hybrid,
                layout == DiskCacheLayout::Auto
            );
            // Exercise two neighboring offsets above the small-read bypass.
            let left = vec![1; (64 << 10) + 1];
            let right = vec![2; 128 << 10];
            let a = cache.put(&left).await.unwrap();
            let b = cache.put(&right).await.unwrap();
            let (x, y) = tokio::join!(cache.get(&a), cache.get(&b));
            assert_eq!(x.unwrap(), left);
            assert_eq!(y.unwrap(), right);
            assert_eq!(backing.gets.load(Ordering::Relaxed), 0);
        }
    }

    #[tokio::test]
    async fn descriptor_lru_is_shared_and_never_reuses_a_deleted_generation() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let budget = DiskCacheBudget::default()
            .with_hybrid(false)
            .with_open_files(2);
        let one = DiskCachedBlockStore::open_with_budget(
            backing.clone(),
            root.path(),
            "one",
            4096,
            16,
            budget.clone(),
        )
        .await
        .unwrap();
        let two = DiskCachedBlockStore::open_with_budget(
            backing.clone(),
            root.path(),
            "two",
            4096,
            16,
            budget,
        )
        .await
        .unwrap();
        let a = one.put(b"a").await.unwrap();
        let b = one.put(b"b").await.unwrap();
        let c = two.put(b"c").await.unwrap();
        for id in [&a, &b, &a] {
            one.get(id).await.unwrap();
        }
        two.get(&c).await.unwrap();
        one.get(&a).await.unwrap();
        one.get(&b).await.unwrap();
        assert_eq!(one.stats().await.unwrap().descriptor_hits, 2);
        one.delete(&a).await.unwrap();
        assert!(one.get(&a).await.is_err());
        let again = one.put(b"a").await.unwrap();
        assert_eq!(one.get(&again).await.unwrap(), b"a");
        assert_eq!(one.stats().await.unwrap().descriptor_hits, 2);
    }

    #[tokio::test]
    async fn packed_compaction_restart_corruption_and_durable_invalidation() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let budget = DiskCacheBudget::new(3, 2)
            .unwrap()
            .with_hybrid(false)
            .with_open_files(2)
            .with_segment_bytes(4 * 81);
        let open = || {
            DiskCachedBlockStore::open_with_budget(
                backing.clone(),
                root.path(),
                "packed",
                4 * 81,
                4,
                budget.clone(),
            )
        };
        let cache = open().await.unwrap();
        let hot = cache.put(b"h").await.unwrap();
        for i in 0..20u8 {
            cache.put(&[i]).await.unwrap();
            assert_eq!(cache.get(&hot).await.unwrap(), b"h");
        }
        // Wait for the maintenance lease without assuming when a task ran.
        drop(cache.io.clone().write_owned().await);
        let stats = cache.stats().await.unwrap();
        assert!(stats.compactions > 0 && stats.resident_entries <= 4 && !stats.disabled);
        assert_eq!(backing.gets.load(Ordering::Relaxed), 0);
        drop(cache);
        let cache = open().await.unwrap();
        assert_eq!(cache.get(&hot).await.unwrap(), b"h");
        assert_eq!(backing.gets.load(Ordering::Relaxed), 0);
        let loc = cache.index.entries.load()[digest(hot.0.as_bytes()).as_str()].segment();
        use std::os::unix::fs::FileExt;
        let file = OpenOptions::new()
            .write(true)
            .open(&loc.segment.path)
            .unwrap();
        file.write_all_at(b"X", loc.offset + HEADER as u64).unwrap();
        assert_eq!(cache.get(&hot).await.unwrap(), b"h");
        assert_eq!(cache.stats().await.unwrap().corruptions, 1);
        cache.delete(&hot).await.unwrap();
        drop(cache);
        let cache = open().await.unwrap();
        assert!(cache.get(&hot).await.is_err());
        cache.clear().await.unwrap();
        assert_eq!(fs::read_dir(&*cache.root).unwrap().count(), 1);
    }

    #[tokio::test]
    async fn truncated_segment_drops_only_incomplete_records() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let budget = DiskCacheBudget::default()
            .with_hybrid(false)
            .with_segment_bytes(4096);
        let open = || {
            DiskCachedBlockStore::open_with_budget(
                backing.clone(),
                root.path(),
                "partial",
                4096,
                8,
                budget.clone(),
            )
        };
        let cache = open().await.unwrap();
        let a = cache.put(b"a").await.unwrap();
        let b = cache.put(b"b").await.unwrap();
        let loc = cache.index.entries.load()[digest(b.0.as_bytes()).as_str()].segment();
        drop(cache);
        OpenOptions::new()
            .write(true)
            .open(&loc.segment.path)
            .unwrap()
            .set_len(loc.offset + 1)
            .unwrap();
        let cache = open().await.unwrap();
        assert_eq!(cache.get(&a).await.unwrap(), b"a");
        assert_eq!(cache.get(&b).await.unwrap(), b"b");
        assert_eq!(backing.gets.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn deferred_fill_returns_before_disk_work_and_delete_invalidates_it() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let id = backing.put(b"from provider").await.unwrap();
        let budget = DiskCacheBudget::new(1, 1)
            .unwrap()
            .with_background_read_fills(true);
        let cache = DiskCachedBlockStore::open_with_budget(
            backing,
            root.path(),
            "deferred",
            1024,
            8,
            budget,
        )
        .await
        .unwrap();
        let worker = cache.workers.clone().acquire_owned().await.unwrap();
        let read = tokio::time::timeout(std::time::Duration::from_secs(2), cache.get(&id))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read, b"from provider");
        assert_eq!(cache.fills.available_permits(), 0);
        assert!(cache.io.try_write().is_none());
        drop(worker);
        // Acquiring the sole fill permit waits for insertion to finish.
        let filled = cache.fills.clone().acquire_owned().await.unwrap();
        assert_eq!(cache.get(&id).await.unwrap(), b"from provider");
        assert_eq!(cache.stats().await.unwrap().hits, 1);
        drop(filled);
        cache.delete(&id).await.unwrap();
        assert!(cache.get(&id).await.is_err());
    }
    /// The I/O gate (`DiskCachedBlockStore.io`): a delete waits for a read
    /// of the block that is still in flight, so the read's fill cannot put a
    /// cached copy back after the delete has removed it.
    #[tokio::test]
    async fn delete_waits_for_a_read_in_flight_so_its_fill_cannot_outlive_the_delete() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let id = backing.put(b"deleted later").await.unwrap();
        let cache = open_files(backing.clone(), root.path(), "scope", 1024, 8)
            .await
            .unwrap();
        // A miss that has its answer from the backing store and has not yet
        // cached it.
        backing.stall_get.store(true, Ordering::SeqCst);
        let (child, child_id) = (cache.clone(), id.clone());
        let read = tokio::spawn(async move { child.get(&child_id).await });
        backing.get_entered.notified().await;
        backing.stall_get.store(false, Ordering::SeqCst);

        let (child, child_id) = (cache.clone(), id.clone());
        let delete = tokio::spawn(async move { child.delete(&child_id).await });
        // The delete must not reach the backing store while the read is in
        // flight. With the gate this wait always runs out.
        let overtook = tokio::time::timeout(
            std::time::Duration::from_millis(100),
            backing.deleted.notified(),
        )
        .await
        .is_ok();
        backing.resume_get.notify_one();
        assert_eq!(read.await.unwrap().unwrap(), b"deleted later");
        delete.await.unwrap().unwrap();
        assert!(!overtook, "the delete ran while a read was in flight");

        // Nothing of the block is left once the delete has returned.
        assert!(
            !cache_path(root.path(), "scope", &id).exists(),
            "a cached copy of a deleted block was left on disk"
        );
        assert!(cache.get(&id).await.is_err(), "deleted data resurfaced");
        drop(cache);
        let reopened = open_files(backing, root.path(), "scope", 1024, 8)
            .await
            .unwrap();
        assert!(
            reopened.get(&id).await.is_err(),
            "a restart re-indexed a cached copy of a deleted block"
        );
    }
    #[tokio::test]
    async fn backing_flush_does_not_wait_for_cache_fill_admission() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let cache = Arc::new(
            DiskCachedBlockStore::open(backing.clone(), root.path(), "flush-scope", 1024, 8)
                .await
                .unwrap(),
        );
        let permits = cache
            .fills
            .clone()
            .acquire_many_owned(cache.fills.available_permits() as u32)
            .await
            .unwrap();
        let writer = cache.clone();
        let task = tokio::spawn(async move { writer.put(b"committed").await });
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            backing.put_completed.notified(),
        )
        .await
        .unwrap();
        assert!(!task.is_finished(), "cache fill should remain blocked");
        tokio::time::timeout(std::time::Duration::from_secs(2), cache.flush())
            .await
            .expect("backing flush waited on cache fill")
            .unwrap();
        drop(permits);
        let id = task.await.unwrap().unwrap();
        assert_eq!(cache.get(&id).await.unwrap(), b"committed");
    }

    #[tokio::test]
    async fn persists_verified_hits_and_excludes_another_owner() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let cache = open_files(backing.clone(), root.path(), "volume-generation", 1024, 8)
            .await
            .unwrap();
        let id = cache.put(b"persistent").await.unwrap();
        // The previous writer appended these fields individually. Keep its on-disk format.
        let mut expected = b"MNTCACH1".to_vec();
        expected.extend(Sha256::digest(digest(id.0.as_bytes()).as_bytes()));
        expected.extend(10_u64.to_le_bytes());
        expected.extend(Sha256::digest(b"persistent"));
        expected.extend(b"persistent");
        assert_eq!(
            fs::read(cache_path(root.path(), "volume-generation", &id)).unwrap(),
            expected
        );
        assert!(
            open_files(backing.clone(), root.path(), "volume-generation", 1024, 8)
                .await
                .is_err()
        );
        assert_eq!(cache.clone().get(&id).await.unwrap(), b"persistent");
        assert_eq!(cache.stats().await.unwrap().fill_attempts, 1);
        drop(cache);
        let reopened = open_files(backing.clone(), root.path(), "volume-generation", 1024, 8)
            .await
            .unwrap();
        assert_eq!(reopened.get(&id).await.unwrap(), b"persistent");
        assert_eq!(backing.gets.load(Ordering::SeqCst), 0);
        let other = open_files(
            backing.clone(),
            root.path(),
            "different-generation",
            1024,
            8,
        )
        .await
        .unwrap();
        assert_eq!(other.get(&id).await.unwrap(), b"persistent");
        assert_eq!(backing.gets.load(Ordering::SeqCst), 1);
        let hit_stats = reopened.stats().await.unwrap();
        let miss_stats = other.stats().await.unwrap();
        // Ordinary probes never acquire the maintenance mutex.
        // Stats snapshots exclude their own section; misses also fill, which
        // takes one section to reserve space and one to publish the file.
        assert_eq!(hit_stats.lock_sections, 0);
        assert_eq!(miss_stats.lock_sections, 2);
        for stats in [hit_stats, miss_stats] {
            assert!(stats.lock_wait_max_nanoseconds <= stats.lock_wait_nanoseconds);
            assert!(stats.lock_hold_max_nanoseconds <= stats.lock_hold_nanoseconds);
        }
        assert_eq!(hit_stats.fill_attempts, 0);
        assert_eq!(miss_stats.fill_attempts, 1);
        assert_eq!(other.stats().await.unwrap().fill_attempts, 1);
        assert_eq!((hit_stats.read_probes, hit_stats.hits), (1, 1));
        assert_eq!((miss_stats.read_probes, miss_stats.misses), (1, 1));
        assert_eq!(miss_stats.read_queue_nanoseconds, 0);
        // Stats snapshots and fills do not add read probes.
        assert_eq!(other.stats().await.unwrap().read_probes, 1);
        assert!(cache_path(root.path(), "volume-generation", &id).is_file());
    }
    // These tests inspect or damage individual legacy record files.
    async fn open_files(
        backing: Arc<Backing>,
        root: &Path,
        scope: &str,
        max_bytes: u64,
        max_entries: usize,
    ) -> Result<DiskCachedBlockStore<Backing>> {
        DiskCachedBlockStore::open_with_budget(
            backing,
            root,
            scope,
            max_bytes,
            max_entries,
            DiskCacheBudget::default().with_hybrid(false),
        )
        .await
    }

    fn cache_path(root: &Path, scope: &str, id: &BlockId) -> PathBuf {
        root.join(digest(scope.as_bytes()))
            .join(digest(id.0.as_bytes()))
    }
    #[tokio::test]
    async fn corruption_refetches_and_never_masks_missing_backing() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let cache = open_files(backing.clone(), root.path(), "scope", 1024, 8)
            .await
            .unwrap();
        let id = cache.put(b"correct").await.unwrap();
        let path = cache_path(root.path(), "scope", &id);
        fs::write(&path, b"truncated").unwrap();
        assert_eq!(cache.get(&id).await.unwrap(), b"correct");
        let mut bytes = fs::read(&path).unwrap();
        *bytes.last_mut().unwrap() ^= 1;
        fs::write(&path, bytes).unwrap();
        backing.data.lock().unwrap().clear();
        assert!(cache.get(&id).await.is_err());
        assert_eq!(cache.stats().await.unwrap().corruptions, 2);
    }
    #[tokio::test]
    async fn byte_entry_bounds_reopen_pruning_and_oversize_bypass() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let cache = open_files(backing.clone(), root.path(), "scope", 170, 2)
            .await
            .unwrap();
        let a = cache.put(b"aaaaa").await.unwrap();
        let b = cache.put(b"bbbbb").await.unwrap();
        cache.get(&a).await.unwrap();
        let c = cache.put(b"ccccc").await.unwrap();
        assert!(!cache_path(root.path(), "scope", &b).exists());
        assert!(cache_path(root.path(), "scope", &a).exists());
        assert!(cache_path(root.path(), "scope", &c).exists());
        assert_eq!(cache.stats().await.unwrap().resident_bytes, 170);
        let large = cache.put(&[7; 171]).await.unwrap();
        assert_eq!(cache.get(&large).await.unwrap(), [7; 171]);
        assert!(!cache_path(root.path(), "scope", &large).exists());
        drop(cache);
        let cache = open_files(backing, root.path(), "scope", 85, 1)
            .await
            .unwrap();
        assert_eq!(cache.stats().await.unwrap().resident_entries, 1);
        assert_eq!(cache.stats().await.unwrap().resident_bytes, 85);
        cache.clear().await.unwrap();
        assert_eq!(cache.stats().await.unwrap().resident_bytes, 0);
    }
    #[tokio::test]
    async fn backing_errors_and_cancelled_delete_do_not_leave_hits() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let cache = DiskCachedBlockStore::open(backing.clone(), root.path(), "scope", 1024, 8)
            .await
            .unwrap();
        backing.fail_put.store(true, Ordering::SeqCst);
        assert!(cache.put(b"failed").await.is_err());
        assert_eq!(cache.stats().await.unwrap().resident_entries, 0);
        backing.fail_put.store(false, Ordering::SeqCst);
        let id = cache.put(b"delete-me").await.unwrap();
        backing.fail_flush.store(true, Ordering::SeqCst);
        assert!(cache.flush().await.is_err());
        backing.stall_delete.store(true, Ordering::SeqCst);
        let child = cache.clone();
        let child_id = id.clone();
        let task = tokio::spawn(async move { child.delete(&child_id).await });
        backing.deleted.notified().await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(cache.get(&id).await.is_err());
        drop(cache);
        let reopened = DiskCachedBlockStore::open(backing, root.path(), "scope", 1024, 8)
            .await
            .unwrap();
        assert!(reopened.get(&id).await.is_err());
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "release-mode disk cache latency diagnostic"]
    async fn profile_concurrent_warm_disk_reads() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let cache =
            DiskCachedBlockStore::open(backing.clone(), root.path(), "profile", 1 << 20, 128)
                .await
                .unwrap();
        let mut ids = Vec::new();
        for client in 0..100_u8 {
            ids.push(cache.put(&[client; 4096]).await.unwrap());
        }
        for clients in [1, 10, 50, 100] {
            let before = cache.stats().await.unwrap();
            let start = Arc::new(tokio::sync::Barrier::new(clients));
            let mut tasks = tokio::task::JoinSet::new();
            for (client, id) in ids.iter().take(clients).enumerate() {
                let (cache, id, start) = (cache.clone(), id.clone(), start.clone());
                tasks.spawn(async move {
                    start.wait().await;
                    let mut durations = Vec::with_capacity(100);
                    for _ in 0..100 {
                        let now = std::time::Instant::now();
                        let bytes = cache.get(&id).await.unwrap();
                        durations.push(now.elapsed());
                        assert_eq!(bytes.as_slice(), &[client as u8; 4096]);
                    }
                    durations
                });
            }
            let mut durations = Vec::new();
            while let Some(result) = tasks.join_next().await {
                durations.extend(result.unwrap());
            }
            durations.sort_unstable();
            let after = cache.stats().await.unwrap();
            assert_eq!(after.hits - before.hits, durations.len() as u64);
            assert_eq!(after.lock_sections - before.lock_sections, 1); // previous stats call
            assert_eq!(backing.gets.load(Ordering::Relaxed), 0);
            let percentile = |numerator: usize| {
                durations[(durations.len() * numerator).div_ceil(10000) - 1].as_secs_f64() * 1000.
            };
            let per_hit_us = |ns: u64| ns as f64 / durations.len() as f64 / 1000.;
            println!(
                "clients={clients} hits={} probe_mutex_acquisitions=0 p99_ms={:.3} p99_95_ms={:.3} mean_queue_us={:.1} mean_service_us={:.1}",
                durations.len(),
                percentile(9900),
                percentile(9995),
                per_hit_us(after.read_queue_nanoseconds - before.read_queue_nanoseconds),
                per_hit_us(after.read_service_nanoseconds - before.read_service_nanoseconds),
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "release-mode disk cache fill diagnostic"]
    async fn profile_concurrent_evicting_fills() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        // Room for 64 of the 4000 blocks, so nearly every fill evicts.
        let cache = DiskCachedBlockStore::open(backing, root.path(), "fills", 1 << 30, 64)
            .await
            .unwrap();
        let mut tasks = tokio::task::JoinSet::new();
        for client in 0..16_u32 {
            let cache = cache.clone();
            tasks.spawn(async move {
                let mut durations = Vec::with_capacity(250);
                for block in 0..250_u32 {
                    let mut bytes = vec![0; 4096];
                    bytes[..4].copy_from_slice(&client.to_le_bytes());
                    bytes[4..8].copy_from_slice(&block.to_le_bytes());
                    let now = std::time::Instant::now();
                    cache.put(&bytes).await.unwrap();
                    durations.push(now.elapsed());
                }
                durations
            });
        }
        let mut durations = Vec::new();
        while let Some(result) = tasks.join_next().await {
            durations.extend(result.unwrap());
        }
        durations.sort_unstable();
        let stats = cache.stats().await.unwrap();
        let percentile = |numerator: usize| {
            durations[(durations.len() * numerator).div_ceil(10000) - 1].as_secs_f64() * 1000.
        };
        println!(
            "fills={} evictions={} sections={} wait_total_ms={:.2} wait_max_us={:.1} hold_mean_us={:.2} hold_max_us={:.1} p50_ms={:.3} p99_ms={:.3} p99_9_ms={:.3}",
            durations.len(),
            stats.evictions,
            stats.lock_sections,
            stats.lock_wait_nanoseconds as f64 / 1e6,
            stats.lock_wait_max_nanoseconds as f64 / 1e3,
            stats.lock_hold_nanoseconds as f64 / stats.lock_sections as f64 / 1e3,
            stats.lock_hold_max_nanoseconds as f64 / 1e3,
            percentile(5000),
            percentile(9900),
            percentile(9990),
        );
    }

    #[test]
    fn opened_reads_survive_eviction_without_resurrecting_or_removing_replacements() {
        let root = tempfile::tempdir().unwrap();
        let mut disk = Disk::open(root.path(), "scope", 1024, 1).unwrap();
        let key = digest(b"one");
        disk.insert(key.clone(), b"original");
        let original = disk.index.entries.load()[key.as_str()].clone();
        let opened = regular_options().open(disk.root.join(&key)).unwrap();
        disk.insert(digest(b"two"), b"evicts original");
        assert_eq!(read_file(opened, &key).unwrap(), b"original");
        original
            .touched
            .fetch_max(disk.index.tick(), Ordering::Relaxed);
        assert!(!disk.entries.contains_key(&key));
        disk.insert(key.clone(), b"replacement");
        let replacement = disk.entries[&key];
        disk.read_failed(
            &key,
            &original,
            std::io::Error::new(std::io::ErrorKind::InvalidData, "old corrupt entry"),
        );
        assert_eq!(disk.entries[&key], replacement);
        assert_eq!(
            read_file(regular_options().open(disk.root.join(&key)).unwrap(), &key).unwrap(),
            b"replacement"
        );
        assert_eq!(disk.stats.resident_entries, 1);
        assert_eq!(
            disk.stats.resident_bytes,
            (HEADER + b"replacement".len()) as u64
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cached_reads_overlap_and_cancelled_workers_retain_exclusion() {
        let root = tempfile::tempdir().unwrap();
        let cache = DiskCachedBlockStore::open_with_budget(
            Arc::new(Backing::default()),
            root.path(),
            "scope",
            1024,
            8,
            DiskCacheBudget::new(2, 2).unwrap().with_hybrid(false),
        )
        .await
        .unwrap();
        let id = cache.put(b"parallel").await.unwrap();
        let (started, mut entered) = tokio::sync::mpsc::unbounded_channel();
        let mut tasks = Vec::new();
        let mut releases = Vec::new();
        for _ in 0..2 {
            let child = cache.clone();
            let started = started.clone();
            let key = digest(id.0.as_bytes());
            let (release, wait) = std::sync::mpsc::channel();
            releases.push(release);
            tasks.push(tokio::spawn(async move {
                let guard = child.io.clone().read_owned().await;
                child
                    .read_cached(guard, &key, move |_, file, key, _, _| {
                        started.send(()).unwrap();
                        wait.recv().expect("test released worker");
                        read_file(file, key)
                    })
                    .await
            }));
        }
        for _ in 0..2 {
            tokio::time::timeout(std::time::Duration::from_secs(5), entered.recv())
                .await
                .expect("reads serialized during file I/O")
                .unwrap();
        }
        // Both workers are inside file reading; index access still completes.
        assert_eq!(cache.disk.try_turn().unwrap().stats.resident_entries, 1);
        let first = tasks.remove(0);
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        assert!(cache.io.try_write().is_none());
        assert!(cache.workers.try_acquire().is_err());
        for release in releases {
            release.send(()).unwrap();
        }
        let (guard, bytes) = tasks.remove(0).await.unwrap().unwrap();
        assert_eq!(bytes.unwrap(), b"parallel");
        drop(guard);
        tokio::time::timeout(std::time::Duration::from_secs(5), cache.clear())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(cache.stats().await.unwrap().resident_entries, 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_read_fill_clear_and_delete_preserve_bytes_and_bounds() {
        exercise_churn(DiskCacheBudget::default().with_hybrid(false)).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_packed_reads_survive_compaction_and_delete() {
        exercise_churn(
            DiskCacheBudget::default()
                .with_hybrid(false)
                .with_open_files(1)
                .with_segment_bytes(16384),
        )
        .await;
    }

    async fn exercise_churn(budget: DiskCacheBudget) {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let max_bytes = (2 * (HEADER + 4096)) as u64;
        let cache = DiskCachedBlockStore::open_with_budget(
            backing.clone(),
            root.path(),
            "churn",
            max_bytes,
            2,
            budget.clone(),
        )
        .await
        .unwrap();
        let mut fixtures = Vec::new();
        for value in 0..4_u8 {
            let bytes = vec![value; 4096];
            fixtures.push((cache.put(&bytes).await.unwrap(), bytes));
        }
        let fixtures = Arc::new(fixtures);
        let mut tasks = tokio::task::JoinSet::new();
        for client in 0..8_u8 {
            let cache = cache.clone();
            let fixtures = fixtures.clone();
            tasks.spawn(async move {
                for iteration in 0..50_u8 {
                    let (id, expected) = &fixtures[usize::from(iteration) % fixtures.len()];
                    assert_eq!(cache.get(id).await.unwrap(), *expected);
                    let mut bytes = vec![0xa5; 4096];
                    bytes[0] = client;
                    bytes[1] = iteration;
                    let private = cache.put(&bytes).await.unwrap();
                    assert_eq!(cache.get(&private).await.unwrap(), bytes);
                    cache.delete(&private).await.unwrap();
                    assert!(
                        cache.get(&private).await.is_err(),
                        "deleted data resurfaced"
                    );
                    if client == 0 && iteration % 5 == 0 {
                        cache.clear().await.unwrap();
                    }
                    if iteration % 10 == 0 {
                        cache.flush().await.unwrap();
                    }
                    let stats = cache.stats().await.unwrap();
                    assert!(stats.resident_bytes <= max_bytes);
                    assert!(stats.resident_entries <= 2);
                    assert!(!stats.disabled);
                    assert_eq!(stats.corruptions, 0);
                }
            });
        }
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            while let Some(task) = tasks.join_next().await {
                task.unwrap();
            }
        })
        .await
        .expect("cache churn deadlocked");
        let stats = cache.stats().await.unwrap();
        assert!(stats.evictions > 0);
        assert!(stats.read_probes >= 1200);
        assert_eq!(stats.io_failures, 0);
        drop(cache.io.clone().write_owned().await);
        drop(cache);
        let reopened = DiskCachedBlockStore::open_with_budget(
            backing,
            root.path(),
            "churn",
            max_bytes,
            2,
            budget,
        )
        .await
        .unwrap();
        for (id, bytes) in fixtures.iter() {
            assert_eq!(reopened.get(id).await.unwrap(), *bytes);
        }
    }

    #[tokio::test]
    async fn cancelled_blocking_worker_keeps_invalidation_excluded_until_finished() {
        let root = tempfile::tempdir().unwrap();
        let budget = DiskCacheBudget::new(1, 1).unwrap();
        let cache = DiskCachedBlockStore::open_with_budget(
            Arc::new(Backing::default()),
            root.path(),
            "scope",
            1024,
            8,
            budget.clone(),
        )
        .await
        .unwrap();
        let other = DiskCachedBlockStore::open_with_budget(
            Arc::new(Backing::default()),
            root.path(),
            "other-volume",
            1024,
            8,
            budget,
        )
        .await
        .unwrap();
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(std::sync::Barrier::new(2));
        let child = cache.clone();
        let signal = started.clone();
        let barrier = release.clone();
        let task = tokio::spawn(async move {
            let guard = child.io.clone().read_owned().await;
            child
                .disk(guard, move |disk| {
                    signal.notify_one();
                    barrier.wait();
                    disk.insert(digest(b"late"), b"late fill");
                })
                .await
        });
        started.notified().await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        let excluded = cache.io.try_write().is_none();
        let shared_worker_held = other.workers.try_acquire().is_err();
        release.wait();
        assert!(
            shared_worker_held,
            "cancelled worker released the shared server budget early"
        );
        let id = other.put(b"other volume").await.unwrap();
        assert_eq!(other.get(&id).await.unwrap(), b"other volume");
        cache.clear().await.unwrap();
        assert!(
            excluded,
            "caller cancellation released exclusion before its disk worker finished"
        );
        assert_eq!(cache.stats().await.unwrap().resident_entries, 0);
    }

    #[test]
    fn shared_budget_rejects_invalid_limits() {
        assert!(DiskCacheBudget::new(0, 1).is_err());
        assert!(DiskCacheBudget::new(1, 0).is_err());
        assert!(DiskCacheBudget::new(usize::MAX, 1).is_err());
        assert!(DiskCacheBudget::new(1, usize::MAX).is_err());
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn symlink_entries_are_removed_without_reading_the_target() {
        let root = tempfile::tempdir().unwrap();
        let cache = open_files(Arc::new(Backing::default()), root.path(), "scope", 1024, 8)
            .await
            .unwrap();
        let id = cache.put(b"safe").await.unwrap();
        let outside = root.path().join("outside");
        fs::write(&outside, b"unchanged").unwrap();
        let path = cache_path(root.path(), "scope", &id);
        fs::remove_file(&path).unwrap();
        std::os::unix::fs::symlink(&outside, &path).unwrap();
        assert_eq!(cache.get(&id).await.unwrap(), b"safe");
        assert_eq!(fs::read(outside).unwrap(), b"unchanged");
        assert_eq!(cache.stats().await.unwrap().corruptions, 1);
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn invalidation_removes_files_durably_while_the_index_stays_available() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let cache = open_files(backing.clone(), root.path(), "scope", 1 << 20, 64)
            .await
            .unwrap();
        let mut ids = Vec::new();
        for block in 0..32_u32 {
            ids.push(cache.put(&block.to_le_bytes()).await.unwrap());
        }
        // Statistics take the index's turn with no I/O exclusion, so they
        // run alongside the invalidations' directory work.
        let watcher = cache.clone();
        let watching = tokio::spawn(async move {
            for _ in 0..200 {
                watcher.stats().await.unwrap();
            }
        });
        for id in &ids[..16] {
            cache.delete(id).await.unwrap();
            // Gone from the directory by the time the delete returns.
            assert!(!cache_path(root.path(), "scope", id).exists());
            assert!(backing.get(id).await.is_err());
        }
        assert_eq!(cache.stats().await.unwrap().resident_entries, 16);
        cache.clear().await.unwrap();
        for id in &ids[16..] {
            assert!(!cache_path(root.path(), "scope", id).exists());
        }
        watching.await.unwrap();
        let stats = cache.stats().await.unwrap();
        assert_eq!((stats.resident_entries, stats.resident_bytes), (0, 0));
        assert!(!stats.disabled);
        // A restart finds nothing to resurrect.
        drop(cache);
        let reopened = open_files(backing, root.path(), "scope", 1 << 20, 64)
            .await
            .unwrap();
        assert_eq!(reopened.stats().await.unwrap().resident_entries, 0);
    }
    #[tokio::test]
    async fn failed_eviction_disables_cache_and_failed_invalidation_preserves_backing() {
        let root = tempfile::tempdir().unwrap();
        let backing = Arc::new(Backing::default());
        let cache = open_files(backing.clone(), root.path(), "scope", 85, 1)
            .await
            .unwrap();
        let id = cache.put(b"first").await.unwrap();
        let path = cache_path(root.path(), "scope", &id);
        fs::remove_file(&path).unwrap();
        fs::create_dir(&path).unwrap();
        let newer = cache.put(b"newer").await.unwrap();
        assert!(cache.stats().await.unwrap().disabled);
        assert_eq!(cache.get(&newer).await.unwrap(), b"newer");
        assert!(cache.delete(&id).await.is_err());
        assert_eq!(backing.get(&id).await.unwrap(), b"first");
        fs::remove_dir(&path).unwrap();
        cache.delete(&id).await.unwrap();
        assert!(backing.get(&id).await.is_err());
    }

    #[test]
    fn a_fill_being_written_holds_its_space_against_both_bounds() {
        let root = tempfile::tempdir().unwrap();
        let size = (HEADER + 8) as u64;
        // Room for two entries by count and by bytes.
        let mut disk = Disk::open(root.path(), "reserve", size * 2, 2).unwrap();
        let (first, second, third) = (digest(b"1"), digest(b"2"), digest(b"3"));
        assert!(disk.reserve(&first, size));
        assert!(disk.reserve(&second, size));
        // Nothing is resident yet, so there is nothing to evict for a third.
        assert!(!disk.reserve(&third, size));
        assert_eq!(disk.stats.admission_rejections, 1);
        let root = disk.root.clone();
        disk.commit(first.clone(), size, write_entry(&root, &first, b"11111111"));
        assert_eq!((disk.stats.resident_entries, disk.reserved_entries), (1, 1));
        // The committed entry can be evicted; the reserved one cannot.
        assert!(disk.reserve(&third, size));
        assert_eq!(disk.stats.evictions, 1);
        // The file goes once the mutex is released, which is `with_disk`'s job.
        assert!(root.join(&first).exists());
        unlink(&root, &std::mem::take(&mut disk.evicted)).unwrap();
        assert!(!root.join(&first).exists());
        disk.commit(
            second.clone(),
            size,
            write_entry(&root, &second, b"22222222"),
        );
        disk.commit(third.clone(), size, write_entry(&root, &third, b"33333333"));
        assert_eq!((disk.reserved_bytes, disk.reserved_entries), (0, 0));
        assert_eq!(disk.stats.resident_bytes, size * 2);
        // A second fill of a resident block replaces it without counting twice.
        assert!(disk.reserve(&third, size));
        disk.commit(third.clone(), size, write_entry(&root, &third, b"33333333"));
        assert_eq!(
            (disk.stats.resident_entries, disk.stats.resident_bytes),
            (2, size * 2)
        );
        assert_eq!(disk.stats.evictions, 1);
        assert!(!disk.stats.disabled);
    }
}
