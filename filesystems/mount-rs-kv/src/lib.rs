//! Filesystem semantics over a flat asynchronous key-value store.
//!
//! This is the Rust counterpart of mountx's `unstorage` driver. The store
//! remains deliberately small: it owns raw bytes, point existence, listing,
//! mutation, and optional native metadata. The adapter supplies the tree,
//! handles, buffering, and process-local metadata overlay. It is not a
//! replacement for the independent metadata/block-store integrations.

use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::hash::{BuildHasher, Hasher, RandomState};
use std::ops::Bound;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};

use arc_swap::{ArcSwap, ArcSwapOption};
use async_trait::async_trait;
use im::{HashMap as SharedMap, OrdSet};
use mount_rs_core::drain_gate::{DrainExclusive, DrainGate, DrainShared};
use mount_rs_core::driver::{FileHandle, FsDriver};
use mount_rs_core::error::{ErrorCode, FsError, Result, backend_error};
use mount_rs_core::handle::{OpenFlags, checked_position};
use mount_rs_core::park_cell::ParkCell;
use mount_rs_core::path::{dirname, is_path_inside, normalize_path, split_path};
use mount_rs_core::turn_gate::{TurnGate, TurnLock};
use mount_rs_core::types::{
    Capabilities, DirEntry, FileType, MkdirOptions, S_IFDIR, S_IFMT, S_IFREG, Stats, now_ms,
};
use tokio::sync::Semaphore;
use tokio::task::AbortHandle;

const BLOCK_SIZE: u64 = 4096;
const KEY_SEPARATOR: &str = ":";

/// Optional native metadata supplied by a key-value backend.
///
/// Metadata is never serialized by this crate. Backends that cannot provide a
/// field leave it as `None`; the adapter uses its process-local overlay or a
/// stable creation timestamp instead.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct KeyValueMetadata {
    pub size: Option<u64>,
    pub atime_ms: Option<i64>,
    pub mtime_ms: Option<i64>,
    pub ctime_ms: Option<i64>,
    pub birthtime_ms: Option<i64>,
}

/// The minimal asynchronous store surface required by [`KeyValueFs`].
///
/// Keys are the store's native strings. `get_keys(prefix)` returns every
/// visible key below that prefix, including the prefix itself when a backend
/// chooses to do so; the adapter filters metadata keys ending in `$` and
/// interprets the remaining flat key space as a directory tree.
///
/// A mutation can finish after its caller is cancelled. The driver polls
/// mutations inline with its shared Tokio runtime entered when available.
/// This lets default Tokio spawns, timers and I/O created during the call
/// progress while the caller's runtime is idle. Providers that use an
/// explicit executor, a local task set or previously created background
/// workers must keep those resources running until the mutation settles.
/// The driver orders mutations through completion of the returned future,
/// so a provider must await any work that can still change the key.
#[async_trait]
pub trait KeyValueStore: Send + Sync + 'static {
    type Error: fmt::Display + Send + Sync + 'static;

    async fn has_item(&self, key: &str) -> std::result::Result<bool, Self::Error>;

    async fn get_item_raw(&self, key: &str) -> std::result::Result<Option<Vec<u8>>, Self::Error>;

    async fn set_item_raw(&self, key: &str, value: Vec<u8>)
    -> std::result::Result<(), Self::Error>;

    /// Remove a value and any metadata associated with the same key.
    ///
    /// The upstream unstorage driver uses `removeItem(key, { removeMeta: true
    /// })` for unlink and rename-source cleanup, so a recreated key must not
    /// inherit the removed file's native metadata.
    async fn remove_item(&self, key: &str) -> std::result::Result<(), Self::Error>;

    async fn get_keys(&self, prefix: &str) -> std::result::Result<Vec<String>, Self::Error>;

    /// Return a provider-bounded key listing when the backend can enforce one
    /// before materializing the result. `None` means the provider has no safe
    /// bounded-listing operation and callers must fail closed. A `Some` list
    /// may contain at most `max_keys + 1` keys; a result longer than
    /// `max_keys` is treated as an overflow signal by the filesystem adapter.
    async fn get_keys_bounded(
        &self,
        _prefix: &str,
        _max_keys: usize,
    ) -> std::result::Result<Option<Vec<String>>, Self::Error> {
        Ok(None)
    }

    /// Return backend-native metadata without reading the value when possible.
    async fn get_meta(&self, _key: &str) -> std::result::Result<KeyValueMetadata, Self::Error> {
        Ok(KeyValueMetadata::default())
    }
}

/// Options for the unstorage-compatible adapter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnstorageOptions {
    /// Owner used when the backend does not supply an overlay value.
    pub uid: u32,
    pub gid: u32,
    /// Permission bits reported for files without an explicit `chmod`.
    pub file_mode: u32,
    /// Permission bits reported for directories without an explicit `chmod`.
    pub dir_mode: u32,
    /// Reject every operation that could mutate the store with `EROFS`.
    pub read_only: bool,
}

impl Default for UnstorageOptions {
    fn default() -> Self {
        Self {
            uid: process_uid(),
            gid: process_gid(),
            file_mode: 0o644,
            dir_mode: 0o755,
            read_only: false,
        }
    }
}

/// What `chmod`, `chown`, `utimes` and writes have set on a path.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Overlay {
    mode: Option<u32>,
    uid: Option<u32>,
    gid: Option<u32>,
    atime_ms: Option<i64>,
    mtime_ms: Option<i64>,
    ctime_ms: Option<i64>,
}

/// One path's entry in the attribute table. The entry is shared: a write
/// replaces its overlay in place, so the table itself changes only when a
/// path is added, removed or renamed.
struct PathAttributes {
    ino: u64,
    overlay: ArcSwap<Overlay>,
    /// Set once the entry has left the table (unlink, rmdir, a rename over
    /// it). An open file that remembers the entry looks its path up again.
    removed: AtomicBool,
}

impl PathAttributes {
    fn new(ino: u64, overlay: Overlay) -> Arc<Self> {
        Arc::new(Self {
            ino,
            overlay: ArcSwap::from_pointee(overlay),
            removed: AtomicBool::new(false),
        })
    }

    /// Applies `update` to the overlay as one step: a reader sees all of it
    /// or none of it, and two updates never mix their fields. An update
    /// that changes nothing (a write in the millisecond of the last one)
    /// stores nothing and allocates nothing.
    fn update(&self, update: &impl Fn(&mut Overlay)) {
        let mut current = self.overlay.load();
        loop {
            let mut next = **current;
            update(&mut next);
            if next == **current {
                return;
            }
            let previous = self.overlay.compare_and_swap(&current, Arc::new(next));
            if Arc::ptr_eq(&previous, &current) {
                return;
            }
            current = previous;
        }
    }

    fn snapshot(&self) -> Attributes {
        Attributes {
            ino: self.ino,
            overlay: **self.overlay.load(),
        }
    }
}

/// A path's attributes at one moment.
#[derive(Debug, Clone, Copy)]
struct Attributes {
    ino: u64,
    overlay: Overlay,
}

impl std::ops::Deref for Attributes {
    type Target = Overlay;
    fn deref(&self) -> &Overlay {
        &self.overlay
    }
}

struct OpenFile {
    path: String,
    data: Vec<u8>,
    refs: u64,
    dirty: bool,
    /// An unlinked/replaced file remains readable but must never reappear.
    orphan: bool,
    /// Set, under this entry's lock, by the last close as it takes the
    /// entry out of the open-file table. An open that picked the entry up
    /// from the table just before must not use it: the next open would build
    /// a second buffer for the same file and one of their saves would be
    /// lost. It looks the path up again instead.
    detached: bool,
    /// The attribute entry of `path`, remembered so a write stamps it
    /// without a lookup. It is the table's entry for `path` for as long as
    /// it is not marked removed: a rename moves the entry with the path and
    /// clears this, and an orphan never uses it.
    attributes: Option<Arc<PathAttributes>>,
}

/// An open file's buffer, with the turn its saves take.
struct OpenEntry {
    file: ParkCell<OpenFile>,
    /// Held from a save's snapshot of the buffer until the store has
    /// answered, so two saves of one file reach the store in the order of
    /// their snapshots: an older save cannot land on top of a newer one.
    saving: TurnGate,
}

impl OpenEntry {
    fn new(path: &str, data: Vec<u8>) -> Arc<Self> {
        Arc::new(Self {
            file: ParkCell::new(OpenFile {
                path: path.to_owned(),
                data,
                refs: 1,
                dirty: false,
                orphan: false,
                detached: false,
                attributes: None,
            }),
            saving: TurnGate::new(),
        })
    }
}

impl std::ops::Deref for OpenEntry {
    type Target = ParkCell<OpenFile>;
    fn deref(&self) -> &Self::Target {
        &self.file
    }
}

/// The save turn or an interrupted callback owns this snapshot. Restore
/// its dirty bit only on failure. A newer write sets its own dirty bit,
/// which a successful acknowledgement must never clear.
struct PendingSave(Option<Arc<OpenEntry>>);

impl Drop for PendingSave {
    fn drop(&mut self) {
        // Keep the current buffer available to a later sync or last
        // close even if the interrupted store call ultimately fails.
        if let Some(entry) = &self.0
            && let Ok(mut file) = entry.lock()
        {
            file.dirty = true;
        }
    }
}

/// The attribute and empty-directory tables, as one immutable value. A
/// change builds the next value (sharing all but the touched branches with
/// the last) and publishes it with a compare-and-swap, so a rename moves a
/// path in both in one step and a reader never sees it half moved.
///
/// The attributes are found by hash. Their paths are also kept in order,
/// as the empty directories are, so everything below a directory is one
/// contiguous range: a rename visits what it moves, not every path.
#[derive(Clone, Default)]
struct Tables {
    attributes: SharedMap<Arc<str>, Arc<PathAttributes>>,
    /// The keys of `attributes`.
    attribute_paths: OrdSet<Arc<str>>,
    empty_directories: OrdSet<Arc<str>>,
}

const OPEN_BUCKETS: usize = 1024;

type OpenSlot = (Arc<str>, Arc<OpenEntry>);

/// One bucket's files, with how many have ever been taken out of it.
#[derive(Default)]
struct OpenBucket {
    /// An open that found no buffer for its path reads the store and then
    /// puts its own buffer in. The store may only be trusted if no buffer
    /// for the path came and went in between, saving newer contents after
    /// the read: this count is how the open knows. It never goes back, so
    /// a bucket that is empty again is still not the bucket it was.
    removals: u64,
    slots: Vec<OpenSlot>,
}

/// What became of an attempt to put a new buffer in the table.
enum Inserted {
    Done,
    /// The path has an open buffer already.
    Existing(Arc<OpenEntry>),
    /// A buffer left the bucket since the caller looked: what the caller
    /// read from the store may be older than what that buffer saved.
    Stale,
}

type StoreWrite = Pin<Box<dyn Future<Output = Result<()>> + Send>>;

// Reserve a slot before dispatch so even simultaneous cancellations have
// room to keep their callbacks. Excess callers wait before touching the
// provider. A cancelled rename-source removal occupies two names, one slot.
const MAX_STORE_WRITES: usize = 1024;

struct Interrupted {
    any: AtomicBool,
    slots: Arc<Semaphore>,
    writes: ParkCell<BTreeMap<Arc<str>, Arc<Deferred>>>,
}

/// A provider may finish independently of its caller (e.g. a JS Promise).
/// Keep both the exact callback and its success continuation until settled.
/// A runtime can shut down while the filesystem is still in use.
struct Deferred {
    owner: Weak<Interrupted>,
    path: Arc<str>,
    destination: Option<Arc<str>>,
    write: TurnLock<Option<StoreWrite>>,
    draining: Arc<DrainGate>,
    worker: OnceLock<AbortHandle>,
}

impl Deferred {
    fn names(&self) -> impl Iterator<Item = &Arc<str>> {
        std::iter::once(&self.path).chain(&self.destination)
    }

    async fn wait(self: &Arc<Self>) {
        // Waiters share this barrier. A parked waiter must never own the
        // callback or prevent another waiter from observing completion.
        let _finished = self.draining.read().await;
        if self.worker.get().is_none() {
            // Worker creation failed. Keep the callback in its slot even
            // if a foreground waiter is also cancelled.
            self.complete().await;
        }
    }

    async fn complete(self: &Arc<Self>) {
        let mut write = self.write.lock().await;
        if let Some(operation) = write.as_mut() {
            // A returned error has no caller left. The operation itself
            // applies the namespace change only on provider success.
            let _ = operation.await;
            *write = None;
            if let Some(owner) = self.owner.upgrade() {
                let mut writes = owner.writes.lock_recovered();
                for name in self.names() {
                    if writes.get(name).is_some_and(|job| Arc::ptr_eq(job, self)) {
                        writes.remove(name);
                    }
                }
                owner.any.store(!writes.is_empty(), Ordering::Release);
            }
        }
    }
}

struct InFlight<'a> {
    owner: &'a Arc<Interrupted>,
    path: &'a str,
    destination: Option<Arc<str>>,
    write: Option<StoreWrite>,
}

impl InFlight<'_> {
    async fn finish(mut self) -> Result<()> {
        let result = self.write.as_mut().expect("pending store mutation").await;
        self.write = None;
        result
    }
}

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        let Some(write) = self.write.take() else {
            return;
        };
        let pending = Arc::new(Deferred {
            owner: Arc::downgrade(self.owner),
            path: Arc::from(self.path),
            destination: self.destination.take(),
            write: TurnLock::new(Some(write)),
            draining: Arc::new(DrainGate::default()),
            worker: OnceLock::new(),
        });
        let draining = pending
            .draining
            .try_write_owned()
            .expect("unpublished callback");
        {
            // The original publication or saving turn is still held.
            let mut writes = self.owner.writes.lock_recovered();
            for name in pending.names() {
                writes.insert(Arc::clone(name), Arc::clone(&pending));
            }
            self.owner.any.store(true, Ordering::Release);
        }
        // The caller's runtime may stay alive without ever being polled
        // again. Drive this exact mutation independently so that unrelated
        // operations can recover any shared permit held by the provider.
        if let Some(runtime) = completion_runtime() {
            let operation = Arc::clone(&pending);
            let task = runtime.spawn(async move {
                let _draining = draining;
                operation.complete().await;
            });
            let _ = pending.worker.set(task.abort_handle());
        }
    }
}

/// Keep the caller's task and waker. Only switch the default Tokio context
/// for the duration of each provider poll. A child spawned before cancellation
/// cannot be moved later by transferring the future that waits for it.
async fn poll_mutation<F: Future>(operation: F) -> F::Output {
    let runtime = completion_runtime();
    let mut operation = std::pin::pin!(operation);
    std::future::poll_fn(|cx| {
        let _entered = runtime.map(|runtime| runtime.enter());
        operation.as_mut().poll(cx)
    })
    .await
}

/// One lazy worker for all drivers, shared by provider work from its first
/// poll and by the completion tasks for cancelled calls.
fn completion_runtime() -> Option<&'static tokio::runtime::Runtime> {
    static RUNTIME: OnceLock<Option<tokio::runtime::Runtime>> = OnceLock::new();
    RUNTIME
        .get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .thread_name("kv-cancel")
                .enable_all()
                .build()
                .ok()
        })
        .as_ref()
}

impl Drop for Interrupted {
    fn drop(&mut self) {
        // Workers hold weak references to the driver and this table. On
        // teardown a never-resolving callback must not keep its provider.
        let writes = std::mem::take(&mut *self.writes.lock_recovered());
        for pending in writes.into_values() {
            if let Some(worker) = pending.worker.get() {
                worker.abort();
            }
        }
    }
}

impl Interrupted {
    fn new() -> Self {
        Self {
            any: AtomicBool::new(false),
            slots: Arc::new(Semaphore::new(MAX_STORE_WRITES)),
            writes: ParkCell::default(),
        }
    }

    async fn settle(&self, path: &str) {
        if self.any.load(Ordering::Acquire) {
            let pending = self.writes.lock_recovered().get(path).cloned();
            if let Some(pending) = pending {
                pending.wait().await;
            }
        }
    }

    fn overlapping(&self, path: &str) -> Vec<Arc<Deferred>> {
        // The root has no backing value and cannot be moved or removed.
        let Some((low, high)) = below(path) else {
            return Vec::new();
        };
        let writes = self.writes.lock_recovered();
        let mut pending = Vec::new();
        for (end, _) in path.match_indices('/').skip(1) {
            if let Some(job) = writes.get(&path[..end]) {
                pending.push(Arc::clone(job));
            }
        }
        if let Some(job) = writes.get(path) {
            pending.push(Arc::clone(job));
        }
        let bounds = (
            Bound::Included(low.as_str()),
            Bound::Excluded(high.as_str()),
        );
        pending.extend(
            writes
                .range::<str, _>(bounds)
                .map(|(_, job)| Arc::clone(job)),
        );
        pending
    }
}

#[derive(Default)]
struct Publication<'a> {
    shared: Vec<DrainShared<'a>>,
    exclusive: Vec<DrainExclusive<'a>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Access {
    Metadata,
    Entry,
    RecursiveMkdir,
}

/// The open files by path: a fixed array of buckets, each an immutable
/// list replaced whole by a compare-and-swap. Allocate the publication
/// gates lazily so a small filesystem need not pay for 1024 reader lists.
struct OpenTable {
    interrupted: Arc<Interrupted>,
    hasher: RandomState,
    buckets: Box<[ArcSwapOption<OpenBucket>]>,
    gates: Box<[OnceLock<Box<DrainGate>>]>,
}

impl OpenTable {
    fn new() -> Self {
        Self {
            interrupted: Arc::new(Interrupted::new()),
            hasher: RandomState::new(),
            gates: (0..OPEN_BUCKETS).map(|_| OnceLock::new()).collect(),
            buckets: (0..OPEN_BUCKETS).map(|_| ArcSwapOption::empty()).collect(),
        }
    }

    /// Protect a name and its place in the tree, from lookup through
    /// publication. Siblings share their ancestors. Moving a directory
    /// excludes publication anywhere below it, including names not yet
    /// in the store when we check that the destination is empty.
    async fn publish(&self, paths: &[&str], access: Access) -> Publication<'_> {
        let mut buckets = Vec::new();
        for path in paths {
            // Hash each component once, including its leading slash. The
            // same prefix produces the same gate as a standalone name.
            let mut hasher = self.hasher.build_hasher();
            let mut start = 0;
            for end in path
                .match_indices('/')
                .skip(1)
                .map(|(end, _)| end)
                .chain([path.len()])
            {
                hasher.write(&path.as_bytes()[start..end]);
                let index = (hasher.finish() % OPEN_BUCKETS as u64) as usize;
                let exclusive = access == Access::RecursiveMkdir
                    || (end == path.len() && access == Access::Entry);
                buckets.push((index, exclusive));
                start = end;
            }
        }
        // Take each bucket once, exclusively if any use requires it.
        // All paths use this order, then take any per-entry save turns.
        buckets.sort_unstable_by_key(|&(index, exclusive)| (index, !exclusive));
        buckets.dedup_by_key(|(index, _)| *index);
        let mut held = Publication::default();
        for (index, exclusive) in buckets {
            let gate = self.gates[index].get_or_init(Box::default);
            if exclusive {
                held.exclusive.push(gate.write().await);
            } else {
                held.shared.push(gate.read().await);
            }
        }
        // A pending create may be invisible to listings. A pending
        // deletion may still need to orphan or move an open entry. Wait
        // for both the provider and the local commit before any lookup.
        if self.interrupted.any.load(Ordering::Acquire) {
            for path in paths {
                for pending in self.interrupted.overlapping(path) {
                    pending.wait().await;
                }
            }
        }
        held
    }

    fn bucket(&self, path: &str) -> &ArcSwapOption<OpenBucket> {
        &self.buckets[(self.hasher.hash_one(path) % OPEN_BUCKETS as u64) as usize]
    }

    /// The file open under `path`, and the bucket's removal count as of
    /// the same moment.
    fn find(&self, path: &str) -> (Option<Arc<OpenEntry>>, u64) {
        let bucket = self.bucket(path).load();
        let Some(bucket) = bucket.as_ref() else {
            return (None, 0);
        };
        let entry = bucket
            .slots
            .iter()
            .find(|(held, _)| &**held == path)
            .map(|(_, entry)| Arc::clone(entry));
        (entry, bucket.removals)
    }

    fn get(&self, path: &str) -> Option<Arc<OpenEntry>> {
        self.find(path).0
    }

    fn contains(&self, path: &str) -> bool {
        let bucket = self.bucket(path).load();
        bucket
            .as_ref()
            .is_some_and(|bucket| bucket.slots.iter().any(|(held, _)| &**held == path))
    }

    /// Replaces the bucket of `path` with what `decide` makes of it, or
    /// leaves it when `decide` says `Err`. `decide` runs again whenever
    /// another change to the bucket was published first, so it must only
    /// compute.
    fn change<R>(
        &self,
        path: &str,
        decide: impl Fn(&OpenBucket) -> std::result::Result<(OpenBucket, R), R>,
    ) -> R {
        let empty = OpenBucket::default();
        let bucket = self.bucket(path);
        let mut current = bucket.load();
        loop {
            let (next, result) = match decide(current.as_deref().unwrap_or(&empty)) {
                Ok(change) => change,
                Err(result) => return result,
            };
            let previous = bucket.compare_and_swap(&current, Some(Arc::new(next)));
            let published = match (&*previous, &*current) {
                (None, None) => true,
                (Some(previous), Some(current)) => Arc::ptr_eq(previous, current),
                _ => false,
            };
            if published {
                return result;
            }
            current = previous;
        }
    }

    /// Puts `entry` under `path`, unless a file is already open there or a
    /// buffer has left the bucket since the caller saw `removals`.
    fn insert_if_absent(&self, path: &str, entry: &Arc<OpenEntry>, removals: u64) -> Inserted {
        let slot: OpenSlot = (Arc::from(path), Arc::clone(entry));
        self.change(path, |bucket| {
            if let Some((_, existing)) = bucket.slots.iter().find(|(held, _)| &**held == path) {
                return Err(Inserted::Existing(Arc::clone(existing)));
            }
            if bucket.removals != removals {
                return Err(Inserted::Stale);
            }
            let mut slots = Vec::with_capacity(bucket.slots.len() + 1);
            slots.extend_from_slice(&bucket.slots);
            slots.push(slot.clone());
            Ok((OpenBucket { removals, slots }, Inserted::Done))
        })
    }

    /// Puts `entry` under `path`, in place of whatever was open there.
    fn insert(&self, path: &str, entry: &Arc<OpenEntry>) {
        let slot: OpenSlot = (Arc::from(path), Arc::clone(entry));
        self.change(path, |bucket| {
            let mut slots = Vec::with_capacity(bucket.slots.len() + 1);
            slots.extend(
                bucket
                    .slots
                    .iter()
                    .filter(|(held, _)| &**held != path)
                    .cloned(),
            );
            let replaced = (slots.len() != bucket.slots.len()) as u64;
            slots.push(slot.clone());
            let removals = bucket.removals.wrapping_add(replaced);
            Ok((OpenBucket { removals, slots }, ()))
        });
    }

    /// The bucket without the slots `leaving` picks.
    fn without(bucket: &OpenBucket, leaving: impl Fn(&OpenSlot) -> bool) -> OpenBucket {
        OpenBucket {
            removals: bucket.removals.wrapping_add(1),
            slots: bucket
                .slots
                .iter()
                .filter(|slot| !leaving(slot))
                .cloned()
                .collect(),
        }
    }

    /// Takes out whatever is open under `path`.
    fn remove(&self, path: &str) -> Option<Arc<OpenEntry>> {
        self.change(path, |bucket| {
            // Invalidate pending reads even if no buffer was installed.
            let removed = bucket
                .slots
                .iter()
                .find(|(held, _)| &**held == path)
                .map(|(_, entry)| Arc::clone(entry));
            let next = Self::without(bucket, |(held, _)| &**held == path);
            Ok((next, removed))
        })
    }

    /// Whether the table held `entry` under `path` and no longer does.
    fn remove_entry(&self, path: &str, entry: &Arc<OpenEntry>) -> bool {
        self.change(path, |bucket| {
            let held = |(held, current): &OpenSlot| &**held == path && Arc::ptr_eq(current, entry);
            if !bucket.slots.iter().any(held) {
                return Err(false);
            }
            Ok((Self::without(bucket, held), true))
        })
    }
}

/// What one attempt at a change decided, given the tables it looked at.
enum Step<R> {
    /// Nothing to publish.
    Keep(R),
    /// Publish these tables; decide again if another change got in first.
    Swap(Tables, R),
}

/// The bounds of the paths strictly below `parent`: those starting with
/// `parent/`. `None` for the root, which everything else is below.
fn below(parent: &str) -> Option<(String, String)> {
    // '0' is the byte after '/', so this is every string with that prefix.
    (parent != "/").then(|| (format!("{parent}/"), format!("{parent}0")))
}

/// The members of `set` at `from` or below it.
fn members_inside(set: &OrdSet<Arc<str>>, from: &str) -> Vec<Arc<str>> {
    let mut inside = Vec::new();
    inside.extend(lookup(set, from).cloned());
    inside.extend(members_below(set, from));
    inside
}

/// The member of `set` equal to `path`.
fn lookup<'a>(set: &'a OrdSet<Arc<str>>, path: &str) -> Option<&'a Arc<str>> {
    let bounds = (Bound::Included(path), Bound::Included(path));
    set.range::<_, str>(bounds).next()
}

/// The members of `set` strictly below `parent`.
fn members_below(set: &OrdSet<Arc<str>>, parent: &str) -> Vec<Arc<str>> {
    let Some((low, high)) = below(parent) else {
        return set.iter().filter(|path| &***path != "/").cloned().collect();
    };
    let bounds = (
        Bound::Included(low.as_str()),
        Bound::Excluded(high.as_str()),
    );
    set.range::<_, str>(bounds).cloned().collect()
}

/// The local effect of a successful provider mutation. The two stages
/// of rename can complete separately, including after cancellation.
enum Commit {
    Create(u32),
    Save(PendingSave),
    Replace,
    Unlink,
    Move(Arc<str>, PendingSave),
}

struct Inner<S> {
    store: Arc<S>,
    options: UnstorageOptions,
    created_ms: i64,
    next_ino: AtomicU64,
    next_fd: AtomicU64,
    tables: ArcSwap<Tables>,
    open_files: OpenTable,
}

/// A cloneable generic key-value filesystem driver.
pub struct KeyValueFs<S> {
    inner: Arc<Inner<S>>,
}

/// Alias matching the upstream driver name in Rust APIs.
pub type UnstorageFs<S> = KeyValueFs<S>;

#[cfg(unix)]
fn process_uid() -> u32 {
    // SAFETY: getuid has no preconditions and returns a value by copy.
    unsafe { libc::getuid() }
}

#[cfg(not(unix))]
fn process_uid() -> u32 {
    0
}

#[cfg(unix)]
fn process_gid() -> u32 {
    // SAFETY: getgid has no preconditions and returns a value by copy.
    unsafe { libc::getgid() }
}

#[cfg(not(unix))]
fn process_gid() -> u32 {
    0
}

/// Construct an unstorage-compatible filesystem driver over `store`.
pub fn create_unstorage_driver<S>(store: S, options: UnstorageOptions) -> KeyValueFs<S>
where
    S: KeyValueStore,
{
    KeyValueFs {
        inner: Arc::new(Inner {
            store: Arc::new(store),
            options,
            created_ms: now_ms(),
            next_ino: AtomicU64::new(1),
            next_fd: AtomicU64::new(3),
            tables: ArcSwap::from_pointee(Tables::default()),
            open_files: OpenTable::new(),
        }),
    }
}

impl<S> Clone for KeyValueFs<S> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

#[derive(Default)]
struct Scope {
    items: HashMap<String, bool>,
    keys: HashMap<String, Vec<String>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    File,
    Directory,
    Missing,
}

struct KvFileHandle<S> {
    inner: Arc<Inner<S>>,
    entry: Arc<OpenEntry>,
    flags: OpenFlags,
    fd: u64,
    closed: AtomicBool,
    close_complete: AtomicBool,
    // Only read and written while `entry` is held, which orders this handle's
    // reads and writes, so a load and a later store are one step.
    position: AtomicU64,
}

struct KvDirectoryHandle<S> {
    inner: Arc<Inner<S>>,
    path: String,
    fd: u64,
}

fn representable_segment(segment: &str) -> bool {
    !matches!(segment, "" | "." | "..")
        && !segment.contains(KEY_SEPARATOR)
        && !segment.contains(['/', '?'])
        && !segment.ends_with('$')
}

fn key_of(path: &str, syscall: &str) -> Result<String> {
    let normalized = normalize_path(path);
    let segments = split_path(&normalized);
    for segment in &segments {
        if !representable_segment(segment) {
            return Err(FsError::new(ErrorCode::Einval)
                .with_syscall(syscall)
                .with_path(normalized)
                .with_message(format!(
                    "Name is not representable as an unstorage key: '{segment}'"
                )));
        }
    }
    Ok(segments.join(KEY_SEPARATOR))
}

fn path_of(key: &str) -> String {
    let path = format!("/{}/", key.replace(KEY_SEPARATOR, "/"));
    normalize_path(path.trim_end_matches('/'))
}

fn prefix_of(key: &str) -> String {
    if key.is_empty() {
        String::new()
    } else {
        format!("{key}{KEY_SEPARATOR}")
    }
}

fn representable_key(key: &str) -> bool {
    // Only the root has an empty key. Check other keys without allocating
    // a path and converting it back to the same key for every listing.
    key.is_empty() || key.split(KEY_SEPARATOR).all(representable_segment)
}

fn directory_entries(
    parent_path: &str,
    prefix: &str,
    keys: &[String],
    empty_directories: &[Arc<str>],
    max_entries: usize,
) -> Result<Vec<DirEntry>> {
    let children = keys.iter().filter_map(|key| {
        let relative = key.strip_prefix(prefix)?;
        if relative.is_empty() {
            return None;
        }
        Some(match relative.split_once(KEY_SEPARATOR) {
            Some((name, _)) => (name, FileType::Directory),
            None => (relative, FileType::File),
        })
    });
    // Stored paths are canonical. For a root child the part before '/' is empty.
    let parent = parent_path.trim_end_matches('/');
    let local = empty_directories.iter().filter_map(|path| {
        let (dir, name) = path.rsplit_once('/')?;
        (dir == parent).then_some((name, FileType::Directory))
    });

    // Keep the provider's first-seen order. A direct key always shadows
    // the directory implied by its descendants, even if it arrives later.
    let mut entries: Vec<(&str, FileType)> = Vec::new();
    let mut positions: HashMap<&str, usize> = HashMap::new();
    for (name, file_type) in children.chain(local) {
        match positions.entry(name) {
            Entry::Occupied(position) => {
                if file_type == FileType::File {
                    entries[*position.get()].1 = file_type;
                }
            }
            Entry::Vacant(position) => {
                if entries.len() == max_entries {
                    return Err(FsError::new(ErrorCode::Eoverflow)
                        .with_syscall("scandir")
                        .with_path(parent_path)
                        .with_message("directory exceeds the configured entry limit"));
                }
                position.insert(entries.len());
                entries.push((name, file_type));
            }
        }
    }

    // Free the index before allocating the full directory records.
    drop(positions);
    Ok(entries
        .into_iter()
        .map(|(name, file_type)| DirEntry {
            name: name.to_owned(),
            parent_path: parent_path.to_owned(),
            file_type,
        })
        .collect())
}

fn resize_bytes(data: &mut Vec<u8>, length: u64, syscall: &str) -> Result<()> {
    let length = usize::try_from(length)
        .map_err(|_| FsError::new(ErrorCode::Efbig).with_syscall(syscall))?;
    if length > data.len() {
        data.try_reserve(length - data.len())
            .map_err(|_| FsError::new(ErrorCode::Efbig).with_syscall(syscall))?;
    }
    data.resize(length, 0);
    Ok(())
}

impl<S> Inner<S>
where
    S: KeyValueStore,
{
    /// Changes the tables: `decide` looks at the current ones and says
    /// what to publish. It runs again whenever another change was published
    /// first, so it must only compute: ids are allocated and entries built
    /// before the call.
    fn change<R>(&self, decide: impl Fn(&Tables) -> Step<R>) -> R {
        let mut current = self.tables.load_full();
        loop {
            match decide(&current) {
                Step::Keep(result) => return result,
                Step::Swap(next, result) => {
                    let previous = self.tables.compare_and_swap(&current, Arc::new(next));
                    if Arc::ptr_eq(&previous, &current) {
                        return result;
                    }
                    current = arc_swap::Guard::into_inner(previous);
                }
            }
        }
    }

    fn allocate(counter: &AtomicU64, syscall: &str) -> Result<u64> {
        counter
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |next| {
                next.checked_add(1)
            })
            .map_err(|_| FsError::new(ErrorCode::Eoverflow).with_syscall(syscall))
    }

    fn store_error<E: fmt::Display>(&self, error: E, syscall: &str, path: &str) -> FsError {
        backend_error(error)
            .with_syscall(syscall)
            .with_path(normalize_path(path))
    }

    /// The attribute entry of `path`, which is `candidate` unless the path
    /// already had one. The flag says whether `candidate` went in.
    fn attributes_or_insert(
        &self,
        path: &str,
        candidate: Arc<PathAttributes>,
    ) -> (Arc<PathAttributes>, bool) {
        let key: Arc<str> = Arc::from(path);
        self.change(|tables| match tables.attributes.get(path) {
            Some(existing) => Step::Keep((Arc::clone(existing), false)),
            None => {
                let mut next = tables.clone();
                next.attributes
                    .insert(Arc::clone(&key), Arc::clone(&candidate));
                next.attribute_paths.insert(Arc::clone(&key));
                Step::Swap(next, (Arc::clone(&candidate), true))
            }
        })
    }

    fn attributes_of(&self, path: &str) -> Result<Attributes> {
        if let Some(attributes) = self.tables.load().attributes.get(path) {
            return Ok(attributes.snapshot());
        }
        // Allocated before the insert is attempted: an attempt that loses
        // to another caller's entry leaves a gap in the numbering.
        let ino = Self::allocate(&self.next_ino, "stat")?;
        let candidate = PathAttributes::new(ino, Overlay::default());
        Ok(self.attributes_or_insert(path, candidate).0.snapshot())
    }

    fn update_attributes<F>(&self, path: &str, syscall: &str, update: F) -> Result<()>
    where
        F: Fn(&mut Overlay),
    {
        self.updated_attributes(path, syscall, update).map(drop)
    }

    /// Applies `update` to the attributes of `path` and returns its entry.
    fn updated_attributes<F>(
        &self,
        path: &str,
        syscall: &str,
        update: F,
    ) -> Result<Arc<PathAttributes>>
    where
        F: Fn(&mut Overlay),
    {
        if let Some(attributes) = self.tables.load().attributes.get(path) {
            attributes.update(&update);
            return Ok(Arc::clone(attributes));
        }
        // A new entry goes in with the update already applied, so no reader
        // sees the path numbered but not yet updated.
        let ino = Self::allocate(&self.next_ino, syscall)?;
        let mut overlay = Overlay::default();
        update(&mut overlay);
        let (attributes, inserted) =
            self.attributes_or_insert(path, PathAttributes::new(ino, overlay));
        if !inserted {
            attributes.update(&update);
        }
        Ok(attributes)
    }

    fn remove_attributes(&self, path: &str) {
        let removed = self.change(|tables| {
            let Some(removed) = tables.attributes.get(path) else {
                return Step::Keep(None);
            };
            let removed = Arc::clone(removed);
            let mut next = tables.clone();
            next.attributes.remove(path);
            next.attribute_paths.remove(path);
            Step::Swap(next, Some(removed))
        });
        if let Some(removed) = removed {
            removed.removed.store(true, Ordering::SeqCst);
        }
    }

    fn set_empty_directory(&self, path: &str, present: bool) {
        let key: Arc<str> = Arc::from(path);
        self.change(|tables| {
            if tables.empty_directories.contains(path) == present {
                return Step::Keep(());
            }
            let mut next = tables.clone();
            if present {
                next.empty_directories.insert(Arc::clone(&key));
            } else {
                next.empty_directories.remove(path);
            }
            Step::Swap(next, ())
        });
    }

    fn has_empty_directory(&self, path: &str) -> bool {
        self.tables.load().empty_directories.contains(path)
    }

    fn has_open_file(&self, path: &str) -> bool {
        self.open_files.contains(path)
    }

    fn open_file(&self, path: &str) -> Option<Arc<OpenEntry>> {
        self.open_files.get(path)
    }

    fn allocate_fd(&self) -> Result<u64> {
        Self::allocate(&self.next_fd, "open")
    }

    /// Counts one more handle on an entry found in the open-file table.
    /// `false` means the last close took the entry out of the table in the
    /// meantime, and the caller must look the path up again.
    fn join_open_file(&self, entry: &Arc<OpenEntry>, syscall: &str) -> Result<bool> {
        let mut file = entry
            .lock()
            .map_err(|_| FsError::new(ErrorCode::Eio).with_syscall(syscall))?;
        if file.detached {
            return Ok(false);
        }
        file.refs += 1;
        Ok(true)
    }

    fn mark_orphan(&self, path: &str) -> Result<()> {
        if let Some(entry) = self.open_files.remove(path) {
            entry
                .lock()
                .map_err(|_| FsError::new(ErrorCode::Eio))?
                .orphan = true;
        }
        Ok(())
    }

    fn remove_closed(&self, entry: &Arc<OpenEntry>) -> Result<()> {
        // The save turn or its deferred completion ensures a clean buffer
        // here is one the store already holds. The count is read, the entry
        // leaves the table and it is marked detached all under the entry's
        // lock, which an open must take to count itself: it either is
        // counted before this looks, and the entry stays, or finds the
        // mark. The table has no lock of its own: leaving it is a
        // compare-and-swap that waits for nobody, and a table that no
        // longer holds this entry under this path (unlinked, replaced) is
        // left as it is.
        let mut file = entry.lock().map_err(|_| FsError::new(ErrorCode::Eio))?;
        if file.refs == 0
            && (!file.dirty || file.orphan)
            && self.open_files.remove_entry(&file.path, entry)
        {
            file.detached = true;
        }
        Ok(())
    }

    fn move_paths(&self, from: &str, to: &str) -> Result<()> {
        // One published value moves the path in both tables. The attribute
        // entries themselves move, so an update in flight on a moved path
        // lands on the entry under its new name.
        let replaced = self.change(|tables| {
            let attributes = members_inside(&tables.attribute_paths, from);
            let directories = members_inside(&tables.empty_directories, from);
            if attributes.is_empty() && directories.is_empty() {
                return Step::Keep(Vec::new());
            }
            let mut next = tables.clone();
            let mut moved = Vec::with_capacity(attributes.len());
            for path in &attributes {
                next.attribute_paths.remove(path);
                moved.extend(next.attributes.remove(path).map(|value| (path, value)));
            }
            let mut replaced = Vec::new();
            for (path, value) in moved {
                let destination: Arc<str> = Arc::from(remap_path(from, to, path));
                next.attribute_paths.insert(Arc::clone(&destination));
                replaced.extend(next.attributes.insert(destination, value));
            }
            for path in &directories {
                next.empty_directories.remove(path);
            }
            for path in directories {
                next.empty_directories
                    .insert(Arc::from(remap_path(from, to, &path)));
            }
            Step::Swap(next, replaced)
        });
        for replaced in replaced {
            replaced.removed.store(true, Ordering::SeqCst);
        }
        Ok(())
    }

    async fn has_key(
        &self,
        key: &str,
        scope: &mut Scope,
        syscall: &str,
        path: &str,
    ) -> Result<bool> {
        if let Some(value) = scope.items.get(key) {
            return Ok(*value);
        }
        let value = self
            .store
            .has_item(key)
            .await
            .map_err(|error| self.store_error(error, syscall, path))?;
        scope.items.insert(key.to_owned(), value);
        Ok(value)
    }

    async fn keys_under<'a>(
        &self,
        key: &str,
        scope: &'a mut Scope,
        syscall: &str,
        path: &str,
    ) -> Result<&'a [String]> {
        Ok(match scope.keys.entry(key.to_owned()) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let prefix = prefix_of(key);
                let keys = self
                    .store
                    .get_keys(key)
                    .await
                    .map_err(|error| self.store_error(error, syscall, path))?
                    .into_iter()
                    .filter(|key| key.starts_with(&prefix) && representable_key(key))
                    .collect();
                entry.insert(keys)
            }
        })
    }

    async fn keys_under_bounded(
        &self,
        key: &str,
        max_keys: usize,
        syscall: &str,
        path: &str,
    ) -> Result<Option<Vec<String>>> {
        let keys = self
            .store
            .get_keys_bounded(key, max_keys)
            .await
            .map_err(|error| self.store_error(error, syscall, path))?;
        let Some(keys) = keys else {
            return Ok(None);
        };
        if keys.len() > max_keys {
            return Err(FsError::new(ErrorCode::Eoverflow)
                .with_syscall(syscall)
                .with_path(path)
                .with_message("directory exceeds the configured entry limit"));
        }
        Ok(Some(
            keys.into_iter()
                .filter(|entry| representable_key(entry))
                .collect(),
        ))
    }

    async fn read_directory(
        &self,
        path: &str,
        max_entries: Option<usize>,
    ) -> Result<Vec<DirEntry>> {
        let parent_path = normalize_path(path);
        if max_entries == Some(0) {
            return Err(FsError::new(ErrorCode::Einval)
                .with_syscall("scandir")
                .with_path(&parent_path)
                .with_message("directory entry limit must be positive"));
        }
        let mut scope = Scope::default();
        match self.lookup(&parent_path, "scandir", &mut scope).await? {
            Kind::Missing => {
                return Err(FsError::new(ErrorCode::Enoent)
                    .with_syscall("scandir")
                    .with_path(&parent_path));
            }
            Kind::File => {
                return Err(FsError::new(ErrorCode::Enotdir)
                    .with_syscall("scandir")
                    .with_path(&parent_path));
            }
            Kind::Directory => {}
        }

        let base = key_of(&parent_path, "scandir")?;
        let bounded;
        let keys = if let Some(limit) = max_entries {
            bounded = self
                .keys_under_bounded(&base, limit, "scandir", &parent_path)
                .await?
                .ok_or_else(|| {
                    FsError::enotsup("scandir")
                        .with_path(&parent_path)
                        .with_message("provider does not expose bounded key enumeration")
                })?;
            bounded.as_slice()
        } else {
            self.keys_under(&base, &mut scope, "scandir", &parent_path)
                .await?
        };

        let empty_directories = members_below(&self.tables.load().empty_directories, &parent_path);
        directory_entries(
            &parent_path,
            &prefix_of(&base),
            keys,
            &empty_directories,
            max_entries.unwrap_or(usize::MAX),
        )
    }

    async fn read_value(&self, path: &str, syscall: &str) -> Result<Vec<u8>> {
        let key = key_of(path, syscall)?;
        self.store
            .get_item_raw(&key)
            .await
            .map_err(|error| self.store_error(error, syscall, path))?
            .ok_or_else(|| {
                FsError::new(ErrorCode::Enoent)
                    .with_syscall(syscall)
                    .with_path(path)
            })
    }

    /// All store mutations enter under publication or the entry's saving
    /// turn. Keep the provider and the local commit in the same future. A
    /// cancelled caller cannot drop the commit after dispatching the write.
    async fn mutate(
        self: &Arc<Self>,
        path: &str,
        data: Option<Vec<u8>>,
        commit: Commit,
    ) -> Result<()> {
        let syscall = match &commit {
            Commit::Create(_) => "open",
            Commit::Save(_) => "fsync",
            Commit::Unlink => "unlink",
            Commit::Replace | Commit::Move(..) => "rename",
        };
        let key = key_of(path, syscall)?;
        let owner = &self.open_files.interrupted;
        owner.settle(path).await;
        let slot = Arc::clone(&owner.slots)
            .acquire_owned()
            .await
            .expect("the store write limit is never closed");
        let destination = match &commit {
            Commit::Move(to, _) => Some(Arc::clone(to)),
            _ => None,
        };
        let store = Arc::clone(&self.store);
        let inner = Arc::downgrade(self);
        let name = path.to_owned();
        let write = Box::pin(async move {
            let _slot = slot;
            // Construct the provider future inside the entered context too:
            // a manual trait implementation may dispatch before returning it.
            poll_mutation(async move {
                match data {
                    Some(bytes) => store.set_item_raw(&key, bytes).await,
                    None => store.remove_item(&key).await,
                }
            })
            .await
            .map_err(backend_error)?;
            // The driver retains interrupted writes, so hold it weakly
            // across provider I/O. No suspension between success and commit.
            if let Some(inner) = inner.upgrade() {
                match commit {
                    Commit::Create(mode) => {
                        inner.update_attributes(&name, "open", |attributes| {
                            attributes.mode = Some(mode & 0o7777);
                        })?;
                        inner.touch(&name, "open")?;
                    }
                    Commit::Save(mut pending) => {
                        inner.touch(&name, "fsync")?;
                        // The caller may have abandoned its last close.
                        // Only remove the buffer if no newer write dirtied it.
                        if let Some(entry) = pending.0.take() {
                            inner.remove_closed(&entry)?;
                        }
                    }
                    Commit::Replace | Commit::Unlink => {
                        inner.mark_orphan(&name)?;
                        inner.set_empty_directory(&name, false);
                        inner.remove_attributes(&name);
                    }
                    Commit::Move(to, mut pending) => {
                        inner.finish_move(&name, &to)?;
                        pending.0 = None;
                    }
                }
            }
            Ok(())
        });
        InFlight {
            owner,
            path,
            destination,
            write: Some(write),
        }
        .finish()
        .await
        .map_err(|error| error.with_syscall(syscall).with_path(path))
    }

    async fn move_value(self: &Arc<Self>, from: &str, to: &str) -> Result<()> {
        let source_key = key_of(from, "rename")?;
        // The caller holds both names (or both directory roots) for
        // the entire rename. Never reacquire a child bucket here.
        let table = &self.open_files;
        let source = table.get(from);
        let destination = table.get(to);
        let _source_save = match &source {
            Some(entry) => Some(entry.saving.lock().await),
            None => None,
        };
        let _destination_save = match &destination {
            Some(entry) => Some(entry.saving.lock().await),
            None => None,
        };
        // An earlier save may have been cancelled while we waited for
        // its turn, after the initial namespace check.
        table.interrupted.settle(from).await;
        let mut value = self
            .store
            .get_item_raw(&source_key)
            .await
            .map_err(|error| self.store_error(error, "rename", from))?
            .ok_or_else(|| {
                FsError::new(ErrorCode::Enoent)
                    .with_syscall("rename")
                    .with_path(from)
                    .with_dest(to)
            })?;
        // A failed or cancelled last close can leave newer bytes with
        // no handle left to save them. Carry those bytes in the copy.
        // Restore the dirty bit on any failure, including source removal.
        let mut pending = PendingSave(None);
        if let Some(entry) = &source {
            let mut file = entry.lock().map_err(|_| FsError::new(ErrorCode::Eio))?;
            if file.refs == 0 && file.dirty && !file.orphan {
                value.clone_from(&file.data);
                file.dirty = false;
                pending.0 = Some(Arc::clone(entry));
            }
        }
        self.mutate(to, Some(value), Commit::Replace).await?;
        self.mutate(from, None, Commit::Move(Arc::from(to), pending))
            .await
    }

    fn finish_move(&self, from: &str, to: &str) -> Result<()> {
        // Both names remain protected until the buffer and attributes
        // have followed the bytes, including on a partial directory move.
        let table = &self.open_files;
        if let Some(entry) = table.remove(from) {
            let mut file = entry.lock().map_err(|_| FsError::new(ErrorCode::Eio))?;
            file.path = to.to_owned();
            file.attributes = None;
            if file.refs == 0 && !file.dirty {
                file.detached = true;
            } else {
                table.insert(to, &entry);
            }
        }
        // A later sibling may fail or be cancelled. Leave the attributes
        // of each completed move with its bytes even on a partial rename.
        self.move_paths(from, to)
    }

    fn touch(&self, path: &str, syscall: &str) -> Result<()> {
        let timestamp = now_ms();
        self.update_attributes(path, syscall, |attributes| {
            attributes.mtime_ms = Some(timestamp);
            attributes.ctime_ms = Some(timestamp);
        })
    }

    /// [`Self::touch`] for an open file whose lock the caller holds, in
    /// two steps so the stamp itself is made after the lock is released.
    /// This one returns the attribute entry the file remembers, which is
    /// the one a lookup of its path would find, so a write does no lookup;
    /// the caller passes it to [`stamp`] once the lock is released. When
    /// the file remembers none it is found by path, stamped here and
    /// remembered.
    fn touch_open(
        &self,
        file: &mut OpenFile,
        syscall: &str,
    ) -> Result<Option<Arc<PathAttributes>>> {
        if file.orphan {
            // The path is free for reuse. An orphan's writes must not
            // change timestamps on a replacement or recreate its overlay.
            return Ok(None);
        }
        if let Some(attributes) = &file.attributes
            && !attributes.removed.load(Ordering::SeqCst)
        {
            return Ok(Some(Arc::clone(attributes)));
        }
        let timestamp = now_ms();
        file.attributes = Some(self.updated_attributes(&file.path, syscall, |attributes| {
            attributes.mtime_ms = Some(timestamp);
            attributes.ctime_ms = Some(timestamp);
        })?);
        Ok(None)
    }
}

/// Marks the attributes [`Inner::touch_open`] returned as modified now.
fn stamp(attributes: Option<Arc<PathAttributes>>) {
    if let Some(attributes) = attributes {
        let timestamp = now_ms();
        attributes.update(&|attributes: &mut Overlay| {
            attributes.mtime_ms = Some(timestamp);
            attributes.ctime_ms = Some(timestamp);
        });
    }
}

impl<S> KvFileHandle<S>
where
    S: KeyValueStore,
{
    fn path(&self) -> Result<String> {
        Ok(self
            .entry
            .lock()
            .map_err(|_| FsError::new(ErrorCode::Eio))?
            .path
            .clone())
    }

    fn begin(&self, write: bool, syscall: &str) -> Result<String> {
        let path = self.path()?;
        if self.closed.load(Ordering::Acquire)
            || (write && !self.flags.write)
            || (!write && !self.flags.read)
        {
            return Err(FsError::new(ErrorCode::Ebadf)
                .with_syscall(syscall)
                .with_path(path));
        }
        #[cfg(test)]
        tests::after_begin();
        Ok(path)
    }

    /// Checked again once the entry's lock is held. A close marks the
    /// handle closed under that lock as it gives up its reference,
    /// so a call that holds the lock and still finds the handle open is
    /// ahead of the close, which then saves what it wrote. Without this a
    /// call could pass `begin`, lose the processor while the close ran to
    /// the end and dropped the buffer from the table, and then write into
    /// a buffer nothing will ever save.
    fn still_open(&self, syscall: &str) -> Result<()> {
        if self.closed.load(Ordering::Acquire) {
            return Err(FsError::new(ErrorCode::Ebadf).with_syscall(syscall));
        }
        Ok(())
    }

    fn ensure_open(&self, syscall: &str) -> Result<String> {
        let path = self.path()?;
        if self.closed.load(Ordering::Acquire) {
            return Err(FsError::new(ErrorCode::Ebadf)
                .with_syscall(syscall)
                .with_path(path));
        }
        Ok(path)
    }
}

#[async_trait]
impl<S> FileHandle for KvFileHandle<S>
where
    S: KeyValueStore,
{
    fn fd(&self) -> Option<u64> {
        Some(self.fd)
    }

    async fn read(&self, buffer: &mut [u8], position: Option<u64>) -> Result<usize> {
        let _path = self.begin(false, "read")?;
        let file = self
            .entry
            .lock()
            .map_err(|_| FsError::new(ErrorCode::Eio).with_syscall("read"))?;
        self.still_open("read")?;
        let current = self.position.load(Ordering::Relaxed);
        let from = position.unwrap_or(current);
        let from = usize::try_from(from).unwrap_or(usize::MAX);
        let count = if from >= file.data.len() {
            0
        } else {
            buffer.len().min(file.data.len() - from)
        };
        if count > 0 {
            buffer[..count].copy_from_slice(&file.data[from..from + count]);
        }
        if position.is_none() {
            self.position
                .store(current.saturating_add(count as u64), Ordering::Relaxed);
        }
        drop(file);
        Ok(count)
    }

    async fn write(&self, buffer: &[u8], position: Option<u64>) -> Result<usize> {
        let path = self.begin(true, "write")?;
        let mut file = self
            .entry
            .lock()
            .map_err(|_| FsError::new(ErrorCode::Eio).with_syscall("write"))?;
        self.still_open("write")?;
        let from = if self.flags.append {
            file.data.len() as u64
        } else {
            position.unwrap_or_else(|| self.position.load(Ordering::Relaxed))
        };
        let end = from.checked_add(buffer.len() as u64).ok_or_else(|| {
            FsError::new(ErrorCode::Efbig)
                .with_syscall("write")
                .with_path(&path)
        })?;
        if end > file.data.len() as u64 {
            resize_bytes(&mut file.data, end, "write")?;
        }
        if !buffer.is_empty() {
            let start = checked_position(from)?;
            file.data[start..start + buffer.len()].copy_from_slice(buffer);
        }
        if self.flags.append || position.is_none() {
            self.position.store(end, Ordering::Relaxed);
        }
        file.dirty = true;
        let attributes = self.inner.touch_open(&mut file, "write")?;
        drop(file);
        stamp(attributes);
        Ok(buffer.len())
    }

    async fn stat(&self) -> Result<Stats> {
        let path = self.ensure_open("fstat")?;
        self.inner
            .file_stats(&path, "fstat", Some(Arc::clone(&self.entry)))
            .await
    }

    async fn truncate(&self, length: u64) -> Result<()> {
        let _path = self.begin(true, "ftruncate")?;
        let attributes = {
            let mut file = self
                .entry
                .lock()
                .map_err(|_| FsError::new(ErrorCode::Eio).with_syscall("ftruncate"))?;
            self.still_open("ftruncate")?;
            resize_bytes(&mut file.data, length, "ftruncate")?;
            file.dirty = true;
            self.inner.touch_open(&mut file, "ftruncate")?
        };
        stamp(attributes);
        Ok(())
    }

    async fn sync(&self) -> Result<()> {
        self.inner.flush(&self.entry).await
    }

    async fn datasync(&self) -> Result<()> {
        self.inner.flush(&self.entry).await
    }

    async fn close(&self) -> Result<()> {
        if self.close_complete.load(Ordering::Acquire) {
            return Ok(());
        }
        // Release exactly once before suspending. A cancelled wait or
        // store write still owes the save and cleanup on the next close.
        {
            let mut file = self
                .entry
                .lock()
                .map_err(|_| FsError::new(ErrorCode::Eio).with_syscall("close"))?;
            if !self.closed.swap(true, Ordering::AcqRel) {
                file.refs = file.refs.saturating_sub(1);
            }
        }
        let _saving = self.entry.saving.lock().await;
        if self.close_complete.load(Ordering::Acquire) {
            return Ok(());
        }
        self.inner.save(&self.entry).await?;
        self.close_complete.store(true, Ordering::Release);
        Ok(())
    }
}

#[async_trait]
impl<S> FileHandle for KvDirectoryHandle<S>
where
    S: KeyValueStore,
{
    fn fd(&self) -> Option<u64> {
        Some(self.fd)
    }

    async fn read(&self, _buffer: &mut [u8], _position: Option<u64>) -> Result<usize> {
        Err(FsError::new(ErrorCode::Eisdir)
            .with_syscall("read")
            .with_path(&self.path))
    }

    async fn write(&self, _buffer: &[u8], _position: Option<u64>) -> Result<usize> {
        Err(FsError::new(ErrorCode::Eisdir)
            .with_syscall("write")
            .with_path(&self.path))
    }

    async fn stat(&self) -> Result<Stats> {
        self.inner.directory_stats(&self.path)
    }

    async fn truncate(&self, _length: u64) -> Result<()> {
        Err(FsError::new(ErrorCode::Eisdir)
            .with_syscall("ftruncate")
            .with_path(&self.path))
    }

    async fn close(&self) -> Result<()> {
        Ok(())
    }
}

#[async_trait]
impl<S> FsDriver for KeyValueFs<S>
where
    S: KeyValueStore,
{
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            handles: true,
            hardlinks: false,
            symlinks: false,
            permissions: true,
            times: true,
            truncate: true,
            atomic_rename: false,
            case_sensitive: true,
            statfs: false,
            read_only: self.inner.options.read_only,
            durable_writes: false,
            mknod: false,
        }
    }

    async fn stat(&self, path: &str) -> Result<Stats> {
        let path = normalize_path(path);
        self.inner
            .stat_of(&path, "stat", &mut Scope::default())
            .await
    }

    async fn lstat(&self, path: &str) -> Result<Stats> {
        let path = normalize_path(path);
        self.inner
            .lstat_of(&path, "lstat", &mut Scope::default())
            .await
    }

    async fn readdir(&self, path: &str) -> Result<Vec<DirEntry>> {
        self.inner.read_directory(path, None).await
    }

    async fn readdir_bounded(&self, path: &str, max_entries: usize) -> Result<Vec<DirEntry>> {
        self.inner.read_directory(path, Some(max_entries)).await
    }

    async fn open(&self, path: &str, flags: &str, mode: u32) -> Result<Arc<dyn FileHandle>> {
        let path = normalize_path(path);
        let flags = OpenFlags::parse(flags, &path)?;
        self.open_flags(&path, flags, mode).await
    }

    async fn open_flags(
        &self,
        path: &str,
        flags: OpenFlags,
        mode: u32,
    ) -> Result<Arc<dyn FileHandle>> {
        let path = normalize_path(path);
        if !flags.has_valid_truncate_access() {
            return Err(FsError::new(ErrorCode::Einval)
                .with_syscall("open")
                .with_path(&path)
                .with_message("truncate requires write access"));
        }
        if flags.write || flags.create || flags.truncate {
            self.inner.mutable("open", &path)?;
        }
        // A create must decide existence under the same gate that protects
        // rename, before writing even an empty value. Keep the gate until
        // the new buffer is visible, without recursively calling acquire.
        let table = &self.inner.open_files;
        let publication = if flags.create {
            Some(table.publish(&[&path], Access::Entry).await)
        } else {
            None
        };
        let mut scope = Scope::default();
        let kind = self.inner.lookup(&path, "open", &mut scope).await?;
        if kind == Kind::Missing {
            if !flags.create {
                return Err(FsError::new(ErrorCode::Enoent)
                    .with_syscall("open")
                    .with_path(&path));
            }
            self.inner
                .mutate(&path, Some(Vec::new()), Commit::Create(mode))
                .await?;
            let entry = OpenEntry::new(&path, Vec::new());
            table.insert(&path, &entry);
            return Ok(Arc::new(KvFileHandle {
                inner: Arc::clone(&self.inner),
                entry,
                flags,
                fd: self.inner.allocate_fd()?,
                closed: AtomicBool::new(false),
                close_complete: AtomicBool::new(false),
                position: AtomicU64::new(0),
            }));
        }
        drop(publication);
        if flags.exclusive {
            return Err(FsError::new(ErrorCode::Eexist)
                .with_syscall("open")
                .with_path(&path));
        }
        if kind == Kind::Directory {
            if flags.write {
                return Err(FsError::new(ErrorCode::Eisdir)
                    .with_syscall("open")
                    .with_path(&path));
            }
            return Ok(Arc::new(KvDirectoryHandle {
                inner: Arc::clone(&self.inner),
                path,
                fd: self.inner.allocate_fd()?,
            }));
        }

        let entry = self.inner.acquire(&path, flags.truncate, "open").await?;
        if flags.truncate {
            let attributes = {
                let mut file = entry
                    .lock()
                    .map_err(|_| FsError::new(ErrorCode::Eio).with_syscall("truncate"))?;
                resize_bytes(&mut file.data, 0, "truncate")?;
                file.dirty = true;
                self.inner.touch_open(&mut file, "truncate")?
            };
            stamp(attributes);
        }
        Ok(Arc::new(KvFileHandle {
            inner: Arc::clone(&self.inner),
            entry,
            flags,
            fd: self.inner.allocate_fd()?,
            closed: AtomicBool::new(false),
            close_complete: AtomicBool::new(false),
            position: AtomicU64::new(0),
        }))
    }

    async fn mkdir(&self, path: &str, options: MkdirOptions) -> Result<Option<String>> {
        let path = normalize_path(path);
        self.inner.mutable("mkdir", &path)?;
        let access = if options.recursive {
            Access::RecursiveMkdir
        } else {
            Access::Entry
        };
        let _publication = self.inner.open_files.publish(&[&path], access).await;
        let mode = options.mode.unwrap_or(0o777) & 0o7777;
        let mut scope = Scope::default();
        if options.recursive {
            let mut current = String::new();
            let mut first_created = None;
            let segments = split_path(&path);
            for (index, segment) in segments.iter().enumerate() {
                current.push('/');
                current.push_str(segment);
                match self.inner.classify(&current, "mkdir", &mut scope).await? {
                    Kind::Missing => {
                        self.inner.set_empty_directory(&current, true);
                        self.inner
                            .update_attributes(&current, "mkdir", |attributes| {
                                attributes.mode = Some(mode);
                            })?;
                        if first_created.is_none() {
                            first_created = Some(current.clone());
                        }
                    }
                    Kind::File => {
                        return Err(FsError::new(if index + 1 == segments.len() {
                            ErrorCode::Eexist
                        } else {
                            ErrorCode::Enotdir
                        })
                        .with_syscall("mkdir")
                        .with_path(&current));
                    }
                    Kind::Directory => {}
                }
            }
            return Ok(first_created);
        }
        if self.inner.lookup(&path, "mkdir", &mut scope).await? != Kind::Missing {
            return Err(FsError::new(ErrorCode::Eexist)
                .with_syscall("mkdir")
                .with_path(&path));
        }
        self.inner.set_empty_directory(&path, true);
        self.inner.update_attributes(&path, "mkdir", |attributes| {
            attributes.mode = Some(mode);
        })?;
        Ok(None)
    }

    async fn rmdir(&self, path: &str) -> Result<()> {
        let path = normalize_path(path);
        self.inner.mutable("rmdir", &path)?;
        let _publication = self.inner.open_files.publish(&[&path], Access::Entry).await;
        let mut scope = Scope::default();
        match self.inner.lookup(&path, "rmdir", &mut scope).await? {
            Kind::Missing => {
                return Err(FsError::new(ErrorCode::Enoent)
                    .with_syscall("rmdir")
                    .with_path(&path));
            }
            Kind::File => {
                return Err(FsError::new(ErrorCode::Enotdir)
                    .with_syscall("rmdir")
                    .with_path(&path));
            }
            Kind::Directory => {}
        }
        if path == "/" {
            return Err(FsError::new(ErrorCode::Ebusy)
                .with_syscall("rmdir")
                .with_path(&path));
        }
        if self.inner.has_entries(&path, "rmdir", &mut scope).await? {
            return Err(FsError::new(ErrorCode::Enotempty)
                .with_syscall("rmdir")
                .with_path(&path));
        }
        self.inner.set_empty_directory(&path, false);
        self.inner.remove_attributes(&path);
        Ok(())
    }

    async fn unlink(&self, path: &str) -> Result<()> {
        let path = normalize_path(path);
        self.inner.mutable("unlink", &path)?;
        // Use the same order as rename. A save already in flight must
        // finish before removal, and later saves must observe the orphan.
        let table = &self.inner.open_files;
        let _publication = table.publish(&[&path], Access::Entry).await;
        let mut scope = Scope::default();
        match self.inner.lookup(&path, "unlink", &mut scope).await? {
            Kind::Missing => {
                return Err(FsError::new(ErrorCode::Enoent)
                    .with_syscall("unlink")
                    .with_path(&path));
            }
            Kind::Directory => {
                return Err(FsError::new(ErrorCode::Eisdir)
                    .with_syscall("unlink")
                    .with_path(&path));
            }
            Kind::File => {}
        }
        let entry = table.get(&path);
        let _saving = match &entry {
            Some(entry) => Some(entry.saving.lock().await),
            None => None,
        };
        self.inner.mutate(&path, None, Commit::Unlink).await
    }

    async fn rename(&self, old_path: &str, new_path: &str) -> Result<()> {
        let from = normalize_path(old_path);
        let to = normalize_path(new_path);
        self.inner.mutable("rename", &from)?;
        let _publication = self
            .inner
            .open_files
            .publish(&[&from, &to], Access::Entry)
            .await;
        let mut scope = Scope::default();
        let source = self.inner.lookup(&from, "rename", &mut scope).await?;
        if source == Kind::Missing {
            return Err(FsError::new(ErrorCode::Enoent)
                .with_syscall("rename")
                .with_path(&from)
                .with_dest(&to));
        }
        if from == to {
            return Ok(());
        }
        let directory = source == Kind::Directory;
        if directory && is_path_inside(&to, &from) {
            return Err(FsError::new(ErrorCode::Einval)
                .with_syscall("rename")
                .with_path(&from)
                .with_dest(&to));
        }

        let destination = self.inner.lookup(&to, "rename", &mut scope).await?;
        if directory
            && destination == Kind::Directory
            && self.inner.has_entries(&to, "rename", &mut scope).await?
        {
            return Err(FsError::new(ErrorCode::Enotempty)
                .with_syscall("rename")
                .with_path(&from)
                .with_dest(&to));
        }
        match (directory, destination) {
            (true, Kind::File) => {
                return Err(FsError::new(ErrorCode::Enotdir)
                    .with_syscall("rename")
                    .with_path(&from)
                    .with_dest(&to));
            }
            (true, Kind::Directory) => {}
            (false, Kind::Directory) => {
                return Err(FsError::new(ErrorCode::Eisdir)
                    .with_syscall("rename")
                    .with_path(&from)
                    .with_dest(&to));
            }
            _ => {}
        }

        if directory {
            let base = key_of(&from, "rename")?;
            let prefix = prefix_of(&base);
            let keys = self
                .inner
                .keys_under(&base, &mut scope, "rename", &from)
                .await?;
            for key in keys {
                if !key.starts_with(&prefix) {
                    continue;
                }
                let child = path_of(key);
                let destination = normalize_path(&format!("{to}{}", &child[from.len()..]));
                self.inner.move_value(&child, &destination).await?;
            }
            if destination == Kind::Directory {
                self.inner.remove_attributes(&to);
                self.inner.set_empty_directory(&to, false);
            }
            self.inner.move_paths(&from, &to)?;
            self.inner.set_empty_directory(&to, true);
        } else {
            self.inner.move_value(&from, &to).await?;
        }
        self.inner.touch(&to, "rename")
    }

    async fn truncate(&self, path: &str, length: u64) -> Result<()> {
        let path = normalize_path(path);
        self.inner.mutable("truncate", &path)?;
        let mut scope = Scope::default();
        self.inner
            .resolve_file(&path, "truncate", &mut scope)
            .await?;
        // Take a reference just like open. A buffer can leave the table
        // after a lookup, or be written, saved and removed while the
        // store is answering a read. acquire retries both races.
        let entry = self.inner.acquire(&path, length == 0, "truncate").await?;
        let (changed, last) = {
            let mut file = entry
                .lock()
                .map_err(|_| FsError::new(ErrorCode::Eio).with_syscall("truncate"))?;
            let result = resize_bytes(&mut file.data, length, "truncate");
            if result.is_ok() {
                file.dirty = true;
            }
            // No suspension between joining and giving back our reference.
            file.refs -= 1;
            let last = file.refs == 0;
            let attributes = result.and_then(|()| {
                if last {
                    Ok(None)
                } else {
                    self.inner.touch_open(&mut file, "truncate")
                }
            });
            (attributes, last)
        };
        if last {
            return changed.and(self.inner.flush(&entry).await);
        }
        stamp(changed?);
        Ok(())
    }

    async fn chmod(&self, path: &str, mode: u32) -> Result<()> {
        let path = normalize_path(path);
        self.inner.mutable("chmod", &path)?;
        let _publication = self
            .inner
            .open_files
            .publish(&[&path], Access::Metadata)
            .await;
        self.inner
            .stat_of(&path, "chmod", &mut Scope::default())
            .await?;
        let timestamp = now_ms();
        self.inner.update_attributes(&path, "chmod", |attributes| {
            attributes.mode = Some(mode & 0o7777);
            attributes.ctime_ms = Some(timestamp);
        })
    }

    async fn chown(&self, path: &str, uid: u32, gid: u32) -> Result<()> {
        let path = normalize_path(path);
        self.inner.mutable("chown", &path)?;
        let _publication = self
            .inner
            .open_files
            .publish(&[&path], Access::Metadata)
            .await;
        self.inner
            .stat_of(&path, "chown", &mut Scope::default())
            .await?;
        let timestamp = now_ms();
        self.inner.update_attributes(&path, "chown", |attributes| {
            if uid != u32::MAX {
                attributes.uid = Some(uid);
            }
            if gid != u32::MAX {
                attributes.gid = Some(gid);
            }
            attributes.ctime_ms = Some(timestamp);
        })
    }

    async fn lchown(&self, path: &str, uid: u32, gid: u32) -> Result<()> {
        self.chown(path, uid, gid).await
    }

    async fn utimes(&self, path: &str, atime_ms: i64, mtime_ms: i64) -> Result<()> {
        let path = normalize_path(path);
        self.inner.mutable("utime", &path)?;
        let _publication = self
            .inner
            .open_files
            .publish(&[&path], Access::Metadata)
            .await;
        self.inner
            .stat_of(&path, "utime", &mut Scope::default())
            .await?;
        let timestamp = now_ms();
        self.inner.update_attributes(&path, "utime", |attributes| {
            attributes.atime_ms = Some(atime_ms);
            attributes.mtime_ms = Some(mtime_ms);
            attributes.ctime_ms = Some(timestamp);
        })
    }

    async fn lutimes(&self, path: &str, atime_ms: i64, mtime_ms: i64) -> Result<()> {
        self.utimes(path, atime_ms, mtime_ms).await
    }
}

fn remap_path(from: &str, to: &str, path: &str) -> String {
    normalize_path(&format!("{to}{}", &path[from.len()..]))
}

impl<S> Inner<S>
where
    S: KeyValueStore,
{
    async fn classify(&self, path: &str, syscall: &str, scope: &mut Scope) -> Result<Kind> {
        if path == "/" {
            return Ok(Kind::Directory);
        }
        if self.has_open_file(path) {
            return Ok(Kind::File);
        }
        let key = key_of(path, syscall)?;
        if self.has_key(&key, scope, syscall, path).await? {
            return Ok(Kind::File);
        }
        if self.has_empty_directory(path) {
            return Ok(Kind::Directory);
        }
        Ok(
            if self
                .keys_under(&key, scope, syscall, path)
                .await?
                .is_empty()
            {
                Kind::Missing
            } else {
                Kind::Directory
            },
        )
    }

    async fn lookup(&self, path: &str, syscall: &str, scope: &mut Scope) -> Result<Kind> {
        let kind = self.classify(path, syscall, scope).await?;
        if kind == Kind::Missing {
            self.require_directory(&dirname(path), syscall, path, scope)
                .await?;
            return Ok(kind);
        }
        let parent = dirname(path);
        if parent != "/"
            && self
                .has_key(&key_of(&parent, syscall)?, scope, syscall, path)
                .await?
        {
            return Err(FsError::new(ErrorCode::Enotdir)
                .with_syscall(syscall)
                .with_path(path));
        }
        Ok(kind)
    }

    async fn require_directory(
        &self,
        path: &str,
        syscall: &str,
        reported: &str,
        scope: &mut Scope,
    ) -> Result<()> {
        if path == "/" {
            return Ok(());
        }
        let key = key_of(path, syscall)?;
        let segments = key.split(KEY_SEPARATOR).collect::<Vec<_>>();
        let mut current_path = String::new();
        let mut current_key = String::new();
        let mut paths = Vec::with_capacity(segments.len());
        let mut keys = Vec::with_capacity(segments.len());
        for segment in segments {
            current_path.push('/');
            current_path.push_str(segment);
            current_key = if current_key.is_empty() {
                segment.to_owned()
            } else {
                format!("{current_key}{KEY_SEPARATOR}{segment}")
            };
            paths.push(current_path.clone());
            keys.push(current_key.clone());
        }

        for (component_path, component_key) in paths.iter().zip(keys.iter()) {
            if self.has_open_file(component_path)
                || self
                    .has_key(component_key, scope, syscall, reported)
                    .await?
            {
                return Err(FsError::new(ErrorCode::Enotdir)
                    .with_syscall(syscall)
                    .with_path(normalize_path(reported)));
            }
        }
        let deepest = paths.last().expect("non-root path has a component");
        if self.has_empty_directory(deepest) {
            return Ok(());
        }
        if self
            .keys_under(
                keys.last().expect("non-root path has a key"),
                scope,
                syscall,
                reported,
            )
            .await?
            .is_empty()
        {
            return Err(FsError::new(ErrorCode::Enoent)
                .with_syscall(syscall)
                .with_path(normalize_path(reported)));
        }
        Ok(())
    }

    async fn resolve_file(&self, path: &str, syscall: &str, scope: &mut Scope) -> Result<()> {
        match self.lookup(path, syscall, scope).await? {
            Kind::File => Ok(()),
            Kind::Directory => Err(FsError::new(ErrorCode::Eisdir)
                .with_syscall(syscall)
                .with_path(path)),
            Kind::Missing => Err(FsError::new(ErrorCode::Enoent)
                .with_syscall(syscall)
                .with_path(path)),
        }
    }

    async fn has_entries(&self, path: &str, syscall: &str, scope: &mut Scope) -> Result<bool> {
        if !self
            .keys_under(&key_of(path, syscall)?, scope, syscall, path)
            .await?
            .is_empty()
        {
            return Ok(true);
        }
        Ok(!members_below(&self.tables.load().empty_directories, path).is_empty())
    }

    fn mutable(&self, syscall: &str, path: &str) -> Result<()> {
        if self.options.read_only {
            return Err(FsError::new(ErrorCode::Erofs)
                .with_syscall(syscall)
                .with_path(normalize_path(path)));
        }
        Ok(())
    }

    fn make_stats(
        &self,
        attributes: Attributes,
        mode: u32,
        size: u64,
        metadata: KeyValueMetadata,
    ) -> Stats {
        let kind = mode & S_IFMT;
        let mtime_ms = attributes
            .mtime_ms
            .or(metadata.mtime_ms)
            .unwrap_or(self.created_ms);
        Stats {
            dev: 0,
            ino: attributes.ino,
            mode,
            nlink: if kind == S_IFDIR { 2 } else { 1 },
            uid: attributes.uid.unwrap_or(self.options.uid),
            gid: attributes.gid.unwrap_or(self.options.gid),
            rdev: 0,
            size,
            blksize: BLOCK_SIZE,
            blocks: size.div_ceil(512),
            atime_ms: attributes
                .atime_ms
                .or(metadata.atime_ms)
                .unwrap_or(mtime_ms),
            mtime_ms,
            ctime_ms: attributes
                .ctime_ms
                .or(metadata.ctime_ms)
                .unwrap_or(mtime_ms),
            birthtime_ms: metadata.birthtime_ms.unwrap_or(mtime_ms),
        }
    }

    fn directory_stats(&self, path: &str) -> Result<Stats> {
        let attributes = self.attributes_of(path)?;
        let mode = S_IFDIR | (attributes.mode.unwrap_or(self.options.dir_mode) & 0o7777);
        Ok(self.make_stats(attributes, mode, BLOCK_SIZE, KeyValueMetadata::default()))
    }

    async fn file_stats(
        &self,
        path: &str,
        syscall: &str,
        entry: Option<Arc<OpenEntry>>,
    ) -> Result<Stats> {
        let attributes = self.attributes_of(path)?;
        let mode = S_IFREG | (attributes.mode.unwrap_or(self.options.file_mode) & 0o7777);
        let (orphan, open_size) = if let Some(entry) = &entry {
            let file = entry
                .lock()
                .map_err(|_| FsError::new(ErrorCode::Eio).with_syscall("fstat"))?;
            (file.orphan, Some(file.data.len() as u64))
        } else {
            (false, None)
        };
        if orphan {
            return Ok(self.make_stats(
                attributes,
                mode,
                open_size.unwrap_or(0),
                KeyValueMetadata::default(),
            ));
        }
        let key = key_of(path, syscall)?;
        let metadata = self
            .store
            .get_meta(&key)
            .await
            .map_err(|error| self.store_error(error, syscall, path))?;
        let size = if let Some(size) = open_size {
            size
        } else if let Some(size) = metadata.size {
            size
        } else {
            self.read_value(path, syscall).await?.len() as u64
        };
        Ok(self.make_stats(attributes, mode, size, metadata))
    }

    async fn stat_of(&self, path: &str, syscall: &str, scope: &mut Scope) -> Result<Stats> {
        match self.lookup(path, syscall, scope).await? {
            Kind::Directory => self.directory_stats(path),
            Kind::File => {
                // An open buffer is the file's contents until its last close,
                // including writes that have not reached the store yet.
                self.file_stats(path, syscall, self.open_file(path)).await
            }
            Kind::Missing => Err(FsError::new(ErrorCode::Enoent)
                .with_syscall(syscall)
                .with_path(path)),
        }
    }

    async fn lstat_of(&self, path: &str, syscall: &str, scope: &mut Scope) -> Result<Stats> {
        self.stat_of(path, syscall, scope).await
    }

    async fn acquire(
        &self,
        path: &str,
        truncate_to_zero: bool,
        syscall: &str,
    ) -> Result<Arc<OpenEntry>> {
        loop {
            // Joining an existing buffer skips publication. It must still
            // observe a cancelled delete that finished after its caller.
            self.open_files.interrupted.settle(path).await;
            let (existing, removals) = self.open_files.find(path);
            if let Some(entry) = existing {
                if self.join_open_file(&entry, syscall)? {
                    return Ok(entry);
                }
                // Closed under us and out of the table: look again.
                continue;
            }
            // Read again on every pass: the buffer that was just dropped
            // may have been saved since the last read.
            let data = if truncate_to_zero {
                // Truncation skips the payload, never the existence check.
                // A rename or unlink may have invalidated the initial lookup
                // even before our first observation of the bucket generation.
                let key = key_of(path, syscall)?;
                if !self
                    .store
                    .has_item(&key)
                    .await
                    .map_err(|error| self.store_error(error, syscall, path))?
                {
                    return Err(FsError::new(ErrorCode::Enoent)
                        .with_syscall(syscall)
                        .with_path(path));
                }
                Vec::new()
            } else {
                self.read_value(path, syscall).await?
            };
            let candidate = OpenEntry::new(path, data);
            // The candidate already counts its one handle and nobody can
            // reach it until the table holds it. It goes in only if no
            // buffer has left the bucket since the look above: one for
            // this path that was opened, written, saved and dropped during
            // the read would leave this one holding contents older than
            // the store's, and its save would undo that write.
            let _publication = self.open_files.publish(&[path], Access::Entry).await;
            match self.open_files.insert_if_absent(path, &candidate, removals) {
                Inserted::Done => return Ok(candidate),
                Inserted::Existing(entry) => {
                    if self.join_open_file(&entry, syscall)? {
                        return Ok(entry);
                    }
                }
                Inserted::Stale => {}
            }
        }
    }

    async fn flush(self: &Arc<Self>, entry: &Arc<OpenEntry>) -> Result<()> {
        // Taken before looking at the buffer, even a clean one: a save in
        // flight has already marked it clean, and whoever sees it clean
        // must find the store already holding it.
        let _saving = entry.saving.lock().await;
        self.save(entry).await
    }

    /// The body of a save. The caller holds the entry's saving turn.
    async fn save(self: &Arc<Self>, entry: &Arc<OpenEntry>) -> Result<()> {
        // A cancelled unlink or rename may still change the orphan bit
        // or the path. Settle it before taking either part of the snapshot.
        let interrupted = &self.open_files.interrupted;
        if interrupted.any.load(Ordering::Acquire) {
            let path = entry
                .lock()
                .map_err(|_| FsError::new(ErrorCode::Eio))?
                .path
                .clone();
            interrupted.settle(&path).await;
        }
        let (path, snapshot) = {
            let mut file = entry
                .lock()
                .map_err(|_| FsError::new(ErrorCode::Eio).with_syscall("fsync"))?;
            if !file.dirty || file.orphan {
                if file.refs == 0 {
                    drop(file);
                    return self.remove_closed(entry);
                }
                return Ok(());
            }
            file.dirty = false;
            (file.path.clone(), file.data.clone())
        };
        let pending = PendingSave(Some(Arc::clone(entry)));
        self.mutate(&path, Some(snapshot), Commit::Save(pending))
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::future::Future;
    use std::sync::Mutex;
    use std::task::{Context, Poll, Waker};

    thread_local! {
        /// Run once, on this thread, by the next handle call that passes
        /// its first look at `closed`, before it takes the entry's lock:
        /// the one place a whole close can fit between the two.
        static AFTER_BEGIN: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
        static AFTER_READ: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
    }

    pub(super) fn after_begin() {
        if let Some(hook) = AFTER_BEGIN.with(|hook| hook.borrow_mut().take()) {
            hook();
        }
    }

    fn set_after_begin(hook: impl FnOnce() + 'static) {
        AFTER_BEGIN.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
    }

    fn hook_ran() -> bool {
        AFTER_BEGIN.with(|slot| slot.borrow().is_none())
    }

    #[derive(Clone, Default)]
    struct Store(Arc<Mutex<HashMap<String, Vec<u8>>>>);

    impl Store {
        fn bytes(&self, key: &str) -> Option<Vec<u8>> {
            self.0.lock().expect("store").get(key).cloned()
        }
    }

    #[async_trait]
    impl KeyValueStore for Store {
        type Error = std::convert::Infallible;

        async fn has_item(&self, key: &str) -> std::result::Result<bool, Self::Error> {
            Ok(self.0.lock().expect("store").contains_key(key))
        }

        async fn get_item_raw(
            &self,
            key: &str,
        ) -> std::result::Result<Option<Vec<u8>>, Self::Error> {
            let value = self.bytes(key);
            if let Some(hook) = AFTER_READ.with(|slot| slot.borrow_mut().take()) {
                hook();
            }
            Ok(value)
        }

        async fn set_item_raw(
            &self,
            key: &str,
            value: Vec<u8>,
        ) -> std::result::Result<(), Self::Error> {
            self.0.lock().expect("store").insert(key.to_owned(), value);
            Ok(())
        }

        async fn remove_item(&self, key: &str) -> std::result::Result<(), Self::Error> {
            self.0.lock().expect("store").remove(key);
            Ok(())
        }

        async fn get_keys(&self, prefix: &str) -> std::result::Result<Vec<String>, Self::Error> {
            let store = self.0.lock().expect("store");
            Ok(store
                .keys()
                .filter(|key| key.starts_with(prefix))
                .cloned()
                .collect())
        }

        async fn get_keys_bounded(
            &self,
            prefix: &str,
            _max_keys: usize,
        ) -> std::result::Result<Option<Vec<String>>, Self::Error> {
            self.get_keys(prefix).await.map(Some)
        }
    }

    /// The store answers at once, so every call here finishes in one poll
    /// on the calling thread: the hook runs a whole close in the middle of
    /// a write with no second thread and no timing.
    fn now<F: Future>(future: F) -> F::Output {
        let mut future = std::pin::pin!(future);
        match future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            Poll::Ready(output) => output,
            Poll::Pending => panic!("the in-memory store never waits"),
        }
    }

    #[tokio::test]
    async fn interrupted_store_call_holds_capacity_until_completion() {
        let store = Store::default();
        let fs = create_unstorage_driver(store.clone(), UnstorageOptions::default());
        let handle = fs.open("/dirty", "w+", 0).await.unwrap();
        handle.write(b"kept", Some(0)).await.unwrap();
        let owner = &fs.inner.open_files.interrupted;
        // Leave one slot for a callback that outlives its caller.
        let _busy = owner
            .slots
            .try_acquire_many((MAX_STORE_WRITES - 1) as u32)
            .unwrap();
        let last = Arc::clone(&owner.slots).try_acquire_owned().unwrap();
        let (release, wait) = tokio::sync::oneshot::channel();
        {
            let mut pending = std::pin::pin!(
                InFlight {
                    owner,
                    path: "/one",
                    destination: Some(Arc::from("/two")),
                    write: Some(Box::pin(async move {
                        let _slot = last;
                        wait.await.unwrap();
                        Ok(())
                    })),
                }
                .finish()
            );
            assert!(
                pending
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
        }
        assert_eq!(owner.slots.available_permits(), 0);
        assert_eq!(owner.writes.lock_recovered().len(), 2);
        {
            let mut extra = std::pin::pin!(fs.open("/other", "wx", 0));
            assert!(
                extra
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
        }
        {
            let mut sync = std::pin::pin!(handle.sync());
            assert!(
                sync.as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
        }
        // Dropping a queued caller dispatches nothing and consumes no slot.
        assert_eq!(store.bytes("dirty"), Some(Vec::new()));
        assert_eq!(store.bytes("other"), None);
        assert_eq!(owner.writes.lock_recovered().len(), 2);
        release.send(()).unwrap();
        handle.close().await.unwrap();
        assert_eq!(store.bytes("dirty").unwrap(), b"kept");
        fs.open("/other", "wx", 0)
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
        // The callback may release the slot on a different thread just
        // before removing its two names from the cancellation table.
        owner.settle("/one").await;
        assert_eq!(owner.slots.available_permits(), 1);
        assert!(owner.writes.lock_recovered().is_empty());
        assert!(!owner.any.load(Ordering::Acquire));
    }

    #[test]
    fn mutation_poll_respects_an_explicit_executor_and_restores_the_caller_context() {
        use tokio::runtime::{Builder, Handle, RuntimeFlavor};

        let origin = Builder::new_current_thread().build().unwrap();
        let explicit = origin.handle().clone();
        let caller = std::thread::current().id();
        let mut mutation = std::pin::pin!(poll_mutation(async move {
            // Provider code still runs inline. A captured handle deliberately
            // selects its own executor, even inside the shared context.
            assert_eq!(std::thread::current().id(), caller);
            explicit
                .spawn(async { std::thread::current().id() })
                .await
                .unwrap()
        }));
        {
            let _entered = origin.enter();
            assert!(
                mutation
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            assert!(matches!(
                Handle::current().runtime_flavor(),
                RuntimeFlavor::CurrentThread
            ));
        }
        // Only driving the explicitly selected runtime can run this child.
        assert_eq!(origin.block_on(mutation), caller);
        assert!(Handle::try_current().is_err());
    }

    #[test]
    fn cancelled_callbacks_drain_without_a_runtime_or_after_its_shutdown() {
        for shutdown in [false, true] {
            let owner = Arc::new(Interrupted::new());
            let runtime = shutdown.then(|| {
                tokio::runtime::Builder::new_current_thread()
                    .build()
                    .unwrap()
            });
            let (release, wait) = tokio::sync::oneshot::channel();
            let (done, observed) = std::sync::mpsc::channel();
            {
                // The caller can shut down without running any queued work.
                let _entered = runtime.as_ref().map(|runtime| runtime.enter());
                let mut pending = std::pin::pin!(
                    InFlight {
                        owner: &owner,
                        path: "/file",
                        destination: None,
                        write: Some(Box::pin(async move {
                            wait.await.unwrap();
                            done.send(()).unwrap();
                            Ok(())
                        })),
                    }
                    .finish()
                );
                assert!(
                    pending
                        .as_mut()
                        .poll(&mut Context::from_waker(Waker::noop()))
                        .is_pending()
                );
            }
            drop(runtime);
            release.send(()).unwrap();
            observed
                .recv_timeout(std::time::Duration::from_secs(10))
                .unwrap();
        }
    }

    #[test]
    fn representable_keys_match_the_path_round_trip() {
        let pieces = [
            "", "é", "雪", ".", "..", "/", ":", "?", "$", "x$y", "$:", ":/",
        ];
        for a in pieces {
            for b in pieces {
                for c in pieces {
                    let key = format!("{a}{b}{c}");
                    let round_trip = key_of(&path_of(&key), "scandir");
                    assert_eq!(
                        representable_key(&key),
                        round_trip.is_ok_and(|canonical| canonical == key),
                        "{key:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn listing_keeps_first_seen_order_when_a_direct_key_follows_a_descendant() {
        let keys = [
            "a:z:child",
            "a:b",
            "a:z",
            "a:b:child",
            "a:a:y",
            "a:a:x",
            "a:z",
        ]
        .map(String::from);
        let entries = directory_entries("/a", "a:", &keys, &[], 3).expect("listing");
        assert_eq!(
            entries
                .iter()
                .map(|e| (e.name.as_str(), e.file_type))
                .collect::<Vec<_>>(),
            [
                ("z", FileType::File),
                ("b", FileType::File),
                ("a", FileType::Directory)
            ]
        );
    }

    fn open_seeded() -> (Store, KeyValueFs<Store>, Arc<dyn FileHandle>) {
        let store = Store::default();
        now(store.set_item_raw("f", vec![0])).expect("seed");
        let fs = create_unstorage_driver(store.clone(), UnstorageOptions::default());
        let handle = now(fs.open("/f", "r+", 0)).expect("open");
        (store, fs, handle)
    }

    #[test]
    fn sync_publishes_a_snapshot_and_keeps_the_open_buffer_writable() {
        let store = Store::default();
        let fs = create_unstorage_driver(store.clone(), UnstorageOptions::default());
        let handle = now(fs.open("/f", "w+", 0o600)).expect("create");
        assert_eq!(store.bytes("f"), Some(Vec::new()));
        now(handle.write(b"hello", Some(0))).expect("write");
        now(handle.sync()).expect("sync");
        now(handle.write(b"a", Some(1))).expect("overwrite");
        assert_eq!(store.bytes("f").as_deref(), Some(b"hello".as_slice()));
        now(handle.close()).expect("close");
        assert_eq!(store.bytes("f").as_deref(), Some(b"hallo".as_slice()));
    }

    #[test]
    fn path_truncate_retries_a_read_overtaken_by_an_open_write_close() {
        let store = Store::default();
        now(store.set_item_raw("f", b"old!".to_vec())).expect("seed");
        let fs = create_unstorage_driver(store.clone(), UnstorageOptions::default());
        let writer = fs.clone();
        AFTER_READ.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move || {
                let other = now(writer.open("/f", "r+", 0)).expect("open");
                now(other.write(b"new!", Some(0))).expect("write");
                now(other.close()).expect("close");
            }));
        });
        now(fs.truncate("/f", 2)).expect("truncate");
        assert!(AFTER_READ.with(|slot| slot.borrow().is_none()));
        assert_eq!(store.bytes("f").as_deref(), Some(b"ne".as_slice()));
        assert!(!fs.inner.has_open_file("/f"));
    }

    #[test]
    fn failed_path_truncate_releases_its_reference() {
        let (store, fs, handle) = open_seeded();
        assert_eq!(
            now(fs.truncate("/f", u64::MAX)).unwrap_err().code,
            ErrorCode::Efbig
        );
        now(handle.close()).expect("close");
        assert!(!fs.inner.has_open_file("/f"));
        assert_eq!(store.bytes("f"), Some(vec![0]));
        assert_eq!(
            now(fs.truncate("/f", u64::MAX)).unwrap_err().code,
            ErrorCode::Efbig
        );
        assert!(!fs.inner.has_open_file("/f"));
    }

    /// The whole close runs after the write's first look at `closed` and
    /// before the write takes the entry's lock. The buffer has left the
    /// open-file table by then and nothing will save it again, so the
    /// write must not be acknowledged.
    #[test]
    fn a_write_overtaken_by_the_whole_close_is_refused_not_lost() {
        let (store, _fs, handle) = open_seeded();
        let closing = Arc::clone(&handle);
        set_after_begin(move || now(closing.close()).expect("close"));
        let outcome = now(handle.write(&[7], Some(0)));
        assert!(hook_ran(), "the close did not run inside the write");
        if outcome.is_ok() {
            assert_eq!(
                store.bytes("f"),
                Some(vec![7]),
                "a write was acknowledged after its handle's close had returned, \
                 and is not in the store"
            );
        }
        assert_eq!(outcome.map_err(|error| error.code), Err(ErrorCode::Ebadf));
    }

    #[test]
    fn a_truncate_overtaken_by_the_whole_close_is_refused_not_lost() {
        let (store, _fs, handle) = open_seeded();
        let closing = Arc::clone(&handle);
        set_after_begin(move || now(closing.close()).expect("close"));
        let outcome = now(handle.truncate(0));
        assert!(hook_ran(), "the close did not run inside the truncate");
        if outcome.is_ok() {
            assert_eq!(
                store.bytes("f"),
                Some(Vec::new()),
                "a truncate was acknowledged after its handle's close had returned, \
                 and is not in the store"
            );
        }
        assert_eq!(outcome.map_err(|error| error.code), Err(ErrorCode::Ebadf));
    }

    /// The same gap for a read. After the close, the file is rewritten
    /// through another handle; a read let through would answer from the
    /// buffer the close dropped, which no longer follows the file.
    #[test]
    fn a_read_overtaken_by_the_whole_close_does_not_answer_from_the_dropped_buffer() {
        let (_store, fs, handle) = open_seeded();
        let closing = Arc::clone(&handle);
        set_after_begin(move || {
            now(closing.close()).expect("close");
            let other = now(fs.open("/f", "r+", 0)).expect("open other");
            now(other.write(&[9], Some(0))).expect("write other");
            now(other.close()).expect("close other");
        });
        let mut seen = [0xff];
        let outcome = now(handle.read(&mut seen, Some(0)));
        assert!(hook_ran(), "the close did not run inside the read");
        if outcome.is_ok() {
            assert_eq!(seen, [9], "a read answered from a buffer its close dropped");
        }
        assert_eq!(outcome.map_err(|error| error.code), Err(ErrorCode::Ebadf));
    }
}
