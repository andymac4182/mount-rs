//! NFSv3 file handles and directory-cookie snapshots.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use arc_swap::ArcSwapOption;
use mount_rs_core::park_cell::ParkCell;
use mount_rs_core::{ErrorCode, FsDriver, FsError, GuardedDirectoryEntry, PathIdentity, Stats};

use crate::constants::{NFS3_COOKIEVERFSIZE, NFS3_FHSIZE};

const FH_MAGIC: u32 = 0x554e_4653; // "UNFS"
pub const FH_SIZE: usize = 20;
pub const ROOT_HANDLE_ID: u64 = 1;

/// `candidate` is `path` or lies below it. Does not allocate.
pub(crate) fn is_path_or_below(candidate: &str, path: &str) -> bool {
    candidate
        .strip_prefix(path)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
}

/// A rename between two names of this inode is a backend no-op. Compare
/// lstat identities, not paths or followed symlink targets.
pub(crate) fn same_backend_inode(source: &Stats, destination: &Stats) -> bool {
    source.ino > 0 && source.ino == destination.ino && source.dev == destination.dev
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandleEntry {
    pub id: u64,
    pub fileid: u64,
    pub key: Option<String>,
    pub path: String,
}

#[derive(Debug)]
struct Entry {
    id: u64,
    fileid: u64,
    key: Option<String>,
    paths: BTreeSet<String>,
    pins: usize,
    /// Last use, even while pinned. Zero for root or an uncapped table.
    used: u64,
}

/// A bounded front for local, uncapped reads. Each slot is an immutable
/// name and inode identity, never cached file attributes or a descriptor.
/// Writes and fills hold the authoritative table cell. A full ID comparison
/// makes a collision an ordinary miss.
const READ_SLOTS: usize = 128;
// Bound resident alias text to 512 KiB per table. Longer names remain
// valid and take the ordinary path without occupying a read slot.
const MAX_CACHED_NAME_BYTES: usize = 4 * 1024;
type ReadSlots = Arc<[ArcSwapOption<ReadBinding>]>;

#[derive(Debug)]
pub(crate) struct ReadBinding {
    pub(crate) entry: HandleEntry,
    pub(crate) identity: PathIdentity,
}

pub(crate) enum ReadEntry {
    Bound(Arc<ReadBinding>),
    Ordinary(HandleEntry),
}

impl std::ops::Deref for ReadEntry {
    type Target = HandleEntry;

    fn deref(&self) -> &HandleEntry {
        match self {
            Self::Bound(view) => &view.entry,
            Self::Ordinary(entry) => entry,
        }
    }
}

fn read_slot(slots: &ReadSlots, id: u64) -> &ArcSwapOption<ReadBinding> {
    &slots[id as usize & (READ_SLOTS - 1)]
}

impl HandleState {
    fn invalidate_read(&self, id: u64) {
        if let Some(slots) = &self.reads {
            let slot = read_slot(slots, id);
            if slot.load().as_ref().is_some_and(|view| view.entry.id == id) {
                slot.store(None);
            }
        }
    }
}

#[derive(Debug)]
struct HandleState {
    reads: Option<ReadSlots>,
    next_id: u64,
    by_id: HashMap<u64, Entry>,
    by_path: HashMap<String, u64>,
    by_key: HashMap<String, u64>,
    /// Only evictable handles, oldest first. NFSv3 retains descriptors
    /// until shutdown. Keeping pinned entries here would make each bind
    /// above the soft cap walk all previously opened files.
    lru: BTreeMap<u64, u64>,
    // Zero disables recency tracking for unbounded handle tables.
    next_use: u64,
}

/// Formats a cell the way a mutex formats itself: the value when it is free.
pub(crate) struct CellDebug<'a, T>(pub(crate) &'a ParkCell<T>);

impl<T: std::fmt::Debug> std::fmt::Debug for CellDebug<'_, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0.try_lock() {
            Some(Ok(value)) => std::fmt::Debug::fmt(&*value, f),
            Some(Err(())) => f.write_str("<poisoned>"),
            None => f.write_str("<locked>"),
        }
    }
}

/// A backend observation may return after a newer LOOKUP has bound a
/// different inode. Only a fresh observation of that conflict may replace it.
#[derive(Clone, Copy)]
pub(crate) enum BindSource {
    Authoritative,
    /// REMOVE can preserve a known handle, but never issues a new one.
    Existing,
    Observed,
    Rechecked(u64),
}

#[derive(Clone)]
pub struct FileHandleTable {
    state: Arc<ParkCell<HandleState>>,
    reads: Option<ReadSlots>,
    /// Fixed for the life of the table, so every clone carries its own copy
    /// and building or checking a handle does not take the cell.
    verifier: [u8; 8],
    /// Set at most once and never cleared; shared by every clone.
    stable_inode_ids: Arc<AtomicBool>,
    use_driver_ino: bool,
    max_handles: usize,
}

impl std::fmt::Debug for FileHandleTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileHandleTable")
            .field("state", &CellDebug(&self.state))
            .field("verifier", &self.verifier)
            .field("stable_inode_ids", &self.stable_inode_ids)
            .field("use_driver_ino", &self.use_driver_ino)
            .field("max_handles", &self.max_handles)
            .finish()
    }
}

#[derive(Debug, Clone, Copy)]
pub struct FileHandleTableOptions {
    pub use_driver_ino: bool,
    pub verifier: Option<[u8; 8]>,
    /// Positive values bound the table with a soft LRU cap. Zero means no cap.
    pub max_handles: Option<usize>,
}

impl Default for FileHandleTableOptions {
    fn default() -> Self {
        Self {
            use_driver_ino: true,
            verifier: None,
            max_handles: None,
        }
    }
}

impl FileHandleTable {
    pub fn new(options: FileHandleTableOptions) -> Self {
        let verifier = options.verifier.unwrap_or_else(default_verifier);
        let root = Entry {
            id: ROOT_HANDLE_ID,
            fileid: ROOT_HANDLE_ID,
            key: None,
            paths: BTreeSet::from([String::from("/")]),
            pins: 0,
            used: 0,
        };
        let mut by_id = HashMap::new();
        by_id.insert(ROOT_HANDLE_ID, root);
        let reads: Option<ReadSlots> =
            (options.use_driver_ino && options.max_handles.unwrap_or_default() == 0).then(|| {
                (0..READ_SLOTS)
                    .map(|_| ArcSwapOption::empty())
                    .collect::<ReadSlots>()
            });
        Self {
            state: Arc::new(ParkCell::new(HandleState {
                reads: reads.clone(),
                next_id: ROOT_HANDLE_ID + 1,
                by_id,
                by_path: HashMap::from([(String::from("/"), ROOT_HANDLE_ID)]),
                by_key: HashMap::new(),
                lru: BTreeMap::new(),
                next_use: u64::from(options.max_handles.unwrap_or_default() > 0),
            })),
            reads,
            verifier,
            stable_inode_ids: Arc::new(AtomicBool::new(false)),
            use_driver_ino: options.use_driver_ino,
            max_handles: options.max_handles.filter(|value| *value > 0).unwrap_or(0),
        }
    }

    pub fn verifier(&self) -> [u8; 8] {
        self.verifier
    }

    pub fn size(&self) -> usize {
        self.state.lock().expect("handle table lock").by_id.len()
    }

    /// Trust backend inode keys across remote rename and name replacement.
    /// Enable this only when the driver guarantees IDs cannot be reused.
    pub(crate) fn trust_stable_inode_ids(&self) {
        self.stable_inode_ids.store(true, Ordering::Release);
    }

    /// Return one stable snapshot of every live handle, ordered by handle id.
    ///
    /// The table is shared by the NFSv3 and NFSv4.1 sessions owned by one
    /// server. Keeping the snapshot sorted makes read-only embedding views
    /// deterministic without exposing the table's internal mutex or maps.
    pub fn entries(&self) -> Vec<HandleEntry> {
        let state = self.state.lock().expect("handle table lock");
        let mut entries = state
            .by_id
            .values()
            .map(|entry| HandleEntry {
                id: entry.id,
                fileid: entry.fileid,
                key: entry.key.clone(),
                path: entry.paths.iter().next().cloned().unwrap_or_default(),
            })
            .collect::<Vec<_>>();
        entries.sort_by_key(|entry| entry.id);
        entries
    }

    pub fn root(&self) -> HandleEntry {
        self.entry(ROOT_HANDLE_ID).expect("root handle")
    }

    pub fn encode(&self, entry: &HandleEntry) -> Vec<u8> {
        let mut handle = vec![0; FH_SIZE];
        handle[0..4].copy_from_slice(&FH_MAGIC.to_be_bytes());
        handle[4..12].copy_from_slice(&self.verifier);
        handle[12..20].copy_from_slice(&entry.id.to_be_bytes());
        handle
    }

    fn handle_id(&self, handle: &[u8]) -> mount_rs_core::Result<u64> {
        if handle.len() != FH_SIZE || handle.len() > NFS3_FHSIZE {
            return Err(stale("file handle has an invalid length"));
        }
        if handle[0..4] != FH_MAGIC.to_be_bytes() {
            return Err(stale("file handle has the wrong magic"));
        }
        if handle[4..12] != self.verifier {
            return Err(stale("file handle is from a previous server instance"));
        }
        Ok(u64::from_be_bytes(handle[12..20].try_into().unwrap()))
    }

    // Synchronous observers can borrow the current binding without
    // contending on its Arc count. Keep the slot guard inside this call.
    pub(crate) fn with_bound_read<T>(
        &self,
        handle: &[u8],
        observe: impl FnOnce(&ReadBinding) -> Option<T>,
    ) -> Option<T> {
        let id = self.handle_id(handle).ok()?;
        let slot = read_slot(self.reads.as_ref()?, id).load();
        let view = slot.as_deref()?;
        if view.entry.id != id {
            return None;
        }
        observe(view)
    }

    /// Use a single immutable alias across a backend await. Keep capped
    /// tables on the ordinary path so every LRU transition is preserved.
    pub(crate) fn read_entry(&self, handle: &[u8]) -> mount_rs_core::Result<ReadEntry> {
        let Some(slots) = &self.reads else {
            return self.decode(handle).map(ReadEntry::Ordinary);
        };
        let id = self.handle_id(handle)?;
        let slot = read_slot(slots, id);
        if let Some(view) = slot.load_full().filter(|view| view.entry.id == id) {
            return Ok(ReadEntry::Bound(view));
        }
        let state = self.state.lock().expect("handle table lock");
        // A parallel first reader may already have installed this view.
        if let Some(view) = slot.load_full().filter(|view| view.entry.id == id) {
            return Ok(ReadEntry::Bound(view));
        }
        let record = state
            .by_id
            .get(&id)
            .ok_or_else(|| stale("unknown file handle"))?;
        let path = record.paths.first().map_or("", String::as_str);
        let entry = entry_locked(&state, id, path);
        let Some(key) = entry.key.as_deref() else {
            return Ok(ReadEntry::Ordinary(entry));
        };
        let Some(identity) = PathIdentity::parse_backend_key(key) else {
            return Ok(ReadEntry::Ordinary(entry));
        };
        if path.is_empty()
            || path.len() > MAX_CACHED_NAME_BYTES
            || state.by_path.get(path) != Some(&id)
            || state.by_key.get(key) != Some(&id)
            || identity.ino != entry.fileid
        {
            return Ok(ReadEntry::Ordinary(entry));
        }
        let view = Arc::new(ReadBinding { entry, identity });
        slot.store(Some(Arc::clone(&view)));
        Ok(ReadEntry::Bound(view))
    }

    /// READ can race a rename or removal while backend I/O is pending.
    /// A slot collision alone does not invalidate a still-live alias.
    pub(crate) fn read_is_current(&self, view: &Arc<ReadBinding>) -> bool {
        let id = view.entry.id;
        if let Some(slots) = &self.reads
            && read_slot(slots, id)
                .load()
                .as_ref()
                .is_some_and(|v| Arc::ptr_eq(v, view))
        {
            return true;
        }
        let state = self.state.lock().expect("handle table lock");
        state.by_path.get(&view.entry.path) == Some(&id)
            && state.by_id.get(&id).is_some_and(|entry| {
                entry.fileid == view.entry.fileid && entry.key == view.entry.key
            })
    }

    pub fn decode(&self, handle: &[u8]) -> mount_rs_core::Result<HandleEntry> {
        let id = self.handle_id(handle)?;
        let mut state = self.state.lock().expect("handle table lock");
        let entry = state.by_id.get(&id).map(|entry| HandleEntry {
            id: entry.id,
            fileid: entry.fileid,
            key: entry.key.clone(),
            path: entry.paths.iter().next().cloned().unwrap_or_default(),
        });
        let entry = entry.ok_or_else(|| stale("unknown file handle"))?;
        touch_locked(&mut state, id);
        Ok(entry)
    }

    pub fn resolve(&self, handle: &[u8]) -> mount_rs_core::Result<String> {
        let entry = self.decode(handle)?;
        self.path_of(&entry)
    }

    pub fn path_of(&self, entry: &HandleEntry) -> mount_rs_core::Result<String> {
        let mut state = self.state.lock().expect("handle table lock");
        let current = state
            .by_id
            .get(&entry.id)
            .ok_or_else(|| stale("unknown file handle"))?;
        let path = current
            .paths
            .iter()
            .find(|path| state.by_path.get(*path) == Some(&entry.id))
            .cloned()
            .ok_or_else(|| stale("file handle names a removed file"))?;
        touch_locked(&mut state, entry.id);
        Ok(path)
    }

    /// Resolve a shared backing object's handle through an alias that still
    /// names its original inode. A different server may rename or unlink a
    /// remembered path without updating this server's local handle table.
    pub(crate) async fn live_path_of(
        &self,
        entry: &HandleEntry,
        driver: &dyn FsDriver,
        preserve_orphan_key: bool,
    ) -> mount_rs_core::Result<String> {
        if entry.id == ROOT_HANDLE_ID {
            return self.path_of(entry);
        }
        let aliases = {
            let state = self.state.lock().expect("handle table lock");
            let current = state
                .by_id
                .get(&entry.id)
                .ok_or_else(|| stale("unknown file handle"))?;
            current
                .paths
                .iter()
                .filter(|path| state.by_path.get(*path) == Some(&entry.id))
                .cloned()
                .collect::<Vec<_>>()
        };
        for path in aliases {
            let observed = match driver.lstat(&path).await {
                // Match NFS's existing stat_of fallback for drivers without
                // lstat. Such drivers cannot distinguish symlink identity.
                Err(error) if error.code == ErrorCode::Enosys => driver.stat(&path).await,
                result => result,
            };
            let live = match observed {
                Ok(stats) => {
                    if let Some(key) = entry.key.as_deref() {
                        stats.ino > 0 && key == format!("{}:{}", stats.dev, stats.ino)
                    } else {
                        stats.ino == 0 || stats.ino == entry.fileid
                    }
                }
                Err(error) if matches!(error.code, ErrorCode::Enoent | ErrorCode::Estale) => false,
                Err(error) => return Err(error),
            };
            if live {
                // A concurrent local request may have rebound this path to a
                // different handle while the backend stat was in flight.
                if self.at(&path).is_some_and(|bound| bound.id == entry.id) {
                    return Ok(path);
                }
            } else {
                self.discard_stale_alias(entry.id, &path, preserve_orphan_key);
            }
        }
        Err(stale("file handle has no live name"))
    }

    fn discard_stale_alias(&self, id: u64, path: &str, preserve_orphan_key: bool) {
        let mut state = self.state.lock().expect("handle table lock");
        if state.by_path.get(path) != Some(&id) {
            return;
        }
        detach_preserve_locked(&mut state, id, path);
        let orphan_key = state
            .by_id
            .get(&id)
            .filter(|entry| entry.paths.is_empty())
            .and_then(|entry| entry.key.clone());
        // A retained file descriptor pins an inode; a backend with stable
        // inode IDs also cannot reuse this key after unlink. In either case,
        // a remote rename can later bind its new name to the original opaque
        // handle. Other backends drop the key to prevent inode reuse from
        // reviving an orphaned handle.
        if let Some(key) = orphan_key
            && !preserve_orphan_key
            && state.by_key.get(&key) == Some(&id)
        {
            state.by_key.remove(&key);
        }
        touch_locked(&mut state, id);
    }

    pub(crate) fn contains_id(&self, id: u64) -> bool {
        // A matching slot proves that the ID is still present. Removal
        // invalidates it before dropping the table row. A miss is ambiguous
        // because a valid read binding can lose its slot to a collision.
        if let Some(slots) = &self.reads
            && read_slot(slots, id)
                .load()
                .as_ref()
                .is_some_and(|v| v.entry.id == id)
        {
            return true;
        }
        self.state
            .lock()
            .expect("handle table lock")
            .by_id
            .contains_key(&id)
    }

    pub fn entry(&self, id: u64) -> Option<HandleEntry> {
        let state = self.state.lock().expect("handle table lock");
        state.by_id.get(&id).map(|entry| HandleEntry {
            id: entry.id,
            fileid: entry.fileid,
            key: entry.key.clone(),
            path: entry.paths.iter().next().cloned().unwrap_or_default(),
        })
    }

    pub(crate) fn ids_at(&self, path: &str) -> Option<(u64, u64)> {
        let mut state = self.state.lock().expect("handle table lock");
        let id = *state.by_path.get(path)?;
        let fileid = state.by_id.get(&id)?.fileid;
        touch_locked(&mut state, id);
        Some((id, fileid))
    }

    pub fn at(&self, path: &str) -> Option<HandleEntry> {
        let mut state = self.state.lock().expect("handle table lock");
        let id = *state.by_path.get(path)?;
        let entry = state.by_id.get(&id).map(|entry| HandleEntry {
            id: entry.id,
            fileid: entry.fileid,
            key: entry.key.clone(),
            path: path.to_owned(),
        })?;
        touch_locked(&mut state, id);
        Some(entry)
    }

    pub fn bind(&self, path: &str, stats: &Stats) -> HandleEntry {
        self.bind_observed(path, stats, false, BindSource::Authoritative)
            .expect("unconditional binding")
    }

    /// Bind and provisionally pin the entry under one table lock. A parallel
    /// rebind cannot retire a newly issued regular-file handle before the
    /// caller starts opening its retained backend descriptor.
    pub(crate) fn bind_pinned(&self, path: &str, stats: &Stats) -> HandleEntry {
        self.bind_observed(path, stats, true, BindSource::Authoritative)
            .expect("unconditional pinned binding")
    }

    pub(crate) fn bind_observed(
        &self,
        path: &str,
        stats: &Stats,
        pin: bool,
        source: BindSource,
    ) -> Result<HandleEntry, u64> {
        let key = if self.use_driver_ino && stats.ino > 0 {
            Some(format!("{}:{}", stats.dev, stats.ino))
        } else {
            None
        };
        let mut state = self.state.lock().expect("handle table lock");
        let previous = state.by_path.get(path).copied();
        let by_key = key
            .as_ref()
            .and_then(|value| state.by_key.get(value).copied());
        // A repeat LOOKUP already has both name indexes and any inode
        // key. Neither a new alias nor a keyless-to-keyed transition can
        // take this path. Move the formatted key into the result instead
        // of rebuilding the same strings and reinserting them under lock.
        if let Some(id) = previous
            && (key.is_none() || by_key == Some(id))
            && let Some(entry) = state.by_id.get_mut(&id)
            && entry.key == key
            && entry.fileid == if stats.ino > 0 { stats.ino } else { id }
        {
            if pin {
                entry.pins = entry.pins.saturating_add(1);
            }
            let fileid = entry.fileid;
            touch_locked(&mut state, id);
            enforce_limit_locked(&mut state, self.max_handles, id);
            drop(state);
            return Ok(HandleEntry {
                id,
                fileid,
                key,
                path: path.to_owned(),
            });
        }
        let same_file = previous.is_some_and(|id| {
            state.by_id.get(&id).is_some_and(|entry| {
                if !self.use_driver_ino {
                    // Keep aliases independent, but never pass a retained
                    // descriptor to a replacement at the same name.
                    id == ROOT_HANDLE_ID || stats.ino == 0 || stats.ino == entry.fileid
                } else {
                    entry.key.is_none() || entry.key == key
                }
            })
        });
        let reusable = by_key.or(previous.filter(|_| same_file));
        match (source, previous) {
            // Check under the same lock as the bind. An unseen hard link
            // may still identify a known inode, even when its original
            // path has disappeared. Zero denotes no previous binding.
            (BindSource::Existing, _) if reusable.is_none() => {
                // An observed replacement still invalidates the old alias,
                // including when the subsequent unlink fails.
                if let Some(old) = previous {
                    detach_replaced_locked(
                        &mut state,
                        old,
                        path,
                        self.stable_inode_ids.load(Ordering::Acquire),
                    );
                }
                return Err(previous.unwrap_or_default());
            }
            (BindSource::Observed, Some(current)) if reusable != Some(current) => {
                return Err(current);
            }
            (BindSource::Rechecked(expected), Some(current))
                if current != expected && reusable != Some(current) =>
            {
                return Err(current);
            }
            (BindSource::Rechecked(expected), None) => return Err(expected),
            _ => {}
        }
        let id = reusable.unwrap_or_else(|| {
            let id = state.next_id;
            state.next_id = state.next_id.saturating_add(1);
            state.by_id.insert(
                id,
                Entry {
                    id,
                    fileid: if stats.ino > 0 { stats.ino } else { id },
                    key: key.clone(),
                    paths: BTreeSet::new(),
                    pins: 0,
                    used: 0,
                },
            );
            id
        });
        // Adding an alias can change the first (canonical) path. A
        // repeated bind of the same inode and name leaves its view usable.
        if previous != Some(id) {
            state.invalidate_read(id);
        }
        if let Some(previous) = previous.filter(|old| *old != id) {
            // A retained descriptor still owns the old inode even after
            // another mount reuses this name. Keep its opaque handle alive
            // without leaving the new name or inode key bound to it.
            detach_replaced_locked(
                &mut state,
                previous,
                path,
                self.stable_inode_ids.load(Ordering::Acquire),
            );
        }
        let bound_key = if let Some(entry) = state.by_id.get_mut(&id) {
            if entry.key.is_none() {
                entry.key = key.clone();
            }
            entry.fileid = if stats.ino > 0 { stats.ino } else { id };
            entry.paths.insert(path.to_owned());
            if pin {
                entry.pins = entry.pins.saturating_add(1);
            }
            entry.key.clone()
        } else {
            None
        };
        state.by_path.insert(path.to_owned(), id);
        if let Some(key) = bound_key {
            state.by_key.insert(key, id);
        }
        touch_locked(&mut state, id);
        enforce_limit_locked(&mut state, self.max_handles, id);
        Ok(entry_locked(&state, id, path))
    }

    /// Hold an entry against LRU eviction while backend state refers to it.
    ///
    /// A retained descriptor can keep a displaced inode's opaque handle
    /// pathless until the descriptor closes. A missing entry makes this a
    /// no-op, which keeps teardown and error paths safe to balance.
    pub fn pin(&self, id: u64) {
        let _ = self.try_pin(id);
    }

    /// Atomically pin a live entry, so callers retaining a descriptor do not
    /// insert one for an ID that has already been retired by a concurrent bind.
    pub(crate) fn try_pin(&self, id: u64) -> bool {
        let mut state = self.state.lock().expect("handle table lock");
        let Some(entry) = state.by_id.get_mut(&id) else {
            return false;
        };
        entry.pins = entry.pins.saturating_add(1);
        if entry.pins == 1 && entry.used != 0 {
            let used = entry.used;
            state.lru.remove(&used);
        }
        true
    }

    /// Release one NFSv4 pin without allowing the count to underflow.
    pub fn unpin(&self, id: u64) {
        let mut state = self.state.lock().expect("handle table lock");
        if let Some(entry) = state.by_id.get_mut(&id)
            && entry.pins > 0
        {
            entry.pins -= 1;
            if entry.pins == 0 {
                let used = entry.used;
                if entry.paths.is_empty() {
                    drop_entry_locked(&mut state, id);
                } else if used != 0 {
                    // Unpin is not an access. Restore its actual recency.
                    state.lru.insert(used, id);
                }
            }
        }
        enforce_limit_locked(&mut state, self.max_handles, ROOT_HANDLE_ID);
    }

    pub fn forget(&self, path: &str) {
        self.forget_tree(path, None, |_| {});
    }

    #[cfg(test)]
    pub(crate) fn unlink_file(&self, path: &str, id: u64) -> bool {
        let mut removed = false;
        self.forget_tree(path, Some(id), |gone| removed |= gone == id);
        removed
    }

    /// Report each erased ID after unlocking. A surviving hard link keeps
    /// the binding and the descriptor. A delayed file unlink cannot sweep
    /// a replacement at the same path.
    pub(crate) fn forget_tree(
        &self,
        path: &str,
        removed_file: Option<u64>,
        mut removed: impl FnMut(u64),
    ) {
        let mut state = self.state.lock().expect("handle table lock");
        let mut direct = None;
        if let Some(id) = removed_file {
            if state.by_path.get(path) != Some(&id) {
                return;
            }
            // The common case of one file needs no retirement list.
            if detach_locked(&mut state, id, path) {
                direct = Some(id);
            }
        }
        // A file can replace a directory outside this session. Reuse the
        // extracted names for notifications, keeping only the last alias
        // of each ID erased by this sweep.
        let mut paths: Vec<_> = state
            .by_path
            .extract_if(|candidate, _| is_path_or_below(candidate, path))
            .collect();
        paths.retain(|(name, id)| detach_locked(&mut state, *id, name));
        drop(state);
        if let Some(id) = direct {
            removed(id);
        }
        for (_, id) in paths {
            removed(id);
        }
    }

    /// Remove a name without invalidating the opaque handle for the object.
    ///
    /// NFSv3 has no OPEN operation, so a server that wants POSIX unlink
    /// semantics must keep the backend object alive independently of the
    /// namespace name.  The caller owns that backend lifetime; this method
    /// only makes the filehandle path-less while retaining its identity for
    /// a held backend handle.  A new object is never allowed to inherit the
    /// old inode key after the last name is removed.
    pub fn orphan(&self, path: &str) -> Option<HandleEntry> {
        self.orphan_with(path, None, |entry| HandleEntry {
            id: entry.id,
            fileid: entry.fileid,
            key: entry.key.clone(),
            path: path.to_owned(),
        })
    }

    /// Report only the final alias of the identity selected by REMOVE.
    pub(crate) fn orphan_v4(&self, path: &str, id: u64) -> bool {
        self.orphan_with(path, Some(id), |entry| entry.paths.is_empty())
            .unwrap_or(false)
    }

    fn orphan_with<T>(
        &self,
        path: &str,
        expected: Option<u64>,
        inspect: impl FnOnce(&Entry) -> T,
    ) -> Option<T> {
        let mut state = self.state.lock().expect("handle table lock");
        let id = state.by_path.get(path).copied()?;
        if expected.is_some_and(|target| target != id) {
            return None;
        }
        detach_preserve_locked(&mut state, id, path);
        let HandleState { by_id, by_key, .. } = &mut *state;
        if let Some(entry) = by_id.get(&id)
            && entry.paths.is_empty()
            && let Some(key) = &entry.key
            && by_key.get(key) == Some(&id)
        {
            by_key.remove(key);
        }
        touch_locked(&mut state, id);
        enforce_limit_locked(&mut state, self.max_handles, id);
        state.by_id.get(&id).map(inspect)
    }

    /// The final v4 pin on an unlinked identity has gone. Invalidate its
    /// v3 binding before notifying the retained registry, just as forget_tree
    /// does. A late cold reader will see the missing id on publication.
    pub(crate) fn forget_orphan(&self, id: u64) -> bool {
        let mut state = self.state.lock().expect("handle table lock");
        if id == ROOT_HANDLE_ID
            || state
                .by_id
                .get(&id)
                .is_none_or(|entry| !entry.paths.is_empty())
        {
            return false;
        }
        drop_entry_locked(&mut state, id);
        true
    }

    /// Move all remembered names below `old_path` to `new_path` after a
    /// successful driver rename. The driver remains the authority for whether
    /// the operation was legal; this only preserves handle identity.
    pub fn remap(&self, old_path: &str, new_path: &str) {
        if old_path == new_path {
            return;
        }
        let mut state = self.state.lock().expect("handle table lock");
        // One scan, without formatting a prefix for any candidate.
        let mut affected = Vec::new();
        let mut destinations = Vec::new();
        for (name, &id) in &state.by_path {
            if is_path_or_below(name, old_path) {
                affected.push((name.clone(), id));
            }
            if is_path_or_below(name, new_path) {
                destinations.push((name.clone(), id));
            }
        }

        // A rename must preserve a handle even when its old name was the
        // entry's only remembered path. Remove the destination subtree first
        // (the filesystem rename has already decided what it replaced), then
        // move source names without allowing `detach_locked` to delete their
        // entries before the replacement name is installed.
        for (path, id) in destinations {
            detach_replaced_locked(
                &mut state,
                id,
                &path,
                self.stable_inode_ids.load(Ordering::Acquire),
            );
        }
        for (path, id) in affected {
            let suffix = path.strip_prefix(old_path).unwrap_or_default();
            let replacement = format!("{new_path}{suffix}");
            detach_preserve_locked(&mut state, id, &path);
            if let Some(entry) = state.by_id.get_mut(&id) {
                entry.paths.insert(replacement.clone());
                state.by_path.insert(replacement, id);
            }
            touch_locked(&mut state, id);
        }
    }

    pub fn clear(&self) {
        let root = Entry {
            id: ROOT_HANDLE_ID,
            fileid: ROOT_HANDLE_ID,
            key: None,
            paths: BTreeSet::from([String::from("/")]),
            pins: 0,
            used: 0,
        };
        let mut state = self.state.lock().expect("handle table lock");
        if let Some(slots) = &state.reads {
            for slot in slots.iter() {
                // Fills also hold the table cell. Once we see an empty
                // slot here it cannot be populated until clear releases it.
                // Avoid an ArcSwap exchange and reader scan in that case.
                #[cfg(feature = "sparse-handle-clear")]
                if slot.load().is_none() {
                    continue;
                }
                slot.store(None);
            }
        }
        // The verifier is fixed for this table. Never reuse an id from
        // before clear, even if a new binding has the same name and inode.
        state.by_id.clear();
        state.by_id.insert(ROOT_HANDLE_ID, root);
        state.by_path.clear();
        state.by_path.insert("/".to_owned(), ROOT_HANDLE_ID);
        state.by_key.clear();
        state.lru.clear();
        // A destroyed session can outlive its mount. Drop peak index
        // storage while keeping the root mapping usable for inspections.
        state.by_id.shrink_to_fit();
        state.by_path.shrink_to_fit();
        state.by_key.shrink_to_fit();
    }
}

impl Default for FileHandleTable {
    fn default() -> Self {
        Self::new(FileHandleTableOptions::default())
    }
}

fn entry_locked(state: &HandleState, id: u64, path: &str) -> HandleEntry {
    let entry = state.by_id.get(&id).expect("bound handle entry");
    HandleEntry {
        id,
        fileid: entry.fileid,
        key: entry.key.clone(),
        path: path.to_owned(),
    }
}

fn touch_locked(state: &mut HandleState, id: u64) {
    if state.next_use == 0 || id == ROOT_HANDLE_ID {
        return;
    }
    let Some(entry) = state.by_id.get_mut(&id) else {
        return;
    };
    let used = state.next_use;
    state.next_use += 1;
    let previous = std::mem::replace(&mut entry.used, used);
    // A bind can take the first pin and touch in the same critical
    // section. Remove any pre-pin index entry, keeping the new stamp.
    if previous != 0 {
        state.lru.remove(&previous);
    }
    if entry.pins == 0 {
        state.lru.insert(used, id);
    }
}

fn drop_entry_locked(state: &mut HandleState, id: u64) {
    state.invalidate_read(id);
    let Some(entry) = state.by_id.remove(&id) else {
        return;
    };
    let used = entry.used;
    for path in entry.paths {
        if state.by_path.get(&path) == Some(&id) {
            state.by_path.remove(&path);
        }
    }
    if let Some(key) = entry.key
        && state.by_key.get(&key) == Some(&id)
    {
        state.by_key.remove(&key);
    }
    state.lru.remove(&used);
}

fn enforce_limit_locked(state: &mut HandleState, max_handles: usize, protected: u64) {
    if max_handles == 0 {
        return;
    }
    while state.by_id.len() > max_handles {
        // At most the first two candidates matter. The entry being
        // returned may be protected, and every other one is evictable.
        let Some(victim) = state.lru.values().copied().find(|id| *id != protected) else {
            break;
        };
        debug_assert!(
            state
                .by_id
                .get(&victim)
                .is_some_and(|entry| entry.pins == 0)
        );
        drop_entry_locked(state, victim);
    }
}

fn detach_locked(state: &mut HandleState, id: u64, path: &str) -> bool {
    detach_preserve_locked(state, id, path);
    let remove = state
        .by_id
        .get(&id)
        .is_some_and(|entry| entry.paths.is_empty() && entry.id != ROOT_HANDLE_ID);
    if remove {
        drop_entry_locked(state, id);
    }
    remove
}

fn detach_replaced_locked(state: &mut HandleState, id: u64, path: &str, stable_inode_ids: bool) {
    detach_preserve_locked(state, id, path);
    let Some(entry) = state.by_id.get(&id) else {
        return;
    };
    if !entry.paths.is_empty() || id == ROOT_HANDLE_ID {
        return;
    }
    if stable_inode_ids {
        // Another server can rename this inode to an unknown alias before
        // placing a new inode at its old name. Its stable key lets a later
        // lookup reconnect the original opaque handle to the moved name.
        touch_locked(state, id);
    } else if entry.pins == 0 {
        drop_entry_locked(state, id);
    } else if let Some(key) = entry.key.as_ref()
        && state.by_key.get(key) == Some(&id)
    {
        // A replaced inode can outlive its name through OPEN, but a new
        // object must not inherit that orphan's identity via the inode key.
        state.by_key.remove(key);
    }
}

fn detach_preserve_locked(state: &mut HandleState, id: u64, path: &str) {
    state.invalidate_read(id);
    state.by_path.remove(path);
    if let Some(entry) = state.by_id.get_mut(&id) {
        entry.paths.remove(path);
    }
}

fn stale(message: &str) -> FsError {
    FsError::new(ErrorCode::Estale).with_message(format!("ESTALE: {message}"))
}

fn default_verifier() -> [u8; 8] {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64;
    let pid = std::process::id() as u64;
    (nanos ^ pid.rotate_left(17)).to_be_bytes()
}

#[derive(Debug, Clone)]
pub struct DirectorySnapshot {
    pub names: Vec<String>,
    pub verifier: Vec<u8>,
}

/// The cache of directory listings that READDIR continues from.
///
/// A fixed table of slots, one listing each, with no lock: a reader loads a
/// slot and a writer publishes into one with a compare-and-swap. Every slot
/// has a use stamp, and a new directory takes an empty slot or else the slot
/// with the lowest stamp, so for one caller at a time the least recently
/// used listing is the one replaced.
#[derive(Clone)]
pub struct DirectorySnapshots {
    state: Arc<SnapshotSlots>,
}

struct CachedSnapshot {
    id: u64,
    /// When this listing was stored, from `SnapshotSlots::clock`. Of two
    /// listings of one directory, the one with the higher value is newer.
    stored: u64,
    snapshot: DirectorySnapshot,
}

type Listing = Option<Arc<CachedSnapshot>>;

struct SnapshotSlots {
    /// The listings. This is the only authority on what is cached.
    listings: Box<[ArcSwapOption<CachedSnapshot>]>,
    /// For each slot, the directory id it holds plus one, or zero when it is
    /// empty. Comparing these is much cheaper than loading every listing,
    /// but a tag is written after its listing, so the tags are only trusted
    /// when `writers` shows that nothing was written while they were read.
    tags: Box<[AtomicU64]>,
    /// For each slot, when its listing was last stored or read.
    used: Box<[AtomicU64]>,
    /// Source of `used` and `CachedSnapshot::stored` values.
    clock: AtomicU64,
    /// The low bits count the writes in progress and the high bits count
    /// the writes that have finished, so the value is unchanged across a
    /// scan of `tags` only if no write overlapped the scan.
    writers: AtomicU64,
}

const WRITE_STARTED: u64 = 1;
const WRITES_IN_PROGRESS: u64 = (1 << 20) - 1;
const WRITE_FINISHED: u64 = (1 << 20) - WRITE_STARTED;

fn tag_of(id: u64) -> Option<u64> {
    id.checked_add(1)
}

fn same_listing(a: &Listing, b: &Listing) -> bool {
    a.as_ref().map(Arc::as_ptr) == b.as_ref().map(Arc::as_ptr)
}

impl SnapshotSlots {
    fn tick(&self) -> u64 {
        self.clock.fetch_add(1, Ordering::SeqCst) + 1
    }

    /// The `writers` value if no write is in progress.
    fn quiet(&self) -> Option<u64> {
        let writers = self.writers.load(Ordering::SeqCst);
        (writers & WRITES_IN_PROGRESS == 0).then_some(writers)
    }

    /// Make a slot's tag agree with its listing. Every writer calls this
    /// after it changes a slot. A writer leaves only after it has seen the
    /// listing its tag describes, so once the writers of a slot have all
    /// left, the tag is right.
    fn retag(&self, index: usize) {
        let tag_now = || {
            self.listings[index]
                .load()
                .as_ref()
                .map_or(0, |cached| cached.id + 1)
        };
        loop {
            let tag = tag_now();
            self.tags[index].store(tag, Ordering::SeqCst);
            if tag_now() == tag {
                return;
            }
        }
    }

    /// Replace what a slot holds, if it still holds `current`.
    fn publish(&self, index: usize, current: &Listing, new: Listing) -> bool {
        self.writers.fetch_add(WRITE_STARTED, Ordering::SeqCst);
        let previous = self.listings[index].compare_and_swap(current, new);
        let published = same_listing(&previous, current);
        if published {
            self.retag(index);
        }
        self.writers.fetch_add(WRITE_FINISHED, Ordering::SeqCst);
        published
    }

    /// The slot holding a directory's listing, and that listing. Callers
    /// that store one directory at the same moment can leave it in two slots
    /// until one of them tidies up; the newest of them is the one returned,
    /// so a caller never reads a listing older than one it has already seen.
    fn find(&self, id: u64, tag: u64) -> Option<(usize, Arc<CachedSnapshot>)> {
        if let Some(writers) = self.quiet() {
            let mut tagged = self
                .tags
                .iter()
                .enumerate()
                .filter(|(_, candidate)| candidate.load(Ordering::SeqCst) == tag)
                .map(|(index, _)| index);
            let (first, second) = (tagged.next(), tagged.next());
            if second.is_none() && self.writers.load(Ordering::SeqCst) == writers {
                let index = first?;
                if let Some(cached) = self.listings[index].load_full()
                    && cached.id == id
                {
                    return Some((index, cached));
                }
            }
        }
        // A write overlapped the look at the tags, or the directory is in
        // two slots: ask the listings.
        self.listings
            .iter()
            .enumerate()
            .filter_map(|(index, listing)| {
                listing
                    .load_full()
                    .filter(|cached| cached.id == id)
                    .map(|cached| (index, cached))
            })
            .max_by_key(|(_, cached)| cached.stored)
    }

    /// The slot a new listing of `id` should go in, with what it holds now:
    /// the slot that already holds the directory, else an empty slot, else
    /// the least recently used one. Also reports whether more than one slot
    /// holds the directory, which the caller must then put right.
    fn choose(&self, id: u64, tag: u64) -> (usize, Listing, bool) {
        if let Some(writers) = self.quiet() {
            let mut same = None;
            let mut crowded = false;
            let mut empty = None;
            for (index, candidate) in self.tags.iter().enumerate() {
                let candidate = candidate.load(Ordering::SeqCst);
                if candidate == tag {
                    crowded = same.is_some();
                    same = same.or(Some(index));
                } else if candidate == 0 && empty.is_none() {
                    empty = Some(index);
                }
            }
            let index = same.or(empty).or_else(|| {
                (0..self.used.len()).min_by_key(|index| self.used[*index].load(Ordering::SeqCst))
            });
            // Loaded before the check that nothing was written, so the
            // listing is the one the stamps were read against: a listing
            // published into this slot after that fails the caller's
            // compare-and-swap instead of being evicted the moment it lands.
            let current = index.map(|index| self.listings[index].load_full());
            if self.writers.load(Ordering::SeqCst) == writers
                && let (Some(index), Some(current)) = (index, current)
            {
                let holds = current.as_ref().map(|cached| cached.id);
                let as_seen = if same.is_some() {
                    holds == Some(id)
                } else if empty.is_some() {
                    holds.is_none()
                } else {
                    true
                };
                if as_seen {
                    return (index, current, crowded);
                }
            }
        }
        // A write overlapped the look at the tags: ask the listings.
        let mut same: Option<(usize, Listing)> = None;
        let mut crowded = false;
        let mut empty = None;
        let mut oldest: Option<(u64, usize, Listing)> = None;
        for (index, listing) in self.listings.iter().enumerate() {
            let current = listing.load_full();
            match &current {
                Some(cached) if cached.id == id => {
                    if same.is_some() {
                        crowded = true;
                    } else {
                        same = Some((index, current));
                    }
                }
                Some(_) => {
                    let used = self.used[index].load(Ordering::SeqCst);
                    if oldest.as_ref().is_none_or(|(least, ..)| used < *least) {
                        oldest = Some((used, index, current));
                    }
                }
                None => {
                    if empty.is_none() {
                        empty = Some(index);
                    }
                }
            }
        }
        match (same, empty, oldest) {
            (Some((index, current)), ..) => (index, current, crowded),
            (None, Some(index), _) => (index, None, false),
            (None, None, Some((_, index, current))) => (index, current, false),
            (None, None, None) => unreachable!("the snapshot table has at least one slot"),
        }
    }

    /// Callers that stored one directory at the same moment can each have
    /// picked a different slot. Keep the newest listing and empty every
    /// other slot that holds the directory, so it never has two listings to
    /// choose between. The newest listing is never the one removed: a
    /// listing is removed here only by a caller that has seen a newer one.
    fn drop_older_duplicate(&self, index: usize, cached: &Arc<CachedSnapshot>) {
        // The newest listing seen so far and its slot. It starts as the
        // caller's own, and every other slot is compared against it.
        let mut newest = (index, Arc::clone(cached));
        for (other, listing) in self.listings.iter().enumerate() {
            if other == index {
                continue;
            }
            loop {
                let found = listing.load_full();
                let Some(duplicate) = &found else {
                    break;
                };
                if duplicate.id != cached.id {
                    break;
                }
                if duplicate.stored > newest.1.stored {
                    // This one is newer: remove the one held until now and
                    // carry on, so that an older listing in a later slot is
                    // not left for a caller that may never come.
                    self.publish(newest.0, &Some(Arc::clone(&newest.1)), None);
                    newest = (other, Arc::clone(duplicate));
                    break;
                }
                if self.publish(other, &found, None) {
                    break;
                }
            }
        }
    }
}

impl std::fmt::Debug for DirectorySnapshots {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let cached = self
            .state
            .listings
            .iter()
            .filter_map(|listing| listing.load_full().map(|cached| cached.id))
            .collect::<Vec<_>>();
        f.debug_struct("DirectorySnapshots")
            .field("cached", &cached)
            .field("max", &self.state.listings.len())
            .finish()
    }
}

impl DirectorySnapshots {
    pub fn new(max: usize) -> Self {
        let max = max.max(1);
        Self {
            state: Arc::new(SnapshotSlots {
                listings: (0..max).map(|_| ArcSwapOption::const_empty()).collect(),
                tags: (0..max).map(|_| AtomicU64::new(0)).collect(),
                used: (0..max).map(|_| AtomicU64::new(0)).collect(),
                clock: AtomicU64::new(0),
                writers: AtomicU64::new(0),
            }),
        }
    }

    pub fn set(&self, id: u64, names: Vec<String>) -> DirectorySnapshot {
        let verifier = cookie_verifier(&names);
        let snapshot = DirectorySnapshot { names, verifier };
        // The one id that has no tag is never a handle id; do not cache it.
        let Some(tag) = tag_of(id) else {
            return snapshot;
        };
        let slots = &*self.state;
        let stored = slots.tick();
        let cached = Arc::new(CachedSnapshot {
            id,
            stored,
            snapshot,
        });
        let published = loop {
            let (index, current, crowded) = slots.choose(id, tag);
            // A caller that started later has already stored this directory.
            // Its listing is the newer one, so this one is not cached.
            if current
                .as_ref()
                .is_some_and(|held| held.id == id && held.stored > stored)
            {
                break None;
            }
            // Stamped before it is published, so that no other caller sees
            // the new listing in a slot that still looks unused.
            slots.used[index].fetch_max(stored, Ordering::SeqCst);
            if slots.publish(index, &current, Some(Arc::clone(&cached))) {
                break Some((index, crowded));
            }
        };
        if let Some((index, crowded)) = published {
            // The clock has moved only if another caller was at work between
            // the tick above and this one. A caller that stored this
            // directory in that time may have picked a different slot;
            // whichever of the two ticks last here is certain to see both
            // listings. A duplicate left by callers before that was seen
            // when the slot was chosen.
            let disturbed = slots.clock.fetch_add(1, Ordering::SeqCst) != stored;
            if crowded || disturbed {
                slots.drop_older_duplicate(index, &cached);
            }
        }
        // The listing is copied for the caller; the table keeps the original.
        cached.snapshot.clone()
    }

    pub fn get(&self, id: u64) -> Option<DirectorySnapshot> {
        let slots = &*self.state;
        let (index, cached) = slots.find(id, tag_of(id)?)?;
        slots.used[index].fetch_max(slots.tick(), Ordering::SeqCst);
        Some(cached.snapshot.clone())
    }

    pub fn invalidate(&self, id: u64) {
        let Some(tag) = tag_of(id) else {
            return;
        };
        let slots = &*self.state;
        while let Some((index, cached)) = slots.find(id, tag) {
            slots.publish(index, &Some(cached), None);
        }
    }

    pub fn clear(&self) {
        let slots = &*self.state;
        slots.writers.fetch_add(WRITE_STARTED, Ordering::SeqCst);
        for listing in slots.listings.iter() {
            listing.store(None);
        }
        for index in 0..slots.listings.len() {
            slots.retag(index);
        }
        slots.writers.fetch_add(WRITE_FINISHED, Ordering::SeqCst);
    }
}

pub fn cookie_verifier(names: &[String]) -> Vec<u8> {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for (index, name) in names.iter().enumerate() {
        if index != 0 {
            hash = hash.wrapping_mul(0x1000_0000_01b3);
        }
        for byte in name.as_bytes() {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x1000_0000_01b3);
        }
    }
    hash.to_be_bytes().to_vec()
}

/// Shared directory pages must invalidate cookies when an inode changes under
/// an unchanged name. The backend supplies these attributes from one guarded
/// namespace snapshot, so no independent path lookups enter this hash.
pub fn guarded_cookie_verifier(directory: &Stats, entries: &[GuardedDirectoryEntry]) -> Vec<u8> {
    const PRIME: u64 = 0x1000_0000_01b3;
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    let mut feed = |bytes: &[u8]| {
        for byte in bytes {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(PRIME);
        }
    };
    feed(&directory.dev.to_be_bytes());
    feed(&directory.ino.to_be_bytes());
    feed(&directory.ctime_ms.to_be_bytes());
    for entry in entries {
        feed(&(entry.name.len() as u64).to_be_bytes());
        feed(entry.name.as_bytes());
        feed(&entry.stats.dev.to_be_bytes());
        feed(&entry.stats.ino.to_be_bytes());
    }
    hash.to_be_bytes().to_vec()
}

pub fn same_verifier(a: &[u8], b: &[u8]) -> bool {
    a.len() == NFS3_COOKIEVERFSIZE && b.len() == NFS3_COOKIEVERFSIZE && a == b
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stats(ino: u64) -> Stats {
        Stats {
            dev: 1,
            ino,
            mode: mount_rs_core::types::S_IFREG | 0o644,
            nlink: 1,
            uid: 0,
            gid: 0,
            rdev: 0,
            size: 0,
            blksize: 4096,
            blocks: 0,
            atime_ms: 0,
            mtime_ms: 0,
            ctime_ms: 0,
            birthtime_ms: 0,
        }
    }

    #[test]
    fn same_backend_inode_requires_nonzero_matching_device_and_inode() {
        let source = stats(7);
        assert!(same_backend_inode(&source, &source));
        assert!(!same_backend_inode(&source, &stats(8)));
        let mut other_device = source.clone();
        other_device.dev = 2;
        assert!(!same_backend_inode(&source, &other_device));
        assert!(!same_backend_inode(&stats(0), &stats(0)));
    }

    fn read_view(table: &FileHandleTable, handle: &[u8]) -> Arc<ReadBinding> {
        let ReadEntry::Bound(view) = table.read_entry(handle).unwrap() else {
            panic!("expected an immutable local binding")
        };
        view
    }

    #[test]
    fn read_bindings_share_names_but_follow_aliases_and_invalidation() {
        let table = FileHandleTable::default();
        let writer = table.clone();
        let file = table.bind("/z", &stats(12));
        let handle = table.encode(&file);
        let original = read_view(&table, &handle);
        assert!(Arc::ptr_eq(&original, &read_view(&table, &handle)));
        writer.bind("/z", &stats(12));
        assert!(Arc::ptr_eq(&original, &read_view(&table, &handle)));
        writer.bind("/a", &stats(12));
        let first = read_view(&table, &handle);
        assert_eq!(first.entry.path, "/a");
        writer.remap("/a", "/b");
        assert!(!table.read_is_current(&first));
        assert_eq!(read_view(&table, &handle).entry.path, "/b");
        writer.forget("/b");
        assert_eq!(read_view(&table, &handle).entry.path, "/z");
        let held = read_view(&table, &handle);
        writer.pin(file.id);
        writer.orphan("/z").unwrap();
        assert!(!table.read_is_current(&held));
        assert!(
            matches!(table.read_entry(&handle), Ok(ReadEntry::Ordinary(entry)) if entry.path.is_empty())
        );
        writer.unpin(file.id);
        assert!(matches!(table.read_entry(&handle), Err(error) if error.code == ErrorCode::Estale));
        assert!(table.state.lock().unwrap().lru.is_empty());
    }

    #[test]
    fn local_binding_lives_only_until_the_last_observer_leaves() {
        let table = FileHandleTable::default();
        let file = table.bind("/old", &stats(10));
        let wire = table.encode(&file);
        let held = read_view(&table, &wire);
        let old = Arc::downgrade(&held);
        drop(held);

        let seen = table.with_bound_read(&wire, |view| {
            table.remap("/old", "/new");
            assert_eq!(view.entry.path, "/old");
            assert!(old.upgrade().is_some());
            assert!(table.with_bound_read(&wire, |_| Some(())).is_none());
            Some(view.entry.id)
        });
        assert_eq!(seen, Some(file.id));
        assert!(old.upgrade().is_none());
        assert_eq!(read_view(&table, &wire).entry.path, "/new");
    }

    #[test]
    fn long_names_stay_readable_without_residing_in_the_front() {
        let table = FileHandleTable::default();
        let at_limit = format!("/{}", "a".repeat(MAX_CACHED_NAME_BYTES - 1));
        let longer = format!("{at_limit}b");
        let first = table.bind(&at_limit, &stats(17));
        let second = table.bind(&longer, &stats(18));
        let first = table.encode(&first);
        let second = table.encode(&second);
        let _view = read_view(&table, &first);
        assert!(table.with_bound_read(&first, |_| Some(())).is_some());
        for _ in 0..2 {
            let entry = table.read_entry(&second).unwrap();
            assert!(matches!(&entry, ReadEntry::Ordinary(_)));
            assert_eq!(table.path_of(&entry).unwrap(), longer);
            assert!(table.with_bound_read(&second, |_| Some(())).is_none());
        }
    }

    #[test]
    fn read_slot_collision_does_not_retire_an_unrelated_live_alias() {
        let table = FileHandleTable::default();
        let first = table.bind("/first", &stats(10));
        let handle = table.encode(&first);
        let held = read_view(&table, &handle);
        for i in 1..READ_SLOTS {
            table.bind(&format!("/other-{i}"), &stats(100 + i as u64));
        }
        let last = table.bind("/last", &stats(11));
        assert_eq!(last.id - first.id, READ_SLOTS as u64);
        let other = read_view(&table, &table.encode(&last));
        assert_eq!(other.entry.path, "/last");
        assert!(table.read_is_current(&held));
        let mut changed = stats(10);
        changed.dev += 1;
        let replacement = table.bind("/first", &changed);
        assert_ne!(replacement.id, first.id);
        assert!(!table.read_is_current(&held));
        assert!(table.read_entry(&handle).is_err());
        assert!(table.read_is_current(&other));
        table.clear();
        assert!(!table.read_is_current(&other));
        assert!(table.read_entry(&table.encode(&last)).is_err());
    }

    #[test]
    fn capped_and_keyless_reads_preserve_recency_and_identity_rules() {
        let capped = FileHandleTable::new(FileHandleTableOptions {
            max_handles: Some(3),
            ..FileHandleTableOptions::default()
        });
        let first = capped.bind("/first", &stats(10));
        let second = capped.bind("/second", &stats(11));
        assert!(matches!(
            capped.read_entry(&capped.encode(&first)),
            Ok(ReadEntry::Ordinary(_))
        ));
        capped.bind("/third", &stats(12));
        assert!(capped.entry(first.id).is_some());
        assert!(capped.entry(second.id).is_none());

        for (use_driver_ino, ino) in [(false, 10), (true, 0)] {
            let table = FileHandleTable::new(FileHandleTableOptions {
                use_driver_ino,
                ..FileHandleTableOptions::default()
            });
            let file = table.bind("/file", &stats(ino));
            assert!(matches!(
                table.read_entry(&table.encode(&file)),
                Ok(ReadEntry::Ordinary(_))
            ));
        }
    }

    #[test]
    fn read_binding_rechecks_a_remote_alias_and_both_sides_of_a_rename() {
        let table = FileHandleTable::default();
        let a = table.bind("/a", &stats(10));
        let b = table.bind_pinned("/b", &stats(11));
        let aa = table.encode(&a);
        let bb = table.encode(&b);
        let av = read_view(&table, &aa);
        let bv = read_view(&table, &bb);
        table.remap("/a", "/b");
        assert!(!table.read_is_current(&av));
        assert!(!table.read_is_current(&bv));
        let moved = read_view(&table, &aa);
        assert_eq!(moved.entry.path, "/b");
        assert!(
            matches!(table.read_entry(&bb),Ok(ReadEntry::Ordinary(entry)) if entry.path.is_empty())
        );
        table.unpin(b.id);
        assert!(table.read_entry(&bb).is_err());
        table.discard_stale_alias(a.id, "/b", true);
        assert!(!table.read_is_current(&moved));
        assert_eq!(table.bind("/new", &stats(10)).id, a.id);
        assert_eq!(read_view(&table, &aa).entry.path, "/new");
    }

    #[test]
    fn clearing_a_table_does_not_revive_an_earlier_handle_or_view() {
        for max_handles in [None, Some(4)] {
            let table = FileHandleTable::new(FileHandleTableOptions {
                max_handles,
                ..FileHandleTableOptions::default()
            });
            let prior = table.bind("/path", &stats(9));
            let old = table.encode(&prior);
            let held = table.read_entry(&old).unwrap();
            table.clear();
            // The verifier does not change on clear. Even rebinding the
            // same name and inode must not resurrect the old opaque id.
            let fresh = table.bind("/path", &stats(9));
            assert_ne!(prior.id, fresh.id);
            assert!(table.decode(&old).is_err());
            if let ReadEntry::Bound(view) = held {
                assert!(!table.read_is_current(&view));
            }
            assert_eq!(table.resolve(&table.encode(&fresh)).unwrap(), "/path");
            table.clear();
            let unrelated = table.bind("/unrelated", &stats(10));
            assert_ne!(unrelated.id, fresh.id);
            assert!(table.decode(&table.encode(&fresh)).is_err());
        }
    }

    const OCCUPANCIES: [usize; 4] = [0, 1, READ_SLOTS / 2, READ_SLOTS];

    // Fix the number of indexed names. Vary only the number of populated
    // read slots, leaving holes between them until the table is half full.
    fn seed_read_slots(table: &FileHandleTable, count: usize) -> Vec<Vec<u8>> {
        let handles: Vec<_> = (0..READ_SLOTS)
            .map(|i| table.encode(&table.bind(&format!("/name-{i}"), &stats(i as u64 + 2))))
            .collect();
        for handle in handles
            .iter()
            .step_by(2)
            .chain(handles.iter().skip(1).step_by(2))
            .take(count)
        {
            drop(read_view(table, handle));
        }
        handles
    }

    #[test]
    #[ignore = "isolated handle-table clear timing"]
    fn bench_handle_clear_density() {
        const WARM: usize = 64;
        const SAMPLES: usize = 1024;
        let arm = if cfg!(feature = "sparse-handle-clear") {
            "sparse"
        } else {
            "base"
        };
        println!("\nNFS_CLEAR,arm,occupied,index,clear_ns");
        for count in OCCUPANCIES {
            let mut timings = Vec::with_capacity(SAMPLES);
            for i in 0..WARM + SAMPLES {
                let table = FileHandleTable::default();
                let _handles = seed_read_slots(&table, count);
                let slots = table.reads.as_ref().unwrap();
                assert_eq!(slots.iter().filter(|s| s.load().is_some()).count(), count);
                let begin = std::time::Instant::now();
                table.clear();
                let elapsed = begin.elapsed().as_nanos();
                assert_eq!(table.size(), 1);
                assert!(slots.iter().all(|s| s.load().is_none()));
                if i >= WARM {
                    timings.push(elapsed);
                }
            }
            for (i, ns) in timings.into_iter().enumerate() {
                println!("NFS_CLEAR,{arm},{count},{i},{ns}");
            }
        }
    }

    #[test]
    fn clear_retires_sparse_and_full_read_slots_across_clones() {
        for count in OCCUPANCIES {
            let table = FileHandleTable::default();
            let handles = seed_read_slots(&table, count);
            let bindings: Vec<_> = table
                .reads
                .as_ref()
                .unwrap()
                .iter()
                .filter_map(|slot| slot.load().as_ref().map(Arc::downgrade))
                .collect();
            assert_eq!(bindings.len(), count);
            assert!(bindings.iter().all(|view| view.upgrade().is_some()));

            let other = table.clone();
            other.clear();
            assert_eq!(table.size(), 1);
            assert!(bindings.iter().all(|view| view.upgrade().is_none()));
            for handle in &handles {
                assert!(table.with_bound_read(handle, |_| Some(())).is_none());
                assert!(matches!(table.read_entry(handle), Err(e) if e.code == ErrorCode::Estale));
            }
            // Including the never-populated case, the table still resets
            // its indices and preserves the root on a second clear.
            other.clear();
            assert_eq!(table.root().id, ROOT_HANDLE_ID);
        }
    }

    #[test]
    fn clear_and_refill_the_same_slot_during_a_borrowed_read() {
        let table = FileHandleTable::default();
        let writer = table.clone();
        let first = table.bind("/victim", &stats(7));
        let wire = table.encode(&first);
        let retired = Arc::downgrade(&read_view(&table, &wire));
        let seen = table.with_bound_read(&wire, |view| {
            writer.clear();
            assert!(retired.upgrade().is_some());
            assert!(table.with_bound_read(&wire, |_| Some(())).is_none());

            // Force the replacement into the exact slot still observed by
            // this callback. The old verifier and path alone cannot revive it.
            for i in 1..READ_SLOTS {
                writer.bind(&format!("/padding-{i}"), &stats(i as u64 + 100));
            }
            let fresh = writer.bind("/victim", &stats(8));
            assert_eq!(fresh.id - first.id, READ_SLOTS as u64);
            let new_wire = writer.encode(&fresh);
            let replacement = read_view(&table, &new_wire);
            assert_eq!(replacement.entry.fileid, 8);
            assert!(writer.read_is_current(&replacement));
            assert!(matches!(table.read_entry(&wire), Err(e) if e.code == ErrorCode::Estale));
            assert_eq!(view.entry.fileid, 7);
            Some((new_wire, replacement))
        });
        let (wire, held) = seen.unwrap();
        assert!(retired.upgrade().is_none());
        assert!(table.read_is_current(&held));
        writer.clear();
        assert!(!table.read_is_current(&held));
        assert!(table.with_bound_read(&wire, |_| Some(())).is_none());
        assert_eq!(held.entry.path, "/victim");
    }

    #[test]
    fn clearing_a_large_table_releases_its_index_storage() {
        let table = FileHandleTable::default();
        for ino in 2..1026 {
            table.bind(&format!("/file-{ino}"), &stats(ino));
        }
        assert_eq!(table.size(), 1025);
        table.clear();
        assert_eq!(table.size(), 1);
        assert_eq!(table.root().path, "/");
        let state = table.state.lock().unwrap();
        for capacity in [
            state.by_id.capacity(),
            state.by_path.capacity(),
            state.by_key.capacity(),
        ] {
            assert!(capacity < 128, "retained a large handle index: {capacity}");
        }
    }

    #[test]
    fn handles_reject_foreign_and_removed_names() {
        let table = FileHandleTable::new(FileHandleTableOptions::default());
        let entry = table.bind("/file", &stats(2));
        let handle = table.encode(&entry);
        assert_eq!(table.decode(&handle).unwrap().fileid, 2);
        let mut foreign = handle.clone();
        foreign[4] ^= 1;
        assert_eq!(table.decode(&foreign).unwrap_err().code, ErrorCode::Estale);
        table.forget("/file");
        assert_eq!(table.decode(&handle).unwrap_err().code, ErrorCode::Estale);
    }

    #[test]
    fn orphan_keeps_identity_but_not_a_resolvable_path() {
        let table = FileHandleTable::default();
        let entry = table.bind("/doomed", &stats(12));
        let handle = table.encode(&entry);

        let orphan = table.orphan("/doomed").expect("orphaned entry");
        assert_eq!(orphan.id, entry.id);
        assert_eq!(table.decode(&handle).unwrap().fileid, 12);
        assert_eq!(table.resolve(&handle).unwrap_err().code, ErrorCode::Estale);

        let replacement = table.bind("/doomed", &stats(13));
        assert_ne!(replacement.id, entry.id);
        assert_eq!(table.decode(&handle).unwrap().fileid, 12);
    }

    #[test]
    fn rechecked_name_cannot_displace_a_third_inode_or_revive_a_removed_one() {
        let table = FileHandleTable::default();
        let first = table.bind("/name", &stats(10));
        let observed = table.bind_observed("/name", &stats(11), true, BindSource::Observed);
        assert_eq!(observed.unwrap_err(), first.id);
        let later = table.bind("/name", &stats(12));
        let stale = table.bind_observed("/name", &stats(11), true, BindSource::Rechecked(first.id));
        assert_eq!(stale.unwrap_err(), later.id);
        assert_eq!(table.ids_at("/name"), Some((later.id, 12)));
        table.forget("/name");
        assert!(
            table
                .bind_observed("/name", &stats(11), true, BindSource::Rechecked(later.id))
                .is_err()
        );
        assert!(table.at("/name").is_none());
        assert_eq!(table.size(), 1);
    }

    #[test]
    fn hardlinks_share_identity_and_rename_preserves_handle() {
        let table = FileHandleTable::default();
        let first = table.bind("/a", &stats(9));
        let second = table.bind("/b", &stats(9));
        assert_eq!(first.id, second.id);
        let handle = table.encode(&first);
        table.remap("/a", "/c");
        assert_eq!(table.at("/c").unwrap().id, first.id);
        assert!(matches!(
            table.resolve(&handle).unwrap().as_str(),
            "/b" | "/c"
        ));
        assert_eq!(table.resolve(&table.encode(&second)).unwrap(), "/b");
    }

    #[test]
    fn entries_are_sorted_and_snapshot_live_handles() {
        let table = FileHandleTable::default();
        let second = table.bind("/second", &stats(2));
        let first = table.bind("/first", &stats(1));

        let entries = table.entries();
        assert_eq!(
            entries.iter().map(|entry| entry.id).collect::<Vec<_>>(),
            vec![ROOT_HANDLE_ID, second.id, first.id]
        );
        assert_eq!(entries[0], table.root());
        assert_eq!(entries[1].path, "/second");
        assert_eq!(entries[2].path, "/first");
    }

    #[test]
    fn repeated_bind_preserves_alias_pin_lru_and_identity_changes() {
        for use_driver_ino in [true, false] {
            let table = FileHandleTable::new(FileHandleTableOptions {
                use_driver_ino,
                max_handles: Some(3),
                ..FileHandleTableOptions::default()
            });
            let file = table.bind("/file", &stats(91));
            let victim = table.bind("/victim", &stats(92));
            assert_eq!(table.bind("/file", &stats(91)), file);
            table.bind("/third", &stats(93));
            assert!(table.entry(victim.id).is_none());
            assert_eq!(table.bind_pinned("/file", &stats(91)), file);
            let other = table.bind("/file", &stats(94));
            assert_ne!(other.id, file.id);
            assert!(table.entry(file.id).unwrap().path.is_empty());
            table.unpin(file.id);
            assert!(table.entry(file.id).is_none());
        }

        let table = FileHandleTable::default();
        let alias = table.bind("/z", &stats(11));
        assert_eq!(table.bind("/a", &stats(11)).id, alias.id);
        // Returning the first remembered path instead of the one supplied
        // would make /z open the wrong name after a concurrent replacement.
        assert_eq!(table.bind("/z", &stats(11)), alias);
        let keyless = table.bind("/other", &stats(0));
        assert_eq!(table.bind("/other", &stats(0)), keyless);
        let keyed = table.bind("/other", &stats(12));
        assert_eq!(keyed.id, keyless.id);
        assert_eq!(keyed.key.as_deref(), Some("1:12"));
        assert_eq!(keyed.fileid, 12);
        let mut moved = stats(12);
        moved.dev += 1;
        assert_ne!(table.bind("/other", &moved).id, keyed.id);
    }

    #[test]
    fn max_handles_evicts_oldest_entry_but_keeps_root_and_current_bind() {
        let table = FileHandleTable::new(FileHandleTableOptions {
            max_handles: Some(2),
            ..FileHandleTableOptions::default()
        });
        let old = table.bind("/old", &stats(2));
        let current = table.bind("/current", &stats(3));

        assert_eq!(table.size(), 2);
        assert!(table.at("/").is_some());
        assert!(table.at("/old").is_none());
        assert_eq!(table.at("/current").unwrap().id, current.id);
        assert_eq!(
            table.decode(&table.encode(&old)).unwrap_err().code,
            ErrorCode::Estale
        );
    }

    #[test]
    fn max_handles_uses_access_recency_and_respects_pins() {
        let table = FileHandleTable::new(FileHandleTableOptions {
            max_handles: Some(3),
            ..FileHandleTableOptions::default()
        });
        let first = table.bind("/first", &stats(2));
        let _second = table.bind("/second", &stats(3));
        assert!(table.at("/first").is_some());
        let _third = table.bind("/third", &stats(4));

        assert!(table.at("/first").is_some());
        assert!(table.at("/third").is_some());
        assert!(table.at("/second").is_none());

        table.pin(first.id);
        let fourth = table.bind("/fourth", &stats(5));
        assert!(table.at("/first").is_some());
        assert_eq!(table.at("/fourth").unwrap().id, fourth.id);
        assert!(table.at("/third").is_none());

        table.unpin(first.id);
        let fifth = table.bind("/fifth", &stats(6));
        assert_eq!(table.at("/fifth").unwrap().id, fifth.id);
        assert!(table.at("/first").is_none());
    }

    #[test]
    fn only_the_last_unpin_restores_the_original_or_updated_recency() {
        let table = FileHandleTable::new(FileHandleTableOptions {
            max_handles: Some(4),
            ..FileHandleTableOptions::default()
        });
        let a = table.bind("/a", &stats(10));
        let b = table.bind("/b", &stats(11));
        let c = table.bind("/c", &stats(12));
        table.pin(a.id);
        table.pin(a.id);
        assert_eq!(table.state.lock().unwrap().lru.len(), 2);
        table.unpin(a.id);
        assert_eq!(table.state.lock().unwrap().lru.len(), 2);
        table.unpin(a.id);
        assert_eq!(table.state.lock().unwrap().lru.len(), 3);
        table.bind("/d", &stats(13));
        assert!(table.entry(a.id).is_none(), "unpin did not refresh /a");

        table.pin(b.id);
        assert_eq!(table.decode(&table.encode(&b)).unwrap(), b);
        assert_eq!(table.state.lock().unwrap().lru.len(), 2);
        table.unpin(b.id);
        table.bind("/e", &stats(14));
        assert!(
            table.entry(c.id).is_none(),
            "decode refreshed /b while pinned"
        );
        assert!(table.entry(b.id).is_some());
    }

    #[test]
    fn soft_cap_scans_only_unpinned_entries_when_every_descriptor_is_retained() {
        let table = FileHandleTable::new(FileHandleTableOptions {
            max_handles: Some(4),
            ..FileHandleTableOptions::default()
        });
        let entries: Vec<_> = (1..=1024)
            .map(|i| table.bind_pinned(&format!("/item-{i}"), &stats(100 + i)))
            .collect();
        assert_eq!(table.size(), entries.len() + 1);
        assert!(table.state.lock().unwrap().lru.is_empty());
        let extra = table.bind("/next", &stats(3000));
        assert_eq!(table.state.lock().unwrap().lru.len(), 1);
        assert_eq!(table.bind_pinned("/next", &stats(3000)), extra);
        assert!(table.state.lock().unwrap().lru.is_empty());
        table.unpin(extra.id);
        assert!(table.entry(extra.id).is_none());
        for entry in &entries {
            table.unpin(entry.id);
        }
        assert_eq!(table.size(), 4);
        assert_eq!(table.state.lock().unwrap().lru.len(), 3);
        for entry in entries.iter().rev().take(3) {
            assert!(table.entry(entry.id).is_some());
        }
    }

    #[test]
    fn using_a_handle_does_not_scan_the_whole_table() {
        // Every NFS operation decodes a handle. A crawl leaves one entry per
        // file, so a cost per use that grows with the table makes the whole
        // mount slow down as it is used. Linear cost here is tens of seconds.
        const HANDLES: u64 = 100_000;
        let table = FileHandleTable::default();
        let handles: Vec<Vec<u8>> = (0..HANDLES)
            .map(|index| table.encode(&table.bind(&format!("/f{index}"), &stats(100 + index))))
            .collect();
        let start = std::time::Instant::now();
        for handle in &handles {
            table.decode(handle).unwrap();
        }
        let elapsed = start.elapsed();
        assert!(
            elapsed < std::time::Duration::from_secs(5),
            "decoding {HANDLES} handles took {elapsed:?}"
        );
    }

    #[test]
    fn namespace_scans_match_components_and_preserve_unrelated_aliases() {
        let table = FileHandleTable::default();
        let source = table.bind("/δ", &stats(2));
        let child = table.bind("/δ/bin/data", &stats(3));
        let alias = table.bind("/keep", &stats(3));
        let neighbour = table.bind("/δx/bin/data", &stats(4));
        let displaced = table.bind("/new/bin", &stats(5));
        let outside = table.bind("/newer/bin", &stats(6));
        assert_eq!(alias.id, child.id);
        let old = read_view(&table, &table.encode(&source));
        let gone = read_view(&table, &table.encode(&displaced));
        let untouched = read_view(&table, &table.encode(&outside));

        table.remap("/δ", "/new");
        assert!(!table.read_is_current(&old));
        assert!(!table.read_is_current(&gone));
        assert_eq!(table.at("/new").unwrap().id, source.id);
        assert_eq!(table.at("/new/bin/data").unwrap().id, child.id);
        assert!(table.at("/δ").is_none());
        assert!(table.at("/new/bin").is_none());
        table.forget("/new");
        assert!(table.at("/new").is_none());
        assert!(table.at("/new/bin/data").is_none());
        assert_eq!(table.at("/keep"), Some(alias));
        assert_eq!(table.at("/δx/bin/data"), Some(neighbour));
        assert_eq!(table.at("/newer/bin"), Some(outside));
        assert!(table.read_is_current(&untouched));
    }

    #[test]
    fn rename_preserves_a_single_path_handle() {
        let table = FileHandleTable::default();
        let entry = table.bind("/a", &stats(11));
        let handle = table.encode(&entry);

        table.remap("/a", "/b");

        assert_eq!(table.resolve(&handle).unwrap(), "/b");
        assert_eq!(table.at("/b").unwrap().id, entry.id);
    }

    #[test]
    fn v4_remove_retires_the_last_name_without_disturbing_a_new_binding() {
        let table = FileHandleTable::default();
        table.trust_stable_inode_ids();
        let old = table.bind_pinned("/name", &stats(12));
        let alias = table.bind_pinned("/alias", &stats(12));
        assert_eq!(old.id, alias.id);
        let file = table.encode(&old);
        table.unlink_file("/name", old.id);
        assert_eq!(table.resolve(&file).unwrap(), "/alias");
        table.unlink_file("/alias", old.id);
        assert!(table.resolve(&file).is_err());
        let replacement = table.bind("/name", &stats(12));
        assert_ne!(replacement.id, old.id);
        // A delayed removal of the old ID cannot detach its replacement.
        table.unlink_file("/name", old.id);
        assert_eq!(table.decode(&file).unwrap_err().code, ErrorCode::Estale);
        table.unpin(old.id);
        table.unpin(old.id);
        assert_eq!(table.decode(&file).unwrap_err().code, ErrorCode::Estale);
        assert_eq!(table.at("/name").unwrap().id, replacement.id);
    }

    #[test]
    fn removal_notifies_once_per_erased_id_after_unlock() {
        let table = FileHandleTable::default();
        let child = table.bind_pinned("/dir/child", &stats(11));
        table.bind("/dir/sub/link", &stats(11));
        let other = table.bind_pinned("/dir/other", &stats(12));
        table.bind("/outside", &stats(12));
        let file = table.bind_pinned("/dir", &stats(13));
        let mut retired = Vec::new();
        table.forget_tree("/dir", Some(file.id), |id| {
            assert!(
                table.state.try_lock().is_some(),
                "callback under table lock"
            );
            assert!(!table.contains_id(id));
            retired.push(id);
        });
        retired.sort_unstable();
        assert_eq!(retired, [child.id, file.id]);
        assert_eq!(table.at("/outside").unwrap().id, other.id);

        // A delayed unlink must not sweep a new parent or its children,
        // even if the backend immediately recycles both inode numbers.
        let next = table.bind("/dir", &stats(13));
        let fresh = table.bind("/dir/child", &stats(11));
        assert_ne!(next.id, file.id);
        assert_ne!(fresh.id, child.id);
        table.forget_tree("/dir", Some(file.id), |_| panic!("stale sweep"));
        assert_eq!(table.at("/dir").unwrap().id, next.id);
        assert_eq!(table.at("/dir/child").unwrap().id, fresh.id);
    }

    #[test]
    fn v4_remove_invalidates_old_descendants_when_a_file_replaced_a_directory() {
        let table = FileHandleTable::default();
        let mut directory = stats(10);
        directory.mode = mount_rs_core::types::S_IFDIR | 0o755;
        table.bind("/name", &directory);
        let old_child = table.bind("/name/child", &stats(11));
        let neighbor = table.bind("/name2/child", &stats(12));
        // A directory was moved and replaced outside this session.
        let file = table.bind_pinned("/name", &stats(13));
        table.unlink_file("/name", file.id);
        assert!(table.entry(old_child.id).is_none());
        assert!(table.entry(file.id).is_none());
        assert_eq!(table.at("/name2/child").unwrap().id, neighbor.id);
        table.unpin(file.id);
        assert!(table.entry(file.id).is_none());
    }

    #[test]
    fn rename_replacing_a_pinned_destination_keeps_its_handle_pathless() {
        let table = FileHandleTable::default();
        let source = table.bind("/source", &stats(11));
        let destination = table.bind("/destination", &stats(12));
        let held_handle = table.encode(&destination);
        table.pin(destination.id);

        table.remap("/source", "/destination");

        assert_eq!(table.at("/destination").unwrap().id, source.id);
        assert_eq!(table.decode(&held_handle).unwrap().id, destination.id);
        assert_eq!(
            table.resolve(&held_handle).unwrap_err().code,
            ErrorCode::Estale
        );
        let replacement = table.bind("/other-name", &stats(12));
        assert_ne!(replacement.id, destination.id);
        table.unpin(destination.id);
        assert_eq!(
            table.decode(&held_handle).unwrap_err().code,
            ErrorCode::Estale
        );
    }

    #[test]
    fn bind_replacing_a_pinned_name_keeps_the_old_handle_pathless() {
        let table = FileHandleTable::default();
        let old = table.bind("/file", &stats(12));
        let held_handle = table.encode(&old);
        table.pin(old.id);

        let replacement = table.bind("/file", &stats(13));

        assert_ne!(replacement.id, old.id);
        assert_eq!(table.at("/file").unwrap().id, replacement.id);
        assert_eq!(table.decode(&held_handle).unwrap().id, old.id);
        assert_eq!(
            table.resolve(&held_handle).unwrap_err().code,
            ErrorCode::Estale
        );
        // An orphaned file must not adopt a later name through its old key.
        assert_ne!(table.bind("/other", &stats(12)).id, old.id);

        table.unpin(old.id);
        assert_eq!(
            table.decode(&held_handle).unwrap_err().code,
            ErrorCode::Estale
        );
    }

    #[test]
    fn bind_pinned_closes_the_gap_before_a_descriptor_can_be_retained() {
        let table = FileHandleTable::default();
        let old = table.bind_pinned("/file", &stats(12));
        let held_handle = table.encode(&old);

        let replacement = table.bind("/file", &stats(13));

        assert_ne!(replacement.id, old.id);
        assert_eq!(table.decode(&held_handle).unwrap().id, old.id);
        table.unpin(old.id);
        assert_eq!(
            table.decode(&held_handle).unwrap_err().code,
            ErrorCode::Estale
        );
    }

    #[test]
    fn stable_inode_keys_reconnect_a_remote_move_after_name_replacement() {
        let table = FileHandleTable::default();
        table.trust_stable_inode_ids();
        let old = table.bind_pinned("/file", &stats(12));
        let held_handle = table.encode(&old);

        let replacement = table.bind("/file", &stats(13));
        let moved = table.bind("/moved", &stats(12));

        assert_ne!(replacement.id, old.id);
        assert_eq!(moved.id, old.id);
        assert_eq!(table.resolve(&held_handle).unwrap(), "/moved");
        table.unpin(old.id);
        assert_eq!(table.decode(&held_handle).unwrap().id, old.id);
    }

    #[test]
    fn stable_inode_keys_reconnect_unpinned_directory_handles_too() {
        let table = FileHandleTable::default();
        table.trust_stable_inode_ids();
        let old = table.bind("/dir", &stats(12));

        table.bind("/dir", &stats(13));
        let moved = table.bind("/new-dir", &stats(12));

        assert_eq!(moved.id, old.id);
        assert_eq!(table.resolve(&table.encode(&old)).unwrap(), "/new-dir");
    }

    /// `bind_pinned` returns a handle that is already pinned. If binding and
    /// pinning were two steps, a bind on another thread could push the table
    /// over its limit between them and evict the new handle, and the decode
    /// below would fail.
    #[test]
    fn pinned_handles_survive_concurrent_binds_at_a_small_limit() {
        const MAX: usize = 4;
        const THREADS: u64 = 4;
        const ROUNDS: u64 = 3_000;
        let table = FileHandleTable::new(FileHandleTableOptions {
            max_handles: Some(MAX),
            ..FileHandleTableOptions::default()
        });
        std::thread::scope(|scope| {
            for thread in 0..THREADS {
                let table = &table;
                scope.spawn(move || {
                    let path = format!("/pinned-{thread}");
                    for round in 0..ROUNDS {
                        // Every other round the name refers to a new file.
                        let ino = (thread + 1) * 1_000_000 + round / 2;
                        let entry = table.bind_pinned(&path, &stats(ino));
                        let handle = table.encode(&entry);
                        for _ in 0..4 {
                            let decoded =
                                table.decode(&handle).expect("a pinned handle was evicted");
                            assert_eq!(decoded.id, entry.id);
                            assert_eq!(decoded.fileid, ino);
                            std::thread::yield_now();
                        }
                        table.unpin(entry.id);
                    }
                });
                scope.spawn(move || {
                    for round in 0..ROUNDS {
                        let ino = (thread + 1) * 1_000_000_000 + round;
                        table.bind(&format!("/churn-{thread}-{round}"), &stats(ino));
                        if round % 8 == 0 {
                            // Give a pinned name to a different file.
                            table.bind(
                                &format!("/pinned-{}", round % THREADS),
                                &stats(ino + 500_000_000),
                            );
                        }
                    }
                });
            }
        });
        // Nothing is pinned now, so the next bind brings the table back
        // within its limit.
        table.bind("/last", &stats(7));
        assert!(table.size() <= MAX, "{} handles", table.size());
        assert!(table.at("/").is_some());
        assert!(table.at("/last").is_some());
    }

    #[test]
    fn cookie_changes_with_directory_contents() {
        let one = cookie_verifier(&["a".to_owned(), "b".to_owned()]);
        let two = cookie_verifier(&["a".to_owned(), "c".to_owned()]);
        assert_ne!(one, two);
        assert!(same_verifier(&one, &one));
    }

    #[test]
    fn snapshots_preserve_driver_order_and_refresh_lru_on_read() {
        let snapshots = DirectorySnapshots::new(2);
        let first = snapshots.set(1, vec!["z".to_owned(), "a".to_owned()]);
        assert_eq!(first.names, vec!["z".to_owned(), "a".to_owned()]);
        snapshots.set(2, vec!["b".to_owned()]);
        assert!(snapshots.get(1).is_some());
        snapshots.set(3, vec!["c".to_owned()]);
        assert!(snapshots.get(1).is_some());
        assert!(snapshots.get(2).is_none());
    }

    #[test]
    fn snapshots_evict_in_least_recently_used_order() {
        let snapshots = DirectorySnapshots::new(3);
        for id in 1..=3 {
            snapshots.set(id, vec![id.to_string()]);
        }
        // Reading 1 and storing 2 again leave 3 the least recently used.
        assert!(snapshots.get(1).is_some());
        snapshots.set(2, vec!["again".to_owned()]);
        snapshots.set(4, vec!["4".to_owned()]);
        assert!(snapshots.get(3).is_none());
        assert_eq!(snapshots.get(2).unwrap().names, vec!["again".to_owned()]);
        // Now 1 is the oldest, and an invalidated slot is reused first.
        snapshots.invalidate(4);
        assert!(snapshots.get(4).is_none());
        snapshots.set(5, vec!["5".to_owned()]);
        assert!(snapshots.get(1).is_some());
        snapshots.set(6, vec!["6".to_owned()]);
        assert!(snapshots.get(2).is_none());
        for id in [1, 5, 6] {
            assert!(snapshots.get(id).is_some(), "{id}");
        }
        snapshots.clear();
        for id in 1..=6 {
            assert!(snapshots.get(id).is_none(), "{id}");
        }
        assert!(snapshots.get(u64::MAX).is_none());
        snapshots.set(u64::MAX, vec!["uncached".to_owned()]);
        assert!(snapshots.get(u64::MAX).is_none());
    }

    /// Put a listing of `id` straight into a slot, as a caller that picked
    /// that slot before another caller stored the same directory would.
    fn place(snapshots: &DirectorySnapshots, index: usize, id: u64, stored: u64, name: &str) {
        let slots = &*snapshots.state;
        let current = slots.listings[index].load_full();
        let names = vec![name.to_owned()];
        let cached = Arc::new(CachedSnapshot {
            id,
            stored,
            snapshot: DirectorySnapshot {
                verifier: cookie_verifier(&names),
                names,
            },
        });
        assert!(slots.publish(index, &current, Some(cached)));
    }

    #[test]
    fn a_directory_in_two_slots_reads_as_its_newest_listing() {
        // The older listing sits in the lower slot, where a search that
        // stopped at the first match would find it.
        let snapshots = DirectorySnapshots::new(3);
        place(&snapshots, 0, 7, 1, "older");
        place(&snapshots, 2, 7, 2, "newer");
        assert_eq!(snapshots.get(7).expect("cached").names, ["newer"]);
        snapshots.invalidate(7);
        assert!(snapshots.get(7).is_none());
    }

    #[test]
    fn tidying_duplicates_goes_on_past_a_newer_listing() {
        // The caller's own listing is the middle one. It meets the newest
        // first and must still remove the oldest behind it; otherwise
        // removing the newest would bring the oldest back.
        let snapshots = DirectorySnapshots::new(3);
        place(&snapshots, 0, 7, 3, "newest");
        place(&snapshots, 1, 7, 2, "own");
        place(&snapshots, 2, 7, 1, "oldest");
        let slots = &*snapshots.state;
        let own = slots.listings[1].load_full().expect("placed");
        slots.drop_older_duplicate(1, &own);
        let left = slots
            .listings
            .iter()
            .map(|listing| listing.load_full().map(|cached| cached.stored))
            .collect::<Vec<_>>();
        assert_eq!(left, [Some(3), None, None]);
    }

    /// What the lock gave the snapshot cache, checked while eight threads
    /// use a cache too small for them: a listing is only ever returned for
    /// the directory it was stored under; a caller that stores a directory
    /// nobody else stores reads back that listing or nothing, never an older
    /// one; a directory that was invalidated is gone; and once the threads
    /// stop, no directory is cached twice.
    #[test]
    fn snapshots_stay_exact_under_concurrent_use() {
        const SLOTS: usize = 4;
        const THREADS: u64 = 8;
        const ROUNDS: u64 = 4_000;
        const SHARED: u64 = 6;
        let snapshots = DirectorySnapshots::new(SLOTS);
        std::thread::scope(|scope| {
            for thread in 0..THREADS {
                let snapshots = &snapshots;
                scope.spawn(move || {
                    let own = 1_000 + thread;
                    for round in 0..ROUNDS {
                        let shared = (round * 7 + thread) % SHARED;
                        let stored = snapshots.set(
                            shared,
                            vec![shared.to_string(), format!("{thread}-{round}")],
                        );
                        assert_eq!(stored.names[0], shared.to_string());
                        let other = (shared + 1) % SHARED;
                        if let Some(found) = snapshots.get(other) {
                            assert_eq!(found.names[0], other.to_string());
                            assert_eq!(found.verifier, cookie_verifier(&found.names));
                        }
                        let latest = vec![own.to_string(), round.to_string()];
                        snapshots.set(own, latest.clone());
                        if let Some(found) = snapshots.get(own) {
                            assert_eq!(found.names, latest);
                        }
                        if round % 3 == 0 {
                            snapshots.invalidate(own);
                            assert!(snapshots.get(own).is_none());
                        }
                        if round % 5 == 0 {
                            snapshots.invalidate(shared);
                        }
                    }
                });
            }
        });
        let slots = &*snapshots.state;
        let mut cached = Vec::new();
        for (index, listing) in slots.listings.iter().enumerate() {
            let id = listing.load_full().map(|cached| cached.id);
            assert_eq!(
                slots.tags[index].load(Ordering::SeqCst),
                id.map_or(0, |id| id + 1),
                "slot {index}"
            );
            cached.extend(id);
        }
        let distinct = cached.iter().collect::<std::collections::BTreeSet<_>>();
        assert_eq!(distinct.len(), cached.len(), "{cached:?}");
        assert_eq!(slots.writers.load(Ordering::SeqCst) & WRITES_IN_PROGRESS, 0);
        // With the threads gone the cache behaves as it does for one caller.
        snapshots.set(1, vec!["fresh".to_owned()]);
        assert_eq!(snapshots.get(1).unwrap().names, vec!["fresh".to_owned()]);
        snapshots.invalidate(1);
        assert!(snapshots.get(1).is_none());
    }

    /// Callers that store one directory at the same moment, while slots
    /// ahead of them are being emptied, can each pick a different slot. The
    /// directory must still end up cached once, or a later read could be
    /// given the older of two listings.
    #[test]
    fn snapshots_stored_at_the_same_moment_are_cached_once() {
        const SETTERS: u64 = 4;
        const FILLERS: u64 = 4;
        let snapshots = DirectorySnapshots::new(16);
        for round in 0..2_000_u64 {
            snapshots.clear();
            for filler in 0..FILLERS {
                snapshots.set(filler, vec!["filler".to_owned()]);
            }
            let directory = 1_000 + round;
            let start = std::sync::Barrier::new((SETTERS + FILLERS) as usize);
            std::thread::scope(|scope| {
                for setter in 0..SETTERS {
                    let (snapshots, start) = (&snapshots, &start);
                    scope.spawn(move || {
                        start.wait();
                        snapshots.set(directory, vec![setter.to_string()]);
                    });
                }
                for filler in 0..FILLERS {
                    let (snapshots, start) = (&snapshots, &start);
                    scope.spawn(move || {
                        start.wait();
                        snapshots.invalidate(filler);
                    });
                }
            });
            let slots = &*snapshots.state;
            let holders = slots
                .listings
                .iter()
                .filter(|listing| {
                    listing
                        .load_full()
                        .is_some_and(|cached| cached.id == directory)
                })
                .count();
            assert_eq!(holders, 1, "round {round}");
            for (index, listing) in slots.listings.iter().enumerate() {
                assert_eq!(
                    slots.tags[index].load(Ordering::SeqCst),
                    listing.load_full().map_or(0, |cached| cached.id + 1),
                    "round {round} slot {index}"
                );
            }
            assert!(snapshots.get(directory).is_some());
        }
    }

    /// Benchmark for the directory-snapshot cache: READDIR continuation on a
    /// cached listing (`get`), a re-list of a cached directory (`set_same`)
    /// and a listing of a new directory into a full cache (`set_new`).
    /// Latencies are per-operation averages over batches of 100, because one
    /// operation is shorter than the clock tick on some hosts.
    ///
    ///
    /// These numbers are why the cell stays. A lock-free replacement (an
    /// atomically published persistent trie holding the map and the order)
    /// was built and measured against the cell with the listing copy taken
    /// out of both: for one caller a `set_new` took 1.7 to 2.4 microseconds
    /// against 1.2 to 1.3, although eight callers at once ran 2 to 7 times
    /// faster. A READDIR that starts a listing always does one `set`.
    ///
    /// `cargo test --release -p mount-rs-nfs --lib -- --ignored --nocapture bench_directory_snapshots`
    #[test]
    #[ignore = "benchmark"]
    fn bench_directory_snapshots() {
        use std::sync::Barrier;
        use std::time::Instant;

        const BATCH: usize = 100;
        fn listing(seed: u64) -> Vec<String> {
            (0..32).map(|i| format!("entry-{seed:04}-{i:02}")).collect()
        }
        fn run(op: &'static str, cached: u64, threads: usize, batches: usize) {
            let snapshots = DirectorySnapshots::new(cached as usize);
            for id in 0..cached {
                snapshots.set(id, listing(id));
            }
            let barrier = Arc::new(Barrier::new(threads + 1));
            let workers = (0..threads)
                .map(|thread| {
                    let snapshots = snapshots.clone();
                    let barrier = Arc::clone(&barrier);
                    std::thread::spawn(move || {
                        let mut samples = Vec::with_capacity(batches);
                        let mut random = 0x9e37_79b9_7f4a_7c15_u64 ^ (thread as u64) << 32;
                        let mut fresh = cached + (thread as u64 + 1) * 1_000_000_000;
                        barrier.wait();
                        for _ in 0..batches {
                            let mut inputs = Vec::with_capacity(BATCH);
                            for _ in 0..BATCH {
                                random = random
                                    .wrapping_mul(6_364_136_223_846_793_005)
                                    .wrapping_add(1_442_695_040_888_963_407);
                                let existing = (random >> 33) % cached;
                                match op {
                                    "get" => inputs.push((existing, Vec::new())),
                                    "set_same" => inputs.push((existing, listing(existing))),
                                    _ => {
                                        fresh += 1;
                                        inputs.push((fresh, listing(fresh)));
                                    }
                                }
                            }
                            let started = Instant::now();
                            for (id, names) in inputs {
                                if op == "get" {
                                    std::hint::black_box(snapshots.get(id));
                                } else {
                                    std::hint::black_box(snapshots.set(id, names));
                                }
                            }
                            samples.push(started.elapsed().as_nanos() as u64 / BATCH as u64);
                        }
                        samples
                    })
                })
                .collect::<Vec<_>>();
            barrier.wait();
            let started = Instant::now();
            let mut samples = Vec::new();
            for worker in workers {
                samples.extend(worker.join().unwrap());
            }
            let wall = started.elapsed();
            samples.sort_unstable();
            // Wall time includes preparing the inputs, so the rate is taken
            // from the time spent inside the operations.
            let busy: u64 = samples.iter().sum::<u64>() * BATCH as u64;
            let ops = (samples.len() * BATCH) as f64;
            println!(
                "snapbench op={op} cached={cached} threads={threads} ops/s={:.0} mean={:.0}ns p50={}ns p99={}ns wall={:?}",
                ops * threads as f64 / (busy as f64 / 1e9),
                busy as f64 / ops,
                samples[samples.len() / 2],
                samples[samples.len() * 99 / 100],
                wall,
            );
        }
        for round in 0..3 {
            println!("snapbench round={round}");
            for op in ["get", "set_same", "set_new"] {
                for cached in [1_u64, 64, 1_000] {
                    for threads in [1_usize, 8] {
                        run(op, cached, threads, if op == "get" { 2_000 } else { 1_000 });
                    }
                }
            }
        }
    }

    /// Benchmark for the handle table. `hot` is the NFSv3 path for a file the
    /// table already knows: bind and pin its name, decode the handle the
    /// client sends back, release the pin. `evict` binds a name the table
    /// has not seen into a table that is at its `max_handles` limit, so each
    /// bind also retires the least recently used entry. One operation is the
    /// whole bind, decode and unpin; latencies are averages over batches of
    /// 100.
    ///
    /// `cargo test --release -p mount-rs-nfs --lib -- --ignored --nocapture bench_handle_table`
    #[test]
    #[ignore = "benchmark"]
    fn bench_handle_table() {
        use std::sync::Barrier;
        use std::time::Instant;

        const BATCH: usize = 100;
        const ENTRIES: u64 = 4_096;
        fn run(op: &'static str, threads: usize, batches: usize) {
            let table = FileHandleTable::new(FileHandleTableOptions {
                max_handles: (op == "evict").then_some(ENTRIES as usize + 1),
                ..FileHandleTableOptions::default()
            });
            for index in 0..ENTRIES {
                table.bind(&format!("/dir/file-{index:05}"), &stats(100 + index));
            }
            let barrier = Arc::new(Barrier::new(threads + 1));
            let workers = (0..threads)
                .map(|thread| {
                    let table = table.clone();
                    let barrier = Arc::clone(&barrier);
                    std::thread::spawn(move || {
                        let mut samples = Vec::with_capacity(batches);
                        let mut random = 0x9e37_79b9_7f4a_7c15_u64 ^ (thread as u64) << 32;
                        let mut fresh = (thread as u64 + 1) * 1_000_000_000;
                        barrier.wait();
                        for _ in 0..batches {
                            let mut inputs = Vec::with_capacity(BATCH);
                            for _ in 0..BATCH {
                                random = random
                                    .wrapping_mul(6_364_136_223_846_793_005)
                                    .wrapping_add(1_442_695_040_888_963_407);
                                let index = if op == "evict" {
                                    fresh += 1;
                                    fresh
                                } else {
                                    (random >> 33) % ENTRIES
                                };
                                inputs.push((format!("/dir/file-{index:05}"), stats(100 + index)));
                            }
                            let started = Instant::now();
                            for (path, stats) in &inputs {
                                let entry = table.bind_pinned(path, stats);
                                let handle = table.encode(&entry);
                                std::hint::black_box(table.decode(&handle).unwrap());
                                table.unpin(entry.id);
                            }
                            samples.push(started.elapsed().as_nanos() as u64 / BATCH as u64);
                        }
                        samples
                    })
                })
                .collect::<Vec<_>>();
            barrier.wait();
            let started = Instant::now();
            let mut samples = Vec::new();
            for worker in workers {
                samples.extend(worker.join().unwrap());
            }
            let wall = started.elapsed();
            samples.sort_unstable();
            let busy: u64 = samples.iter().sum::<u64>() * BATCH as u64;
            let ops = (samples.len() * BATCH) as f64;
            println!(
                "handlebench op={op} entries={ENTRIES} threads={threads} ops/s={:.0} mean={:.0}ns p50={}ns p99={}ns wall={:?}",
                ops * threads as f64 / (busy as f64 / 1e9),
                busy as f64 / ops,
                samples[samples.len() / 2],
                samples[samples.len() * 99 / 100],
                wall,
            );
        }
        for round in 0..3 {
            println!("handlebench round={round}");
            for op in ["hot", "evict"] {
                for threads in [1_usize, 8] {
                    run(op, threads, 1_000);
                }
            }
        }
    }
}
