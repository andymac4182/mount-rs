//! In-memory filesystem driver for mount-rs.

#[cfg(test)]
mod lifetime_tests;
mod snapshot_json;

use arc_swap::ArcSwapOption;
use mount_rs_core::drain_gate::{DrainGate, OwnedDrainExclusive};
use mount_rs_core::park_cell::{ParkCell, ParkCellGuard};
use mount_rs_core::turn_cell::TurnCell;
use std::borrow::Cow;
use std::collections::{HashMap, hash_map::DefaultHasher};
use std::hash::Hasher;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use mount_rs_core::driver::{
    DirectoryPage, FileHandle, FsDriver, GuardedDirectoryEntry, GuardedMutation,
    GuardedMutationResult, GuardedRead, GuardedReadResult, GuardedSetattr, ObservedEntry,
    PathGuard, PathIdentity,
};
use mount_rs_core::error::{ErrorCode, FsError, Result};
use mount_rs_core::handle::{OpenFlags, checked_position};
use mount_rs_core::path::{is_path_inside, normalize_path, normalize_path_cow, split_path};
use mount_rs_core::types::{
    Capabilities, DirEntry, FileType, MkdirOptions, S_IFDIR, S_IFMT, S_IFREG, Stats, StatsFs,
    now_ms,
};

const BLOCK_SIZE: u64 = 4096;
const MAX_SYMLINK_DEPTH: usize = 40;

/// Match JavaScript Map insertion order without a runtime dependency.
#[derive(Debug, Clone, Default)]
struct Children {
    values: HashMap<String, u64>,
    order: Vec<String>,
}
impl Children {
    fn new() -> Self {
        Self::default()
    }
    fn get(&self, name: &str) -> Option<&u64> {
        self.values.get(name)
    }
    fn insert(&mut self, name: String, inode: u64) {
        if !self.values.contains_key(&name) {
            self.order.push(name.clone());
        }
        self.values.insert(name, inode);
    }
    fn remove(&mut self, name: &str) {
        self.values.remove(name);
        self.order.retain(|entry| entry != name);
    }
    fn is_empty(&self) -> bool {
        self.values.is_empty()
    }
    fn iter(&self) -> impl Iterator<Item = (&String, &u64)> {
        self.order.iter().map(|name| (name, &self.values[name]))
    }
}
impl FromIterator<(String, u64)> for Children {
    fn from_iter<T: IntoIterator<Item = (String, u64)>>(iter: T) -> Self {
        let mut children = Self::new();
        for (name, inode) in iter {
            children.insert(name, inode);
        }
        children
    }
}

#[derive(Debug, Clone, Copy)]
pub struct MemoryOptions {
    pub uid: u32,
    pub gid: u32,
    pub umask: u32,
    pub root_mode: u32,
}

impl Default for MemoryOptions {
    fn default() -> Self {
        Self {
            uid: 0,
            gid: 0,
            umask: 0,
            root_mode: 0o755,
        }
    }
}

// A millisecond timestamp cannot identify two same-size writes. Keep
// the digest with the bytes so a pinned download and its tag refer to
// the same version. Compute it on demand outside the filesystem lock.
#[derive(Debug, Default, Deserialize)]
#[serde(transparent)]
struct FileData {
    bytes: Vec<u8>,
    #[serde(skip)]
    tag: OnceLock<String>,
}

impl FileData {
    fn shared(bytes: Vec<u8>) -> Arc<Self> {
        Arc::new(Self {
            bytes,
            tag: OnceLock::new(),
        })
    }

    fn content_tag(&self) -> String {
        self.tag
            .get_or_init(|| format!("sha256-{}", hex::encode(Sha256::digest(&self.bytes))))
            .clone()
    }
}

impl AsRef<[u8]> for FileData {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl std::ops::Deref for FileData {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.bytes
    }
}

#[derive(Debug, Clone)]
struct Node {
    ino: u64,
    mode: u32,
    nlink: u64,
    // Count distinct live handles, independent of descriptor clones.
    // Open handles are process-local and never part of the snapshot.
    opens: usize,
    uid: u32,
    gid: u32,
    rdev: u64,
    atime_ms: i64,
    mtime_ms: i64,
    ctime_ms: i64,
    birthtime_ms: i64,
    data: Arc<FileData>,
    target: Option<String>,
    children: Children,
    subdirs: u64,
}

impl Node {
    // Downloads and snapshot encoders retain the old allocation. A whole
    // replacement just swaps it. Copy only the surviving prefix when a
    // partial write or resize needs a private buffer.
    fn writable_data(&mut self, length: usize, syscall: &str) -> Result<&mut Vec<u8>> {
        if Arc::get_mut(&mut self.data).is_none() {
            let mut bytes = Vec::new();
            bytes
                .try_reserve_exact(length)
                .map_err(|_| FsError::new(ErrorCode::Efbig).with_syscall(syscall))?;
            bytes.extend_from_slice(&self.data[..length.min(self.data.len())]);
            self.data = FileData::shared(bytes);
        }
        let data = Arc::get_mut(&mut self.data).expect("private file data");
        data.tag.take();
        Ok(&mut data.bytes)
    }

    fn file_type(&self) -> FileType {
        FileType::from_mode(self.mode)
    }
    fn is_directory(&self) -> bool {
        self.file_type() == FileType::Directory
    }
    fn is_symlink(&self) -> bool {
        self.file_type() == FileType::Symlink
    }
    fn size(&self) -> u64 {
        if self.is_directory() {
            BLOCK_SIZE
        } else if let Some(target) = &self.target {
            target.len() as u64
        } else {
            self.data.len() as u64
        }
    }
    fn blocks(&self) -> u64 {
        self.size().div_ceil(BLOCK_SIZE)
    }
    fn stat(&self) -> Stats {
        Stats {
            dev: 0,
            ino: self.ino,
            mode: self.mode,
            nlink: if self.is_directory() {
                2 + self.subdirs
            } else {
                self.nlink
            },
            uid: self.uid,
            gid: self.gid,
            rdev: self.rdev,
            size: self.size(),
            blksize: BLOCK_SIZE,
            blocks: self.size().div_ceil(512),
            atime_ms: self.atime_ms,
            mtime_ms: self.mtime_ms,
            ctime_ms: self.ctime_ms,
            birthtime_ms: self.birthtime_ms,
        }
    }
}

// Publish immutable observations under the state guard. One slot per
// inode keeps every hard link on the same access clock. Colliding inodes
// stay on the normal guarded path until the incumbent retires.
const VIEW_COUNT: usize = 128;
const VIEW_TOTAL: usize = 1024 * 1024;
const VIEW_PATH: usize = 128;
const VIEW_BYTES: usize = 64 * 1024;
const RETIRED: i64 = i64::MIN;

// A reader may only borrow this source for a bounded synchronous copy.
// Fields drop in declaration order. The last copy releases the underlying
// file before dropping the exclusive token that wakes pending writers.
struct CopySource {
    data: Option<Arc<FileData>>,
    done: OnceLock<OwnedDrainExclusive>,
}

#[derive(Clone)]
struct CopyWait {
    inode: u64,
    gate: Arc<DrainGate>,
}

enum Attempt<T> {
    Ready(T),
    Wait(CopyWait),
}

// The synchronous attempt returns without a state guard on Wait. Its
// next invocation revalidates the operation under a fresh guard. Keep
// the gate alive through retry so new readers do not race to promote.
fn after_copies<T>(
    mut attempt: impl FnMut(Option<u64>) -> Result<Attempt<T>>,
) -> impl Future<Output = Result<T>> {
    // Reserve a pointer on the ready path. Only a real overlap needs
    // a registration and a stable address for the borrowed gate future.
    let mut delayed = None;
    std::future::poll_fn(move |cx| {
        loop {
            let prior = match delayed.as_mut() {
                Some(job) => Some(std::task::ready!(poll_copy(job, cx))),
                None => None,
            };
            match attempt(prior.as_ref().map(|wait| wait.inode)) {
                Ok(Attempt::Ready(value)) => return std::task::Poll::Ready(Ok(value)),
                Err(error) => return std::task::Poll::Ready(Err(error)),
                Ok(Attempt::Wait(wait)) => {
                    delayed = Some(Box::pin(async move {
                        drop(wait.gate.read().await);
                        wait
                    }));
                }
            }
        }
    })
}

fn poll_copy(
    job: &mut std::pin::Pin<Box<impl Future<Output = CopyWait>>>,
    cx: &mut std::task::Context<'_>,
) -> std::task::Poll<CopyWait> {
    job.as_mut().poll(cx)
}

impl CopySource {
    fn publish(data: Arc<FileData>, history: &mut ReadHistory) -> ArcSwapOption<Self> {
        let source = if let Some(mut owner) = history.idle_copy.take() {
            let idle = Arc::get_mut(&mut owner).expect("private copy source");
            debug_assert!(idle.data.is_none() && idle.done.get().is_none());
            idle.data = Some(data);
            owner
        } else {
            Arc::new(Self {
                data: Some(data),
                done: OnceLock::new(),
            })
        };
        ArcSwapOption::new(Some(source))
    }

    fn revoke(source: Option<Arc<Self>>, history: &mut ReadHistory, inode: u64) {
        let mut active = source.expect("published copy source");
        if let Some(owner) = Arc::get_mut(&mut active) {
            owner.data = None;
            if history.idle_copy.is_none() {
                history.idle_copy = Some(active);
            }
            return;
        }
        history.defer(active, inode);
    }
}

struct ReadView {
    path: [u8; VIEW_PATH],
    len: usize,
    followed: bool,
    hint: Option<u8>,
    stats: Stats,
    data: Option<Arc<FileData>>,
    // No retained version. Retirement removes this owner and drains
    // admitted synchronous page copies before the node becomes writable.
    saw_page: AtomicBool,
    copies: OnceLock<ArcSwapOption<CopySource>>,
    atime: AtomicI64,
}

impl ReadView {
    // An lstat of a regular file is also a valid stat. A following stat
    // alone cannot attest that the last path component is not a symlink.
    fn matches(&self, path: &str, follow: bool) -> bool {
        (!self.followed || follow) && &self.path[..self.len] == path.as_bytes()
    }

    fn stats(&self) -> Option<Stats> {
        let atime_ms = self.atime.load(Ordering::Acquire);
        (atime_ms != RETIRED).then(|| Stats {
            atime_ms,
            ..self.stats.clone()
        })
    }

    fn read(&self, buffer: &mut [u8], position: u64) -> Option<(usize, Stats)> {
        let (part, stats) = self.range_at(position, buffer.len())?;
        buffer[..part.len()].copy_from_slice(part);
        Some((part.len(), stats))
    }

    fn range_at(&self, position: u64, limit: usize) -> Option<(&[u8], Stats)> {
        self.range_in(self.data.as_ref()?, position, limit)
    }

    fn range_in<'a>(
        &self,
        data: &'a [u8],
        position: u64,
        limit: usize,
    ) -> Option<(&'a [u8], Stats)> {
        let mut stats = self.stats()?;
        let now = now_ms();
        // Most reads in a burst share one millisecond and need no write.
        // A successful update linearizes before retirement. Never overwrite
        // a retirement marker or lose the update to a concurrent snapshot.
        if now != stats.atime_ms {
            if now == RETIRED {
                return None;
            }
            match self.atime.compare_exchange(
                stats.atime_ms,
                now,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {}
                Err(current) if current == now => {}
                Err(_) => return None,
            }
            stats.atime_ms = now;
        }
        let from = usize::try_from(position)
            .unwrap_or(usize::MAX)
            .min(data.len());
        let count = limit.min(data.len() - from);
        Some((&data[from..from + count], stats))
    }
}

fn view_index(inode: u64) -> usize {
    inode as usize % VIEW_COUNT
}

// Lazily allocated after the first reusable observation. The path hints
// only nominate slots. A racing hint is harmless because the view itself
// must attest the exact path and final symlink policy.
struct ReadViews {
    slots: [ArcSwapOption<ReadView>; VIEW_COUNT],
    paths: [AtomicU8; 256],
}

impl ReadViews {
    fn new() -> Box<Self> {
        Box::new(Self {
            slots: std::array::from_fn(|_| ArcSwapOption::empty()),
            paths: std::array::from_fn(|_| AtomicU8::new(0)),
        })
    }

    fn hints(path: &str) -> impl Iterator<Item = u8> {
        let mut hash = DefaultHasher::new();
        hash.write(path.as_bytes());
        let start = hash.finish() as u8;
        (0..8).map(move |offset| start.wrapping_add(offset))
    }

    fn stat(&self, path: &str, follow: bool) -> Option<Stats> {
        for hint in Self::hints(path) {
            let code = self.paths[hint as usize].load(Ordering::Relaxed);
            if code != 0
                && let Some(view) = self.slots[code as usize - 1].load().as_ref()
                && view.matches(path, follow)
            {
                return view.stats();
            }
        }
        None
    }
}

#[derive(Default)]
struct ReadHistory {
    seen: u128,
    active: u128,
    shared_bytes: usize,
    spare: Vec<Arc<ReadView>>,
    // At most one empty allocation. Never any file data or waiter.
    idle_copy: Option<Arc<CopySource>>,
    // Each bit corresponds to one of the existing 128 view slots.
    // The list has no allocation until a copy actually overlaps retirement.
    blocked: u128,
    draining: Vec<CopyWait>,
    idle_gate: Option<Arc<DrainGate>>,
}

impl ReadHistory {
    #[cold]
    fn defer(&mut self, active: Arc<CopySource>, inode: u64) {
        let mask = 1u128 << view_index(inode);
        assert_eq!(self.blocked & mask, 0, "another copy already draining");
        // The caller owns the detached publication and the state guard.
        // No writer can register before the token is in the copy source.
        let gate = self
            .idle_gate
            .take()
            .unwrap_or_else(|| Arc::new(DrainGate::new()));
        active
            .done
            .set(gate.try_write_owned().expect("idle gate"))
            .expect("source retired twice");
        self.blocked |= mask;
        self.draining.push(CopyWait { inode, gate });
    }

    fn index(&self, inode: u64) -> Option<usize> {
        let slot = view_index(inode);
        if self.blocked & (1u128 << slot) == 0 {
            return None;
        }
        self.draining
            .iter()
            .position(|wait| view_index(wait.inode) == slot)
    }

    fn forget(&mut self, index: usize) {
        let mut old = self.draining.swap_remove(index);
        self.blocked &= !(1u128 << view_index(old.inode));
        // A replacement may detach a gate that still has a reader or
        // writers. Only a uniquely owned gate may go into the spare slot.
        if self.idle_gate.is_none() && Arc::get_mut(&mut old.gate).is_some() {
            self.idle_gate = Some(old.gate);
        }
    }

    fn may_publish(&mut self, inode: u64) -> bool {
        let Some(index) = self.index(inode) else {
            return true;
        };
        let wait = &self.draining[index];
        if Arc::strong_count(&wait.gate) > 1 || wait.gate.try_read().is_none() {
            return false;
        }
        self.forget(index);
        true
    }

    fn wait_for_copy(&mut self, inode: u64) -> Option<CopyWait> {
        let index = self.index(inode)?;
        let wait = &self.draining[index];
        if wait.inode != inode {
            return None;
        }
        if wait.gate.try_read().is_none() {
            return Some(wait.clone());
        }
        // Writers that were woken together must each get a chance to
        // retry before a fresh copy can be published for this slot.
        if Arc::strong_count(&wait.gate) == 1 {
            self.forget(index);
        }
        None
    }

    fn replaced(&mut self, inode: u64) {
        if let Some(index) = self.index(inode)
            && self.draining[index].inode == inode
        {
            self.forget(index);
        }
    }
}

struct MemoryState {
    history: ReadHistory,
    root: u64,
    next_ino: u64,
    next_fd: u64,
    node_count: u64,
    used_blocks: u64,
    uid: u32,
    gid: u32,
    umask: u32,
    nodes: HashMap<u64, Node>,
}

#[derive(Debug, Clone)]
struct Entry<'a> {
    parent: u64,
    node: Option<u64>,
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

#[derive(Debug, Serialize, Deserialize)]
struct Snapshot {
    version: u32,
    root: u64,
    next_ino: u64,
    uid: u32,
    gid: u32,
    umask: u32,
    nodes: Vec<SnapshotNode>,
}

#[derive(Debug, Serialize, Deserialize)]
struct SnapshotNode {
    ino: u64,
    mode: u32,
    nlink: u64,
    uid: u32,
    gid: u32,
    rdev: u64,
    atime_ms: i64,
    mtime_ms: i64,
    ctime_ms: i64,
    birthtime_ms: i64,
    #[serde(serialize_with = "snapshot_json::bytes")]
    data: Arc<FileData>,
    target: Option<String>,
    children: Vec<(String, u64)>,
    subdirs: u64,
}

#[derive(Clone)]
pub struct MemoryFs {
    inner: Arc<(ParkCell<MemoryState>, OnceLock<Box<ReadViews>>)>,
}

fn validate_snapshot(snapshot: &Snapshot) -> Result<()> {
    let invalid = || FsError::backend("inconsistent filesystem snapshot");
    let mut nodes = HashMap::new();
    for node in &snapshot.nodes {
        if node.ino == 0
            || node.ino >= snapshot.next_ino
            || node.nlink == 0
            || nodes.insert(node.ino, node).is_some()
        {
            return Err(invalid());
        }
        let kind = FileType::from_mode(node.mode);
        if kind.mode_bits() != node.mode & S_IFMT {
            return Err(invalid());
        }
        if (kind == FileType::Symlink) != node.target.is_some()
            || (kind != FileType::Directory && (!node.children.is_empty() || node.subdirs != 0))
            || (kind != FileType::File && !node.data.is_empty())
        {
            return Err(invalid());
        }
    }
    let root = nodes.get(&snapshot.root).ok_or_else(invalid)?;
    if root.mode & S_IFMT != S_IFDIR {
        return Err(invalid());
    }
    let mut references = HashMap::from([(snapshot.root, 1u64)]);
    for node in nodes.values() {
        let mut names = std::collections::HashSet::new();
        let mut subdirs = 0;
        for (name, child) in &node.children {
            if name.is_empty()
                || name == "."
                || name == ".."
                || name.contains('/')
                || name.contains('\0')
                || !names.insert(name)
            {
                return Err(invalid());
            }
            let child_node = nodes.get(child).ok_or_else(invalid)?;
            *references.entry(*child).or_insert(0) += 1;
            if child_node.mode & S_IFMT == S_IFDIR {
                subdirs += 1;
            }
        }
        if node.subdirs != subdirs {
            return Err(invalid());
        }
    }
    for node in nodes.values() {
        if references.get(&node.ino).copied().unwrap_or(0) != node.nlink
            || (node.mode & S_IFMT == S_IFDIR && node.nlink != 1)
        {
            return Err(invalid());
        }
    }
    // Iterative traversal avoids overflowing the stack on deeply nested trees.
    let mut visited = std::collections::HashSet::new();
    let mut pending = vec![snapshot.root];
    while let Some(id) = pending.pop() {
        if !visited.insert(id) {
            continue;
        }
        pending.extend(nodes[&id].children.iter().map(|(_, child)| *child));
    }
    if visited.len() != nodes.len() {
        return Err(invalid());
    }
    Ok(())
}

impl MemoryFs {
    pub fn new(options: MemoryOptions) -> Self {
        let timestamp = now_ms();
        let root = Node {
            ino: 1,
            mode: S_IFDIR | (options.root_mode & 0o7777),
            nlink: 1,
            opens: 0,
            uid: options.uid,
            gid: options.gid,
            rdev: 0,
            atime_ms: timestamp,
            mtime_ms: timestamp,
            ctime_ms: timestamp,
            birthtime_ms: timestamp,
            data: Arc::default(),
            target: None,
            children: Children::new(),
            subdirs: 0,
        };
        let root_blocks = root.blocks();
        let mut nodes = HashMap::new();
        nodes.insert(1, root);
        Self {
            inner: Arc::new((
                ParkCell::new(MemoryState {
                    history: ReadHistory::default(),
                    root: 1,
                    next_ino: 2,
                    next_fd: 3,
                    node_count: 1,
                    used_blocks: root_blocks,
                    uid: options.uid,
                    gid: options.gid,
                    umask: options.umask,
                    nodes,
                }),
                OnceLock::new(),
            )),
        }
    }

    pub fn empty() -> Self {
        Self::new(MemoryOptions::default())
    }

    /// Serialize the linked filesystem state for a persistence integration.
    pub fn snapshot_bytes(&self) -> Result<Vec<u8>> {
        let state = self.lock()?;
        let snapshot = Snapshot {
            version: 1,
            root: state.root,
            next_ino: state.next_ino,
            uid: state.uid,
            gid: state.gid,
            umask: state.umask,
            nodes: state
                .nodes
                .values()
                .filter(|node| node.nlink > 0)
                .map(|node| SnapshotNode {
                    ino: node.ino,
                    mode: node.mode,
                    nlink: node.nlink,
                    uid: node.uid,
                    gid: node.gid,
                    rdev: node.rdev,
                    atime_ms: node.atime_ms,
                    mtime_ms: node.mtime_ms,
                    ctime_ms: node.ctime_ms,
                    birthtime_ms: node.birthtime_ms,
                    data: node.data.clone(),
                    target: node.target.clone(),
                    children: node
                        .children
                        .iter()
                        .map(|(name, id)| (name.clone(), *id))
                        .collect(),
                    subdirs: node.subdirs,
                })
                .collect(),
        };
        // The snapshot owns its contents. Other file operations can proceed
        // during the potentially much longer JSON encoding step.
        drop(state);
        snapshot_json::encode(&snapshot).map_err(mount_rs_core::error::backend_error)
    }

    /// Restore a filesystem state produced by [`MemoryFs::snapshot_bytes`].
    pub fn from_snapshot(bytes: &[u8]) -> Result<Self> {
        let snapshot: Snapshot = serde_json::from_slice(bytes)
            .map_err(|error| FsError::backend(format!("invalid filesystem snapshot: {error}")))?;
        if snapshot.version != 1 || !snapshot.nodes.iter().any(|node| node.ino == snapshot.root) {
            return Err(FsError::backend("unsupported filesystem snapshot"));
        }
        validate_snapshot(&snapshot)?;
        let mut nodes = HashMap::new();
        let mut used_blocks = 0;
        let mut node_count = 0;
        for node in snapshot.nodes {
            let restored = Node {
                ino: node.ino,
                mode: node.mode,
                nlink: node.nlink,
                opens: 0,
                uid: node.uid,
                gid: node.gid,
                rdev: node.rdev,
                atime_ms: node.atime_ms,
                mtime_ms: node.mtime_ms,
                ctime_ms: node.ctime_ms,
                birthtime_ms: node.birthtime_ms,
                data: node.data,
                target: node.target,
                children: node.children.into_iter().collect(),
                subdirs: node.subdirs,
            };
            if restored.nlink > 0 {
                node_count += 1;
                used_blocks += restored.blocks();
            }
            nodes.insert(restored.ino, restored);
        }
        Ok(Self {
            inner: Arc::new((
                ParkCell::new(MemoryState {
                    history: ReadHistory::default(),
                    root: snapshot.root,
                    next_ino: snapshot.next_ino.max(2),
                    next_fd: 3,
                    node_count,
                    used_blocks,
                    uid: snapshot.uid,
                    gid: snapshot.gid,
                    umask: snapshot.umask,
                    nodes,
                }),
                OnceLock::new(),
            )),
        })
    }

    fn state_guard(&self) -> Result<ParkCellGuard<'_, MemoryState>> {
        self.inner
            .0
            .lock()
            .map_err(|_| FsError::new(ErrorCode::Eio).with_message("filesystem lock poisoned"))
    }

    fn retire(&self, state: &mut MemoryState, index: usize) {
        let views = self.inner.1.get().expect("active views");
        let mut previous = views.slots[index].swap(None).expect("published file");
        let access = previous.atime.swap(RETIRED, Ordering::AcqRel);
        state
            .nodes
            .get_mut(&previous.stats.ino)
            .expect("published inode")
            .atime_ms = access;
        if let Some(hint) = previous.hint {
            views.paths[hint as usize].store(0, Ordering::Relaxed);
        }
        state.history.active &= !(1 << index);
        if let Some(data) = &previous.data {
            state.history.shared_bytes -= data.bytes.capacity();
        }
        // No spare holds file data. Outstanding readers can finish with
        // their prior version without exposing it to later arrivals.
        if let Some(spare) = Arc::get_mut(&mut previous) {
            spare.data = None;
            if let Some(slot) = spare.copies.take() {
                // Consume a private slot once. An independent copy guard
                // can outlive its view, so still check the source owner.
                CopySource::revoke(slot.into_inner(), &mut state.history, spare.stats.ino);
            }
            state.history.spare.push(previous);
        } else if let Some(slot) = previous.copies.get() {
            CopySource::revoke(slot.swap(None), &mut state.history, previous.stats.ino);
        }
    }

    // Namespace mutations and snapshots must reconcile every active
    // access clock before changing bindings or observing all file stats.
    fn retire_all(&self, state: &mut MemoryState) {
        while state.history.active != 0 {
            let index = state.history.active.trailing_zeros() as usize;
            self.retire(state, index);
        }
    }

    fn lock(&self) -> Result<ParkCellGuard<'_, MemoryState>> {
        let mut state = self.state_guard()?;
        self.retire_all(&mut state);
        Ok(state)
    }

    // A handle only operates on its own inode. A slow read on an unrelated
    // handle must not undo all the promotion work of independent readers.
    fn lock_inode(&self, inode: u64) -> Result<ParkCellGuard<'_, MemoryState>> {
        let mut state = self.state_guard()?;
        self.retire_inode(&mut state, inode);
        Ok(state)
    }

    fn retire_inode(&self, state: &mut MemoryState, inode: u64) {
        let index = view_index(inode);
        if state.history.active & (1 << index) != 0 {
            let slot = &self.inner.1.get().expect("active views").slots[index];
            let same = slot.load().as_ref().is_some_and(|v| v.stats.ino == inode);
            if same {
                self.retire(state, index);
            }
        }
    }

    // The state guard fixes the inode binding and data, but a published
    // regular file keeps its current access time in the view until retired.
    // A hard link or a followed symlink may have a different path spelling.
    fn observed_stat(&self, state: &MemoryState, inode: u64, syscall: &str) -> Result<Stats> {
        let index = view_index(inode);
        if state.history.active & (1 << index) != 0 {
            let slot = &self.inner.1.get().expect("active views").slots[index];
            let published = slot.load();
            let view = published.as_ref().expect("published file");
            if view.stats.ino == inode {
                return Ok(view.stats().expect("active inode"));
            }
        }
        Self::stat_locked(state, inode, syscall)
    }

    fn path_stat(&self, path: &str, follow: bool, syscall: &str) -> Result<Stats> {
        if path.len() <= VIEW_PATH
            && let Some(views) = self.inner.1.get()
            && let Some(stats) = views.stat(path, follow)
        {
            return Ok(stats);
        }

        let mut state = self.state_guard()?;
        let inode = Self::resolve(&state, path, follow, syscall)?;
        let index = view_index(inode);
        let mask = 1u128 << index;
        if state.history.active & mask != 0 {
            let slot = &self.inner.1.get().expect("active views").slots[index];
            {
                let published = slot.load();
                let view = published.as_ref().expect("published file");
                if view.stats.ino != inode {
                    return Self::stat_locked(&state, inode, syscall);
                }
                if follow || !view.followed || path.len() > VIEW_PATH {
                    // A validated alias sees the active inode's current atime.
                    return Ok(view.stats().expect("active inode"));
                }
            }
            // A following observation may have come through a symlink.
            // This lstat has now verified a regular-file name for the same
            // inode. Promote it once, reconciling concurrent access times
            // before republishing. Leave later nofollow aliases alone.
            self.retire(&mut state, index);
        }
        let stats = Self::stat_locked(&state, inode, syscall)?;
        if path.len() <= VIEW_PATH && stats.is_file() && stats.atime_ms != RETIRED {
            if state.history.seen & mask != 0 || state.nodes[&inode].opens != 0 {
                self.publish(&mut state, path, follow, &stats);
            }
            state.history.seen |= mask;
        }
        Ok(stats)
    }

    fn publish(&self, state: &mut MemoryState, path: &str, follow: bool, stats: &Stats) {
        let views = self.inner.1.get_or_init(ReadViews::new);
        let index = view_index(stats.ino);
        let hint =
            ReadViews::hints(path).find(|&h| views.paths[h as usize].load(Ordering::Relaxed) == 0);
        let source = &state.nodes[&stats.ino].data;
        let bytes = source.bytes.capacity();
        let data = if bytes <= VIEW_BYTES && bytes <= VIEW_TOTAL - state.history.shared_bytes {
            state.history.shared_bytes += bytes;
            Some(Arc::clone(source))
        } else {
            None
        };
        let mut view = ReadView {
            path: [0; VIEW_PATH],
            len: path.len(),
            followed: follow,
            hint,
            stats: stats.clone(),
            data,
            atime: AtomicI64::new(stats.atime_ms),
            saw_page: AtomicBool::new(false),
            copies: OnceLock::new(),
        };
        view.path[..path.len()].copy_from_slice(path.as_bytes());
        let published = match state.history.spare.pop() {
            Some(mut slot) => {
                *Arc::get_mut(&mut slot).expect("private spare") = view;
                slot
            }
            None => Arc::new(view),
        };
        state.history.active |= 1 << index;
        views.slots[index].store(Some(published));
        if let Some(hint) = hint {
            views.paths[hint as usize].store(index as u8 + 1, Ordering::Relaxed);
        }
    }

    fn create_node(
        state: &mut MemoryState,
        mode: u32,
        rdev: u64,
        target: Option<String>,
    ) -> Result<u64> {
        Self::create_node_owned(state, mode, rdev, target, None)
    }

    fn create_node_owned(
        state: &mut MemoryState,
        mode: u32,
        rdev: u64,
        target: Option<String>,
        create_owner: Option<(u32, u32)>,
    ) -> Result<u64> {
        let (uid, gid) = create_owner.unwrap_or((u32::MAX, u32::MAX));
        let timestamp = now_ms();
        let ino = state.next_ino;
        state.next_ino = state.next_ino.checked_add(1).ok_or_else(|| {
            FsError::new(ErrorCode::Eoverflow)
                .with_syscall("create")
                .with_message("filesystem inode id overflow")
        })?;
        let node = Node {
            ino,
            mode,
            nlink: 1,
            opens: 0,
            uid: if uid == u32::MAX { state.uid } else { uid },
            gid: if gid == u32::MAX { state.gid } else { gid },
            rdev,
            atime_ms: timestamp,
            mtime_ms: timestamp,
            ctime_ms: timestamp,
            birthtime_ms: timestamp,
            data: Arc::default(),
            target,
            children: Children::new(),
            subdirs: 0,
        };
        state.used_blocks += node.blocks();
        state.node_count += 1;
        state.nodes.insert(ino, node);
        Ok(ino)
    }

    fn walk<'a>(
        state: &MemoryState,
        path: &'a str,
        follow_final: bool,
        syscall: &str,
        depth: usize,
    ) -> Result<Entry<'a>> {
        if path.contains('\0') {
            return Err(FsError::new(ErrorCode::Einval)
                .with_syscall(syscall)
                .with_path(path));
        }
        if depth >= MAX_SYMLINK_DEPTH {
            return Err(FsError::new(ErrorCode::Eloop)
                .with_syscall(syscall)
                .with_path(normalize_path(path)));
        }
        let normalized = normalize_path_cow(path);
        if normalized == "/" {
            return Ok(Entry {
                parent: state.root,
                node: Some(state.root),
                path: normalized,
            });
        }
        let mut current = state.root;
        let mut offset = 0;
        for name in normalized[1..].split('/') {
            let start = offset + 1;
            offset = start + name.len();
            let last = offset == normalized.len();
            let current_node = state.nodes.get(&current).ok_or_else(|| {
                FsError::new(ErrorCode::Estale)
                    .with_syscall(syscall)
                    .with_path(normalized.as_ref())
            })?;
            if !current_node.is_directory() {
                return Err(FsError::new(ErrorCode::Enotdir)
                    .with_syscall(syscall)
                    .with_path(normalized.as_ref()));
            }
            let Some(child) = current_node.children.get(name).copied() else {
                if last {
                    return Ok(Entry {
                        parent: current,
                        node: None,
                        path: normalized,
                    });
                }
                return Err(FsError::new(ErrorCode::Enoent)
                    .with_syscall(syscall)
                    .with_path(normalized.as_ref()));
            };
            let child_node = state.nodes.get(&child).ok_or_else(|| {
                FsError::new(ErrorCode::Estale)
                    .with_syscall(syscall)
                    .with_path(normalized.as_ref())
            })?;
            if child_node.is_symlink() && (!last || follow_final) {
                let target = child_node.target.as_deref().unwrap_or_default();
                if target.is_empty() {
                    return Err(FsError::new(ErrorCode::Enoent)
                        .with_syscall(syscall)
                        .with_path(normalized.as_ref()));
                }
                // Both offsets come from whole UTF-8 components. Keep the
                // original spelling passed to the NUL check before normalization.
                let rest = &normalized[offset..];
                let rewritten = if target.starts_with('/') {
                    format!("{target}{rest}")
                } else {
                    let parent = if start == 1 {
                        "/"
                    } else {
                        &normalized[..start - 1]
                    };
                    format!("{parent}/{target}{rest}")
                };
                return Self::walk(state, &rewritten, follow_final, syscall, depth + 1)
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

    fn resolve(state: &MemoryState, path: &str, follow_final: bool, syscall: &str) -> Result<u64> {
        let entry = Self::walk(state, path, follow_final, syscall, 0)?;
        entry.node.ok_or_else(|| {
            FsError::new(ErrorCode::Enoent)
                .with_syscall(syscall)
                .with_path(entry.path)
        })
    }

    fn link_entry(state: &mut MemoryState, entry: &Entry<'_>, node: u64) -> Result<()> {
        let child_is_dir = state
            .nodes
            .get(&node)
            .map(Node::is_directory)
            .ok_or_else(|| FsError::new(ErrorCode::Estale))?;
        let parent = state
            .nodes
            .get_mut(&entry.parent)
            .ok_or_else(|| FsError::new(ErrorCode::Estale))?;
        if !parent.is_directory() {
            return Err(FsError::new(ErrorCode::Enotdir)
                .with_syscall("link")
                .with_path(entry.path.as_ref()));
        }
        parent.children.insert(entry.name().to_owned(), node);
        if child_is_dir {
            parent.subdirs += 1;
        }
        parent.mtime_ms = now_ms();
        parent.ctime_ms = parent.mtime_ms;
        Ok(())
    }

    fn unlink_entry(state: &mut MemoryState, entry: &Entry<'_>, node: u64) -> Result<()> {
        let child_is_dir = state
            .nodes
            .get(&node)
            .map(Node::is_directory)
            .ok_or_else(|| FsError::new(ErrorCode::Estale))?;
        let parent = state
            .nodes
            .get_mut(&entry.parent)
            .ok_or_else(|| FsError::new(ErrorCode::Estale))?;
        parent.children.remove(entry.name());
        if child_is_dir {
            parent.subdirs = parent.subdirs.saturating_sub(1);
        }
        parent.mtime_ms = now_ms();
        parent.ctime_ms = parent.mtime_ms;
        let child = state
            .nodes
            .get_mut(&node)
            .ok_or_else(|| FsError::new(ErrorCode::Estale))?;
        child.nlink = child.nlink.saturating_sub(1);
        child.ctime_ms = now_ms();
        if child.nlink == 0 {
            state.node_count = state.node_count.saturating_sub(1);
            state.used_blocks = state.used_blocks.saturating_sub(child.blocks());
            if child.opens == 0 {
                state.history.replaced(node);
                state.nodes.remove(&node);
            }
        }
        Ok(())
    }

    fn resize(state: &mut MemoryState, node_id: u64, length: u64, syscall: &str) -> Result<()> {
        let length = usize::try_from(length)
            .map_err(|_| FsError::new(ErrorCode::Efbig).with_syscall(syscall))?;
        let node = state
            .nodes
            .get_mut(&node_id)
            .ok_or_else(|| FsError::new(ErrorCode::Estale).with_syscall(syscall))?;
        let before = node.blocks();
        let data = node.writable_data(length, syscall)?;
        if length > data.len() {
            data.try_reserve(length - data.len())
                .map_err(|_| FsError::new(ErrorCode::Efbig).with_syscall(syscall))?;
        }
        data.resize(length, 0);
        if node.nlink > 0 {
            state.used_blocks = state.used_blocks + node.blocks() - before;
        }
        Ok(())
    }

    fn stat_locked(state: &MemoryState, node: u64, syscall: &str) -> Result<Stats> {
        state
            .nodes
            .get(&node)
            .map(Node::stat)
            .ok_or_else(|| FsError::new(ErrorCode::Estale).with_syscall(syscall))
    }

    fn stale_guard(path: &str, syscall: &str) -> FsError {
        FsError::new(ErrorCode::Estale)
            .with_syscall(syscall)
            .with_path(path)
            .with_message("opaque handle no longer names its original inode")
    }

    fn next_guarded_time(previous: i64, syscall: &str, path: &str) -> Result<i64> {
        previous
            .checked_add(1)
            .map(|next| next.max(now_ms()))
            .ok_or_else(|| {
                FsError::new(ErrorCode::Eoverflow)
                    .with_syscall(syscall)
                    .with_path(path)
                    .with_message("filesystem change time overflow")
            })
    }

    fn planned_touch(
        state: &MemoryState,
        inode: u64,
        syscall: &str,
        path: &str,
    ) -> Result<(i64, i64)> {
        let node = state
            .nodes
            .get(&inode)
            .ok_or_else(|| Self::stale_guard(path, syscall))?;
        Ok((
            Self::next_guarded_time(node.mtime_ms, syscall, path)?,
            Self::next_guarded_time(node.ctime_ms, syscall, path)?,
        ))
    }

    fn apply_touch(state: &mut MemoryState, inode: u64, touch: (i64, i64)) {
        let node = state
            .nodes
            .get_mut(&inode)
            .expect("inode retained through locked mutation");
        node.mtime_ms = touch.0;
        node.ctime_ms = touch.1;
    }

    fn apply_ctime(state: &mut MemoryState, inode: u64, ctime_ms: i64) {
        // Unlink or replacing a destination may have freed its last link.
        // A surviving hard link or open handle must still see the update.
        if let Some(node) = state.nodes.get_mut(&inode) {
            node.ctime_ms = ctime_ms;
        }
    }

    fn check_path_guard(state: &MemoryState, guard: &PathGuard, syscall: &str) -> Result<u64> {
        let path = normalize_path(&guard.path);
        if guard.identity.ino == 0 {
            return Err(Self::stale_guard(&path, syscall));
        }
        let inode = Self::resolve(state, &path, false, syscall)
            .map_err(|_| Self::stale_guard(&path, syscall))?;
        let node = state
            .nodes
            .get(&inode)
            .ok_or_else(|| Self::stale_guard(&path, syscall))?;
        if guard.identity.dev != 0 || node.ino != guard.identity.ino {
            return Err(Self::stale_guard(&path, syscall));
        }
        Ok(inode)
    }

    fn guarded_child_entry(
        state: &MemoryState,
        parent: &PathGuard,
        name: &str,
        observed: ObservedEntry,
        syscall: &str,
    ) -> Result<Entry<'static>> {
        if name.is_empty() || name.contains(['/', '\0']) || matches!(name, "." | "..") {
            return Err(FsError::new(ErrorCode::Einval)
                .with_syscall(syscall)
                .with_path(name));
        }
        let parent_inode = Self::check_path_guard(state, parent, syscall)?;
        if !state
            .nodes
            .get(&parent_inode)
            .is_some_and(Node::is_directory)
        {
            return Err(Self::stale_guard(&parent.path, syscall));
        }
        let path = normalize_path(&format!("{}/{name}", parent.path));
        let entry = Self::walk(state, &path, false, syscall, 0)?;
        if entry.parent != parent_inode {
            return Err(Self::stale_guard(&parent.path, syscall));
        }
        let matches_observed = match observed {
            ObservedEntry::Any => true,
            ObservedEntry::Absent => entry.node.is_none(),
            ObservedEntry::Identity(identity) => {
                identity.ino != 0
                    && identity.dev == 0
                    && entry.node.is_some_and(|inode| inode == identity.ino)
            }
        };
        if !matches_observed {
            return Err(Self::stale_guard(&entry.path, syscall));
        }
        Ok(entry.into_owned())
    }

    /// Resolve or create the inode without constructing a handle. In
    /// particular, whole-file replacement never needs an open reference.
    /// Without truncation, opening an existing file only changes descriptor
    /// accounting, even with create set. Retire before the first mutation
    /// under the same guard that resolved the path.
    fn prepare_open(
        &self,
        state: &mut MemoryState,
        normalized: &str,
        parsed: OpenFlags,
        mode: u32,
        create_owner: Option<(u32, u32)>,
        previous: Option<u64>,
    ) -> Result<Attempt<u64>> {
        if !parsed.has_valid_truncate_access() {
            return Err(FsError::new(ErrorCode::Einval)
                .with_syscall("open")
                .with_path(normalized)
                .with_message("truncate requires write access"));
        }
        let umask = state.umask;
        let entry = Self::walk(
            state,
            normalized,
            !(parsed.create && parsed.exclusive),
            "open",
            0,
        )?;
        if let Some(previous) = previous {
            match entry.node {
                Some(inode) if inode == previous => {}
                Some(_) => return Err(Self::stale_guard(normalized, "open")),
                None => {
                    return Err(FsError::new(ErrorCode::Enoent)
                        .with_syscall("open")
                        .with_path(normalized));
                }
            }
        }
        let node = if let Some(node) = entry.node {
            if parsed.exclusive {
                return Err(FsError::new(ErrorCode::Eexist)
                    .with_syscall("open")
                    .with_path(entry.path));
            }
            let kind = state
                .nodes
                .get(&node)
                .ok_or_else(|| FsError::new(ErrorCode::Estale))?
                .file_type();
            if kind == FileType::Directory && parsed.write {
                return Err(FsError::new(ErrorCode::Eisdir)
                    .with_syscall("open")
                    .with_path(entry.path));
            }
            if kind.is_special() {
                return Err(FsError::new(ErrorCode::Enxio)
                    .with_syscall("open")
                    .with_path(entry.path));
            }
            if parsed.truncate && kind != FileType::Directory {
                self.retire_inode(state, node);
                if let Some(wait) = state.history.wait_for_copy(node) {
                    return Ok(Attempt::Wait(wait));
                }
                Self::resize(state, node, 0, "truncate")?;
                if let Some(node) = state.nodes.get_mut(&node) {
                    node.mtime_ms = now_ms();
                    node.ctime_ms = node.mtime_ms;
                }
            }
            node
        } else {
            if !parsed.create {
                return Err(FsError::new(ErrorCode::Enoent)
                    .with_syscall("open")
                    .with_path(entry.path));
            }
            self.retire_all(state);
            let node = Self::create_node_owned(
                state,
                S_IFREG | (mode & !umask & 0o7777),
                0,
                None,
                create_owner,
            )?;
            Self::link_entry(state, &entry, node)?;
            node
        };
        Ok(Attempt::Ready(node))
    }

    /// Replace the whole file under one hold of the state lock: no reader or
    /// other writer can observe the file truncated or half written, and a
    /// failure leaves the previous content in place.
    fn replace_file(&self, path: &str, content: Vec<u8>) -> Result<()> {
        let normalized = normalize_path_cow(path);
        let mut state = self.state_guard()?;
        // Resolves or creates the file exactly as `open(path, "w")` would,
        // except that an existing file keeps its content until the swap.
        let flags = OpenFlags {
            read: false,
            write: true,
            create: true,
            truncate: false,
            append: false,
            exclusive: false,
        };
        let Attempt::Ready(inode) =
            self.prepare_open(&mut state, &normalized, flags, 0o666, None, None)?
        else {
            unreachable!("whole-file replacement never truncates in place");
        };
        // Creation reconciles the namespace in prepare_open. An existing
        // binding changes only this inode, including all of its aliases.
        self.retire_inode(&mut state, inode);
        // This operation swaps the allocation. An admitted reader keeps
        // its old bytes and cannot interfere with the new contents.
        state.history.replaced(inode);
        let node = state
            .nodes
            .get_mut(&inode)
            .ok_or_else(|| FsError::new(ErrorCode::Estale).with_syscall("write"))?;
        let before = node.blocks();
        node.data = FileData::shared(content);
        node.mtime_ms = now_ms();
        node.ctime_ms = node.mtime_ms;
        let (after, linked) = (node.blocks(), node.nlink > 0);
        if linked {
            state.used_blocks = state.used_blocks + after - before;
        }
        Ok(())
    }

    fn open_flags_locked(
        &self,
        state: &mut MemoryState,
        path: &str,
        parsed: OpenFlags,
        mode: u32,
        create_owner: Option<(u32, u32)>,
        previous: Option<u64>,
    ) -> Result<Attempt<(Arc<dyn FileHandle>, PathIdentity)>> {
        let normalized = normalize_path(path);
        // Fail before a create or truncate can change the live namespace.
        let fd = state.next_fd;
        let next = fd.checked_add(1).ok_or_else(|| {
            FsError::new(ErrorCode::Emfile)
                .with_syscall("open")
                .with_path(&normalized)
        })?;
        let node =
            match self.prepare_open(state, &normalized, parsed, mode, create_owner, previous)? {
                Attempt::Ready(inode) => inode,
                Attempt::Wait(wait) => return Ok(Attempt::Wait(wait)),
            };
        state.next_fd = next;
        state.nodes.get_mut(&node).expect("opened inode").opens += 1;
        let handle = Arc::new(MemoryHandle {
            fs: self.clone(),
            node,
            flags: parsed,
            path: normalized,
            fd,
            state: HandleState {
                position: AtomicU64::new(0),
                closed: AtomicBool::new(false),
                pinned: AtomicBool::new(false),
                version: TurnCell::default(),
            },
        });
        Ok(Attempt::Ready((handle, PathIdentity { dev: 0, ino: node })))
    }

    fn apply_guarded_setattr(
        &self,
        state: &mut MemoryState,
        target: &PathGuard,
        change: GuardedSetattr,
    ) -> Result<Attempt<GuardedMutationResult>> {
        let inode = Self::check_path_guard(state, target, "setattr")?;
        let node = state
            .nodes
            .get(&inode)
            .ok_or_else(|| Self::stale_guard(&target.path, "setattr"))?;
        if change
            .expected_ctime_ms
            .is_some_and(|expected| node.ctime_ms != expected)
        {
            return Err(FsError::new(ErrorCode::Eagain)
                .with_syscall("setattr")
                .with_path(&target.path)
                .with_message("change time guard does not match the current inode"));
        }
        if change.size.is_some() {
            match node.file_type() {
                FileType::Directory => {
                    return Err(FsError::new(ErrorCode::Eisdir)
                        .with_syscall("setattr")
                        .with_path(&target.path));
                }
                FileType::File => {}
                _ => {
                    return Err(FsError::new(ErrorCode::Einval)
                        .with_syscall("setattr")
                        .with_path(&target.path));
                }
            }
        }
        let changed = change.size.is_some()
            || change.mode.is_some()
            || change.uid.is_some_and(|uid| uid != u32::MAX)
            || change.gid.is_some_and(|gid| gid != u32::MAX)
            || change.atime_ms.is_some()
            || change.mtime_ms.is_some();
        let next_ctime = if changed {
            Some(Self::next_guarded_time(
                node.ctime_ms,
                "setattr",
                &target.path,
            )?)
        } else {
            None
        };
        let next_mtime = if change.size.is_some() && change.mtime_ms.is_none() {
            Some(Self::next_guarded_time(
                node.mtime_ms,
                "setattr",
                &target.path,
            )?)
        } else {
            None
        };
        if changed {
            self.retire_inode(state, inode);
        }
        // Reserve/resize before any metadata change, so an allocation failure
        // cannot leave half of a compound SETATTR applied.
        if let Some(length) = change.size {
            if let Some(wait) = state.history.wait_for_copy(inode) {
                return Ok(Attempt::Wait(wait));
            }
            Self::resize(state, inode, length, "setattr")?;
        }
        let node = state
            .nodes
            .get_mut(&inode)
            .ok_or_else(|| Self::stale_guard(&target.path, "setattr"))?;
        if let Some(mode) = change.mode {
            node.mode = (node.mode & S_IFMT) | (mode & 0o7777);
        }
        if let Some(uid) = change.uid
            && uid != u32::MAX
        {
            node.uid = uid;
        }
        if let Some(gid) = change.gid
            && gid != u32::MAX
        {
            node.gid = gid;
        }
        if let Some(atime_ms) = change.atime_ms {
            node.atime_ms = atime_ms;
        }
        if let Some(mtime_ms) = change.mtime_ms {
            node.mtime_ms = mtime_ms;
        } else if let Some(next_mtime) = next_mtime {
            node.mtime_ms = next_mtime;
        }
        if let Some(next_ctime) = next_ctime {
            node.ctime_ms = next_ctime;
        }
        Ok(Attempt::Ready(GuardedMutationResult::Applied))
    }

    fn rename_entries(state: &mut MemoryState, from: Entry<'_>, to: Entry<'_>) -> Result<()> {
        let old_path = from.path.as_ref();
        let new_path = to.path.as_ref();
        let from_node = from.node.ok_or_else(|| {
            FsError::new(ErrorCode::Enoent)
                .with_syscall("rename")
                .with_path(old_path)
                .with_dest(new_path)
        })?;
        if from_node == to.node.unwrap_or(0) {
            return Ok(());
        }
        let is_directory = state
            .nodes
            .get(&from_node)
            .map(Node::is_directory)
            .unwrap_or(false);
        if is_directory && is_path_inside(&to.path, &from.path) {
            return Err(FsError::new(ErrorCode::Einval)
                .with_syscall("rename")
                .with_path(old_path)
                .with_dest(new_path));
        }
        if let Some(destination) = to.node {
            let destination_is_directory = state
                .nodes
                .get(&destination)
                .map(Node::is_directory)
                .unwrap_or(false);
            if is_directory {
                if !destination_is_directory {
                    return Err(FsError::new(ErrorCode::Enotdir)
                        .with_syscall("rename")
                        .with_path(old_path)
                        .with_dest(new_path));
                }
                if state
                    .nodes
                    .get(&destination)
                    .is_some_and(|node| !node.children.is_empty())
                {
                    return Err(FsError::new(ErrorCode::Enotempty)
                        .with_syscall("rename")
                        .with_path(old_path)
                        .with_dest(new_path));
                }
            } else if destination_is_directory {
                return Err(FsError::new(ErrorCode::Eisdir)
                    .with_syscall("rename")
                    .with_path(old_path)
                    .with_dest(new_path));
            }
            Self::unlink_entry(state, &to, destination)?;
        }
        let source_parent = state
            .nodes
            .get_mut(&from.parent)
            .ok_or_else(|| FsError::new(ErrorCode::Estale))?;
        source_parent.children.remove(from.name());
        if is_directory {
            source_parent.subdirs = source_parent.subdirs.saturating_sub(1);
        }
        source_parent.mtime_ms = now_ms();
        source_parent.ctime_ms = source_parent.mtime_ms;
        Self::link_entry(state, &to, from_node)?;
        if let Some(node) = state.nodes.get_mut(&from_node) {
            node.ctime_ms = now_ms();
        }
        Ok(())
    }
}

/// A handle's own state. `position` is only read and advanced under the
/// filesystem lock, which is what orders offset reads and writes that share
/// a handle.
struct HandleState {
    position: AtomicU64,
    closed: AtomicBool,
    // A pinned handle must use its own version. Pin and close both
    // retire any prior view under the state guard before setting the flag.
    pinned: AtomicBool,
    // Accessed only under the filesystem lock. Explicit close can
    // release a replaced buffer even while the caller keeps the handle.
    version: TurnCell<Option<Box<ReadVersion>>>,
}

struct ReadVersion {
    stats: Stats,
    data: Arc<FileData>,
}

struct MemoryHandle {
    fs: MemoryFs,
    node: u64,
    flags: OpenFlags,
    path: String,
    fd: u64,
    state: HandleState,
}

impl MemoryHandle {
    fn open_view(&self, view: &ReadView) -> bool {
        view.stats.ino == self.node
            && !self.state.closed.load(Ordering::Acquire)
            && !self.state.pinned.load(Ordering::Acquire)
    }

    // Descriptor attributes are keyed by the open inode, including
    // through hard links. Path-based probes still require the original
    // observed name to avoid confusing a later replacement with the handle.
    fn live_stat(&self, path: Option<&str>) -> Option<Stats> {
        let published = self.fs.inner.1.get()?.slots[view_index(self.node)].load();
        let view = published.as_ref()?;
        if self.open_view(view) && path.is_none_or(|name| view.matches(name, false)) {
            view.stats()
        } else {
            None
        }
    }

    fn read_view(
        &self,
        buffer: &mut [u8],
        position: u64,
        state: Option<&MemoryState>,
    ) -> Option<(usize, Stats)> {
        let published = self.fs.inner.1.get()?.slots[view_index(self.node)].load();
        let view = published.as_ref()?;
        if self.flags.read && self.open_view(view) {
            if view.data.is_none() {
                return self.read_uncached_data(view, buffer, position, state?);
            }
            view.read(buffer, position)
        } else {
            None
        }
    }

    // Metadata-only views cover large backing allocations and a full
    // data budget. The ordinary read already needs the state guard here.
    // Use the live node under that guard without repeatedly retiring and
    // republishing the metadata or sharing a large backing allocation.
    fn read_uncached_data(
        &self,
        view: &ReadView,
        buffer: &mut [u8],
        position: u64,
        state: &MemoryState,
    ) -> Option<(usize, Stats)> {
        if !self.open_view(view) {
            return None;
        }
        let data = &state.nodes.get(&self.node)?.data.bytes;
        if data.capacity() <= VIEW_BYTES
            && data.capacity() <= VIEW_TOTAL - state.history.shared_bytes
        {
            // Space has opened up. Let the ordinary read retire the
            // metadata-only view so a subsequent stat can promote it.
            return None;
        }
        // If a writer retired this view before we got the guard, range_in
        // declines without touching either the buffer or the access time.
        let (part, stats) = view.range_in(data, position, buffer.len())?;
        buffer[..part.len()].copy_from_slice(part);
        Some((part.len(), stats))
    }

    fn open_state(&self, syscall: &str) -> Result<ParkCellGuard<'_, MemoryState>> {
        // Check and use the handle under one lock. A concurrent close
        // cannot reclaim an unlinked inode between the two steps.
        let fs = self.fs.state_guard()?;
        if self.state.closed.load(Ordering::Relaxed) {
            return Err(FsError::new(ErrorCode::Ebadf)
                .with_syscall(syscall)
                .with_path(&self.path));
        }
        Ok(fs)
    }

    fn begin(&self, write: bool, syscall: &str) -> Result<ParkCellGuard<'_, MemoryState>> {
        let fs = self.fs.lock_inode(self.node)?;
        self.check_access(&fs, write, syscall)?;
        Ok(fs)
    }

    fn begin_write(&self, syscall: &str) -> Result<Attempt<ParkCellGuard<'_, MemoryState>>> {
        let mut state = self.begin(true, syscall)?;
        if let Some(wait) = state.history.wait_for_copy(self.node) {
            return Ok(Attempt::Wait(wait));
        }
        Ok(Attempt::Ready(state))
    }

    fn try_write(&self, buffer: &[u8], position: Option<u64>) -> Result<Attempt<usize>> {
        let mut fs = match self.begin_write("write")? {
            Attempt::Ready(state) => state,
            Attempt::Wait(wait) => return Ok(Attempt::Wait(wait)),
        };
        // Reuse this lookup for append, bounds and the common in-place write.
        let mut node = fs
            .nodes
            .get_mut(&self.node)
            .ok_or_else(|| FsError::new(ErrorCode::Estale))?;
        let current_length = node.data.len() as u64;
        let from = if self.flags.append {
            current_length
        } else {
            position.unwrap_or_else(|| self.state.position.load(Ordering::Relaxed))
        };
        let end = from.checked_add(buffer.len() as u64).ok_or_else(|| {
            FsError::new(ErrorCode::Efbig)
                .with_syscall("write")
                .with_path(&self.path)
        })?;
        if end > current_length {
            MemoryFs::resize(&mut fs, self.node, end, "write")?;
            node = fs
                .nodes
                .get_mut(&self.node)
                .ok_or_else(|| FsError::new(ErrorCode::Estale).with_syscall("write"))?;
        }
        let start = checked_position(from)?;
        let data = node.writable_data(node.data.len(), "write")?;
        data[start..start + buffer.len()].copy_from_slice(buffer);
        if self.flags.append || position.is_none() {
            self.state.position.store(end, Ordering::Relaxed);
        }
        node.mtime_ms = now_ms();
        node.ctime_ms = node.mtime_ms;
        Ok(Attempt::Ready(buffer.len()))
    }

    fn check_access(&self, fs: &MemoryState, write: bool, syscall: &str) -> Result<()> {
        if self.state.closed.load(Ordering::Relaxed)
            || (write && !self.flags.write)
            || (!write && !self.flags.read)
        {
            return Err(FsError::new(ErrorCode::Ebadf)
                .with_syscall(syscall)
                .with_path(&self.path));
        }
        let node = fs.nodes.get(&self.node).ok_or_else(|| {
            FsError::new(ErrorCode::Estale)
                .with_syscall(syscall)
                .with_path(&self.path)
        })?;
        if node.is_directory() {
            return Err(FsError::new(ErrorCode::Eisdir)
                .with_syscall(syscall)
                .with_path(&self.path));
        }
        if node.file_type().is_special() {
            return Err(FsError::new(ErrorCode::Enxio)
                .with_syscall(syscall)
                .with_path(&self.path));
        }
        Ok(())
    }

    fn release(&self) -> Result<()> {
        if self.state.closed.load(Ordering::Acquire) {
            return Ok(());
        }
        let mut fs = self.fs.lock_inode(self.node)?;
        if self.state.closed.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        self.state.version.lock_recovered().take();
        self.release_open(&mut fs)
    }

    fn release_open(&self, fs: &mut MemoryState) -> Result<()> {
        let node = fs
            .nodes
            .get_mut(&self.node)
            .ok_or_else(|| FsError::new(ErrorCode::Estale).with_syscall("close"))?;
        node.opens -= 1;
        if node.opens != 0 {
            return Ok(());
        }
        let unlinked = node.nlink == 0;
        self.fs.retire_inode(fs, self.node);
        if unlinked {
            fs.history.replaced(self.node);
            fs.nodes.remove(&self.node);
        }
        Ok(())
    }
}

impl Drop for MemoryHandle {
    fn drop(&mut self) {
        // Unlike close(), final drop has exclusive access to this handle.
        // No reader can race its closed bit and other handles may keep
        // using the same inode's view until the last descriptor leaves.
        if *self.state.closed.get_mut() {
            return;
        }
        self.state.version.get_mut().take();
        if let Ok(mut fs) = self.fs.state_guard() {
            let _ = self.release_open(&mut fs);
        }
    }
}

#[async_trait]
impl FileHandle for MemoryHandle {
    fn fd(&self) -> Option<u64> {
        Some(self.fd)
    }

    async fn pin_read_version(&self) -> Result<Option<Stats>> {
        let fs = self.begin(false, "read")?;
        if self.flags.write {
            return Ok(None);
        }
        let node = &fs.nodes[&self.node];
        let mut slot = self.state.version.lock_recovered();
        let version = slot.get_or_insert_with(|| {
            Box::new(ReadVersion {
                stats: node.stat(),
                data: Arc::clone(&node.data),
            })
        });
        self.state.pinned.store(true, Ordering::Release);
        Ok(Some(version.stats.clone()))
    }

    async fn read(&self, buffer: &mut [u8], position: Option<u64>) -> Result<usize> {
        if let Some(offset) = position
            && let Some((count, _)) = self.read_view(buffer, offset, None)
        {
            return Ok(count);
        }
        let mut fs = self.fs.state_guard()?;
        // A writer may have republished this inode while we were waiting.
        // Read the current version under the guard. Retiring it on the
        // earlier miss would also force the other readers to fall back.
        if let Some(offset) = position
            && fs.history.active & (1 << view_index(self.node)) != 0
            && let Some((count, _)) = self.read_view(buffer, offset, Some(&fs))
        {
            return Ok(count);
        }
        self.fs.retire_inode(&mut fs, self.node);
        self.check_access(&fs, false, "read")?;
        let handle_position = self.state.position.load(Ordering::Relaxed);
        let node = fs.nodes.get_mut(&self.node).ok_or_else(|| {
            FsError::new(ErrorCode::Estale)
                .with_syscall("read")
                .with_path(&self.path)
        })?;
        let from = position.unwrap_or(handle_position);
        let from = usize::try_from(from).unwrap_or(usize::MAX);
        let version = self.state.version.lock_recovered();
        let data = version.as_ref().map_or(&node.data, |v| &v.data);
        let count = buffer.len().min(data.len().saturating_sub(from));
        if count > 0 {
            buffer[..count].copy_from_slice(&data[from..from + count]);
        }
        if position.is_none() {
            self.state.position.store(
                handle_position.saturating_add(count as u64),
                Ordering::Relaxed,
            );
        }
        if Arc::ptr_eq(data, &node.data) {
            node.atime_ms = now_ms();
        }
        Ok(count)
    }

    // Return the retry future directly in the async_trait method's box.
    // This keeps just one copy of the arguments and is lazy until polled.
    fn write<'handle, 'buf, 'job>(
        &'handle self,
        buffer: &'buf [u8],
        position: Option<u64>,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<usize>> + Send + 'job>>
    where
        'handle: 'job,
        'buf: 'job,
        Self: 'job,
    {
        Box::pin(after_copies(move |_| self.try_write(buffer, position)))
    }

    async fn stat(&self) -> Result<Stats> {
        if let Some(stats) = self.live_stat(None) {
            return Ok(stats);
        }
        let fs = self.open_state("fstat")?;
        if let Some(version) = self.state.version.lock_recovered().as_ref() {
            return Ok(version.stats.clone());
        }
        self.fs.observed_stat(&fs, self.node, "fstat")
    }

    async fn content_tag(&self) -> Result<Option<String>> {
        let data = {
            let fs = self.open_state("fstat")?;
            let version = self.state.version.lock_recovered();
            if let Some(pinned) = version.as_ref() {
                Arc::clone(&pinned.data)
            } else {
                let node = fs
                    .nodes
                    .get(&self.node)
                    .ok_or_else(|| FsError::new(ErrorCode::Estale))?;
                if node.file_type() != FileType::File {
                    return Ok(None);
                }
                Arc::clone(&node.data)
            }
        };
        Ok(Some(data.content_tag()))
    }

    fn try_visit_read_at(
        &self,
        path: &str,
        position: u64,
        limit: usize,
        receive: &mut dyn FnMut(&[u8], &Stats),
    ) {
        let Some(views) = self.fs.inner.1.get() else {
            return;
        };
        let published = views.slots[view_index(self.node)].load();
        if let Some(view) = published.as_ref()
            && self.flags.read
            && self.open_view(view)
            && view.matches(path, false)
            && let Some((part, stats)) = view.range_at(position, limit)
        {
            receive(part, &stats);
        }
    }

    fn try_read_range_at_with_stat(
        &self,
        path: &str,
        position: u64,
        limit: usize,
    ) -> Option<(mount_rs_core::ReadRange, Stats)> {
        // A nonempty range retains the entire Vec, including every byte
        // before its start. Skip the slot and name lookup if that prefix
        // alone exceeds the slack. The capacity check still covers the
        // suffix and spare allocation after a truncate.
        const SLACK: usize = 128;
        if position > SLACK as u64 || limit == 0 {
            return None;
        }
        let published = self.fs.inner.1.get()?.slots[view_index(self.node)].load();
        let view = published.as_ref()?;
        if !self.flags.read || !self.open_view(view) || !view.matches(path, false) {
            return None;
        }
        let data = view.data.as_ref()?;
        let start = position as usize;
        let len = limit.min(data.len().saturating_sub(start));
        let retained = data.bytes.capacity();
        // A queued partial read should not pin an entire large or formerly
        // large file. Decline before updating atime so fallback reads once.
        if len == 0 || retained > len.saturating_add(SLACK) {
            return None;
        }
        let range = mount_rs_core::ReadRange::from_shared(data.clone(), start, len, retained)?;
        let (_, stats) = view.range_at(position, limit)?;
        Some((range, stats))
    }

    fn try_read_into_at_with_stat(
        &self,
        path: &str,
        position: u64,
        output: &mut [u8],
    ) -> Option<(usize, Stats)> {
        let held = self.fs.inner.1.get()?.slots[view_index(self.node)].load();
        let view = held.as_ref()?;
        if !self.flags.read || !self.open_view(view) || !view.matches(path, false) {
            return None;
        }
        if view.data.is_some() {
            return view.read(output, position);
        }
        // Fresh size alone certifies an empty read. Use the same atime
        // transition and retirement check without acquiring the data guard.
        if output.is_empty() || position >= view.stats.size {
            let (_, stats) = view.range_in(&[], 0, 0)?;
            return Some((0, stats));
        }
        // Keep the copy bounded while the source can delay a writer.
        // A single short read never publishes a large-file source.
        let direct = matches!(output.len(), 4096 | 8192 | 16384 | 32768);
        if direct && let Some(slot) = view.copies.get() {
            // A writer may be waiting outside the state guard for this copy.
            // Never acquire that guard or invoke a callback inside here.
            let live = slot.load();
            let source = live.as_ref()?;
            if !self.open_view(view) {
                return None;
            }
            let (part, stats) =
                view.range_in(&source.data.as_ref()?.bytes, position, output.len())?;
            output[..part.len()].copy_from_slice(part);
            return Some((part.len(), stats));
        }
        let mut state = self.fs.inner.0.try_lock()?.ok()?;
        let read = self.read_uncached_data(view, output, position, &state)?;
        if direct && read.0 == output.len() && view.stats.size > VIEW_BYTES as u64 {
            // Avoid allocating a copy source during isolated reads or
            // alternating reads and writes. The state guard serializes
            // these hints, and every version starts with a fresh hint.
            if !view.saw_page.load(Ordering::Relaxed) {
                view.saw_page.store(true, Ordering::Relaxed);
                return Some(read);
            }
            if !state.history.may_publish(self.node) {
                return Some(read);
            }
            view.copies.get_or_init(|| {
                let data = Arc::clone(&state.nodes[&self.node].data);
                CopySource::publish(data, &mut state.history)
            });
        }
        Some(read)
    }

    fn try_live_stat(&self, path: &str) -> Option<Stats> {
        self.live_stat(Some(path))
    }

    async fn truncate(&self, length: u64) -> Result<()> {
        let mut fs = after_copies(|_| self.begin_write("ftruncate")).await?;
        MemoryFs::resize(&mut fs, self.node, length, "ftruncate")?;
        let node = fs
            .nodes
            .get_mut(&self.node)
            .ok_or_else(|| FsError::new(ErrorCode::Estale))?;
        node.mtime_ms = now_ms();
        node.ctime_ms = node.mtime_ms;
        Ok(())
    }

    async fn close(&self) -> Result<()> {
        self.release()
    }
}

#[async_trait]
impl FsDriver for MemoryFs {
    fn supports_detached_handle_attributes(&self) -> bool {
        true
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
            durable_writes: false,
            mknod: true,
        }
    }

    fn supports_live_handle_attributes(&self) -> bool {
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
        let mut state = self.state_guard()?;
        match request {
            GuardedRead::Stat { target } => {
                let inode = Self::check_path_guard(&state, &target, "stat")?;
                Ok(GuardedReadResult::Stat(
                    self.observed_stat(&state, inode, "stat")?,
                ))
            }
            GuardedRead::Lookup { parent, name } => {
                let inode = Self::check_path_guard(&state, &parent, "lookup")?;
                let directory = state
                    .nodes
                    .get(&inode)
                    .ok_or_else(|| Self::stale_guard(&parent.path, "lookup"))?;
                if !directory.is_directory() {
                    return Err(FsError::new(ErrorCode::Enotdir)
                        .with_syscall("lookup")
                        .with_path(parent.path));
                }
                let parent_stats = directory.stat();
                if name.is_empty() || name.contains(['/', '\0']) {
                    return Err(FsError::new(ErrorCode::Einval)
                        .with_syscall("lookup")
                        .with_path(name));
                }
                let child = match name.as_str() {
                    "." => inode,
                    ".." => {
                        Self::walk(&state, &parent.path, false, "lookup", 0)
                            .map_err(|_| Self::stale_guard(&parent.path, "lookup"))?
                            .parent
                    }
                    _ => directory.children.get(&name).copied().ok_or_else(|| {
                        FsError::new(ErrorCode::Enoent)
                            .with_syscall("lookup")
                            .with_path(normalize_path(&format!("{}/{name}", parent.path)))
                    })?,
                };
                Ok(GuardedReadResult::Lookup {
                    parent: parent_stats,
                    child: self.observed_stat(&state, child, "lookup")?,
                })
            }
            GuardedRead::Readdir {
                directory,
                max_entries,
            } => {
                let inode = Self::check_path_guard(&state, &directory, "scandir")?;
                if max_entries == 0 {
                    return Err(FsError::new(ErrorCode::Einval)
                        .with_syscall("scandir")
                        .with_path(directory.path)
                        .with_message("directory entry limit must be positive"));
                }
                let (stats, children) = {
                    let node = state
                        .nodes
                        .get_mut(&inode)
                        .ok_or_else(|| Self::stale_guard(&directory.path, "scandir"))?;
                    if !node.is_directory() {
                        return Err(FsError::new(ErrorCode::Enotdir)
                            .with_syscall("scandir")
                            .with_path(directory.path));
                    }
                    if node.children.order.len() > max_entries {
                        return Err(FsError::new(ErrorCode::Eoverflow)
                            .with_syscall("scandir")
                            .with_path(directory.path)
                            .with_message("directory exceeds the configured entry limit"));
                    }
                    node.atime_ms = now_ms();
                    (
                        node.stat(),
                        node.children
                            .iter()
                            .map(|(name, child)| (name.clone(), *child))
                            .collect::<Vec<_>>(),
                    )
                };
                let entries = children
                    .into_iter()
                    .map(|(name, child)| {
                        // Freeze only clocks in this listing. Earlier rows
                        // then stay valid through the final row, even when
                        // two names refer to the same inode.
                        self.retire_inode(&mut state, child);
                        Ok(GuardedDirectoryEntry {
                            name,
                            stats: Self::stat_locked(&state, child, "scandir")?,
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok(GuardedReadResult::Directory { stats, entries })
            }
            GuardedRead::Readlink { target } => {
                let inode = Self::check_path_guard(&state, &target, "readlink")?;
                let node = state
                    .nodes
                    .get(&inode)
                    .ok_or_else(|| Self::stale_guard(&target.path, "readlink"))?;
                if !node.is_symlink() {
                    return Err(FsError::new(ErrorCode::Einval)
                        .with_syscall("readlink")
                        .with_path(target.path));
                }
                Ok(GuardedReadResult::Readlink {
                    stats: node.stat(),
                    target: node.target.clone().unwrap_or_default(),
                })
            }
        }
    }

    async fn guarded_mutation(&self, request: GuardedMutation) -> Result<GuardedMutationResult> {
        let mut state = match request {
            GuardedMutation::Setattr { target, change } => {
                return after_copies(|_| {
                    let mut state = self.state_guard()?;
                    self.apply_guarded_setattr(&mut state, &target, change)
                })
                .await;
            }
            GuardedMutation::Open {
                parent,
                name,
                observed,
                flags,
                mode,
            } => {
                return after_copies(|previous| {
                    let mut state = self.state_guard()?;
                    let entry =
                        Self::guarded_child_entry(&state, &parent, &name, observed, "open")?;
                    if let Some(inode) = entry.node {
                        let node = state
                            .nodes
                            .get(&inode)
                            .ok_or_else(|| Self::stale_guard(&entry.path, "open"))?;
                        if node.is_symlink() {
                            return Err(FsError::new(ErrorCode::Eexist)
                                .with_syscall("open")
                                .with_path(entry.path));
                        }
                        if flags.truncate
                            && node.file_type() == FileType::File
                            && !matches!(observed, ObservedEntry::Identity(_))
                        {
                            return Err(Self::stale_guard(&entry.path, "open"));
                        }
                    }
                    let parent_touch = if entry.node.is_none() && flags.create {
                        Some(Self::planned_touch(
                            &state,
                            entry.parent,
                            "open",
                            &entry.path,
                        )?)
                    } else {
                        None
                    };
                    let target_touch = if entry.node.is_some() && flags.truncate && !flags.exclusive
                    {
                        let inode = Self::resolve(&state, &entry.path, true, "open")?;
                        Some(Self::planned_touch(&state, inode, "open", &entry.path)?)
                    } else {
                        None
                    };
                    let (handle, identity) = match self.open_flags_locked(
                        &mut state,
                        &entry.path,
                        flags,
                        mode,
                        None,
                        previous,
                    )? {
                        Attempt::Ready(opened) => opened,
                        Attempt::Wait(wait) => return Ok(Attempt::Wait(wait)),
                    };
                    if let Some(touch) = parent_touch {
                        Self::apply_touch(&mut state, entry.parent, touch);
                    }
                    if let Some(touch) = target_touch {
                        Self::apply_touch(&mut state, identity.ino, touch);
                    }
                    Ok(Attempt::Ready(GuardedMutationResult::Opened {
                        handle,
                        identity,
                    }))
                })
                .await;
            }
            _ => self.lock()?,
        };
        match request {
            GuardedMutation::Setattr { .. } | GuardedMutation::Open { .. } => {
                unreachable!("handled above")
            }
            GuardedMutation::Mkdir { parent, name, mode } => {
                let entry =
                    Self::guarded_child_entry(&state, &parent, &name, ObservedEntry::Any, "mkdir")?;
                if entry.node.is_some() {
                    return Err(FsError::new(ErrorCode::Eexist)
                        .with_syscall("mkdir")
                        .with_path(entry.path));
                }
                let touch = Self::planned_touch(&state, entry.parent, "mkdir", &entry.path)?;
                let mode = S_IFDIR | (mode & !state.umask & 0o7777);
                let inode = Self::create_node(&mut state, mode, 0, None)?;
                Self::link_entry(&mut state, &entry, inode)?;
                Self::apply_touch(&mut state, entry.parent, touch);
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
                let entry = Self::guarded_child_entry(
                    &state,
                    &parent,
                    &name,
                    ObservedEntry::Any,
                    "symlink",
                )?;
                if target.is_empty() {
                    return Err(FsError::new(ErrorCode::Enoent)
                        .with_syscall("symlink")
                        .with_path(target)
                        .with_dest(entry.path));
                }
                if entry.node.is_some() {
                    return Err(FsError::new(ErrorCode::Eexist)
                        .with_syscall("symlink")
                        .with_path(target)
                        .with_dest(entry.path));
                }
                let touch = Self::planned_touch(&state, entry.parent, "symlink", &entry.path)?;
                let inode = Self::create_node(
                    &mut state,
                    mount_rs_core::types::S_IFLNK | 0o777,
                    0,
                    Some(target),
                )?;
                Self::link_entry(&mut state, &entry, inode)?;
                Self::apply_touch(&mut state, entry.parent, touch);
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
                let entry =
                    Self::guarded_child_entry(&state, &parent, &name, ObservedEntry::Any, "mknod")?;
                if entry.node.is_some() {
                    return Err(FsError::new(ErrorCode::Eexist)
                        .with_syscall("mknod")
                        .with_path(entry.path));
                }
                let kind = FileType::from_mode(mode);
                if !kind.is_special() && kind != FileType::File {
                    return Err(FsError::new(ErrorCode::Eperm)
                        .with_syscall("mknod")
                        .with_path(entry.path));
                }
                let mode = kind.mode_bits() | (mode & !S_IFMT & !state.umask & 0o7777);
                let dev = if matches!(kind, FileType::CharacterDevice | FileType::BlockDevice) {
                    dev
                } else {
                    0
                };
                let touch = Self::planned_touch(&state, entry.parent, "mknod", &entry.path)?;
                let inode = Self::create_node(&mut state, mode, dev, None)?;
                Self::link_entry(&mut state, &entry, inode)?;
                Self::apply_touch(&mut state, entry.parent, touch);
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
                let child = Self::guarded_child_entry(&state, &parent, &name, entry, "unlink")?;
                let inode = child.node.ok_or_else(|| {
                    FsError::new(ErrorCode::Enoent)
                        .with_syscall("unlink")
                        .with_path(child.path.clone())
                })?;
                if state.nodes.get(&inode).is_some_and(Node::is_directory) {
                    return Err(FsError::new(ErrorCode::Eisdir)
                        .with_syscall("unlink")
                        .with_path(child.path));
                }
                let parent_touch =
                    Self::planned_touch(&state, child.parent, "unlink", &child.path)?;
                let child_ctime =
                    Self::next_guarded_time(state.nodes[&inode].ctime_ms, "unlink", &child.path)?;
                Self::unlink_entry(&mut state, &child, inode)?;
                Self::apply_touch(&mut state, child.parent, parent_touch);
                Self::apply_ctime(&mut state, inode, child_ctime);
                Ok(GuardedMutationResult::Applied)
            }
            GuardedMutation::Rmdir {
                parent,
                name,
                entry,
            } => {
                let child = Self::guarded_child_entry(&state, &parent, &name, entry, "rmdir")?;
                let inode = child.node.ok_or_else(|| {
                    FsError::new(ErrorCode::Enoent)
                        .with_syscall("rmdir")
                        .with_path(child.path.clone())
                })?;
                if inode == state.root {
                    return Err(FsError::new(ErrorCode::Ebusy)
                        .with_syscall("rmdir")
                        .with_path(child.path));
                }
                let target = state
                    .nodes
                    .get(&inode)
                    .ok_or_else(|| FsError::new(ErrorCode::Estale))?;
                if !target.is_directory() {
                    return Err(FsError::new(ErrorCode::Enotdir)
                        .with_syscall("rmdir")
                        .with_path(child.path));
                }
                if !target.children.is_empty() {
                    return Err(FsError::new(ErrorCode::Enotempty)
                        .with_syscall("rmdir")
                        .with_path(child.path));
                }
                let parent_touch = Self::planned_touch(&state, child.parent, "rmdir", &child.path)?;
                let child_ctime = Self::next_guarded_time(target.ctime_ms, "rmdir", &child.path)?;
                Self::unlink_entry(&mut state, &child, inode)?;
                Self::apply_touch(&mut state, child.parent, parent_touch);
                Self::apply_ctime(&mut state, inode, child_ctime);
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
                let from =
                    Self::guarded_child_entry(&state, &from_parent, &from_name, source, "rename")?;
                let to =
                    Self::guarded_child_entry(&state, &to_parent, &to_name, destination, "rename")?;
                if let Some(source_inode) = from.node
                    && Some(source_inode) != to.node
                {
                    let from_touch =
                        Self::planned_touch(&state, from.parent, "rename", &from.path)?;
                    let to_touch = if from.parent == to.parent {
                        from_touch
                    } else {
                        Self::planned_touch(&state, to.parent, "rename", &to.path)?
                    };
                    let source_ctime = Self::next_guarded_time(
                        state.nodes[&source_inode].ctime_ms,
                        "rename",
                        &from.path,
                    )?;
                    let destination_ctime = to
                        .node
                        .map(|inode| {
                            Self::next_guarded_time(
                                state.nodes[&inode].ctime_ms,
                                "rename",
                                &to.path,
                            )
                            .map(|ctime| (inode, ctime))
                        })
                        .transpose()?;
                    let from_parent_inode = from.parent;
                    let to_parent_inode = to.parent;
                    Self::rename_entries(&mut state, from, to)?;
                    Self::apply_touch(&mut state, from_parent_inode, from_touch);
                    if from_parent_inode != to_parent_inode {
                        Self::apply_touch(&mut state, to_parent_inode, to_touch);
                    }
                    Self::apply_ctime(&mut state, source_inode, source_ctime);
                    if let Some((inode, ctime)) = destination_ctime {
                        Self::apply_ctime(&mut state, inode, ctime);
                    }
                    return Ok(GuardedMutationResult::Applied);
                }
                Self::rename_entries(&mut state, from, to)?;
                Ok(GuardedMutationResult::Applied)
            }
            GuardedMutation::Link {
                source,
                to_parent,
                to_name,
                destination,
            } => {
                let inode = Self::check_path_guard(&state, &source, "link")?;
                if state.nodes.get(&inode).is_some_and(Node::is_directory) {
                    return Err(FsError::new(ErrorCode::Eperm)
                        .with_syscall("link")
                        .with_path(source.path));
                }
                let to =
                    Self::guarded_child_entry(&state, &to_parent, &to_name, destination, "link")?;
                if to.node.is_some() {
                    return Err(FsError::new(ErrorCode::Eexist)
                        .with_syscall("link")
                        .with_path(source.path)
                        .with_dest(to.path));
                }
                let parent_touch = Self::planned_touch(&state, to.parent, "link", &to.path)?;
                let source_ctime =
                    Self::next_guarded_time(state.nodes[&inode].ctime_ms, "link", &source.path)?;
                if let Some(node) = state.nodes.get_mut(&inode) {
                    node.nlink += 1;
                    node.ctime_ms = source_ctime;
                }
                Self::link_entry(&mut state, &to, inode)?;
                Self::apply_touch(&mut state, to.parent, parent_touch);
                Ok(GuardedMutationResult::Applied)
            }
        }
    }

    async fn stat(&self, path: &str) -> Result<Stats> {
        self.path_stat(path, true, "stat")
    }

    async fn stat_with_content_tag(&self, path: &str) -> Result<(Stats, Option<String>)> {
        let (stats, data) = {
            let state = self.state_guard()?;
            let id = Self::resolve(&state, path, true, "stat")?;
            let stats = self.observed_stat(&state, id, "stat")?;
            let data = stats.is_file().then(|| Arc::clone(&state.nodes[&id].data));
            (stats, data)
        };
        Ok((stats, data.map(|file| file.content_tag())))
    }

    async fn content_tag(&self, path: &str) -> Result<Option<String>> {
        Ok(self.stat_with_content_tag(path).await?.1)
    }

    async fn lstat(&self, path: &str) -> Result<Stats> {
        self.path_stat(path, false, "lstat")
    }

    async fn statfs(&self, path: &str) -> Result<StatsFs> {
        let state = self.state_guard()?;
        Self::resolve(&state, path, true, "statfs")?;
        const BLOCKS: u64 = 1024 * 1024;
        const FILES: u64 = 1024 * 1024;
        Ok(StatsFs {
            filesystem_type: 0x0102_1994,
            block_size: BLOCK_SIZE,
            blocks: BLOCKS,
            blocks_free: BLOCKS.saturating_sub(state.used_blocks),
            blocks_available: BLOCKS.saturating_sub(state.used_blocks),
            files: FILES,
            files_free: FILES.saturating_sub(state.node_count),
        })
    }

    async fn readdir(&self, path: &str) -> Result<Vec<DirEntry>> {
        self.read_directory(path, usize::MAX, None)
            .map(|(entries, _)| entries)
    }

    async fn readdir_bounded(&self, path: &str, max_entries: usize) -> Result<Vec<DirEntry>> {
        self.read_directory(path, max_entries, None)
            .map(|(entries, _)| entries)
    }

    async fn readdir_page_bounded(
        &self,
        path: &str,
        max_entries: usize,
        page: DirectoryPage<'_>,
    ) -> Result<(Vec<DirEntry>, bool)> {
        self.read_directory(path, max_entries, Some(page))
    }

    async fn open(&self, path: &str, flags: &str, mode: u32) -> Result<Arc<dyn FileHandle>> {
        let normalized = normalize_path(path);
        let parsed = OpenFlags::parse(flags, &normalized)?;
        self.open_flags(&normalized, parsed, mode).await
    }

    async fn try_open_with_create_owner(
        &self,
        path: &str,
        flags: OpenFlags,
        mode: u32,
        uid: u32,
        gid: u32,
    ) -> Result<Option<Arc<dyn FileHandle>>> {
        if !flags.create {
            return Ok(None);
        }
        after_copies(|previous| {
            let mut state = self.state_guard()?;
            self.open_flags_locked(&mut state, path, flags, mode, Some((uid, gid)), previous)
        })
        .await
        .map(|(handle, _)| Some(handle))
    }

    async fn open_flags(
        &self,
        path: &str,
        parsed: OpenFlags,
        mode: u32,
    ) -> Result<Arc<dyn FileHandle>> {
        after_copies(|previous| {
            let mut state = self.state_guard()?;
            self.open_flags_locked(&mut state, path, parsed, mode, None, previous)
        })
        .await
        .map(|(handle, _)| handle)
    }

    fn write_file_is_atomic(&self) -> bool {
        true
    }

    async fn write_file(&self, path: &str, data: &[u8]) -> Result<()> {
        let mut content = Vec::new();
        content.try_reserve_exact(data.len()).map_err(|_| {
            FsError::new(ErrorCode::Efbig)
                .with_syscall("write")
                .with_path(normalize_path(path))
        })?;
        content.extend_from_slice(data);
        self.replace_file(path, content)
    }

    async fn write_file_owned(&self, path: &str, data: Vec<u8>) -> Result<()> {
        // Keep exact-sized uploads in place. A tiny file should not pin
        // a large request buffer. Copy fallibly when trimming is needed.
        if data.len() == data.capacity() {
            self.replace_file(path, data)
        } else {
            self.write_file(path, &data).await
        }
    }

    async fn mkdir(&self, path: &str, options: MkdirOptions) -> Result<Option<String>> {
        if path.contains('\0') {
            return Err(FsError::new(ErrorCode::Einval)
                .with_syscall("mkdir")
                .with_path(path));
        }
        let normalized = normalize_path(path);
        let mut state = self.lock()?;
        let mode = S_IFDIR | ((options.mode.unwrap_or(0o777)) & !state.umask & 0o7777);
        if options.recursive {
            let mut current = "/".to_owned();
            let mut first_created = None;
            for segment in split_path(&normalized) {
                if current != "/" {
                    current.push('/');
                }
                current.push_str(&segment);
                let entry = Self::walk(&state, &current, true, "mkdir", 0)?;
                if let Some(node) = entry.node {
                    if state.nodes.get(&node).map(Node::is_directory) != Some(true) {
                        return Err(FsError::new(if current == normalized {
                            ErrorCode::Eexist
                        } else {
                            ErrorCode::Enotdir
                        })
                        .with_syscall("mkdir")
                        .with_path(current));
                    }
                } else {
                    let node = Self::create_node(&mut state, mode, 0, None)?;
                    Self::link_entry(&mut state, &entry, node)?;
                    first_created.get_or_insert_with(|| current.clone());
                }
            }
            return Ok(first_created);
        }
        let entry = Self::walk(&state, &normalized, false, "mkdir", 0)?;
        if entry.node.is_some() {
            return Err(FsError::new(ErrorCode::Eexist)
                .with_syscall("mkdir")
                .with_path(entry.path));
        }
        let node = Self::create_node(&mut state, mode, 0, None)?;
        Self::link_entry(&mut state, &entry, node)?;
        Ok(None)
    }

    async fn rmdir(&self, path: &str) -> Result<()> {
        let mut state = self.lock()?;
        let entry = Self::walk(&state, path, false, "rmdir", 0)?;
        let node = entry.node.ok_or_else(|| {
            FsError::new(ErrorCode::Enoent)
                .with_syscall("rmdir")
                .with_path(entry.path.clone())
        })?;
        if node == state.root {
            return Err(FsError::new(ErrorCode::Ebusy)
                .with_syscall("rmdir")
                .with_path(entry.path));
        }
        let target = state
            .nodes
            .get(&node)
            .ok_or_else(|| FsError::new(ErrorCode::Estale))?;
        if !target.is_directory() {
            return Err(FsError::new(ErrorCode::Enotdir)
                .with_syscall("rmdir")
                .with_path(entry.path));
        }
        if !target.children.is_empty() {
            return Err(FsError::new(ErrorCode::Enotempty)
                .with_syscall("rmdir")
                .with_path(entry.path));
        }
        Self::unlink_entry(&mut state, &entry, node)
    }

    async fn unlink(&self, path: &str) -> Result<()> {
        let mut state = self.lock()?;
        let entry = Self::walk(&state, path, false, "unlink", 0)?;
        let node = entry.node.ok_or_else(|| {
            FsError::new(ErrorCode::Enoent)
                .with_syscall("unlink")
                .with_path(entry.path.clone())
        })?;
        if state.nodes.get(&node).map(Node::is_directory) == Some(true) {
            return Err(FsError::new(ErrorCode::Eisdir)
                .with_syscall("unlink")
                .with_path(entry.path));
        }
        Self::unlink_entry(&mut state, &entry, node)
    }

    async fn rename(&self, old_path: &str, new_path: &str) -> Result<()> {
        let old_path = normalize_path(old_path);
        let new_path = normalize_path(new_path);
        let mut state = self.lock()?;
        let from = Self::walk(&state, &old_path, false, "rename", 0)?;
        if from.node.is_none() {
            return Err(FsError::new(ErrorCode::Enoent)
                .with_syscall("rename")
                .with_path(old_path)
                .with_dest(new_path));
        }
        let to = Self::walk(&state, &new_path, false, "rename", 0)?;
        Self::rename_entries(&mut state, from, to)
    }

    async fn link(&self, existing_path: &str, new_path: &str) -> Result<()> {
        let mut state = self.lock()?;
        let from = Self::walk(&state, existing_path, false, "link", 0)?;
        let node = from.node.ok_or_else(|| {
            FsError::new(ErrorCode::Enoent)
                .with_syscall("link")
                .with_path(from.path.clone())
                .with_dest(normalize_path(new_path))
        })?;
        if state.nodes.get(&node).map(Node::is_directory) == Some(true) {
            return Err(FsError::new(ErrorCode::Eperm)
                .with_syscall("link")
                .with_path(from.path)
                .with_dest(normalize_path(new_path)));
        }
        let to = Self::walk(&state, new_path, false, "link", 0)?;
        if to.node.is_some() {
            return Err(FsError::new(ErrorCode::Eexist)
                .with_syscall("link")
                .with_path(from.path)
                .with_dest(to.path));
        }
        if let Some(source) = state.nodes.get_mut(&node) {
            source.nlink += 1;
            source.ctime_ms = now_ms();
        }
        Self::link_entry(&mut state, &to, node)
    }

    async fn symlink(&self, target: &str, path: &str) -> Result<()> {
        let mut state = self.lock()?;
        let entry = Self::walk(&state, path, false, "symlink", 0)?;
        if target.is_empty() {
            return Err(FsError::new(ErrorCode::Enoent)
                .with_syscall("symlink")
                .with_path(target)
                .with_dest(entry.path));
        }
        if entry.node.is_some() {
            return Err(FsError::new(ErrorCode::Eexist)
                .with_syscall("symlink")
                .with_path(target)
                .with_dest(entry.path));
        }
        let node = Self::create_node(
            &mut state,
            mount_rs_core::types::S_IFLNK | 0o777,
            0,
            Some(target.to_owned()),
        )?;
        Self::link_entry(&mut state, &entry, node)
    }

    async fn readlink(&self, path: &str) -> Result<String> {
        let state = self.state_guard()?;
        let node = Self::resolve(&state, path, false, "readlink")?;
        let target = state
            .nodes
            .get(&node)
            .ok_or_else(|| FsError::new(ErrorCode::Estale))?;
        if !target.is_symlink() {
            return Err(FsError::new(ErrorCode::Einval)
                .with_syscall("readlink")
                .with_path(normalize_path(path)));
        }
        Ok(target.target.clone().unwrap_or_default())
    }

    async fn chmod(&self, path: &str, mode: u32) -> Result<()> {
        let mut state = self.state_guard()?;
        let node = Self::resolve(&state, path, true, "chmod")?;
        self.retire_inode(&mut state, node);
        let target = state
            .nodes
            .get_mut(&node)
            .ok_or_else(|| FsError::new(ErrorCode::Estale))?;
        target.mode = (target.mode & S_IFMT) | (mode & 0o7777);
        target.ctime_ms = now_ms();
        Ok(())
    }

    async fn chown(&self, path: &str, uid: u32, gid: u32) -> Result<()> {
        self.chown_impl(path, uid, gid, true, "chown")
    }

    async fn lchown(&self, path: &str, uid: u32, gid: u32) -> Result<()> {
        self.chown_impl(path, uid, gid, false, "lchown")
    }

    async fn truncate(&self, path: &str, length: u64) -> Result<()> {
        after_copies(|previous| {
            let mut state = self.state_guard()?;
            let node = Self::resolve(&state, path, true, "truncate")?;
            if previous.is_some_and(|old| old != node) {
                return Err(Self::stale_guard(path, "truncate"));
            }
            let kind = state
                .nodes
                .get(&node)
                .ok_or_else(|| FsError::new(ErrorCode::Estale))?
                .file_type();
            if kind == FileType::Directory {
                return Err(FsError::new(ErrorCode::Eisdir)
                    .with_syscall("open")
                    .with_path(normalize_path(path)));
            }
            if kind.is_special() {
                return Err(FsError::new(ErrorCode::Einval)
                    .with_syscall("open")
                    .with_path(normalize_path(path)));
            }
            self.retire_inode(&mut state, node);
            if let Some(wait) = state.history.wait_for_copy(node) {
                return Ok(Attempt::Wait(wait));
            }
            Self::resize(&mut state, node, length, "truncate")?;
            let target = state
                .nodes
                .get_mut(&node)
                .ok_or_else(|| FsError::new(ErrorCode::Estale))?;
            target.mtime_ms = now_ms();
            target.ctime_ms = target.mtime_ms;
            Ok(Attempt::Ready(()))
        })
        .await
    }

    async fn utimes(&self, path: &str, atime_ms: i64, mtime_ms: i64) -> Result<()> {
        self.utimes_impl(path, atime_ms, mtime_ms, true, "utime")
    }
    async fn lutimes(&self, path: &str, atime_ms: i64, mtime_ms: i64) -> Result<()> {
        self.utimes_impl(path, atime_ms, mtime_ms, false, "lutime")
    }

    async fn mknod(&self, path: &str, mode: u32, dev: u64) -> Result<()> {
        let mut state = self.lock()?;
        let umask = state.umask;
        let entry = Self::walk(&state, path, false, "mknod", 0)?;
        if entry.node.is_some() {
            return Err(FsError::new(ErrorCode::Eexist)
                .with_syscall("mknod")
                .with_path(entry.path));
        }
        let kind = FileType::from_mode(mode);
        if !kind.is_special() && kind != FileType::File {
            return Err(FsError::new(ErrorCode::Eperm)
                .with_syscall("mknod")
                .with_path(entry.path));
        }
        let node = Self::create_node(
            &mut state,
            kind.mode_bits() | (mode & !S_IFMT & !umask & 0o7777),
            if kind == FileType::CharacterDevice || kind == FileType::BlockDevice {
                dev
            } else {
                0
            },
            None,
        )?;
        Self::link_entry(&mut state, &entry, node)
    }
}

impl MemoryFs {
    fn chown_impl(
        &self,
        path: &str,
        uid: u32,
        gid: u32,
        follow: bool,
        syscall: &str,
    ) -> Result<()> {
        let mut state = self.state_guard()?;
        let node = Self::resolve(&state, path, follow, syscall)?;
        self.retire_inode(&mut state, node);
        let target = state
            .nodes
            .get_mut(&node)
            .ok_or_else(|| FsError::new(ErrorCode::Estale))?;
        if uid != u32::MAX {
            target.uid = uid;
        }
        if gid != u32::MAX {
            target.gid = gid;
        }
        target.ctime_ms = now_ms();
        Ok(())
    }

    fn utimes_impl(
        &self,
        path: &str,
        atime_ms: i64,
        mtime_ms: i64,
        follow: bool,
        syscall: &str,
    ) -> Result<()> {
        let mut state = self.state_guard()?;
        let node = Self::resolve(&state, path, follow, syscall)?;
        self.retire_inode(&mut state, node);
        let target = state
            .nodes
            .get_mut(&node)
            .ok_or_else(|| FsError::new(ErrorCode::Estale))?;
        target.atime_ms = atime_ms;
        target.mtime_ms = mtime_ms;
        target.ctime_ms = now_ms();
        Ok(())
    }

    fn read_directory(
        &self,
        path: &str,
        max_entries: usize,
        page: Option<DirectoryPage<'_>>,
    ) -> Result<(Vec<DirEntry>, bool)> {
        if max_entries == 0 {
            return Err(FsError::new(ErrorCode::Einval)
                .with_syscall("scandir")
                .with_path(normalize_path(path))
                .with_message("directory entry limit must be positive"));
        }
        // The only mutable field here is a directory access time.
        // Entries expose file types, never regular-file access times.
        let mut state = self.state_guard()?;
        let node_id = Self::resolve(&state, path, true, "scandir")?;
        let node = state
            .nodes
            .get_mut(&node_id)
            .ok_or_else(|| FsError::new(ErrorCode::Estale))?;
        if !node.is_directory() {
            return Err(FsError::new(ErrorCode::Enotdir)
                .with_syscall("scandir")
                .with_path(normalize_path(path)));
        }
        node.atime_ms = now_ms();
        if node.children.order.len() > max_entries {
            return Err(FsError::new(ErrorCode::Eoverflow)
                .with_syscall("scandir")
                .with_path(normalize_path(path))
                .with_message("directory exceeds the configured entry limit"));
        }
        // Borrow the directory immutably for the rest of this lookup so
        // constructing each entry can also borrow the child's file type.
        let children = &state
            .nodes
            .get(&node_id)
            .ok_or_else(|| FsError::new(ErrorCode::Estale))?
            .children;
        let parent_path = normalize_path(path);
        let describe = |name: &String| {
            let child = children.get(name)?;
            state.nodes.get(child).map(|node| DirEntry {
                name: name.clone(),
                parent_path: parent_path.clone(),
                file_type: node.file_type(),
            })
        };
        if let Some(page) = page {
            let (names, more) = page.select(&children.order, |name| name.as_str());
            Ok((names.into_iter().filter_map(describe).collect(), more))
        } else {
            Ok((children.order.iter().filter_map(describe).collect(), false))
        }
    }
}
