//! Shared persistence adapter used by the SQLite, R2, and PGlite crates.
//!
//! The core crate remains backend-free. Each integration supplies a small
//! `StateStore` implementation, while this crate keeps the filesystem model
//! and all driver operations identical across those stores.

use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};

use async_trait::async_trait;
use mount_rs_core::turn_gate::{OwnedTurnLockGuard, TurnLock};
use mount_rs_core::{
    Capabilities, DirEntry, DirectoryPage, FileHandle, FsDriver, MkdirOptions, OpenFlags, Result,
    Stats, StatsFs,
};
pub use mount_rs_core::{LoadedSnapshot, StateStore, snapshot_conflict};
use mount_rs_memfs::MemoryFs;

/// A runtime-neutral FIFO async mutex used to serialize snapshot creation and
/// backend writes. A canceled waiter releases its queued turn to the next one.
///
/// `PersistedFs` clones share the same `MemoryFs`. If a backend write is
/// delayed, taking a snapshot before the write has completed lets a newer
/// operation put its snapshot first and then lets the older write overwrite
/// it. Holding this gate across both serialization and `StateStore::save`
/// preserves operation order without requiring every integration to depend on
/// a particular async runtime.
struct SaveGate {
    /// What the last save left behind, which only a save reads or replaces.
    lock: Arc<TurnLock<SaveState>>,
    /// Announced only after the caller's in-memory operation has finished.
    requests: AtomicU64,
    /// Number of requests that precede a confirmed durable snapshot.
    covered: AtomicU64,
    /// Highest request number that failed or stopped waiting. A waiter
    /// can be dropped after its changes have already been saved.
    interrupted: AtomicU64,
    overflow: AtomicU8,
}

/// At counter saturation each caller saves separately. A new cancellation
/// during a recovery must outlive the save already in flight.
const CLEAN: u8 = 0;
const DIRTY: u8 = 1;
const RETRYING: u8 = 2;

struct PendingSave<'a> {
    gate: &'a SaveGate,
    index: Option<u64>,
}

impl Drop for PendingSave<'_> {
    fn drop(&mut self) {
        match self.index {
            None => {}
            Some(u64::MAX) => self.gate.overflow.store(DIRTY, Ordering::Release),
            Some(index) => {
                self.gate
                    .interrupted
                    .fetch_max(index + 1, Ordering::Release);
            }
        }
    }
}

struct SaveState {
    /// The version of the last snapshot known to be saved.
    version: String,
    /// The digests of snapshots whose saves did not report back: the caller
    /// stopped waiting, or the store returned an error. The store may hold
    /// one of them, now or later, so each save finds out before it writes.
    /// They are forgotten once a save is confirmed, because every one of them
    /// was conditional on the version that save replaced.
    unconfirmed: Vec<u64>,
}

/// More unconfirmed saves than this and the oldest is forgotten.
const UNCONFIRMED_LIMIT: usize = 16;

type SaveGateGuard = OwnedTurnLockGuard<SaveState>;

fn digest(snapshot: &[u8]) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    snapshot.hash(&mut hasher);
    hasher.finish()
}

impl SaveGate {
    fn new(version: String) -> Self {
        Self {
            lock: Arc::new(TurnLock::new(SaveState {
                version,
                unconfirmed: Vec::new(),
            })),
            requests: AtomicU64::new(0),
            covered: AtomicU64::new(0),
            interrupted: AtomicU64::new(0),
            overflow: AtomicU8::new(CLEAN),
        }
    }

    async fn lock(&self) -> SaveGateGuard {
        Arc::clone(&self.lock).lock_owned().await
    }
}

/// A filesystem whose behavior is supplied by the core memfs and whose state
/// is saved by an integration-specific store after each mutation.
pub struct PersistedFs<S: StateStore> {
    core: MemoryFs,
    store: Arc<S>,
    save_gate: Arc<SaveGate>,
}

impl<S: StateStore> Clone for PersistedFs<S> {
    fn clone(&self) -> Self {
        Self {
            core: self.core.clone(),
            store: Arc::clone(&self.store),
            save_gate: Arc::clone(&self.save_gate),
        }
    }
}

impl<S: StateStore> PersistedFs<S> {
    pub async fn open(store: S) -> Result<Self> {
        let store = Arc::new(store);
        let loaded = store.load_versioned().await?;
        let has_snapshot = loaded.snapshot.is_some();
        let core = match loaded.snapshot.as_deref() {
            Some(snapshot) => MemoryFs::from_snapshot(snapshot)?,
            None => MemoryFs::empty(),
        };
        let filesystem = Self {
            core,
            store,
            save_gate: Arc::new(SaveGate::new(loaded.version)),
        };
        if !has_snapshot {
            filesystem.persist().await?;
        }
        Ok(filesystem)
    }

    pub fn core(&self) -> &MemoryFs {
        &self.core
    }

    /// Save the current state, and remember whether the store took it:
    /// [`FsDriver::health`] reports a failed or abandoned save until a
    /// confirmed snapshot covers it, even if the caller cancelled in line.
    pub async fn persist(&self) -> Result<()> {
        // Overlapping callers may share a save, but only if it takes its
        // snapshot after their mutations. Never wrap and accidentally
        // match an old request. At saturation each caller saves separately.
        let gate = &self.save_gate;
        let index = gate
            .requests
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_add(1))
            .unwrap_or(u64::MAX);
        let pending = PendingSave {
            gate,
            index: Some(index),
        };
        let mut state = gate.lock().await;
        // Finish recording this request before releasing the save turn.
        let mut pending = pending;
        if index < gate.covered.load(Ordering::Acquire) {
            pending.index = None;
            return Ok(());
        }
        let through = gate.requests.load(Ordering::Acquire);
        if through == u64::MAX {
            let _ = gate.overflow.compare_exchange(
                DIRTY,
                RETRYING,
                Ordering::AcqRel,
                Ordering::Acquire,
            );
        }
        self.save(&mut state).await?;
        gate.covered.store(through, Ordering::Release);
        if through == u64::MAX {
            let _ = gate.overflow.compare_exchange(
                RETRYING,
                CLEAN,
                Ordering::AcqRel,
                Ordering::Acquire,
            );
        }
        pending.index = None;
        Ok(())
    }

    async fn save(&self, state: &mut SaveState) -> Result<()> {
        if !state.unconfirmed.is_empty() {
            // A store that runs the write on its own thread or over a network
            // finishes it even when the caller has stopped waiting. Without
            // this, the version here would stay one behind and every later
            // save would be refused as a conflict.
            let stored = self.store.load_versioned().await?;
            if stored.version != state.version {
                match stored.snapshot.as_deref() {
                    Some(snapshot) if state.unconfirmed.contains(&digest(snapshot)) => {
                        state.version = stored.version;
                        state.unconfirmed.clear();
                    }
                    // Someone else's snapshot: a real conflict.
                    _ => return Err(snapshot_conflict("persisted")),
                }
            }
            // An unchanged version does not mean the write was lost: a
            // request already on its way can still land after this answer,
            // so its digest is kept until a save is confirmed.
        }
        let snapshot = self.core.snapshot_bytes()?;
        if state.unconfirmed.len() == UNCONFIRMED_LIMIT {
            state.unconfirmed.remove(0);
        }
        state.unconfirmed.push(digest(&snapshot));
        let next_version = self.store.save_versioned(snapshot, &state.version).await?;
        state.version = next_version;
        state.unconfirmed.clear();
        Ok(())
    }

    async fn finish_open(
        &self,
        inner: Arc<dyn FileHandle>,
        flags: OpenFlags,
    ) -> Result<Arc<dyn FileHandle>>
    where
        S: 'static,
    {
        if flags.create || flags.truncate {
            self.persist().await?;
        }
        Ok(Arc::new(PersistedHandle {
            inner,
            filesystem: self.clone(),
            save_on_close: true,
        }))
    }
}

struct PersistedHandle<S: StateStore> {
    inner: Arc<dyn FileHandle>,
    filesystem: PersistedFs<S>,
    // An internal reference obtained before rename cannot write data.
    // Dropping it must not turn each replacement into two snapshot saves.
    save_on_close: bool,
}

#[async_trait]
impl<S: StateStore + 'static> FileHandle for PersistedHandle<S> {
    fn write_requires_completion(&self) -> bool {
        true
    }

    fn fd(&self) -> Option<u64> {
        self.inner.fd()
    }

    fn try_live_stat(&self, path: &str) -> Option<Stats> {
        self.inner.try_live_stat(path)
    }

    fn try_visit_read_at(
        &self,
        path: &str,
        position: u64,
        limit: usize,
        receive: &mut dyn FnMut(&[u8], &Stats),
    ) {
        self.inner.try_visit_read_at(path, position, limit, receive)
    }

    fn try_read_into_at_with_stat(
        &self,
        path: &str,
        position: u64,
        output: &mut [u8],
    ) -> Option<(usize, Stats)> {
        self.inner
            .try_read_into_at_with_stat(path, position, output)
    }

    fn try_read_range_at_with_stat(
        &self,
        path: &str,
        position: u64,
        limit: usize,
    ) -> Option<(mount_rs_core::ReadRange, Stats)> {
        self.inner
            .try_read_range_at_with_stat(path, position, limit)
    }

    async fn read(&self, buffer: &mut [u8], position: Option<u64>) -> Result<usize> {
        self.inner.read(buffer, position).await
    }

    async fn write(&self, buffer: &[u8], position: Option<u64>) -> Result<usize> {
        let count = self.inner.write(buffer, position).await?;
        self.filesystem.persist().await?;
        Ok(count)
    }

    async fn stat(&self) -> Result<Stats> {
        self.inner.stat().await
    }

    async fn pin_read_version(&self) -> Result<Option<Stats>> {
        self.inner.pin_read_version().await
    }

    async fn content_tag(&self) -> Result<Option<String>> {
        self.inner.content_tag().await
    }

    async fn truncate(&self, length: u64) -> Result<()> {
        self.inner.truncate(length).await?;
        self.filesystem.persist().await
    }

    async fn sync(&self) -> Result<()> {
        self.inner.sync().await?;
        self.filesystem.persist().await
    }

    async fn datasync(&self) -> Result<()> {
        self.inner.datasync().await?;
        self.filesystem.persist().await
    }

    async fn close(&self) -> Result<()> {
        self.inner.close().await?;
        if self.save_on_close {
            self.filesystem.persist().await?;
        }
        Ok(())
    }
}

#[async_trait]
impl<S: StateStore + 'static> FsDriver for PersistedFs<S> {
    fn supports_live_handle_attributes(&self) -> bool {
        // Reads and lstat share this core for the lifetime of the filesystem.
        // Only the core can attest that a name still refers to the open inode.
        self.core.supports_live_handle_attributes()
    }

    fn supports_detached_handle_attributes(&self) -> bool {
        self.core.supports_detached_handle_attributes()
    }

    fn capabilities(&self) -> Capabilities {
        let mut capabilities = self.core.capabilities();
        // Every mutating handle operation awaits the corresponding snapshot
        // save before resolving. The persistence adapter therefore satisfies
        // the upstream durable-write claim even if the in-memory core keeps
        // that claim conservative for standalone use.
        capabilities.durable_writes = true;
        capabilities
    }

    /// Readiness can recover only after a confirmed save covers the
    /// interrupted request. A healthy save in progress stays healthy.
    fn health(&self) -> Result<()> {
        let gate = &self.save_gate;
        if gate.interrupted.load(Ordering::Acquire) > gate.covered.load(Ordering::Acquire)
            || gate.overflow.load(Ordering::Acquire) != CLEAN
        {
            return Err(mount_rs_core::FsError::new(mount_rs_core::ErrorCode::Eio)
                .with_message("a save to storage failed or was interrupted"));
        }
        Ok(())
    }

    async fn syncfs(&self) -> Result<()> {
        self.persist().await
    }

    async fn stat(&self, path: &str) -> Result<Stats> {
        self.core.stat(path).await
    }
    async fn stat_with_content_tag(&self, path: &str) -> Result<(Stats, Option<String>)> {
        self.core.stat_with_content_tag(path).await
    }
    async fn content_tag(&self, path: &str) -> Result<Option<String>> {
        self.core.content_tag(path).await
    }
    async fn lstat(&self, path: &str) -> Result<Stats> {
        self.core.lstat(path).await
    }
    async fn readdir(&self, path: &str) -> Result<Vec<DirEntry>> {
        self.core.readdir(path).await
    }
    async fn readdir_bounded(&self, path: &str, max_entries: usize) -> Result<Vec<DirEntry>> {
        self.core.readdir_bounded(path, max_entries).await
    }
    async fn readdir_page_bounded(
        &self,
        path: &str,
        max_entries: usize,
        page: DirectoryPage<'_>,
    ) -> Result<(Vec<DirEntry>, bool)> {
        self.core
            .readdir_page_bounded(path, max_entries, page)
            .await
    }
    async fn statfs(&self, path: &str) -> Result<StatsFs> {
        self.core.statfs(path).await
    }

    async fn open_lookup_read(
        &self,
        path: &str,
        expected: mount_rs_core::PathIdentity,
    ) -> Result<Option<Arc<dyn FileHandle>>> {
        let handle = self.core.open_lookup_read(path, expected).await?;
        Ok(handle.map(|inner| {
            Arc::new(PersistedHandle {
                inner,
                filesystem: self.clone(),
                save_on_close: false,
            }) as Arc<dyn FileHandle>
        }))
    }

    async fn open(&self, path: &str, flags: &str, mode: u32) -> Result<Arc<dyn FileHandle>> {
        let parsed = OpenFlags::parse(flags, path)?;
        let handle = self.core.open(path, flags, mode).await?;
        self.finish_open(handle, parsed).await
    }

    async fn try_open_with_create_owner(
        &self,
        path: &str,
        flags: OpenFlags,
        mode: u32,
        uid: u32,
        gid: u32,
    ) -> Result<Option<Arc<dyn FileHandle>>> {
        let Some(handle) = self
            .core
            .try_open_with_create_owner(path, flags, mode, uid, gid)
            .await?
        else {
            return Ok(None);
        };
        self.finish_open(handle, flags).await.map(Some)
    }

    async fn open_flags(
        &self,
        path: &str,
        flags: mount_rs_core::OpenFlags,
        mode: u32,
    ) -> Result<Arc<dyn FileHandle>> {
        let handle = self.core.open_flags(path, flags, mode).await?;
        self.finish_open(handle, flags).await
    }

    /// The core replaces the file in one step and each saved snapshot is a
    /// whole filesystem state, so neither a reader nor a crash sees a prefix.
    fn write_file_is_atomic(&self) -> bool {
        self.core.write_file_is_atomic()
    }

    async fn write_file(&self, path: &str, data: &[u8]) -> Result<()> {
        self.core.write_file(path, data).await?;
        self.persist().await
    }

    async fn write_file_owned(&self, path: &str, data: Vec<u8>) -> Result<()> {
        self.core.write_file_owned(path, data).await?;
        self.persist().await
    }

    async fn mkdir(&self, path: &str, options: MkdirOptions) -> Result<Option<String>> {
        let first_created = self.core.mkdir(path, options).await?;
        self.persist().await?;
        Ok(first_created)
    }
    async fn rmdir(&self, path: &str) -> Result<()> {
        self.core.rmdir(path).await?;
        self.persist().await
    }
    async fn unlink(&self, path: &str) -> Result<()> {
        self.core.unlink(path).await?;
        self.persist().await
    }
    async fn rename(&self, old_path: &str, new_path: &str) -> Result<()> {
        self.core.rename(old_path, new_path).await?;
        self.persist().await
    }
    async fn link(&self, old_path: &str, new_path: &str) -> Result<()> {
        self.core.link(old_path, new_path).await?;
        self.persist().await
    }
    async fn symlink(&self, target: &str, path: &str) -> Result<()> {
        self.core.symlink(target, path).await?;
        self.persist().await
    }
    async fn readlink(&self, path: &str) -> Result<String> {
        self.core.readlink(path).await
    }
    async fn chmod(&self, path: &str, mode: u32) -> Result<()> {
        self.core.chmod(path, mode).await?;
        self.persist().await
    }
    async fn chown(&self, path: &str, uid: u32, gid: u32) -> Result<()> {
        self.core.chown(path, uid, gid).await?;
        self.persist().await
    }
    async fn lchown(&self, path: &str, uid: u32, gid: u32) -> Result<()> {
        self.core.lchown(path, uid, gid).await?;
        self.persist().await
    }
    async fn truncate(&self, path: &str, length: u64) -> Result<()> {
        self.core.truncate(path, length).await?;
        self.persist().await
    }
    async fn utimes(&self, path: &str, atime_ms: i64, mtime_ms: i64) -> Result<()> {
        self.core.utimes(path, atime_ms, mtime_ms).await?;
        self.persist().await
    }
    async fn lutimes(&self, path: &str, atime_ms: i64, mtime_ms: i64) -> Result<()> {
        self.core.lutimes(path, atime_ms, mtime_ms).await?;
        self.persist().await
    }
    async fn mknod(&self, path: &str, mode: u32, dev: u64) -> Result<()> {
        self.core.mknod(path, mode, dev).await?;
        self.persist().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mount_rs_core::ErrorCode;
    use mount_rs_core::{FsDriver, OpenFlags};
    use mount_rs_memfs::MemoryFs;
    use std::collections::VecDeque;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::task::{Context, Poll, Wake, Waker};
    use std::thread;
    use std::time::Duration;

    fn block_on<F: Future>(future: F) -> F::Output {
        let waker = std::task::Waker::noop();
        let mut context = Context::from_waker(waker);
        let mut future = Box::pin(future);
        loop {
            match Future::poll(future.as_mut(), &mut context) {
                Poll::Ready(value) => return value,
                Poll::Pending => thread::yield_now(),
            }
        }
    }

    struct QueuedWake {
        task: usize,
        runnable: Arc<Mutex<VecDeque<usize>>>,
    }

    impl Wake for QueuedWake {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.runnable.lock().unwrap().push_back(self.task);
        }
    }

    fn acquire_uncontended_gate(
        gate: &SaveGate,
        runnable: &Arc<Mutex<VecDeque<usize>>>,
    ) -> SaveGateGuard {
        let waker = Waker::from(Arc::new(QueuedWake {
            task: usize::MAX,
            runnable: Arc::clone(runnable),
        }));
        let mut future = Box::pin(gate.lock());
        match future.as_mut().poll(&mut Context::from_waker(&waker)) {
            Poll::Ready(guard) => guard,
            Poll::Pending => panic!("an uncontended gate did not resolve on its first poll"),
        }
    }

    #[test]
    fn cancelled_save_gate_waiter_does_not_strand_a_live_waiter() {
        const LIVE: usize = 0;
        const CANCELLED: usize = 1;

        let gate = SaveGate::new(String::new());
        let runnable = Arc::new(Mutex::new(VecDeque::new()));
        let holder = acquire_uncontended_gate(&gate, &runnable);
        let live_waker = Waker::from(Arc::new(QueuedWake {
            task: LIVE,
            runnable: Arc::clone(&runnable),
        }));
        let cancelled_waker = Waker::from(Arc::new(QueuedWake {
            task: CANCELLED,
            runnable: Arc::clone(&runnable),
        }));
        let mut live = Box::pin(gate.lock());
        let mut cancelled = Box::pin(gate.lock());

        assert!(matches!(
            live.as_mut().poll(&mut Context::from_waker(&live_waker)),
            Poll::Pending
        ));
        assert!(matches!(
            cancelled
                .as_mut()
                .poll(&mut Context::from_waker(&cancelled_waker)),
            Poll::Pending
        ));
        drop(cancelled);
        drop(holder);

        // Drive only tasks the gate actually schedules. A cancelled task can
        // still have a queued wakeup, but it has no future left to poll.
        let mut live_acquired = false;
        loop {
            let task = { runnable.lock().unwrap().pop_front() };
            let Some(task) = task else { break };
            if task == LIVE {
                live_acquired = matches!(
                    live.as_mut().poll(&mut Context::from_waker(&live_waker)),
                    Poll::Ready(_)
                );
                break;
            }
            assert_eq!(task, CANCELLED);
        }
        assert!(live_acquired, "the live waiter was never scheduled");
    }

    #[test]
    fn repeated_save_gate_unlocks_wake_distinct_waiters() {
        const FIRST: usize = 0;
        const SECOND: usize = 1;
        const NEWCOMER: usize = 2;

        let gate = SaveGate::new(String::new());
        let runnable = Arc::new(Mutex::new(VecDeque::new()));
        let holder = acquire_uncontended_gate(&gate, &runnable);
        let first_waker = Waker::from(Arc::new(QueuedWake {
            task: FIRST,
            runnable: Arc::clone(&runnable),
        }));
        let second_waker = Waker::from(Arc::new(QueuedWake {
            task: SECOND,
            runnable: Arc::clone(&runnable),
        }));
        let newcomer_waker = Waker::from(Arc::new(QueuedWake {
            task: NEWCOMER,
            runnable: Arc::clone(&runnable),
        }));
        let mut first = Box::pin(gate.lock());
        let mut second = Box::pin(gate.lock());
        assert!(matches!(
            first.as_mut().poll(&mut Context::from_waker(&first_waker)),
            Poll::Pending
        ));
        assert!(matches!(
            second
                .as_mut()
                .poll(&mut Context::from_waker(&second_waker)),
            Poll::Pending
        ));

        drop(holder);
        // A later caller joins behind the queued waiters, and each completed
        // handoff schedules the next distinct waiter.
        let mut newcomer = Box::pin(gate.lock());
        assert!(matches!(
            newcomer
                .as_mut()
                .poll(&mut Context::from_waker(&newcomer_waker)),
            Poll::Pending
        ));
        assert_eq!(runnable.lock().unwrap().pop_front(), Some(FIRST));
        let first_guard = match first.as_mut().poll(&mut Context::from_waker(&first_waker)) {
            Poll::Ready(guard) => guard,
            Poll::Pending => panic!("the first waiter stayed asleep"),
        };
        drop(first_guard);
        assert_eq!(runnable.lock().unwrap().pop_front(), Some(SECOND));
        let second_guard = match second
            .as_mut()
            .poll(&mut Context::from_waker(&second_waker))
        {
            Poll::Ready(guard) => guard,
            Poll::Pending => panic!("the second waiter stayed asleep"),
        };
        drop(second_guard);
        assert_eq!(runnable.lock().unwrap().pop_front(), Some(NEWCOMER));
        assert!(matches!(
            newcomer
                .as_mut()
                .poll(&mut Context::from_waker(&newcomer_waker)),
            Poll::Ready(_)
        ));
    }

    #[test]
    fn bounded_save_gate_cancellation_schedules_wake_both_live_waiters() {
        const ORDERS: [[usize; 3]; 6] = [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ];

        // Explore all three-waiter registration orders and every cancellation
        // position, before or after the holder unlocks. Re-poll the first
        // waiter with a replacement waker in each schedule.
        for order in ORDERS {
            for cancelled in 0..3 {
                for cancel_after_unlock in [false, true] {
                    let gate = SaveGate::new(String::new());
                    let runnable = Arc::new(Mutex::new(VecDeque::new()));
                    let holder = acquire_uncontended_gate(&gate, &runnable);
                    let mut wakers: [Waker; 3] = std::array::from_fn(|task| {
                        Waker::from(Arc::new(QueuedWake {
                            task,
                            runnable: Arc::clone(&runnable),
                        }))
                    });
                    let mut waiters: [_; 3] = std::array::from_fn(|_| Some(Box::pin(gate.lock())));

                    for task in order {
                        assert!(matches!(
                            waiters[task]
                                .as_mut()
                                .unwrap()
                                .as_mut()
                                .poll(&mut Context::from_waker(&wakers[task])),
                            Poll::Pending
                        ));
                    }
                    let repolled = order[0];
                    wakers[repolled] = Waker::from(Arc::new(QueuedWake {
                        task: repolled,
                        runnable: Arc::clone(&runnable),
                    }));
                    assert!(matches!(
                        waiters[repolled]
                            .as_mut()
                            .unwrap()
                            .as_mut()
                            .poll(&mut Context::from_waker(&wakers[repolled])),
                        Poll::Pending
                    ));

                    if !cancel_after_unlock {
                        waiters[cancelled].take();
                    }
                    drop(holder);
                    if cancel_after_unlock {
                        waiters[cancelled].take();
                    }

                    let mut completed = [false; 3];
                    // The queue is driven only by real gate wakeups. This
                    // budget exceeds the two live acquisitions plus any
                    // stale wakeup queued before a cancellation.
                    for _ in 0..8 {
                        let task = { runnable.lock().unwrap().pop_front() };
                        let Some(task) = task else { break };
                        if task == cancelled || completed[task] {
                            continue;
                        }
                        if let Poll::Ready(guard) = waiters[task]
                            .as_mut()
                            .unwrap()
                            .as_mut()
                            .poll(&mut Context::from_waker(&wakers[task]))
                        {
                            completed[task] = true;
                            waiters[task].take();
                            drop(guard);
                        }
                    }
                    for (task, done) in completed.iter().enumerate() {
                        if task != cancelled {
                            assert!(
                                *done,
                                "schedule {order:?}, cancel {cancelled}, after unlock {cancel_after_unlock} stranded waiter {task}"
                            );
                        }
                    }
                }
            }
        }
    }

    #[derive(Default)]
    struct CountingWake(AtomicUsize);

    impl Wake for CountingWake {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn poll_gate<F: Future<Output = SaveGateGuard>>(
        future: Pin<&mut F>,
        counter: &Arc<CountingWake>,
    ) -> Poll<SaveGateGuard> {
        let waker = Waker::from(Arc::clone(counter));
        future.poll(&mut Context::from_waker(&waker))
    }

    fn expect_gate_ready(poll: Poll<SaveGateGuard>, message: &str) -> SaveGateGuard {
        match poll {
            Poll::Ready(guard) => guard,
            Poll::Pending => panic!("{message}"),
        }
    }

    #[test]
    fn save_gate_serves_queued_waiters_in_arrival_order() {
        let gate = SaveGate::new(String::new());
        let owner = block_on(gate.lock());
        let first_wake = Arc::new(CountingWake::default());
        let second_wake = Arc::new(CountingWake::default());
        let mut first = Box::pin(gate.lock());
        let mut second = Box::pin(gate.lock());
        assert!(poll_gate(first.as_mut(), &first_wake).is_pending());
        assert!(poll_gate(second.as_mut(), &second_wake).is_pending());

        drop(owner);
        assert_eq!(first_wake.0.load(Ordering::SeqCst), 1);
        assert_eq!(second_wake.0.load(Ordering::SeqCst), 0);
        let first_guard = expect_gate_ready(
            poll_gate(first.as_mut(), &first_wake),
            "first queued waiter must acquire after release",
        );
        drop(first_guard);
        assert_eq!(second_wake.0.load(Ordering::SeqCst), 1);
        let second_guard = expect_gate_ready(
            poll_gate(second.as_mut(), &second_wake),
            "second queued waiter must acquire after first release",
        );
        drop(second_guard);
    }

    #[test]
    fn save_gate_cancellation_wakes_the_next_live_waiter() {
        let gate = SaveGate::new(String::new());
        let owner = block_on(gate.lock());
        let live_wake = Arc::new(CountingWake::default());
        let canceled_wake = Arc::new(CountingWake::default());
        let mut live = Box::pin(gate.lock());
        let mut canceled = Box::pin(gate.lock());
        assert!(poll_gate(live.as_mut(), &live_wake).is_pending());
        assert!(poll_gate(canceled.as_mut(), &canceled_wake).is_pending());

        drop(canceled);
        drop(owner);
        assert_eq!(live_wake.0.load(Ordering::SeqCst), 1);
        let live_guard = expect_gate_ready(
            poll_gate(live.as_mut(), &live_wake),
            "canceled waiter must not strand a live waiter",
        );
        drop(live_guard);
    }

    #[test]
    fn save_gate_front_cancellation_while_held_wakes_the_next_waiter_on_release() {
        let gate = SaveGate::new(String::new());
        let owner = block_on(gate.lock());
        let first_wake = Arc::new(CountingWake::default());
        let second_wake = Arc::new(CountingWake::default());
        let mut first = Box::pin(gate.lock());
        let mut second = Box::pin(gate.lock());
        assert!(poll_gate(first.as_mut(), &first_wake).is_pending());
        assert!(poll_gate(second.as_mut(), &second_wake).is_pending());

        drop(first);
        assert_eq!(second_wake.0.load(Ordering::SeqCst), 0);
        drop(owner);
        assert_eq!(first_wake.0.load(Ordering::SeqCst), 0);
        assert_eq!(second_wake.0.load(Ordering::SeqCst), 1);
        drop(expect_gate_ready(
            poll_gate(second.as_mut(), &second_wake),
            "next waiter must acquire after the canceled front waiter",
        ));
    }

    #[test]
    fn save_gate_canceled_handoff_passes_to_the_next_waiter() {
        let gate = SaveGate::new(String::new());
        let owner = block_on(gate.lock());
        let first_wake = Arc::new(CountingWake::default());
        let second_wake = Arc::new(CountingWake::default());
        let mut first = Box::pin(gate.lock());
        let mut second = Box::pin(gate.lock());
        assert!(poll_gate(first.as_mut(), &first_wake).is_pending());
        assert!(poll_gate(second.as_mut(), &second_wake).is_pending());

        drop(owner);
        assert_eq!(first_wake.0.load(Ordering::SeqCst), 1);
        drop(first);
        assert_eq!(second_wake.0.load(Ordering::SeqCst), 1);
        drop(expect_gate_ready(
            poll_gate(second.as_mut(), &second_wake),
            "canceled handoff must pass to the next queued waiter",
        ));
    }

    #[test]
    fn save_gate_late_arrival_cannot_pass_a_woken_waiter() {
        let gate = SaveGate::new(String::new());
        let owner = block_on(gate.lock());
        let queued_wake = Arc::new(CountingWake::default());
        let late_wake = Arc::new(CountingWake::default());
        let mut queued = Box::pin(gate.lock());
        assert!(poll_gate(queued.as_mut(), &queued_wake).is_pending());
        drop(owner);

        let mut late = Box::pin(gate.lock());
        assert!(
            poll_gate(late.as_mut(), &late_wake).is_pending(),
            "a late waiter must not pass an already queued waiter"
        );
        let queued_guard = expect_gate_ready(
            poll_gate(queued.as_mut(), &queued_wake),
            "queued waiter must own the handoff",
        );
        drop(queued_guard);
        assert_eq!(late_wake.0.load(Ordering::SeqCst), 1);
        drop(expect_gate_ready(
            poll_gate(late.as_mut(), &late_wake),
            "late waiter must acquire after queued release",
        ));
    }

    #[test]
    fn save_gate_repoll_replaces_the_waiters_waker() {
        let gate = SaveGate::new(String::new());
        let owner = block_on(gate.lock());
        let old_wake = Arc::new(CountingWake::default());
        let current_wake = Arc::new(CountingWake::default());
        let mut waiter = Box::pin(gate.lock());
        assert!(poll_gate(waiter.as_mut(), &old_wake).is_pending());
        assert!(poll_gate(waiter.as_mut(), &current_wake).is_pending());

        drop(owner);
        assert_eq!(old_wake.0.load(Ordering::SeqCst), 0);
        assert_eq!(current_wake.0.load(Ordering::SeqCst), 1);
        drop(expect_gate_ready(
            poll_gate(waiter.as_mut(), &current_wake),
            "repolled waiter must acquire on its current waker",
        ));
        assert_eq!(old_wake.0.load(Ordering::SeqCst), 0);
    }

    #[derive(Clone)]
    struct TestStore {
        snapshot: Arc<Mutex<Option<Vec<u8>>>>,
        fail_next: Arc<AtomicBool>,
        save_calls: Arc<AtomicUsize>,
        delay: Arc<(Mutex<DelayState>, std::sync::Condvar)>,
    }

    struct DelayState {
        next: bool,
        started: bool,
        released: bool,
    }

    impl TestStore {
        fn new() -> Self {
            Self {
                snapshot: Arc::new(Mutex::new(None)),
                fail_next: Arc::new(AtomicBool::new(false)),
                save_calls: Arc::new(AtomicUsize::new(0)),
                delay: Arc::new((
                    Mutex::new(DelayState {
                        next: false,
                        started: false,
                        released: false,
                    }),
                    std::sync::Condvar::new(),
                )),
            }
        }

        fn fail_next_save(&self) {
            self.fail_next.store(true, Ordering::SeqCst);
        }

        fn save_calls(&self) -> usize {
            self.save_calls.load(Ordering::SeqCst)
        }

        fn delay_next_save(&self) {
            let (state, _) = &*self.delay;
            let mut state = state.lock().unwrap();
            state.next = true;
            state.started = false;
            state.released = false;
        }

        fn wait_for_delayed_save(&self) {
            let (state, condition) = &*self.delay;
            let mut state = state.lock().unwrap();
            while !state.started {
                state = condition.wait(state).unwrap();
            }
        }

        fn release_delayed_save(&self) {
            let (state, condition) = &*self.delay;
            let mut state = state.lock().unwrap();
            state.released = true;
            condition.notify_all();
        }

        fn snapshot(&self) -> Vec<u8> {
            self.snapshot.lock().unwrap().clone().unwrap()
        }
    }

    #[async_trait]
    impl StateStore for TestStore {
        async fn load(&self) -> Result<Option<Vec<u8>>> {
            Ok(self.snapshot.lock().unwrap().clone())
        }

        async fn save(&self, snapshot: Vec<u8>) -> Result<()> {
            self.save_calls.fetch_add(1, Ordering::SeqCst);
            let should_delay = {
                let (state, condition) = &*self.delay;
                let mut state = state.lock().unwrap();
                if !state.next {
                    false
                } else {
                    state.next = false;
                    state.started = true;
                    condition.notify_all();
                    while !state.released {
                        state = condition.wait(state).unwrap();
                    }
                    true
                }
            };
            let _ = should_delay;
            if self.fail_next.swap(false, Ordering::SeqCst) {
                return Err(mount_rs_core::FsError::backend("injected save failure"));
            }
            *self.snapshot.lock().unwrap() = Some(snapshot);
            Ok(())
        }
    }

    fn read_file(fs: &MemoryFs, path: &str) -> Vec<u8> {
        let handle = block_on(fs.open(path, "r", 0)).unwrap();
        let mut bytes = Vec::new();
        let mut position = 0;
        loop {
            let mut buffer = [0_u8; 64];
            let count = block_on(handle.read(&mut buffer, Some(position))).unwrap();
            if count == 0 {
                break;
            }
            bytes.extend_from_slice(&buffer[..count]);
            position += count as u64;
        }
        bytes
    }

    #[test]
    fn owned_write_keeps_exact_upload_and_saves_once() {
        block_on(async {
            let store = TestStore::new();
            let fs = PersistedFs::open(store.clone()).await.unwrap();
            let before = store.save_calls();
            let bytes = vec![42; 4096];
            let address = bytes.as_ptr();
            fs.write_file_owned("/file", bytes).await.unwrap();
            assert_eq!(store.save_calls(), before + 1);

            // Inspect the core allocation independently of the adapter's read path.
            let file = fs.core().open("/file", "r", 0).await.unwrap();
            fs.core().lstat("/file").await.unwrap();
            let (range, _) = file.try_read_range_at_with_stat("/file", 0, 4096).unwrap();
            assert_eq!(range.as_ptr(), address);
            assert_eq!(range.as_ref(), &[42; 4096]);
            file.close().await.unwrap();
            let saved = MemoryFs::from_snapshot(&store.snapshot()).unwrap();
            assert_eq!(read_file(&saved, "/file"), &[42; 4096]);
        });
    }

    #[test]
    fn owned_write_preserves_core_and_save_failures() {
        block_on(async {
            let store = TestStore::new();
            let fs = PersistedFs::open(store.clone()).await.unwrap();
            fs.write_file("/file", b"old").await.unwrap();
            let before = store.save_calls();
            let snapshot = store.snapshot();
            assert!(fs.write_file_owned("/missing/file", vec![1]).await.is_err());
            assert_eq!(store.save_calls(), before);

            store.fail_next_save();
            let error = fs
                .write_file_owned("/file", b"new".to_vec())
                .await
                .unwrap_err();
            assert_eq!(error.code, ErrorCode::Eio);
            assert_eq!(store.save_calls(), before + 1);
            assert_eq!(store.snapshot(), snapshot);
            assert!(fs.health().is_err());

            fs.syncfs().await.unwrap();
            assert!(fs.health().is_ok());
            assert_eq!(store.save_calls(), before + 2);
            let saved = MemoryFs::from_snapshot(&store.snapshot()).unwrap();
            assert_eq!(read_file(&saved, "/file"), b"new");
        });
    }

    #[test]
    fn failed_save_is_reported_and_can_be_retried() {
        let store = TestStore::new();
        let fs = block_on(PersistedFs::open(store.clone())).unwrap();
        let handle = block_on(fs.open("/file", "w", 0o666)).unwrap();
        block_on(handle.write(b"old", Some(0))).unwrap();

        store.fail_next_save();
        assert!(block_on(handle.write(b"new", Some(0))).is_err());
        let before_retry = MemoryFs::from_snapshot(&store.snapshot()).unwrap();
        assert_eq!(read_file(&before_retry, "/file"), b"old");

        block_on(handle.sync()).unwrap();
        let after_retry = MemoryFs::from_snapshot(&store.snapshot()).unwrap();
        assert_eq!(read_file(&after_retry, "/file"), b"new");
    }

    #[test]
    fn syncfs_is_a_durable_barrier_and_propagates_store_failure() {
        let store = TestStore::new();
        let fs = block_on(PersistedFs::open(store.clone())).unwrap();
        let before = store.save_calls();

        store.fail_next_save();
        let error = block_on(fs.syncfs()).unwrap_err();
        assert_eq!(error.code, ErrorCode::Eio);
        assert_eq!(store.save_calls(), before + 1);

        block_on(fs.syncfs()).unwrap();
        assert_eq!(store.save_calls(), before + 2);
    }

    #[test]
    fn health_follows_the_outcome_of_the_last_save() {
        let store = TestStore::new();
        let fs = block_on(PersistedFs::open(store.clone())).unwrap();
        let view = fs.clone();
        assert!(fs.health().is_ok());

        store.fail_next_save();
        block_on(fs.mkdir("/a", MkdirOptions::default())).unwrap_err();
        assert_eq!(fs.health().unwrap_err().code, ErrorCode::Eio);
        // Every view of the filesystem reports it, and reading does not
        // clear it.
        assert!(view.health().is_err());
        block_on(fs.stat("/")).unwrap();
        assert!(fs.health().is_err());

        block_on(fs.syncfs()).unwrap();
        assert!(fs.health().is_ok());
        assert!(view.health().is_ok());
    }

    #[test]
    fn serialized_saves_cannot_restore_an_older_snapshot() {
        let store = TestStore::new();
        let fs = Arc::new(block_on(PersistedFs::open(store.clone())).unwrap());
        let handle = block_on(fs.open("/file", "w", 0o666)).unwrap();
        block_on(handle.write(b"base", Some(0))).unwrap();
        let handle = block_on(fs.open("/file", "r+", 0)).unwrap();

        store.delay_next_save();
        let first = thread::spawn({
            let handle = Arc::clone(&handle);
            move || block_on(handle.write(b"old!", Some(0)))
        });
        store.wait_for_delayed_save();

        // Mutate the shared core while the first snapshot is still in flight,
        // then queue a newer save behind the gate.
        let direct = block_on(fs.core().open("/file", "r+", 0)).unwrap();
        block_on(direct.write(b"new!", Some(0))).unwrap();
        let second = thread::spawn({
            let fs = Arc::clone(&fs);
            move || block_on(fs.persist())
        });
        thread::sleep(Duration::from_millis(1));
        store.release_delayed_save();

        first.join().unwrap().unwrap();
        second.join().unwrap().unwrap();

        let restored = MemoryFs::from_snapshot(&store.snapshot()).unwrap();
        assert_eq!(read_file(&restored, "/file"), b"new!");
    }

    #[test]
    fn download_is_private_to_the_handle_and_new_bytes_reach_the_store() {
        let store = TestStore::new();
        let fs = block_on(PersistedFs::open(store.clone())).unwrap();
        block_on(fs.write_file("/file", b"original")).unwrap();
        let pinned = block_on(fs.open("/file", "r", 0)).unwrap();
        block_on(pinned.pin_read_version()).unwrap().unwrap();
        let original = block_on(fs.content_tag("/file")).unwrap().unwrap();
        block_on(fs.write_file("/file", b"new")).unwrap();
        let (_, current) = block_on(fs.stat_with_content_tag("/file")).unwrap();
        assert_ne!(current.as_ref(), Some(&original));
        assert_eq!(block_on(pinned.content_tag()).unwrap(), Some(original));
        let mut bytes = [0; 8];
        assert_eq!(block_on(pinned.read(&mut bytes, None)).unwrap(), 8);
        assert_eq!(&bytes, b"original");
        block_on(pinned.close()).unwrap();
        let restored = MemoryFs::from_snapshot(&store.snapshot()).unwrap();
        assert_eq!(read_file(&restored, "/file"), b"new");
        assert_eq!(block_on(restored.content_tag("/file")).unwrap(), current);
    }

    #[test]
    fn one_snapshot_persists_creation_with_ownership_and_open_errors_are_final() {
        block_on(async {
            let store = TestStore::new();
            let fs = PersistedFs::open(store.clone()).await.unwrap();
            let flags = OpenFlags::parse("wx+", "/new").unwrap();
            let before = store.save_calls();
            let handle = fs
                .try_open_with_create_owner("/new", flags, 0o600, 14, 15)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(store.save_calls(), before + 1);
            let restored = MemoryFs::from_snapshot(&store.snapshot()).unwrap();
            let stat = restored.stat("/new").await.unwrap();
            assert_eq!((stat.uid, stat.gid, stat.mode & 0o777), (14, 15, 0o600));
            let error = fs
                .try_open_with_create_owner("/new", flags, 0o666, 91, 92)
                .await
                .err()
                .unwrap();
            assert_eq!(error.code, ErrorCode::Eexist);
            assert_eq!(store.save_calls(), before + 1);
            handle.close().await.unwrap();
            assert_eq!(store.save_calls(), before + 2);
            store.fail_next_save();
            let error = fs
                .try_open_with_create_owner("/failure", flags, 0o600, 31, 32)
                .await
                .err()
                .unwrap();
            assert_eq!(error.code, ErrorCode::Eio);
            assert_eq!(store.save_calls(), before + 3);
            let restored = MemoryFs::from_snapshot(&store.snapshot()).unwrap();
            assert_eq!(
                restored.stat("/failure").await.unwrap_err().code,
                ErrorCode::Enoent
            );
            // As with ordinary open, the live mutation can be covered by
            // a later save. It must already carry the requested owner.
            assert_eq!(fs.health().unwrap_err().code, ErrorCode::Eio);
            fs.syncfs().await.unwrap();
            fs.health().unwrap();
            let restored = MemoryFs::from_snapshot(&store.snapshot()).unwrap();
            let stat = restored.stat("/failure").await.unwrap();
            assert_eq!((stat.uid, stat.gid), (31, 32));
        });
    }

    #[test]
    fn open_flags_forwards_decoded_flags_and_persists_creation() {
        let store = TestStore::new();
        let fs = block_on(PersistedFs::open(store.clone())).unwrap();
        assert!(fs.capabilities().durable_writes);
        let flags = OpenFlags {
            read: true,
            write: true,
            create: true,
            truncate: false,
            append: false,
            exclusive: false,
        };
        let handle = block_on(fs.open_flags("/decoded", flags, 0o640)).unwrap();
        block_on(handle.write(b"ok", Some(0))).unwrap();
        let restored = MemoryFs::from_snapshot(&store.snapshot()).unwrap();
        assert_eq!(read_file(&restored, "/decoded"), b"ok");
        assert_eq!(block_on(handle.stat()).unwrap().mode & 0o777, 0o640);
    }

    /// A store with real versions, like SQLite or R2. A save always lands;
    /// when `stall` is set the caller is never told so.
    #[derive(Default)]
    struct VersionedStore {
        saved: Mutex<(u64, Option<Vec<u8>>)>,
        stall: AtomicBool,
        /// When set, a save is held back instead of landing, as a request
        /// still on the network is, and lands when the next save arrives.
        delay: AtomicBool,
        delayed: Mutex<Option<(Vec<u8>, String)>>,
    }

    impl VersionedStore {
        fn land(&self, snapshot: Vec<u8>, expected: &str) -> Result<u64> {
            let mut saved = self.saved.lock().unwrap();
            if saved.0.to_string() != expected {
                return Err(snapshot_conflict("test"));
            }
            saved.0 += 1;
            saved.1 = Some(snapshot);
            Ok(saved.0)
        }
    }

    #[async_trait]
    impl StateStore for VersionedStore {
        async fn load(&self) -> Result<Option<Vec<u8>>> {
            Ok(self.saved.lock().unwrap().1.clone())
        }

        async fn load_versioned(&self) -> Result<LoadedSnapshot> {
            let saved = self.saved.lock().unwrap();
            Ok(LoadedSnapshot {
                snapshot: saved.1.clone(),
                version: saved.0.to_string(),
            })
        }

        async fn save(&self, _snapshot: Vec<u8>) -> Result<()> {
            unreachable!("the versioned path is the only one used")
        }

        async fn save_versioned(&self, snapshot: Vec<u8>, expected: &str) -> Result<String> {
            if let Some((late, expected)) = self.delayed.lock().unwrap().take() {
                let _ = self.land(late, &expected);
            }
            if self.delay.load(Ordering::SeqCst) {
                *self.delayed.lock().unwrap() = Some((snapshot, expected.to_owned()));
                return std::future::pending().await;
            }
            let next = self.land(snapshot, expected)?;
            if self.stall.load(Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
            Ok(next.to_string())
        }
    }

    /// Start a write and stop waiting for it once the store has committed.
    fn abandon_a_write(fs: &PersistedFs<VersionedStore>) {
        fs.store.stall.store(true, Ordering::SeqCst);
        {
            let mut abandoned = Box::pin(fs.write_file("/abandoned", b"two"));
            let mut context = Context::from_waker(Waker::noop());
            assert!(abandoned.as_mut().poll(&mut context).is_pending());
        }
        fs.store.stall.store(false, Ordering::SeqCst);
    }

    #[test]
    fn a_save_whose_caller_stopped_waiting_does_not_refuse_every_later_save() {
        let fs = block_on(PersistedFs::open(VersionedStore::default())).unwrap();
        block_on(fs.write_file("/kept", b"one")).unwrap();
        // The store commits this save, but the caller is cancelled before it
        // hears back, as a FUSE request is when the mount goes away.
        abandon_a_write(&fs);

        // The next save notices the store already holds what it tried to
        // write, adopts that version and carries on.
        assert_eq!(fs.health().unwrap_err().code, ErrorCode::Eio);
        block_on(fs.write_file("/later", b"three")).unwrap();
        fs.health().unwrap();
        block_on(fs.write_file("/later", b"four")).unwrap();
        let saved = fs.store.saved.lock().unwrap().clone();
        let reopened = block_on(PersistedFs::open(VersionedStore {
            saved: Mutex::new(saved),
            ..VersionedStore::default()
        }))
        .unwrap();
        assert_eq!(read_file(reopened.core(), "/abandoned"), b"two");
        assert_eq!(read_file(reopened.core(), "/later"), b"four");
    }

    #[test]
    fn an_abandoned_save_that_lands_late_is_still_recognised() {
        let fs = block_on(PersistedFs::open(VersionedStore::default())).unwrap();
        block_on(fs.write_file("/kept", b"one")).unwrap();
        // The request is still on its way when the caller stops waiting.
        fs.store.delay.store(true, Ordering::SeqCst);
        {
            let mut abandoned = Box::pin(fs.write_file("/abandoned", b"two"));
            let mut context = Context::from_waker(Waker::noop());
            assert!(abandoned.as_mut().poll(&mut context).is_pending());
        }
        fs.store.delay.store(false, Ordering::SeqCst);

        // The next save reads the store before the late request lands, so it
        // sees nothing new, and then loses to it.
        let error = block_on(fs.write_file("/later", b"three")).unwrap_err();
        assert_eq!(error.code, ErrorCode::Eagain);

        // The one after that finds the late snapshot, knows it as its own
        // and carries on, where it used to be refused for good.
        block_on(fs.write_file("/later", b"four")).unwrap();
        let saved = fs.store.saved.lock().unwrap().clone();
        let reopened = block_on(PersistedFs::open(VersionedStore {
            saved: Mutex::new(saved),
            ..VersionedStore::default()
        }))
        .unwrap();
        assert_eq!(read_file(reopened.core(), "/abandoned"), b"two");
        assert_eq!(read_file(reopened.core(), "/later"), b"four");
    }

    #[test]
    fn an_unconfirmed_save_still_reports_another_writers_snapshot_as_a_conflict() {
        let fs = block_on(PersistedFs::open(VersionedStore::default())).unwrap();
        abandon_a_write(&fs);
        // Another instance replaces the snapshot before this one saves again.
        {
            let mut saved = fs.store.saved.lock().unwrap();
            saved.0 += 1;
            saved.1 = Some(MemoryFs::empty().snapshot_bytes().unwrap());
        }
        let error = block_on(fs.write_file("/later", b"three")).unwrap_err();
        assert_eq!(error.code, ErrorCode::Eagain);
    }

    /// A store whose first save stays in flight, holding its snapshot,
    /// until the test lets it land. Later saves land at once.
    #[derive(Clone, Default)]
    struct ParkingStore {
        snapshot: Arc<Mutex<Option<Vec<u8>>>>,
        park_next: Arc<AtomicBool>,
        parked: Arc<AtomicBool>,
        saves_started: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl StateStore for ParkingStore {
        async fn load(&self) -> Result<Option<Vec<u8>>> {
            Ok(self.snapshot.lock().unwrap().clone())
        }

        async fn save(&self, snapshot: Vec<u8>) -> Result<()> {
            self.saves_started.fetch_add(1, Ordering::SeqCst);
            if self.park_next.swap(false, Ordering::SeqCst) {
                self.parked.store(true, Ordering::SeqCst);
                std::future::poll_fn(|_| {
                    if self.parked.load(Ordering::SeqCst) {
                        Poll::Pending
                    } else {
                        Poll::Ready(())
                    }
                })
                .await;
            }
            *self.snapshot.lock().unwrap() = Some(snapshot);
            Ok(())
        }
    }

    #[test]
    fn queued_writers_share_one_confirmed_snapshot_but_later_changes_need_another() {
        let store = ParkingStore::default();
        let fs = block_on(PersistedFs::open(store.clone())).unwrap();
        let before = store.saves_started.load(Ordering::SeqCst);
        let paths: Vec<_> = (0..32).map(|n| format!("/file-{n}")).collect();
        let mut context = Context::from_waker(Waker::noop());
        let gate = block_on(fs.save_gate.lock());
        let mut writes: Vec<_> = paths
            .iter()
            .map(|p| fs.write_file(p, p.as_bytes()))
            .collect();
        for write in &mut writes {
            assert!(write.as_mut().poll(&mut context).is_pending());
        }
        let clone = fs.clone();
        let mut sync = clone.syncfs();
        assert!(sync.as_mut().poll(&mut context).is_pending());
        drop(gate);

        store.park_next.store(true, Ordering::SeqCst);
        for write in &mut writes {
            assert!(write.as_mut().poll(&mut context).is_pending());
        }
        assert!(sync.as_mut().poll(&mut context).is_pending());
        assert_eq!(store.saves_started.load(Ordering::SeqCst), before + 1);
        let mut late = fs.write_file("/late", b"late");
        assert!(late.as_mut().poll(&mut context).is_pending());
        store.parked.store(false, Ordering::SeqCst);
        for write in writes {
            block_on(write).unwrap();
        }
        block_on(sync).unwrap();
        assert_eq!(store.saves_started.load(Ordering::SeqCst), before + 1);
        let first = block_on(PersistedFs::open(store.clone())).unwrap();
        for path in paths {
            assert_eq!(read_file(first.core(), &path), path.as_bytes());
        }
        assert_eq!(
            block_on(first.stat("/late")).unwrap_err().code,
            ErrorCode::Enoent
        );
        block_on(late).unwrap();
        assert_eq!(store.saves_started.load(Ordering::SeqCst), before + 2);
        let reopened = block_on(PersistedFs::open(store)).unwrap();
        assert_eq!(read_file(reopened.core(), "/late"), b"late");
    }

    #[test]
    fn failed_or_cancelled_saves_never_acknowledge_waiting_requests() {
        let mut context = Context::from_waker(Waker::noop());
        let store = TestStore::new();
        let fs = block_on(PersistedFs::open(store.clone())).unwrap();
        let before = store.save_calls();
        let gate = block_on(fs.save_gate.lock());
        let mut write = fs.write_file("/value", b"first");
        let mut sync = fs.syncfs();
        assert!(write.as_mut().poll(&mut context).is_pending());
        assert!(sync.as_mut().poll(&mut context).is_pending());
        store.fail_next_save();
        drop(gate);
        assert!(block_on(write).is_err());
        assert!(fs.health().is_err());
        block_on(sync).unwrap();
        assert!(fs.health().is_ok());
        assert_eq!(store.save_calls(), before + 2);
        assert_eq!(
            read_file(
                &MemoryFs::from_snapshot(&store.snapshot()).unwrap(),
                "/value"
            ),
            b"first"
        );

        let store = ParkingStore::default();
        let fs = block_on(PersistedFs::open(store.clone())).unwrap();
        let before = store.saves_started.load(Ordering::SeqCst);
        let gate = block_on(fs.save_gate.lock());
        let mut write = fs.write_file("/value", b"second");
        let mut sync = fs.syncfs();
        assert!(write.as_mut().poll(&mut context).is_pending());
        assert!(sync.as_mut().poll(&mut context).is_pending());
        drop(gate);
        store.park_next.store(true, Ordering::SeqCst);
        assert!(write.as_mut().poll(&mut context).is_pending());
        assert!(store.parked.load(Ordering::SeqCst));
        drop(write);
        block_on(sync).unwrap();
        assert_eq!(store.saves_started.load(Ordering::SeqCst), before + 2);
        let reopened = block_on(PersistedFs::open(store)).unwrap();
        assert_eq!(read_file(reopened.core(), "/value"), b"second");
    }

    #[test]
    fn interrupted_waiter_needs_a_snapshot_that_includes_its_mutation() {
        for requests in [1, u64::MAX - 1, u64::MAX] {
            let store = ParkingStore::default();
            let fs = block_on(PersistedFs::open(store.clone())).unwrap();
            fs.save_gate.requests.store(requests, Ordering::Release);
            let mut cx = Context::from_waker(Waker::noop());
            let mut older = fs.write_file("/a", b"old");
            store.park_next.store(true, Ordering::SeqCst);
            assert!(older.as_mut().poll(&mut cx).is_pending());
            fs.health().unwrap();
            let mut queued = fs.write_file("/b", b"later");
            assert!(queued.as_mut().poll(&mut cx).is_pending());
            drop(queued);
            assert_eq!(fs.health().unwrap_err().code, ErrorCode::Eio);
            store.parked.store(false, Ordering::SeqCst);
            block_on(older).unwrap();
            assert!(fs.health().is_err());

            // A second interruption during recovery needs another save.
            let mut retry = fs.syncfs();
            store.park_next.store(true, Ordering::SeqCst);
            assert!(retry.as_mut().poll(&mut cx).is_pending());
            let mut late = fs.write_file("/c", b"last");
            assert!(late.as_mut().poll(&mut cx).is_pending());
            drop(late);
            store.parked.store(false, Ordering::SeqCst);
            block_on(retry).unwrap();
            assert!(fs.health().is_err());
            block_on(fs.syncfs()).unwrap();
            fs.health().unwrap();
            let reopened = block_on(PersistedFs::open(store)).unwrap();
            assert_eq!(read_file(reopened.core(), "/b"), b"later");
            assert_eq!(read_file(reopened.core(), "/c"), b"last");
        }
    }

    #[test]
    fn cancelling_a_covered_waiter_does_not_undo_confirmed_health() {
        let fs = block_on(PersistedFs::open(TestStore::new())).unwrap();
        let guard = block_on(fs.save_gate.lock());
        let mut cx = Context::from_waker(Waker::noop());
        let mut first = fs.syncfs();
        let mut second = fs.write_file("/included", b"second");
        assert!(first.as_mut().poll(&mut cx).is_pending());
        assert!(second.as_mut().poll(&mut cx).is_pending());
        drop(guard);
        block_on(first).unwrap();
        drop(second);
        fs.health().unwrap();
        let saved = MemoryFs::from_snapshot(&fs.store.snapshot()).unwrap();
        assert_eq!(read_file(&saved, "/included"), b"second");
    }

    fn assert_live_miss(file: &dyn FileHandle, path: &str) {
        assert!(file.try_live_stat(path).is_none());
        file.try_visit_read_at(path, 0, 8, &mut |_, _| panic!("unexpected read of {path}"));
        let mut output = [0xa5; 8];
        assert!(
            file.try_read_into_at_with_stat(path, 0, &mut output)
                .is_none()
        );
        assert_eq!(output, [0xa5; 8]);
        assert!(file.try_read_range_at_with_stat(path, 0, 8).is_none());
    }

    #[test]
    fn live_reads_respect_snapshot_retirement_pin_and_close() {
        block_on(async {
            let store = TestStore::new();
            let fs = PersistedFs::open(store.clone()).await.unwrap();
            assert!(fs.supports_live_handle_attributes());
            fs.write_file("/live", b"abcdef").await.unwrap();
            fs.utimes("/live", 1, 2).await.unwrap();
            let file = fs.open("/live", "r", 0).await.unwrap();
            let id =
                mount_rs_core::PathIdentity::from_stats(&fs.lstat("/live").await.unwrap()).unwrap();
            let before = store.save_calls();
            let lookup = fs.open_lookup_read("/live", id).await.unwrap().unwrap();
            let stats = fs.lstat("/live").await.unwrap();
            assert_eq!(file.try_live_stat("/live"), Some(stats.clone()));
            assert_eq!(lookup.try_live_stat("/live"), Some(stats));

            let mut observed = None;
            lookup.try_visit_read_at("/live", 1, 3, &mut |part, stats| {
                assert_eq!(part, b"bcd");
                assert!(observed.replace(stats.clone()).is_none());
            });
            assert_eq!(observed.unwrap(), fs.lstat("/live").await.unwrap());
            let mut output = [0; 4];
            let (count, stats) = lookup
                .try_read_into_at_with_stat("/live", 4, &mut output)
                .unwrap();
            assert_eq!(count, 2);
            assert_eq!(&output, b"ef\0\0");
            assert_eq!(stats, fs.lstat("/live").await.unwrap());
            let (range, stats) = file.try_read_range_at_with_stat("/live", 1, 4).unwrap();
            assert_eq!(range.as_ref(), b"bcde");
            assert_eq!(stats, fs.lstat("/live").await.unwrap());
            assert_ne!(stats.atime_ms, 1);
            assert_eq!(store.save_calls(), before);

            // Snapshotting clears the published view and reconciles the read clock.
            fs.syncfs().await.unwrap();
            assert_live_miss(lookup.as_ref(), "/live");
            let saved = MemoryFs::from_snapshot(&store.snapshot()).unwrap();
            assert_eq!(saved.lstat("/live").await.unwrap().atime_ms, stats.atime_ms);
            assert_eq!(lookup.read(&mut output, None).await.unwrap(), 4);
            assert_eq!(&output, b"abcd");
            lookup.close().await.unwrap();
            let current = fs.lstat("/live").await.unwrap();
            assert_eq!(file.try_live_stat("/live"), Some(current));
            assert_live_miss(lookup.as_ref(), "/live");
            file.pin_read_version().await.unwrap().unwrap();
            fs.lstat("/live").await.unwrap();
            assert_live_miss(file.as_ref(), "/live");
            assert_eq!(store.save_calls(), before + 1);
            file.close().await.unwrap();
            assert_eq!(store.save_calls(), before + 2);
        });
    }

    #[test]
    fn live_lookup_checks_the_supplied_name_across_links_and_replacement() {
        block_on(async {
            let store = TestStore::new();
            let fs = PersistedFs::open(store.clone()).await.unwrap();
            fs.write_file("/live", b"old").await.unwrap();
            fs.write_file("/other", b"new").await.unwrap();
            let id =
                mount_rs_core::PathIdentity::from_stats(&fs.lstat("/live").await.unwrap()).unwrap();
            let file = fs.open_lookup_read("/live", id).await.unwrap().unwrap();
            fs.lstat("/live").await.unwrap();
            let (range, _) = file.try_read_range_at_with_stat("/live", 0, 3).unwrap();
            let before = store.save_calls();
            fs.link("/live", "/alias").await.unwrap();
            fs.symlink("/live", "/link").await.unwrap();
            fs.stat("/link").await.unwrap();
            assert_live_miss(file.as_ref(), "/link");
            fs.rename("/other", "/live").await.unwrap();
            let alias = fs.lstat("/alias").await.unwrap();
            assert_eq!(file.try_live_stat("/alias"), Some(alias));
            assert_ne!(fs.lstat("/live").await.unwrap().ino, id.ino);
            assert_live_miss(file.as_ref(), "/live");
            fs.unlink("/alias").await.unwrap();
            fs.write_file("/alias", b"again").await.unwrap();
            fs.lstat("/alias").await.unwrap();
            assert_live_miss(file.as_ref(), "/alias");
            file.close().await.unwrap();
            assert_eq!(range.as_ref(), b"old");
            assert_eq!(store.save_calls(), before + 5);
        });
    }

    #[test]
    fn live_reads_do_not_acknowledge_a_failed_save() {
        block_on(async {
            let store = TestStore::new();
            let fs = PersistedFs::open(store.clone()).await.unwrap();
            fs.write_file("/live", b"old").await.unwrap();
            let file = fs.open("/live", "r", 0).await.unwrap();
            fs.lstat("/live").await.unwrap();
            assert!(file.try_live_stat("/live").is_some());
            let before = store.save_calls();
            let saved = store.snapshot();
            store.fail_next_save();
            assert!(fs.write_file("/live", b"changed").await.is_err());
            assert_live_miss(file.as_ref(), "/live");
            fs.lstat("/live").await.unwrap();
            let (range, stats) = file.try_read_range_at_with_stat("/live", 0, 8).unwrap();
            assert_eq!(range.as_ref(), b"changed");
            assert_eq!(stats, fs.lstat("/live").await.unwrap());
            assert_eq!(store.snapshot(), saved);
            assert_eq!(store.save_calls(), before + 1);
            assert_eq!(fs.health().unwrap_err().code, ErrorCode::Eio);
            file.close().await.unwrap();
            assert!(fs.health().is_ok());
            assert_eq!(store.save_calls(), before + 2);
            let recovered = MemoryFs::from_snapshot(&store.snapshot()).unwrap();
            assert_eq!(read_file(&recovered, "/live"), b"changed");
        });
    }

    #[test]
    fn detached_attributes_survive_replacement_without_an_extra_save() {
        block_on(async {
            let store = TestStore::new();
            let fs = PersistedFs::open(store.clone()).await.unwrap();
            fs.write_file("/live", b"old").await.unwrap();
            fs.write_file("/tmp", b"replacement").await.unwrap();
            let file = fs.open("/live", "r", 0).await.unwrap();
            let before = fs.lstat("/live").await.unwrap();
            fs.rename("/tmp", "/live").await.unwrap();
            let saves = store.save_calls();
            let after = file.stat().await.unwrap();
            assert_ne!(fs.lstat("/live").await.unwrap().ino, before.ino);
            assert_eq!((after.dev, after.ino), (before.dev, before.ino));
            assert_eq!((after.uid, after.gid), (before.uid, before.gid));
            assert_eq!((after.size, after.nlink), (3, 0));
            assert_eq!(store.save_calls(), saves);
            file.close().await.unwrap();
            assert!(fs.supports_detached_handle_attributes());
        });
    }

    #[test]
    fn lookup_read_keeps_old_data_without_an_extra_snapshot() {
        use mount_rs_core::PathIdentity;
        block_on(async {
            let store = TestStore::new();
            let fs = PersistedFs::open(store.clone()).await.unwrap();
            fs.write_file("/live", b"before").await.unwrap();
            fs.write_file("/tmp", b"after").await.unwrap();
            let id = PathIdentity::from_stats(&fs.lstat("/live").await.unwrap()).unwrap();
            let before = store.save_calls();
            let handle = fs.open_lookup_read("/live", id).await.unwrap().unwrap();
            assert_eq!(store.save_calls(), before);
            fs.rename("/tmp", "/live").await.unwrap();
            assert!(fs.open_lookup_read("/live", id).await.unwrap().is_none());
            let mut bytes = [0; 6];
            assert_eq!(handle.read(&mut bytes, Some(0)).await.unwrap(), bytes.len());
            assert_eq!(&bytes, b"before");
            assert!(handle.write(b"no", Some(0)).await.is_err());
            handle.close().await.unwrap();
            assert_eq!(store.save_calls(), before + 1);
            let reopened = PersistedFs::open(store).await.unwrap();
            assert_eq!(reopened.read_file("/live").await.unwrap(), b"after");
        });
    }

    #[test]
    fn exhausted_save_counter_never_reuses_a_confirmation() {
        let store = TestStore::new();
        let fs = block_on(PersistedFs::open(store.clone())).unwrap();
        fs.save_gate.requests.store(u64::MAX - 1, Ordering::Release);
        let before = store.save_calls();
        block_on(fs.write_file("/value", b"first")).unwrap();
        block_on(fs.write_file("/value", b"second")).unwrap();
        block_on(fs.syncfs()).unwrap();
        assert_eq!(store.save_calls(), before + 3);
        let reopened = block_on(PersistedFs::open(store)).unwrap();
        assert_eq!(read_file(reopened.core(), "/value"), b"second");
    }

    /// The save gate's reason, step by step on one thread: an older save
    /// is in flight with its snapshot taken, the file changes, and a newer
    /// save is asked for. The newer save must not reach the store until
    /// the older one has landed; otherwise the older snapshot lands last
    /// and the store holds contents older than a save that reported Ok.
    #[test]
    fn a_newer_save_waits_for_the_older_one_in_flight() {
        fn poll_once<T>(future: &mut Pin<Box<dyn Future<Output = T> + '_>>) -> Poll<T> {
            future
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
        }

        let store = ParkingStore::default();
        let fs = block_on(PersistedFs::open(store.clone())).unwrap();
        block_on(fs.write_file("/file", b"base")).unwrap();
        let handle = block_on(fs.open("/file", "r+", 0)).unwrap();

        // The older save takes its snapshot ("old!") and parks in the store.
        store.park_next.store(true, Ordering::SeqCst);
        let mut older: Pin<Box<dyn Future<Output = Result<usize>> + '_>> =
            Box::pin(handle.write(b"old!", Some(0)));
        assert!(poll_once(&mut older).is_pending());
        assert!(store.parked.load(Ordering::SeqCst));
        let started = store.saves_started.load(Ordering::SeqCst);

        // The file changes underneath it and a newer save is asked for.
        let direct = block_on(fs.core().open("/file", "r+", 0)).unwrap();
        block_on(direct.write(b"new!", Some(0))).unwrap();
        let mut newer: Pin<Box<dyn Future<Output = Result<()>> + '_>> = Box::pin(fs.persist());
        assert!(
            poll_once(&mut newer).is_pending(),
            "the newer save finished while the older one was in flight"
        );
        assert_eq!(
            store.saves_started.load(Ordering::SeqCst),
            started,
            "the newer save reached the store ahead of the older one"
        );

        // The older save lands, then the newer one runs.
        store.parked.store(false, Ordering::SeqCst);
        assert!(matches!(poll_once(&mut older), Poll::Ready(Ok(4))));
        assert!(matches!(poll_once(&mut newer), Poll::Ready(Ok(()))));
        let saved = store.snapshot.lock().unwrap().clone().unwrap();
        let restored = MemoryFs::from_snapshot(&saved).unwrap();
        assert_eq!(read_file(&restored, "/file"), b"new!");
    }
}
