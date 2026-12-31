//! The queue owns every accepted byte until the backing flush and local
//! receipt both complete. A monotonic sequence fences each sync against its
//! captured prefix even with out-of-order upload completion.
use super::{
    Durability, JournalGuard, WritebackOptions, WritebackStatus, content_id, journal::Journal,
};
use mount_rs_core::park_cell::{ParkCell, ParkCellGuard};
use mount_rs_core::storage::{
    BlockId, BlockInput, BlockStore, ConcurrentBackingId, FencedBlockFlush,
    checked_buffer_reservation,
};
use mount_rs_core::turn_cell::TurnCell;
use mount_rs_core::turn_gate::{OwnedTurnLockGuard, TurnLock};
use mount_rs_core::{ErrorCode, FsError, Result};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::task::AbortHandle;
use tokio::time::{Instant, sleep, sleep_until, timeout};

pub(super) const ENTRY_CHARGE: usize = 256;

pub(super) async fn blocking<T: Send + 'static>(
    task: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(task)
        .await
        .map_err(|error| FsError::backend(format!("writeback journal worker stopped: {error}")))?
}

pub(super) struct Workers(Vec<AbortHandle>);

impl Drop for Workers {
    fn drop(&mut self) {
        for worker in &self.0 {
            worker.abort();
        }
    }
}

pub(super) struct Queue<B> {
    pub backing: B,
    pub options: WritebackOptions,
    pub authority: ConcurrentBackingId,
    pub journal: Option<Arc<Journal>>,
    pub namespace_gate: Arc<TurnLock<()>>,
    admission: Arc<TurnLock<()>>,
    state: ParkCell<State>,
    work: Arc<Notify>,
    expedite: Arc<Notify>,
    progress: Notify,
    next_upload: TurnCell<Instant>,
}

#[derive(Clone)]
struct Item {
    seq: u64,
    id: BlockId,
    bytes: Arc<Vec<u8>>,
}

#[derive(Default)]
struct State {
    latest: u64,
    // A waiting barrier or a full dirty budget ends coalescing for this
    // prefix, even if a worker has not started its timer yet.
    expedite_through: u64,
    worker_lost: bool,
    pending: BTreeMap<BlockId, Item>,
    order: BTreeMap<u64, BlockId>,
    ready: VecDeque<u64>,
    status: WritebackStatus,
}

impl State {
    // Called only from the serialized admission path, or during startup.
    fn insert(&mut self, id: BlockId, bytes: Arc<Vec<u8>>) -> Result<u64> {
        let seq = self
            .latest
            .checked_add(1)
            .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
        self.latest = seq;
        self.status.pending_bytes += bytes.len();
        self.status.charged_bytes += bytes.len().max(1) + ENTRY_CHARGE;
        self.status.pending_blocks += 1;
        self.order.insert(seq, id.clone());
        self.ready.push_back(seq);
        self.pending.insert(id.clone(), Item { seq, id, bytes });
        Ok(seq)
    }

    fn ready(&self) -> bool {
        !self.ready.is_empty() && self.status.last_error.is_none()
    }

    fn check(&self) -> Result<()> {
        match &self.status.last_error {
            Some(error) => Err(error.clone()),
            None => Ok(()),
        }
    }
}

impl<B> Queue<B> {
    fn lock(&self) -> ParkCellGuard<'_, State> {
        self.state.lock().expect("writeback queue poisoned")
    }

    pub fn pending(&self, id: &BlockId) -> Option<Arc<Vec<u8>>> {
        self.lock()
            .pending
            .get(id)
            .map(|item| Arc::clone(&item.bytes))
    }

    pub fn status(&self) -> WritebackStatus {
        self.lock().status.clone()
    }

    pub fn mark_namespace(&self, pending: bool) {
        self.lock().status.pending_namespace = pending;
    }

    pub fn resume(&self) {
        let mut state = self.lock();
        if state.worker_lost {
            return;
        }
        state.status.last_error = None;
        drop(state);
        self.work.notify_waiters();
    }

    fn finish(&self, items: &[Item], outcome: Result<()>) {
        let mut state = self.lock();
        state.status.uploading_blocks -= items.len();
        match outcome {
            Ok(()) => {
                for item in items {
                    state.order.remove(&item.seq);
                    state.pending.remove(&item.id);
                    state.status.pending_blocks -= 1;
                    state.status.pending_bytes -= item.bytes.len();
                    state.status.charged_bytes -= item.bytes.len().max(1) + ENTRY_CHARGE;
                    state.status.uploaded_blocks = state.status.uploaded_blocks.saturating_add(1);
                    state.status.uploaded_bytes = state
                        .status
                        .uploaded_bytes
                        .saturating_add(item.bytes.len() as u64);
                }
            }
            Err(error) => {
                // Admissions stop, but reads continue from the dirty map.
                // Retry is idempotent even after partial batch acknowledgment.
                state.status.last_error.get_or_insert(error);
                state.ready.extend(items.iter().map(|item| item.seq));
            }
        }
        drop(state);
        self.progress.notify_waiters();
    }
}

impl<B: BlockStore + 'static> Queue<B> {
    pub async fn open(
        backing: B,
        authority: ConcurrentBackingId,
        scope: String,
        options: WritebackOptions,
        guard: Option<JournalGuard>,
    ) -> Result<Arc<Self>> {
        let mut state = State::default();
        let journal = if let Durability::LocalJournal(path) = &options.durability {
            let path = path.clone();
            let budget = options.max_dirty_bytes;
            let (journal, recovered, pending) = blocking(move || {
                let journal = match guard {
                    Some(guard) => guard.into_journal(&path, authority, &scope)?,
                    None => Arc::new(Journal::open(&path, authority, &scope)?),
                };
                let recovered = journal.recover(budget)?;
                let pending = journal.namespace()?.is_some();
                Ok((journal, recovered, pending))
            })
            .await?;
            state.status.recovered_blocks = recovered.len() as u64;
            state.status.pending_namespace = pending;
            for (id, payload) in recovered {
                state.insert(id, Arc::new(payload))?;
            }
            Some(journal)
        } else {
            None
        };
        Ok(Arc::new(Self {
            backing,
            authority,
            options,
            journal,
            admission: Arc::default(),
            namespace_gate: Arc::default(),
            state: ParkCell::new(state),
            work: Arc::default(),
            expedite: Arc::default(),
            progress: Notify::new(),
            next_upload: TurnCell::new(Instant::now()),
        }))
    }

    pub fn spawn(self: &Arc<Self>) -> Workers {
        let mut handles = Vec::new();
        for _ in 0..self.options.upload_concurrency {
            // Allocate before spawning. A runtime can go away before the
            // first poll, including when no uploads were active yet.
            let lifetime = WorkerLifetime(Arc::downgrade(self));
            let work = Arc::clone(&self.work);
            let expedite = Arc::clone(&self.expedite);
            let coalesce = self.options.coalesce;
            let task = tokio::spawn(async move {
                let worker = lifetime;
                loop {
                    // Register before checking state so an insertion or
                    // retry cannot race us into an indefinite sleep.
                    let ready = work.notified();
                    let urgent = expedite.notified();
                    let Some(queue) = worker.0.upgrade() else {
                        return;
                    };
                    let (has_work, delay) = {
                        let state = queue.lock();
                        (
                            state.ready(),
                            state
                                .order
                                .first_key_value()
                                .is_some_and(|(&seq, _)| seq > state.expedite_through),
                        )
                    };
                    drop(queue);
                    if !has_work {
                        ready.await;
                        continue;
                    }
                    if delay && !coalesce.is_zero() {
                        let _ = timeout(coalesce, urgent).await;
                    }
                    let Some(queue) = worker.0.upgrade() else {
                        return;
                    };
                    if let Some(mut batch) = queue.claim() {
                        let outcome = queue.upload(&batch.items).await;
                        queue.finish(&batch.items, outcome);
                        batch.finished = true;
                    }
                }
            });
            handles.push(task.abort_handle());
        }
        Workers(handles)
    }

    fn claim(&self) -> Option<Batch<'_, B>> {
        let mut state = self.lock();
        if !state.ready() {
            return None;
        }
        let mut items = Vec::new();
        let mut bytes = 0usize;
        while items.len() < self.options.max_batch_blocks {
            let Some(seq) = state.ready.front() else {
                break;
            };
            let item = &state.pending[&state.order[seq]];
            let next = bytes.saturating_add(item.bytes.len());
            if next > self.options.max_batch_bytes && !items.is_empty() {
                break;
            }
            bytes = next;
            items.push(item.clone());
            state.ready.pop_front();
        }
        state.status.uploading_blocks += items.len();
        Some(Batch {
            queue: self,
            items,
            finished: false,
        })
    }

    pub async fn admit(
        self: &Arc<Self>,
        bytes: &[u8],
        shared: Option<&Arc<Vec<u8>>>,
    ) -> Result<BlockId> {
        let limit = self.options.max_dirty_bytes;
        if checked_buffer_reservation(0, bytes.len(), ENTRY_CHARGE, limit).is_none() {
            return Err(
                FsError::new(ErrorCode::Efbig).with_message("block exceeds dirty byte budget")
            );
        }
        let id = content_id(bytes);
        let admission = self.admission.clone().lock_owned().await;
        let duplicate = loop {
            let progress = self.progress.notified();
            {
                let mut state = self.lock();
                state.check()?;
                if let Some(item) = state.pending.get(&id) {
                    if item.bytes.as_slice() != bytes {
                        return Err(FsError::backend("writeback block identity collision"));
                    }
                    break Some(item.seq);
                }
                if checked_buffer_reservation(
                    state.status.charged_bytes,
                    bytes.len(),
                    ENTRY_CHARGE,
                    limit,
                )
                .is_some()
                {
                    break None;
                }
                state.status.backpressure_waits = state.status.backpressure_waits.saturating_add(1);
                state.expedite_through = state.latest;
            }
            self.expedite.notify_waiters();
            progress.await;
        };
        let seq = if let Some(seq) = duplicate {
            drop(admission);
            seq
        } else {
            let owned = match shared {
                Some(bytes) if bytes.capacity() == bytes.len() => Arc::clone(bytes),
                _ => Arc::new(bytes.to_vec()),
            };
            let queue = Arc::clone(self);
            let key = id.clone();
            let stage = move || {
                // A caller can disappear after SQLite accepts the payload.
                // The blocking job then still owns the admission lock and
                // enqueues the bytes before the next caller may proceed.
                let _guard = admission;
                if let Some(journal) = &queue.journal {
                    journal.stage(&key, &owned)?;
                }
                let seq = queue.lock().insert(key, owned)?;
                queue.work.notify_waiters();
                Ok(seq)
            };
            if self.journal.is_some() {
                blocking(stage).await?
            } else {
                stage()?
            }
        };
        if self.options.durability == Durability::Remote {
            self.drain(seq).await?;
        }
        Ok(id)
    }

    async fn drain(&self, through: u64) -> Result<()> {
        loop {
            let progress = self.progress.notified();
            {
                let state = self.lock();
                state.check()?;
                if state
                    .order
                    .first_key_value()
                    .is_none_or(|(&seq, _)| seq > through)
                {
                    return Ok(());
                }
            }
            progress.await;
        }
    }

    pub(super) async fn drain_pending(&self) -> Result<()> {
        let through = {
            let mut state = self.lock();
            state.expedite_through = state.latest;
            state.latest
        };
        self.expedite.notify_waiters();
        self.drain(through).await
    }

    pub async fn flush(&self) -> Result<Option<FencedBlockFlush>> {
        self.drain_pending().await?;
        timeout(
            self.options.upload_timeout,
            self.backing.flush_for_commit(Some(self.authority)),
        )
        .await
        .map_err(|_| FsError::backend("remote flush timed out"))?
    }

    pub async fn maintenance(&self) -> Result<(OwnedTurnLockGuard<()>, OwnedTurnLockGuard<()>)> {
        let namespace = self.namespace_gate.clone().lock_owned().await;
        let admission = self.admission.clone().lock_owned().await;
        if self.lock().status.pending_namespace {
            return Err(
                FsError::new(ErrorCode::Ebusy).with_message("unpublished writeback namespace")
            );
        }
        self.flush().await?;
        Ok((namespace, admission))
    }

    async fn pace(&self, bytes: usize) -> Result<()> {
        let Some(rate) = self.options.bytes_per_second else {
            return Ok(());
        };
        let nanos = (bytes as u128 * 1_000_000_000).div_ceil(rate as u128);
        let span = Duration::from_nanos(
            nanos
                .try_into()
                .map_err(|_| FsError::new(ErrorCode::Eoverflow))?,
        );
        let due = {
            let mut next = self.next_upload.lock_recovered();
            *next = (*next)
                .max(Instant::now())
                .checked_add(span)
                .ok_or_else(|| FsError::new(ErrorCode::Eoverflow))?;
            *next
        };
        sleep_until(due).await;
        Ok(())
    }

    async fn upload(&self, items: &[Item]) -> Result<()> {
        let bytes = items.iter().map(|item| item.bytes.len()).sum();
        for attempt in 0..=self.options.max_retries {
            self.pace(bytes).await?;
            let outcome = timeout(self.options.upload_timeout, self.send(items))
                .await
                .unwrap_or_else(|_| Err(FsError::backend("remote upload timed out")));
            match outcome {
                Ok(()) => break,
                Err(error)
                    if attempt < self.options.max_retries
                        && matches!(
                            error.code,
                            ErrorCode::Eagain
                                | ErrorCode::Eintr
                                | ErrorCode::Eio
                                | ErrorCode::Ebusy
                        ) =>
                {
                    {
                        let mut state = self.lock();
                        state.status.retries = state.status.retries.saturating_add(1);
                    }
                    sleep(Duration::from_millis(25 << attempt.min(6))).await;
                }
                Err(error) => return Err(error),
            }
        }
        // A crash between the remote barrier and local cleanup safely
        // causes upload replay. Never remove payloads on a put receipt alone.
        if let Some(journal) = &self.journal {
            let journal = Arc::clone(journal);
            let keys: Vec<_> = items.iter().map(|item| item.id.clone()).collect();
            blocking(move || journal.uploaded_batch(&keys)).await?;
        }
        Ok(())
    }

    async fn send(&self, items: &[Item]) -> Result<()> {
        let writer = self.backing.shared_writer().filter(|w| w.accepts_batches());
        let parts: Vec<_> = if writer.is_some() {
            items
                .iter()
                .map(|item| BlockInput::Shared(Arc::clone(&item.bytes)))
                .collect()
        } else {
            Vec::new()
        };
        let barrier = items[0].seq <= self.lock().expedite_through;
        let mut batch = None;
        if let Some(writer) = writer {
            batch = if barrier {
                writer
                    .try_put_barrier_batch(Some(self.authority), &parts)
                    .await?
            } else {
                writer
                    .try_put_verified_batch(self.authority, &parts)
                    .await?
            };
        }
        if batch.is_none() {
            self.backing
                .verify_concurrent_backing(self.authority)
                .await?;
            if items.len() > 1
                && let Some(writer) = writer
            {
                batch = if barrier {
                    writer.try_put_barrier_batch(None, &parts).await?
                } else {
                    writer.try_put_batch(&parts).await?
                };
            }
        }
        if let Some(ids) = batch {
            if ids.iter().ne(items.iter().map(|item| &item.id)) {
                return Err(FsError::new(ErrorCode::Estale)
                    .with_message("unexpected block IDs in upload batch"));
            }
        } else {
            for item in items {
                let id = match self.backing.shared_writer() {
                    Some(writer) => writer.put_shared(&item.bytes).await?,
                    None => self.backing.put(&item.bytes).await?,
                };
                if id != item.id {
                    return Err(FsError::new(ErrorCode::Estale)
                        .with_message("unexpected block ID on upload"));
                }
            }
        }
        if !self.backing.put_includes_flush_barrier() {
            self.backing.flush().await?;
        }
        // A local receipt is irreversible. If the backing identity changed
        // during upload, retain the journaled bytes until it is restored.
        if self.journal.is_some() {
            self.backing
                .verify_concurrent_backing(self.authority)
                .await?;
        }
        Ok(())
    }
}

/// A store may outlive the runtime it was opened on. Never leave a future
/// admission waiting for a worker that can no longer start.
struct WorkerLifetime<B>(Weak<Queue<B>>);

impl<B> Drop for WorkerLifetime<B> {
    fn drop(&mut self) {
        if let Some(queue) = self.0.upgrade() {
            if let Ok(mut state) = queue.state.lock() {
                state.worker_lost = true;
                state.status.last_error = Some(FsError::backend(
                    "writeback runtime stopped, reopen the queue",
                ));
            }
            queue.progress.notify_waiters();
        }
    }
}

/// Failure or cancellation of a worker cannot make a sync succeed on a
/// missing upload. The dirty entry remains readable and recoverable.
struct Batch<'a, B> {
    queue: &'a Queue<B>,
    items: Vec<Item>,
    finished: bool,
}

impl<B> Drop for Batch<'_, B> {
    fn drop(&mut self) {
        if !self.finished {
            self.queue
                .finish(&self.items, Err(FsError::backend("upload worker stopped")));
        }
    }
}
