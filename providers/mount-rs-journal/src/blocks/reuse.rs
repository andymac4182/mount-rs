//! Rebuild a volatile free list at a quiescent point. Nothing here is
//! authoritative on disk. Recovery starts append-only until another
//! complete scan sees both the durable state and the driver's live pins.
use super::{Pack, Put};
use crate::{PAGE, invalid, overflow};
use mount_rs_core::park_cell::{ParkCell, ParkCellGuard};
use mount_rs_core::{Result, storage::BlockId};
use std::{collections::BTreeSet, sync::atomic::Ordering};
use tokio::sync::mpsc;

pub(super) struct Tracker {
    state: ParkCell<Space>,
    threshold: u64,
    requests: mpsc::Sender<()>,
}

#[derive(Default)]
struct Space {
    // Best fit, ordered by (bytes, offset). Ranges include only complete
    // pages, never a prefix/suffix of a still referenced block.
    free: BTreeSet<(u64, u64)>,
    // Includes uncommitted puts. A stale extent cannot be reintroduced
    // by a later publication even if its old address is within the pack.
    valid: Option<BTreeSet<BlockId>>,
    written: u64,
    allocations: usize,
    active: bool,
}

impl Space {
    fn take(&mut self, bytes: u64, limit: u64) -> Option<u64> {
        let &(size, at) = self.free.range((bytes, 0)..).next()?;
        // Revising a limit downwards prohibits allocating above it even
        // when older, live blocks still occupy that space.
        if at.checked_add(bytes)? > limit {
            return None;
        }
        self.free.remove(&(size, at));
        if size > bytes {
            self.free.insert((size - bytes, at + bytes));
        }
        Some(at)
    }
}

impl Tracker {
    fn lock(&self) -> Result<ParkCellGuard<'_, Space>> {
        self.state
            .lock()
            .map_err(|_| invalid("journal reuse state failed"))
    }

    // The pack has a single writer. A cancelled put's worker could still
    // be doing I/O even with the filesystem drained. Skip a scan during
    // that interval without holding this mutex over the write or fsync.
    pub(super) fn start(&self) -> Result<()> {
        self.lock()?.active = true;
        Ok(())
    }

    pub(super) fn reserve(&self, bytes: u64, limit: u64) -> Result<Option<u64>> {
        Ok(self.lock()?.take(bytes, limit))
    }

    pub(super) fn finish(&self, batch: &[Put]) -> Result<()> {
        let mut state = self.lock()?;
        let mut full = false;
        for put in batch.iter().flat_map(|p| p.submission.parts()) {
            if let Some(id) = &put.id {
                if let Some(valid) = &mut state.valid {
                    valid.insert(id.clone());
                }
                let size = (put.bytes.len().max(1) as u64).next_multiple_of(PAGE);
                state.written = state.written.saturating_add(size);
                state.allocations = state.allocations.saturating_add(1);
            } else {
                full = true;
            }
        }
        state.active = false;
        // A very large byte threshold must not retain every historical
        // ID when clients repeatedly write tiny files.
        if state.written >= self.threshold || state.allocations >= 1024 || full {
            // A scan already waiting on the lifecycle gate will see
            // everything written before it takes the gate.
            let _ = self.requests.try_send(());
        }
        Ok(())
    }

    pub(super) fn check(&self, id: &BlockId) -> Result<()> {
        if self.lock()?.valid.as_ref().is_some_and(|v| !v.contains(id)) {
            return Err(invalid("journal block was retired"));
        }
        Ok(())
    }
}

impl Pack {
    pub(crate) fn enable_reuse(&self, threshold: u64) -> Result<mpsc::Receiver<()>> {
        let (requests, rx) = mpsc::channel(1);
        self.reuse
            .set(Tracker {
                state: ParkCell::default(),
                threshold,
                requests,
            })
            .map_err(|_| invalid("journal reuse already enabled"))?;
        Ok(rx)
    }

    pub(crate) fn recycle(&self, live: BTreeSet<BlockId>) -> Result<()> {
        let tracker = self
            .reuse
            .get()
            .ok_or_else(|| invalid("journal reuse is disabled"))?;
        let mut state = tracker.lock()?;
        self.healthy()?;
        if state.active {
            return Ok(());
        }
        if state.valid.as_ref().is_some_and(|v| !live.is_subset(v)) {
            return Err(invalid("journal scan encountered a retired block"));
        }
        let mut free = BTreeSet::new();
        let end = self
            .end
            .load(Ordering::Acquire)
            .checked_next_multiple_of(PAGE)
            .ok_or_else(overflow)?
            .min(self.limit / PAGE * PAGE);
        let mut cursor = PAGE;
        // A canonical ID starts with the common volume followed by
        // the fixed-width offset. The set already visits blocks in
        // address order. Reject overlap or any unexpected ordering.
        for id in &live {
            let block = self.address(id)?;
            let at = block.at;
            let size = (block.len.max(1) as u64).next_multiple_of(PAGE);
            let next = at.checked_add(size).ok_or_else(overflow)?;
            if at < cursor {
                return Err(invalid("overlapping journal blocks"));
            }
            if cursor < at.min(end) {
                free.insert((at.min(end) - cursor, cursor));
            }
            cursor = next;
        }
        if cursor < end {
            free.insert((end - cursor, cursor));
        }
        state.free = free;
        state.valid = Some(live);
        state.written = 0;
        state.allocations = 0;
        Ok(())
    }
}
