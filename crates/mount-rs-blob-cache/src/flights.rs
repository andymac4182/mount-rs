//! Lets concurrent misses on one block share a single fetch.
//! In-flight keys sit in a fixed table of atomic slots probed from the key's
//! hash, and callers for a key take turns on its gate. The first fetches;
//! the rest find the block cached when their turn comes.
//!
//! Sharing is an optimisation, not an invariant. A caller that finds its
//! probe window full fetches unshared, and so may a caller that arrives as
//! the last sharer of a key leaves. Both are safe: a fetch looks in the
//! cache again before it goes anywhere else.
use crate::CacheKey;
use arc_swap::ArcSwapOption;
use std::sync::atomic::{AtomicU8, Ordering};
use tokio::sync::{Semaphore, SemaphorePermit};

const FREE: u8 = 0;
const OWNED: u8 = 1;
const QUEUED: u8 = 2;

/// A short-lived flight starts with an uncontended atomic turn. Its first
/// waiter switches it permanently to one FIFO semaphore token. Waiters are
/// embedded in their futures and canceled registrations unlink on drop.
/// Closing the semaphore retires a completed flight without storing data.
pub(crate) struct KeyTurn {
    mode: AtomicU8,
    queue: Semaphore,
}

impl Default for KeyTurn {
    fn default() -> Self {
        Self {
            mode: AtomicU8::new(FREE),
            queue: Semaphore::new(0),
        }
    }
}

/// Exclusive admission. Dropping without completing hands off to one reader.
#[must_use]
pub(crate) struct Held<'a> {
    turn: Option<&'a KeyTurn>,
    queued: Option<SemaphorePermit<'a>>,
}

impl KeyTurn {
    /// Take an immediately available turn. A miss may be busy or retired.
    pub(crate) fn try_lock(&self) -> Option<Held<'_>> {
        match self
            .mode
            .compare_exchange(FREE, OWNED, Ordering::Acquire, Ordering::Relaxed)
        {
            Ok(_) => Some(Held {
                turn: Some(self),
                queued: None,
            }),
            Err(QUEUED) => self.queue.try_acquire().ok().map(|permit| Held {
                turn: Some(self),
                queued: Some(permit),
            }),
            Err(_) => None,
        }
    }

    /// Wait for a turn. A retired flight returns None. Recheck the cache or
    /// the shared outcome on either path before beginning fresh work.
    pub(crate) async fn lock(&self) -> Option<Held<'_>> {
        loop {
            // Losing this transition to the owner means the turn may
            // already be free. Retry before joining the semaphore queue.
            match self
                .mode
                .compare_exchange(OWNED, QUEUED, Ordering::AcqRel, Ordering::Relaxed)
            {
                Ok(_) | Err(QUEUED) => break,
                Err(_) => {
                    if let Some(held) = self.try_lock() {
                        return Some(held);
                    }
                }
            }
        }
        let permit = self.queue.acquire().await.ok()?;
        Some(Held {
            turn: Some(self),
            queued: Some(permit),
        })
    }
}

impl<'a> Held<'a> {
    /// Release an uncontended turn. A competing promotion to QUEUED means
    /// we still own the sole right to seed the semaphore or close it.
    fn contended(&mut self) -> Option<&'a KeyTurn> {
        let turn = self.turn?;
        if self.queued.is_none()
            && turn
                .mode
                .compare_exchange(OWNED, FREE, Ordering::Release, Ordering::Relaxed)
                .is_ok()
        {
            self.turn = None;
            return None;
        }
        Some(turn)
    }

    /// Only when contended, check whether the outcome is available. If so,
    /// detach this exact flight before waking every follower to recheck it.
    /// Otherwise hand off one turn. Neither callback runs without contention.
    /// Callers that must always detach should do so before calling this method.
    pub(crate) fn finish(mut self, resident: impl FnOnce() -> bool, retire: impl FnOnce()) {
        let Some(turn) = self.contended() else { return };
        if resident() {
            retire();
            turn.queue.close();
            self.turn = None;
            if let Some(permit) = self.queued.take() {
                permit.forget();
            }
        }
    }
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        // A queued owner returns its token through the permit's own drop.
        // Only the unique direct owner can seed the one-token queue.
        if self.queued.is_none()
            && let Some(turn) = self.contended()
        {
            turn.queue.add_permits(1);
        }
    }
}
use std::sync::{Arc, atomic::AtomicUsize};

const PROBE: usize = 8;

struct Entry {
    key: CacheKey,
    turn: KeyTurn,
    /// Callers sharing this entry. The one that takes it to zero frees the slot.
    sharers: AtomicUsize,
}

pub(crate) struct Flights {
    slots: Box<[ArcSwapOption<Entry>]>,
}

/// One caller's share of a key's fetch.
pub(crate) struct Share<'a> {
    slot: &'a ArcSwapOption<Entry>,
    entry: Arc<Entry>,
}

impl Flights {
    /// Allow space for delayed followers as well as active I/O.
    pub(crate) fn new(inflight: usize) -> Self {
        let slots = inflight.saturating_mul(2).max(PROBE).next_power_of_two();
        Self {
            slots: (0..slots).map(|_| ArcSwapOption::empty()).collect(),
        }
    }

    fn window<'a>(
        &'a self,
        key: &CacheKey,
    ) -> impl Iterator<Item = &'a ArcSwapOption<Entry>> + use<'a> {
        // A block key is already a digest. Probe by its prefix and compare
        // all 32 bytes before sharing an entry.
        let start = u32::from_le_bytes(key[..4].try_into().unwrap()) as usize;
        let mask = self.slots.len() - 1;
        (0..PROBE).map(move |step| &self.slots[start.wrapping_add(step) & mask])
    }

    /// `None` when every slot in the key's window holds another key.
    pub(crate) fn join(&self, key: CacheKey) -> Option<Share<'_>> {
        for slot in self.window(&key) {
            if let Some(entry) = slot.load_full()
                && entry.key == key
            {
                return Some(Share::new(slot, entry));
            }
        }
        let mine = Arc::new(Entry {
            key,
            turn: KeyTurn::default(),
            sharers: AtomicUsize::new(0),
        });
        for slot in self.window(&mine.key) {
            loop {
                let current = slot.load();
                match &*current {
                    Some(entry) if entry.key == mine.key => {
                        return Some(Share::new(slot, Arc::clone(entry)));
                    }
                    Some(_) => break,
                    None => {
                        if slot
                            .compare_and_swap(&current, Some(Arc::clone(&mine)))
                            .is_none()
                        {
                            return Some(Share::new(slot, mine));
                        }
                    }
                }
            }
        }
        None
    }
}

impl<'a> Share<'a> {
    pub(crate) fn retire(&self) {
        self.slot.compare_and_swap(&self.entry, None);
    }

    fn new(slot: &'a ArcSwapOption<Entry>, entry: Arc<Entry>) -> Self {
        entry.sharers.fetch_add(1, Ordering::AcqRel);
        Self { slot, entry }
    }

    pub(crate) fn turn(&self) -> &KeyTurn {
        &self.entry.turn
    }
}

impl Drop for Share<'_> {
    fn drop(&mut self) {
        // A caller that joins after this count reaches zero keeps its own
        // reference and simply stops being shared with.
        if self.entry.sharers.fetch_sub(1, Ordering::AcqRel) != 1 {
            return;
        }
        let current = self.slot.load();
        if current
            .as_ref()
            .is_some_and(|entry| Arc::ptr_eq(entry, &self.entry))
        {
            self.slot.compare_and_swap(&current, None);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn callers_for_one_key_share_a_gate_and_the_last_frees_the_slot() {
        let table = Flights::new(64);
        assert_eq!(table.slots.len(), 128);
        let first = table.join([1; 32]).unwrap();
        let second = table.join([1; 32]).unwrap();
        let other = table.join([2; 32]).unwrap();
        assert!(Arc::ptr_eq(&first.entry, &second.entry));
        assert!(!Arc::ptr_eq(&first.entry, &other.entry));
        let turn = first.turn().try_lock().unwrap();
        assert!(second.turn().try_lock().is_none());
        assert!(other.turn().try_lock().is_some());
        drop(turn);
        drop(first);
        // Still shared by `second`: a newcomer joins the same entry.
        let third = table.join([1; 32]).unwrap();
        assert!(Arc::ptr_eq(&second.entry, &third.entry));
        drop((second, third, other));
        assert!(table.slots.iter().all(|slot| slot.load().is_none()));
    }

    #[test]
    fn a_shared_prefix_does_not_merge_distinct_blocks() {
        let table = Flights::new(1);
        let first = table.join([0; 32]).unwrap();
        let mut other = [0; 32];
        other[31] = 1;
        let second = table.join(other).unwrap();
        assert!(!Arc::ptr_eq(&first.entry, &second.entry));
        assert!(Arc::ptr_eq(
            &second.entry,
            &table.join(other).unwrap().entry
        ));
    }

    #[test]
    fn a_full_table_refuses_new_keys_but_still_shares_the_ones_it_holds() {
        let table = Flights::new(1);
        assert_eq!(table.slots.len(), PROBE);
        let mut held = Vec::new();
        let mut refused = 0;
        for n in 0..PROBE + 4 {
            match table.join([n as u8; 32]) {
                Some(share) => held.push(share),
                None => refused += 1,
            }
        }
        assert_eq!(held.len(), PROBE);
        assert_eq!(refused, 4);
        assert!(table.join([0; 32]).is_some());
        drop(held);
        assert!(table.slots.iter().all(|slot| slot.load().is_none()));
        assert!(table.join([11; 32]).is_some());
    }

    /// Many threads join and leave a few keys. Two callers that hold a turn
    /// for one key at the same time must have been given different entries
    /// (the unshared case), never the same gate, and the table ends empty.
    #[test]
    fn concurrent_joins_never_hand_two_callers_one_turn_and_leave_no_slot_behind() {
        let table = Arc::new(Flights::new(8));
        let inside: Arc<Vec<AtomicUsize>> = Arc::new((0..4).map(|_| AtomicUsize::new(0)).collect());
        let unshared = Arc::new(AtomicUsize::new(0));
        let threads: Vec<_> = (0..8)
            .map(|thread| {
                let table = table.clone();
                let inside = inside.clone();
                let unshared = unshared.clone();
                std::thread::spawn(move || {
                    for round in 0..20_000usize {
                        let key = (thread + round) % 4;
                        let Some(share) = table.join([key as u8; 32]) else {
                            panic!("four keys cannot fill an eight slot window");
                        };
                        if let Some(_turn) = share.turn().try_lock() {
                            if inside[key].fetch_add(1, Ordering::SeqCst) != 0 {
                                unshared.fetch_add(1, Ordering::Relaxed);
                            }
                            std::hint::spin_loop();
                            inside[key].fetch_sub(1, Ordering::SeqCst);
                        }
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
        assert!(table.slots.iter().all(|slot| slot.load().is_none()));
        // Overlap only happens when a caller joins as the last sharer leaves.
        let unshared = unshared.load(Ordering::Relaxed);
        assert!(
            unshared < 8 * 20_000 / 10,
            "sharing mostly failed: {unshared}"
        );
    }
}

#[cfg(test)]
mod queue_tests {
    use super::{FREE, KeyTurn, Ordering, QUEUED};
    use std::task::{Context, Waker};

    #[test]
    fn uncontended_turn_never_enters_the_queue() {
        let turn = KeyTurn::default();
        for _ in 0..128 {
            let held = turn.try_lock().unwrap();
            assert!(turn.try_lock().is_none());
            let delayed = turn.lock();
            drop(held);
            drop(delayed);
            assert_eq!(turn.mode.load(Ordering::Relaxed), FREE);
            assert_eq!(turn.queue.available_permits(), 0);
        }
    }

    #[test]
    fn canceled_waiters_do_not_consume_or_duplicate_the_initial_permit() {
        let turn = KeyTurn::default();
        let owner = turn.try_lock().unwrap();
        let mut cx = Context::from_waker(Waker::noop());
        for _ in 0..2048 {
            let mut waiting = std::pin::pin!(turn.lock());
            assert!(waiting.as_mut().poll(&mut cx).is_pending());
        }
        assert_eq!(turn.mode.load(Ordering::Relaxed), QUEUED);
        assert_eq!(turn.queue.available_permits(), 0);
        drop(owner);
        assert_eq!(turn.queue.available_permits(), 1);
        let next = turn.try_lock().unwrap();
        assert!(turn.try_lock().is_none());
        drop(next);
        assert_eq!(turn.queue.available_permits(), 1);
    }

    #[test]
    fn waiter_queues_are_independent_and_fifo_after_cancellation() {
        let slow = KeyTurn::default();
        let other = KeyTurn::default();
        let held = slow.try_lock().unwrap();
        let second = other.try_lock().unwrap();
        let mut cx = Context::from_waker(Waker::noop());
        let mut stalled = std::pin::pin!(slow.lock());
        assert!(stalled.as_mut().poll(&mut cx).is_pending());
        let mut pending = Box::pin(other.lock());
        let mut next = std::pin::pin!(other.lock());
        assert!(pending.as_mut().poll(&mut cx).is_pending());
        assert!(next.as_mut().poll(&mut cx).is_pending());
        drop(second);
        assert!(next.as_mut().poll(&mut cx).is_pending());
        assert!(other.try_lock().is_none());
        drop(pending);
        assert!(next.as_mut().poll(&mut cx).is_ready());
        assert!(other.try_lock().is_some());
        assert!(stalled.as_mut().poll(&mut cx).is_pending());
        drop(held);
        assert!(stalled.as_mut().poll(&mut cx).is_ready());
        assert!(slow.try_lock().is_some());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn racing_first_waiter_and_release_never_lose_a_token() {
        use std::sync::{Arc, atomic::AtomicUsize};
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            for _ in 0..64 {
                let gate = Arc::new(KeyTurn::default());
                let count = Arc::new(AtomicUsize::new(0));
                let mut workers = tokio::task::JoinSet::new();
                let owner = gate.try_lock().unwrap();
                for _ in 0..8 {
                    let gate = gate.clone();
                    let count = count.clone();
                    workers.spawn(async move {
                        for _ in 0..16 {
                            let _held = match gate.try_lock() {
                                Some(held) => held,
                                None => gate.lock().await.unwrap(),
                            };
                            assert_eq!(count.fetch_add(1, Ordering::SeqCst), 0);
                            tokio::task::yield_now().await;
                            assert_eq!(count.fetch_sub(1, Ordering::SeqCst), 1);
                        }
                    });
                }
                drop(owner);
                while let Some(result) = workers.join_next().await {
                    result.unwrap();
                }
                let last = gate.try_lock().unwrap();
                assert!(gate.try_lock().is_none());
                drop(last);
            }
        })
        .await
        .unwrap();
    }
    #[test]
    fn uncontended_completion_skips_both_callbacks() {
        let turn = KeyTurn::default();
        let held = turn.try_lock().unwrap();
        held.finish(
            || panic!("unexpected check"),
            || panic!("unexpected retirement"),
        );
        assert_eq!(turn.mode.load(Ordering::Relaxed), FREE);
        assert!(turn.try_lock().is_some());
    }

    #[test]
    fn only_completed_fills_wake_every_waiter() {
        use std::task::Poll;
        for retry in [false, true] {
            let gate = KeyTurn::default();
            let mut cx = Context::from_waker(Waker::noop());
            let owner = gate.try_lock().unwrap();
            let mut promotion = std::pin::pin!(gate.lock());
            let mut stalled = std::pin::pin!(gate.lock());
            let mut other = std::pin::pin!(gate.lock());
            assert!(promotion.as_mut().poll(&mut cx).is_pending());
            assert!(stalled.as_mut().poll(&mut cx).is_pending());
            assert!(other.as_mut().poll(&mut cx).is_pending());
            let final_owner = if retry {
                owner.finish(|| false, || panic!("miss must not detach"));
                assert!(other.as_mut().poll(&mut cx).is_pending());
                let Poll::Ready(Some(next)) = promotion.as_mut().poll(&mut cx) else {
                    panic!("no reader promoted");
                };
                next
            } else {
                owner
            };
            let mut detached = false;
            final_owner.finish(|| true, || detached = true);
            assert!(detached);
            assert!(matches!(other.as_mut().poll(&mut cx), Poll::Ready(None)));
            assert!(matches!(stalled.as_mut().poll(&mut cx), Poll::Ready(None)));
            assert!(gate.try_lock().is_none());
            let mut late = std::pin::pin!(gate.lock());
            assert!(matches!(late.as_mut().poll(&mut cx), Poll::Ready(None)));
        }
    }
}
