//! Share concurrent block fetches. The caller rechecks the cache after
//! taking the turn and can fetch independently if a probe window is full.
use crate::blob::CacheKey;
use mesh_cache::flights::{Flights as Table, PROBES, Share as Flight};
use mesh_cache::turn::KeyTurn;

pub(crate) struct Flights(Table<CacheKey, KeyTurn>);

pub(crate) struct Share<'a>(Flight<'a, CacheKey, KeyTurn>);

impl Flights {
    /// Allow space for delayed followers as well as active I/O.
    pub(crate) fn new(inflight: usize) -> Self {
        let slots = inflight.saturating_mul(2).max(PROBES).next_power_of_two();
        Self(Table::new(slots))
    }

    pub(crate) fn join(&self, key: CacheKey) -> Option<Share<'_>> {
        // This is already a digest. Probe by prefix, compare all 32 bytes.
        let start = u32::from_le_bytes(key[..4].try_into().unwrap()) as usize;
        self.0.join_at(&key, start).map(Share)
    }
}

impl Share<'_> {
    pub(crate) fn retire(&self) {
        self.0.retire();
    }

    pub(crate) fn turn(&self) -> &KeyTurn {
        self.0.state()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    #[test]
    fn callers_for_one_key_share_a_gate_and_the_last_frees_the_slot() {
        let table = Flights::new(64);
        assert_eq!(table.0.capacity(), 128);
        let first = table.join([1; 32]).unwrap();
        let second = table.join([1; 32]).unwrap();
        let other = table.join([2; 32]).unwrap();
        assert!(std::ptr::eq(first.turn(), second.turn()));
        assert!(!std::ptr::eq(first.turn(), other.turn()));
        let turn = first.turn().try_lock().unwrap();
        assert!(second.turn().try_lock().is_none());
        assert!(other.turn().try_lock().is_some());
        drop(turn);
        drop(first);
        // Still shared by `second`: a newcomer joins the same entry.
        let third = table.join([1; 32]).unwrap();
        assert!(std::ptr::eq(second.turn(), third.turn()));
        drop((second, third, other));
        assert!(table.0.is_empty());
    }

    #[test]
    fn a_shared_prefix_does_not_merge_distinct_blocks() {
        let table = Flights::new(1);
        let first = table.join([0; 32]).unwrap();
        let mut other = [0; 32];
        other[31] = 1;
        let second = table.join(other).unwrap();
        assert!(!std::ptr::eq(first.turn(), second.turn()));
        assert!(std::ptr::eq(
            second.turn(),
            table.join(other).unwrap().turn()
        ));
    }

    #[test]
    fn a_full_table_refuses_new_keys_but_still_shares_the_ones_it_holds() {
        let table = Flights::new(1);
        assert_eq!(table.0.capacity(), PROBES);
        let mut held = Vec::new();
        let mut refused = 0;
        for n in 0..PROBES + 4 {
            match table.join([n as u8; 32]) {
                Some(share) => held.push(share),
                None => refused += 1,
            }
        }
        assert_eq!(held.len(), PROBES);
        assert_eq!(refused, 4);
        assert!(table.join([0; 32]).is_some());
        drop(held);
        assert!(table.0.is_empty());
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
        assert!(table.0.is_empty());
        // Overlap only happens when a caller joins as the last sharer leaves.
        let unshared = unshared.load(Ordering::Relaxed);
        assert!(
            unshared < 8 * 20_000 / 10,
            "sharing mostly failed: {unshared}"
        );
    }

    #[test]
    fn cancelling_queued_and_granted_turns_releases_every_share() {
        use std::task::{Context, Waker};
        let table = Flights::new(1);
        let first = table.join([3; 32]).unwrap();
        let turn = first.turn().try_lock().unwrap();
        let mut cx = Context::from_waker(Waker::noop());
        let queued = table.join([3; 32]).unwrap();
        let mut waiting = Box::pin(queued.turn().lock());
        assert!(waiting.as_mut().poll(&mut cx).is_pending());
        drop(waiting);
        drop(queued);
        let granted = table.join([3; 32]).unwrap();
        let mut waiting = Box::pin(granted.turn().lock());
        assert!(waiting.as_mut().poll(&mut cx).is_pending());
        drop(turn);
        drop(first);
        // The queue handed ownership to the second waiter. It is cancelled
        // before its next poll while another caller holds a live share.
        let last = table.join([3; 32]).unwrap();
        assert!(last.turn().try_lock().is_none());
        drop(waiting);
        drop(granted);
        assert!(last.turn().try_lock().is_some());
        drop(last);
        assert!(table.0.is_empty());
    }
}
