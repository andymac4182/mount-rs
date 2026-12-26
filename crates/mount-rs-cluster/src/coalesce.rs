//! Share concurrent route lookups for the same volume. The caller still
//! checks the route cache under the turn and can proceed unshared on saturation.
use mesh_cache::flights::{Flights, Share as Flight};
use mount_rs_core::turn_gate::TurnGate;
use std::sync::atomic::{AtomicU64, Ordering};

const SLOTS: usize = 256;
const NO_ABSENCE: u64 = u64::MAX;

struct Lookup {
    turn: TurnGate,
    // Only the turn holder starts a read and publishes its outcome. A new
    // caller can sample 'reads' at any time, including while Redis replies.
    reads: AtomicU64,
    absent_at: AtomicU64,
}

impl Default for Lookup {
    fn default() -> Self {
        Self {
            turn: TurnGate::new(),
            reads: AtomicU64::new(0),
            absent_at: AtomicU64::new(NO_ABSENCE),
        }
    }
}

pub(crate) struct Coalesce(Flights<String, Lookup>);

impl Default for Coalesce {
    fn default() -> Self {
        Self(Flights::new(SLOTS))
    }
}

/// One caller's share of a key's work.
pub(crate) struct Share<'a> {
    flight: Flight<'a, String, Lookup>,
    reads_at_join: u64,
}

impl Coalesce {
    pub(crate) fn join(&self, key: &str) -> Option<Share<'_>> {
        let flight = self.0.join(key)?;
        let reads_at_join = flight.state().reads.load(Ordering::SeqCst);
        Some(Share {
            flight,
            reads_at_join,
        })
    }
}

impl Share<'_> {
    pub(crate) fn turn(&self) -> &TurnGate {
        &self.flight.state().turn
    }

    /// Under the turn, share only a read started *after* this caller joined.
    /// Redis could already have read an empty key when a new caller arrives.
    pub(crate) fn shares_absence(&self, revision: u64) -> bool {
        revision != NO_ABSENCE
            && self.flight.state().absent_at.load(Ordering::Relaxed) == revision
            && self.flight.state().reads.load(Ordering::Relaxed) != self.reads_at_join
    }

    pub(crate) fn begin_read(&self) {
        // Even an error or cancellation supersedes an earlier observation.
        self.flight
            .state()
            .absent_at
            .store(NO_ABSENCE, Ordering::Relaxed);
        self.flight.state().reads.fetch_add(1, Ordering::SeqCst);
    }

    pub(crate) fn record_absence(&self, revision: u64) {
        self.flight
            .state()
            .absent_at
            .store(revision, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn callers_for_one_key_share_a_gate_and_the_last_frees_the_slot() {
        let table = Coalesce::default();
        let first = table.join("volume").unwrap();
        let second = table.join("volume").unwrap();
        let other = table.join("other").unwrap();
        assert!(std::ptr::eq(first.turn(), second.turn()));
        assert!(!std::ptr::eq(first.turn(), other.turn()));
        let turn = first.turn().try_lock().unwrap();
        assert!(second.turn().try_lock().is_none());
        assert!(other.turn().try_lock().is_some());
        drop(turn);
        drop(first);
        // Still shared by `second`: a newcomer joins the same entry.
        let third = table.join("volume").unwrap();
        assert!(std::ptr::eq(second.turn(), third.turn()));
        drop((second, third, other));
        assert!(table.0.is_empty());
    }

    #[test]
    fn absence_needs_an_earlier_join_and_an_unchanged_revision() {
        let table = Coalesce::default();
        let first = table.join("volume").unwrap();
        let early = table.join("volume").unwrap();
        let turn = first.turn().try_lock().unwrap();
        first.begin_read();
        let late = table.join("volume").unwrap();
        first.record_absence(7);
        drop(turn);
        let turn = early.turn().try_lock().unwrap();
        assert!(early.shares_absence(7));
        assert!(!early.shares_absence(8));
        drop(turn);
        let turn = late.turn().try_lock().unwrap();
        assert!(!late.shares_absence(7));
        // A cancelled or failed read invalidates the previous absence.
        late.begin_read();
        drop(turn);
        drop(late);
        let _turn = early.turn().try_lock().unwrap();
        assert!(!early.shares_absence(7));
        assert!(!early.shares_absence(NO_ABSENCE));
    }
}
