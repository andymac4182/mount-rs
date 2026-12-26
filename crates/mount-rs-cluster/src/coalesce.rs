//! Lets concurrent callers working on one key share a single piece of work,
//! with no lock: in-flight keys sit in a fixed table of atomic slots probed
//! from the key's hash, and callers for a key take turns on its gate. The
//! first does the work; the rest find its result when their turn comes.
//!
//! Sharing is an optimisation, not an invariant. A caller that finds its
//! probe window full proceeds unshared, and two callers racing a finishing
//! one may each do the work.
use arc_swap::ArcSwapOption;
use mount_rs_core::turn_gate::TurnGate;
use std::sync::{
    Arc,
    atomic::{AtomicU64, AtomicUsize, Ordering},
};

const SLOTS: usize = 256;
const PROBE: usize = 8;
const NO_ABSENCE: u64 = u64::MAX;

struct Entry {
    key: String,
    turn: TurnGate,
    /// Callers sharing this entry. The one that takes it to zero frees the slot.
    sharers: AtomicUsize,
    // Only the turn holder starts a read and publishes its outcome. A new
    // caller can sample 'reads' at any time, including while Redis replies.
    reads: AtomicU64,
    absent_at: AtomicU64,
}

pub(crate) struct Coalesce {
    slots: Box<[ArcSwapOption<Entry>]>,
}

impl Default for Coalesce {
    fn default() -> Self {
        Self {
            slots: (0..SLOTS).map(|_| ArcSwapOption::empty()).collect(),
        }
    }
}

/// One caller's share of a key's work.
pub(crate) struct Share<'a> {
    slot: &'a ArcSwapOption<Entry>,
    entry: Arc<Entry>,
    reads_at_join: u64,
}

impl Coalesce {
    fn window(&self, key: &str) -> impl Iterator<Item = &ArcSwapOption<Entry>> {
        use std::hash::{DefaultHasher, Hash, Hasher};
        let mut hasher = DefaultHasher::new();
        key.hash(&mut hasher);
        let start = hasher.finish() as usize;
        (0..PROBE).map(move |step| &self.slots[start.wrapping_add(step) % SLOTS])
    }

    pub(crate) fn join(&self, key: &str) -> Option<Share<'_>> {
        for slot in self.window(key) {
            if let Some(entry) = slot.load_full()
                && entry.key == key
            {
                return Some(Share::new(slot, entry));
            }
        }
        let mut mine: Option<Arc<Entry>> = None;
        for slot in self.window(key) {
            loop {
                let current = slot.load();
                match &*current {
                    Some(entry) if entry.key == key => {
                        return Some(Share::new(slot, Arc::clone(entry)));
                    }
                    Some(_) => break,
                    None => {
                        let entry = Arc::clone(mine.get_or_insert_with(|| {
                            Arc::new(Entry {
                                key: key.to_owned(),
                                turn: TurnGate::new(),
                                sharers: AtomicUsize::new(0),
                                reads: AtomicU64::new(0),
                                absent_at: AtomicU64::new(NO_ABSENCE),
                            })
                        }));
                        if slot
                            .compare_and_swap(&current, Some(Arc::clone(&entry)))
                            .is_none()
                        {
                            return Some(Share::new(slot, entry));
                        }
                    }
                }
            }
        }
        None
    }
}

impl<'a> Share<'a> {
    fn new(slot: &'a ArcSwapOption<Entry>, entry: Arc<Entry>) -> Self {
        entry.sharers.fetch_add(1, Ordering::AcqRel);
        let reads_at_join = entry.reads.load(Ordering::SeqCst);
        Self {
            slot,
            entry,
            reads_at_join,
        }
    }

    pub(crate) fn turn(&self) -> &TurnGate {
        &self.entry.turn
    }

    /// Under the turn, share only a read started *after* this caller joined.
    /// Redis could already have read an empty key when a new caller arrives.
    pub(crate) fn shares_absence(&self, revision: u64) -> bool {
        revision != NO_ABSENCE
            && self.entry.absent_at.load(Ordering::Relaxed) == revision
            && self.entry.reads.load(Ordering::Relaxed) != self.reads_at_join
    }

    pub(crate) fn begin_read(&self) {
        // Even an error or cancellation supersedes an earlier observation.
        self.entry.absent_at.store(NO_ABSENCE, Ordering::Relaxed);
        self.entry.reads.fetch_add(1, Ordering::SeqCst);
    }

    pub(crate) fn record_absence(&self, revision: u64) {
        self.entry.absent_at.store(revision, Ordering::Relaxed);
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
        let table = Coalesce::default();
        let first = table.join("volume").unwrap();
        let second = table.join("volume").unwrap();
        let other = table.join("other").unwrap();
        assert!(Arc::ptr_eq(&first.entry, &second.entry));
        assert!(!Arc::ptr_eq(&first.entry, &other.entry));
        let turn = first.turn().try_lock().unwrap();
        assert!(second.turn().try_lock().is_none());
        assert!(other.turn().try_lock().is_some());
        drop(turn);
        drop(first);
        // Still shared by `second`: a newcomer joins the same entry.
        let third = table.join("volume").unwrap();
        assert!(Arc::ptr_eq(&second.entry, &third.entry));
        drop((second, third, other));
        assert!(table.slots.iter().all(|slot| slot.load().is_none()));
    }
}
