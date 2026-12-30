//! The peer client's shared tables.  Each is one published immutable value
//! that readers load and writers replace with a compare-and-swap, so no
//! caller ever waits behind another one's turn.
//!
//! Destination and dial directories can hold tens of thousands of links.
//! Persistent maps share untouched branches across snapshots, so publishing
//! one connection does not clone all existing entries. The much smaller
//! rotation drain list remains a bounded vector.
use super::{ClientConnection, PeerDestination, PeerTransportError};
use arc_swap::ArcSwap;
use imbl::HashMap;
use mount_rs_core::turn_gate::TurnLock;
use std::sync::{Arc, Weak};

// A lookup borrows a plain PeerDestination without allocating.
type Directory<C> = HashMap<Arc<PeerDestination>, Arc<C>>;

/// The pooled connection of each destination.  Checkout is one load.
pub(super) struct PublishedPool<C = ClientConnection> {
    directory: ArcSwap<Directory<C>>,
}

impl<C> Default for PublishedPool<C> {
    fn default() -> Self {
        Self {
            directory: ArcSwap::default(),
        }
    }
}

impl<C> PublishedPool<C> {
    pub(super) fn get(&self, destination: &PeerDestination) -> Option<Arc<C>> {
        self.directory.load().get(destination).cloned()
    }

    /// Observe a pooled value without extending its lifetime after the read.
    pub(super) fn inspect<T>(
        &self,
        destination: &PeerDestination,
        read: impl FnOnce(&C) -> T,
    ) -> Option<T> {
        self.directory.load().get(destination).map(|c| read(c))
    }

    pub(super) fn values(&self) -> Vec<Arc<C>> {
        self.directory.load().values().cloned().collect()
    }

    /// Publish `connection` for `destination`, replacing any predecessor.
    ///
    /// Shutdown cancels and then sweeps the pool.  An insert that published
    /// after that sweep must not leave its connection behind, so the token is
    /// read again *after* publishing: either the sweep saw this entry, or
    /// this read sees the cancellation and takes the entry back out.
    pub(super) fn insert(
        &self,
        destination: &Arc<PeerDestination>,
        connection: Arc<C>,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> Result<(), PeerTransportError> {
        if cancel.is_cancelled() {
            return Err(PeerTransportError::Cancelled);
        }
        self.directory.rcu(|directory| {
            let mut next = HashMap::clone(directory);
            next.insert(Arc::clone(destination), Arc::clone(&connection));
            next
        });
        if cancel.is_cancelled() {
            self.remove_if_same(destination, &connection);
            return Err(PeerTransportError::Cancelled);
        }
        Ok(())
    }

    /// Unpublish `destination` only while it still holds `connection`.
    fn remove_if_same(&self, destination: &PeerDestination, connection: &Arc<C>) {
        loop {
            let current = self.directory.load_full();
            if !current
                .get(destination)
                .is_some_and(|found| Arc::ptr_eq(found, connection))
            {
                return;
            }
            let mut next = HashMap::clone(&current);
            next.remove(destination);
            if self.replace(&current, next) {
                return;
            }
        }
    }

    /// Unpublish `destination`.  Of several racing removers exactly one is
    /// handed the connection.
    pub(super) fn remove(&self, destination: &PeerDestination) -> Option<Arc<C>> {
        loop {
            let current = self.directory.load_full();
            current.get(destination)?;
            let mut next = HashMap::clone(&current);
            let removed = next.remove(destination);
            if self.replace(&current, next) {
                return removed;
            }
        }
    }

    /// Unpublish every connection `predicate` accepts.  Each one is handed
    /// to exactly one remover.
    pub(super) fn remove_matching(&self, predicate: impl Fn(&C) -> bool) -> Vec<Arc<C>> {
        loop {
            let current = self.directory.load_full();
            let mut removed = Vec::new();
            let mut next = HashMap::new();
            for (destination, connection) in current.iter() {
                if predicate(connection) {
                    removed.push(Arc::clone(connection));
                } else {
                    next.insert(Arc::clone(destination), Arc::clone(connection));
                }
            }
            if removed.is_empty() || self.replace(&current, next) {
                return removed;
            }
        }
    }

    fn replace(&self, current: &Arc<Directory<C>>, next: Directory<C>) -> bool {
        let previous = self.directory.compare_and_swap(current, Arc::new(next));
        Arc::ptr_eq(&previous, current)
    }
}

// A successful dial shares its immutable key with the published pool and
// the connection. Keeping that key alive never keeps the gate alive.
pub(super) type DialEntry = TurnLock<Arc<PeerDestination>>;

/// One dial gate per destination.  The table holds only weak markers: a gate
/// lives exactly as long as the dialing caller or its waiters, so a
/// cancelled dial cannot retire a gate that still has a waiter.
pub(super) type DialLocks = ArcSwap<HashMap<Arc<PeerDestination>, Weak<DialEntry>>>;

/// The dial gate of `destination`, creating it if no caller holds one.
///
/// Two callers that both find no live gate each try to publish their own;
/// one publication wins and the other caller retries and receives the
/// winner's gate, so a destination never has two live gates.
pub(super) fn acquire_dial_entry<C>(
    locks: &DialLocks,
    pool: &PublishedPool<C>,
    destination: &PeerDestination,
    max_destinations: usize,
) -> Result<Arc<DialEntry>, PeerTransportError> {
    loop {
        let current = locks.load();
        let existing = current.get_key_value(destination);
        if let Some((_, gate)) = existing
            && let Some(live) = gate.upgrade()
        {
            return Ok(live);
        }
        let full = existing.is_none() && current.len() >= max_destinations;
        if full {
            // A snapshot can establish that the table is full without
            // copying keys and weak handles just to reject a caller.
            let published = pool.directory.load();
            // If published destinations alone exhaust the limit, no
            // unlisted destination can enter, even if all gates expired.
            if published.len() >= max_destinations && !published.contains_key(destination) {
                return Err(PeerTransportError::Capacity);
            }
            if current
                .iter()
                .all(|(peer, gate)| gate.strong_count() > 0 || published.contains_key(peer))
            {
                return Err(PeerTransportError::Capacity);
            }
        }
        let mut next = HashMap::clone(&current);
        if full {
            // A dial can publish between the snapshot and its last
            // strong reference disappearing. Check again before removal.
            next.retain(|peer, gate| {
                gate.strong_count() > 0 || pool.inspect(peer, |_| ()).is_some()
            });
            if next.len() >= max_destinations {
                return Err(PeerTransportError::Capacity);
            }
        }
        let key =
            existing.map_or_else(|| Arc::new(destination.clone()), |(key, _)| Arc::clone(key));
        let gate = Arc::new(TurnLock::new(Arc::clone(&key)));
        next.insert(key, Arc::downgrade(&gate));
        let previous = locks.compare_and_swap(&current, Arc::new(next));
        if Arc::ptr_eq(&previous, &current) {
            return Ok(gate);
        }
    }
}

/// A connection that still carries streams under a superseded local
/// identity.
pub(super) struct Draining<C> {
    pub(super) connection: Weak<C>,
    pub(super) local_generation: u64,
}

impl<C> Clone for Draining<C> {
    fn clone(&self) -> Self {
        Self {
            connection: Weak::clone(&self.connection),
            local_generation: self.local_generation,
        }
    }
}

/// What [`DrainSet::admit`] did with a connection.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum DrainAdmission {
    /// Newly added: this caller, and no other, starts its drain.
    Added,
    /// Already draining.
    Present,
    /// The set holds its maximum of live connections.
    Full,
}

/// The bounded set of draining connections.  No published value ever holds
/// more than `max` entries, whatever the interleaving of callers.
pub(super) struct DrainSet<C = ClientConnection> {
    entries: ArcSwap<Vec<Draining<C>>>,
}

impl<C> Default for DrainSet<C> {
    fn default() -> Self {
        Self {
            entries: ArcSwap::default(),
        }
    }
}

impl<C> DrainSet<C> {
    pub(super) fn admit(
        &self,
        connection: &Arc<C>,
        local_generation: u64,
        max: usize,
    ) -> DrainAdmission {
        loop {
            let current = self.entries.load_full();
            let mut next: Vec<Draining<C>> = current
                .iter()
                .filter(|entry| entry.connection.strong_count() > 0)
                .cloned()
                .collect();
            if next
                .iter()
                .any(|entry| std::ptr::eq(entry.connection.as_ptr(), Arc::as_ptr(connection)))
            {
                return DrainAdmission::Present;
            }
            if next.len() >= max {
                return DrainAdmission::Full;
            }
            next.push(Draining {
                connection: Arc::downgrade(connection),
                local_generation,
            });
            let previous = self.entries.compare_and_swap(&current, Arc::new(next));
            if Arc::ptr_eq(&previous, &current) {
                return DrainAdmission::Added;
            }
        }
    }

    /// Remove and return every live connection older than `generation`.
    /// Each is returned to exactly one caller.
    pub(super) fn retire_before(&self, generation: u64) -> Vec<Arc<C>> {
        loop {
            let current = self.entries.load_full();
            let mut retired = Vec::new();
            let mut kept = Vec::new();
            for entry in current.iter() {
                if entry.local_generation < generation {
                    retired.extend(entry.connection.upgrade());
                } else if entry.connection.strong_count() > 0 {
                    kept.push(entry.clone());
                }
            }
            if kept.len() == current.len() {
                return retired;
            }
            let previous = self.entries.compare_and_swap(&current, Arc::new(kept));
            if Arc::ptr_eq(&previous, &current) {
                return retired;
            }
        }
    }

    pub(super) fn live_count(&self) -> usize {
        self.entries
            .load()
            .iter()
            .filter(|entry| entry.connection.strong_count() > 0)
            .count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        Barrier,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };
    use tokio_util::sync::CancellationToken;

    fn destination(port: u16) -> PeerDestination {
        PeerDestination::new(
            std::net::SocketAddr::from(([127, 0, 0, 1], port)),
            "peer.test",
        )
    }

    #[test]
    fn one_new_destination_shares_the_rest_of_a_large_snapshot() {
        let pool = PublishedPool::default();
        let cancel = CancellationToken::new();
        for port in 1..=2048 {
            pool.insert(&Arc::new(destination(port)), Arc::new(port), &cancel)
                .unwrap();
        }
        let old = pool.directory.load_full();
        let next = Arc::new(destination(2049));
        pool.insert(&next, Arc::new(2049), &cancel).unwrap();
        assert_eq!(old.len(), 2048);
        assert!(!old.contains_key(next.as_ref()));
        assert_eq!(pool.inspect(&next, |value| *value), Some(2049));
        // A full table clone would retain every old value a second time.
        // Changes to a trie branch may retain a few of its neighbours.
        let shared = old.values().filter(|v| Arc::strong_count(v) == 1).count();
        assert!(shared > old.len() / 2);
        assert_eq!(pool.remove_matching(|port| *port % 2 == 0).len(), 1024);
        assert_eq!(pool.values().len(), 1025);
        assert_eq!(old.len(), 2048);
    }

    #[test]
    fn diagnostics_borrow_the_exact_published_connection() {
        let pool = PublishedPool::<u64>::default();
        let key = Arc::new(destination(1234));
        let other = PeerDestination::new(key.address, "other.test");
        let first = Arc::new(1);
        let cancel = CancellationToken::new();
        assert_eq!(pool.inspect(&key, |n| *n), None);
        pool.insert(&key, first.clone(), &cancel).unwrap();
        assert_eq!(pool.inspect(&other, |n| *n), None);
        assert_eq!(
            pool.inspect(&key, |n| {
                assert_eq!(Arc::strong_count(&first), 2);
                *n
            }),
            Some(1)
        );
        pool.insert(&key, Arc::new(2), &cancel).unwrap();
        assert_eq!(pool.inspect(&key, |n| *n), Some(2));
        assert_eq!(pool.remove(&key).as_deref(), Some(&2));
        assert_eq!(pool.inspect(&key, |n| *n), None);
    }

    /// Shutdown cancels and then sweeps.  Whatever the timing of a racing
    /// insert, nothing is pooled once both have returned, and a connection
    /// whose insert reported success was handed to the sweep.
    #[test]
    fn an_insert_racing_shutdown_never_outlives_the_sweep() {
        for round in 0..2_000_u64 {
            let pool = PublishedPool::<u64>::default();
            let cancel = CancellationToken::new();
            let inserters = 4_u64;
            let barrier = Barrier::new(inserters as usize + 1);
            let (inserted, swept) = std::thread::scope(|scope| {
                let handles: Vec<_> = (0..inserters)
                    .map(|index| {
                        let (pool, cancel, barrier) = (&pool, &cancel, &barrier);
                        scope.spawn(move || {
                            barrier.wait();
                            pool.insert(
                                &Arc::new(destination(index as u16 + 1)),
                                Arc::new(round * 10 + index),
                                cancel,
                            )
                            .is_ok()
                            .then_some(round * 10 + index)
                        })
                    })
                    .collect();
                barrier.wait();
                cancel.cancel();
                let swept: Vec<u64> = pool
                    .remove_matching(|_| true)
                    .into_iter()
                    .map(|value| *value)
                    .collect();
                let inserted: Vec<u64> = handles
                    .into_iter()
                    .filter_map(|handle| handle.join().unwrap())
                    .collect();
                (inserted, swept)
            });
            assert!(
                pool.values().is_empty(),
                "a connection stayed pooled after shutdown's sweep"
            );
            for value in inserted {
                assert!(
                    swept.contains(&value),
                    "insert succeeded but shutdown never saw the connection"
                );
            }
        }
    }

    /// Racing removers -- by destination and by predicate -- between them
    /// receive every inserted connection exactly once.
    #[test]
    fn each_removed_connection_goes_to_exactly_one_remover() {
        const DESTINATIONS: u16 = 16;
        for _ in 0..500 {
            let pool = PublishedPool::<u16>::default();
            let cancel = CancellationToken::new();
            for port in 1..=DESTINATIONS {
                pool.insert(&Arc::new(destination(port)), Arc::new(port), &cancel)
                    .unwrap();
            }
            let barrier = Barrier::new(6);
            let mut removed: Vec<u16> = std::thread::scope(|scope| {
                let mut handles = Vec::new();
                for _ in 0..3 {
                    let (pool, barrier) = (&pool, &barrier);
                    handles.push(scope.spawn(move || {
                        barrier.wait();
                        (1..=DESTINATIONS)
                            .filter_map(|port| pool.remove(&destination(port)))
                            .map(|value| *value)
                            .collect::<Vec<_>>()
                    }));
                }
                for parity in 0..3_u16 {
                    let (pool, barrier) = (&pool, &barrier);
                    handles.push(scope.spawn(move || {
                        barrier.wait();
                        pool.remove_matching(|value| value % 3 == parity)
                            .into_iter()
                            .map(|value| *value)
                            .collect::<Vec<_>>()
                    }));
                }
                handles
                    .into_iter()
                    .flat_map(|handle| handle.join().unwrap())
                    .collect()
            });
            removed.sort_unstable();
            assert_eq!(removed, (1..=DESTINATIONS).collect::<Vec<_>>());
            assert!(pool.values().is_empty());
        }
    }

    #[test]
    fn rejection_preserves_live_and_published_markers_and_admits_only_after_release() {
        let pool = PublishedPool::<usize>::default();
        let locks = DialLocks::default();
        let cancel = CancellationToken::new();
        let live = acquire_dial_entry(&locks, &pool, &destination(1), 2).unwrap();
        let published = acquire_dial_entry(&locks, &pool, &destination(2), 2).unwrap();
        pool.insert(&published.try_lock().unwrap(), Arc::new(22), &cancel)
            .unwrap();
        drop(published);
        let full = locks.load_full();
        for _ in 0..32 {
            assert!(matches!(
                acquire_dial_entry(&locks, &pool, &destination(3), 2),
                Err(PeerTransportError::Capacity)
            ));
            assert!(Arc::ptr_eq(&full, &locks.load()));
            let shared = acquire_dial_entry(&locks, &pool, &destination(1), 2).unwrap();
            assert!(Arc::ptr_eq(&shared, &live));
        }
        let redial = acquire_dial_entry(&locks, &pool, &destination(2), 2).unwrap();
        assert_eq!(**redial.try_lock().unwrap(), destination(2));
        drop(redial);
        drop(live);
        let added = acquire_dial_entry(&locks, &pool, &destination(3), 2).unwrap();
        assert_eq!(**added.try_lock().unwrap(), destination(3));
        assert_eq!(locks.load().len(), 2);
        assert!(locks.load().contains_key(&destination(2)));
        assert_eq!(*pool.get(&destination(2)).unwrap(), 22);
    }

    #[test]
    fn a_full_published_directory_still_allows_redial_and_reclaims_closed_peers() {
        let pool = PublishedPool::<usize>::default();
        let locks = DialLocks::default();
        let cancel = CancellationToken::new();
        for i in [1, 2] {
            let turn = acquire_dial_entry(&locks, &pool, &destination(i), 2).unwrap();
            pool.insert(&turn.try_lock().unwrap(), Arc::new(7), &cancel)
                .unwrap();
        }
        let full = locks.load_full();
        assert!(matches!(
            acquire_dial_entry(&locks, &pool, &destination(3), 2),
            Err(PeerTransportError::Capacity)
        ));
        assert!(Arc::ptr_eq(&full, &locks.load()));
        let again = acquire_dial_entry(&locks, &pool, &destination(2), 2).unwrap();
        assert!(pool.remove(&destination(1)).is_some());
        let admitted = acquire_dial_entry(&locks, &pool, &destination(3), 2).unwrap();
        assert_eq!(**admitted.try_lock().unwrap(), destination(3));
        assert!(Arc::ptr_eq(
            &again,
            &acquire_dial_entry(&locks, &pool, &destination(2), 2).unwrap()
        ));
    }

    #[test]
    fn publication_and_redial_share_the_key_without_retaining_the_gate() {
        let pool = PublishedPool::<u64>::default();
        let locks = DialLocks::default();
        let cancel = CancellationToken::new();
        let address = destination(1);
        let first = acquire_dial_entry(&locks, &pool, &address, 2).unwrap();
        let key = Arc::clone(&first.try_lock().unwrap());
        pool.insert(&key, Arc::new(1), &cancel).unwrap();
        let marker = Arc::downgrade(&first);
        drop(first);
        assert!(marker.upgrade().is_none());

        // Publishing a second peer copies both tables. The original name
        // stays shared, including when the first peer needs a fresh gate.
        let second = acquire_dial_entry(&locks, &pool, &destination(2), 2).unwrap();
        pool.insert(&second.try_lock().unwrap(), Arc::new(2), &cancel)
            .unwrap();
        assert!(Arc::ptr_eq(
            pool.directory.load().get_key_value(&address).unwrap().0,
            &key
        ));
        assert!(Arc::ptr_eq(
            locks.load().get_key_value(&address).unwrap().0,
            &key
        ));
        let again = acquire_dial_entry(&locks, &pool, &address, 2).unwrap();
        assert!(Arc::ptr_eq(&again.try_lock().unwrap(), &key));
        drop(again);
        assert!(matches!(
            acquire_dial_entry(&locks, &pool, &destination(3), 2),
            Err(PeerTransportError::Capacity)
        ));
        pool.remove(&address).unwrap();
        // Retaining the first key alone must not reserve destination capacity.
        assert!(acquire_dial_entry(&locks, &pool, &destination(3), 2).is_ok());
        assert_eq!(key.as_ref(), &address);
    }

    /// Many callers asking for one destination's gate at once all receive
    /// the same gate, and the destination cap holds for the others.
    #[test]
    fn racing_callers_share_one_dial_gate_and_the_cap_holds() {
        for _ in 0..500 {
            let locks = DialLocks::default();
            let pool = PublishedPool::<u8>::default();
            let barrier = Barrier::new(8);
            let gates: Vec<_> = std::thread::scope(|scope| {
                let handles: Vec<_> = (0..8_u16)
                    .map(|index| {
                        let (locks, pool, barrier) = (&locks, &pool, &barrier);
                        scope.spawn(move || {
                            barrier.wait();
                            // Four callers share destination 1; the other
                            // four ask for four more with room for two.
                            let port = if index < 4 { 1 } else { index };
                            (port, acquire_dial_entry(locks, pool, &destination(port), 3))
                        })
                    })
                    .collect();
                handles
                    .into_iter()
                    .map(|handle| handle.join().unwrap())
                    .collect()
            });
            let shared: Vec<_> = gates
                .iter()
                .filter(|(port, _)| *port == 1)
                .filter_map(|(_, gate)| gate.as_ref().ok())
                .collect();
            for gate in &shared {
                assert!(Arc::ptr_eq(gate, shared[0]), "two live gates for one peer");
            }
            let live = gates.iter().filter(|(_, gate)| gate.is_ok()).count();
            assert!(locks.load().len() <= 3, "destination cap exceeded");
            // Destination 1 is granted unless the others filled the table
            // first; in every case at most three destinations hold a gate.
            let distinct: std::collections::HashSet<_> = gates
                .iter()
                .filter(|(_, gate)| gate.is_ok())
                .map(|(port, _)| *port)
                .collect();
            assert!(distinct.len() <= 3, "{distinct:?} of {live} live");
        }
    }

    /// The drain set never holds more than its maximum, a connection is
    /// added once, and a retired connection is returned to one caller.
    #[test]
    fn the_drain_bound_holds_under_concurrent_admission_and_retirement() {
        const MAX: usize = 4;
        for _ in 0..300 {
            let set = DrainSet::<usize>::default();
            let connections: Vec<Arc<usize>> = (0..12).map(Arc::new).collect();
            let added = AtomicUsize::new(0);
            let over = AtomicBool::new(false);
            let barrier = Barrier::new(9);
            let retired: Vec<usize> = std::thread::scope(|scope| {
                for thread in 0..6 {
                    let (set, connections, added, over, barrier) =
                        (&set, &connections, &added, &over, &barrier);
                    scope.spawn(move || {
                        barrier.wait();
                        for step in 0..connections.len() {
                            // Every connection is offered by several threads.
                            let connection = &connections[(step + thread) % connections.len()];
                            if set.admit(connection, 1, MAX) == DrainAdmission::Added {
                                added.fetch_add(1, Ordering::SeqCst);
                            }
                            if set.entries.load().len() > MAX || set.live_count() > MAX {
                                over.store(true, Ordering::SeqCst);
                            }
                        }
                    });
                }
                let handles: Vec<_> = (0..3)
                    .map(|_| {
                        let (set, barrier) = (&set, &barrier);
                        scope.spawn(move || {
                            barrier.wait();
                            let mut retired = Vec::new();
                            for _ in 0..20 {
                                retired.extend(set.retire_before(2).into_iter().map(|c| *c));
                                std::thread::yield_now();
                            }
                            retired
                        })
                    })
                    .collect();
                handles
                    .into_iter()
                    .flat_map(|handle| handle.join().unwrap())
                    .collect()
            });
            assert!(!over.load(Ordering::SeqCst), "more than {MAX} draining");
            let mut retired = retired;
            retired.extend(set.retire_before(2).into_iter().map(|c| *c));
            // Every successful admission is retired exactly once.
            assert_eq!(retired.len(), added.load(Ordering::SeqCst));
        }
    }
}
