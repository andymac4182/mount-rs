//! Byte-bounded second-chance queue for verified hybrid hits. Entries own
//! their bytes. The queue keeps only weak references, so invalidation and
//! replacement immediately retire the corresponding generation.
use super::*;
use mount_rs_core::park_cell::ParkCell;
use std::collections::VecDeque;

// Consecutive ranges often use the same block. Remember one short ID and
// its derived filename per thread. Always check the live store index for
// the entry and its bytes, including after a delete or a change of scope.
const SHORT_ID: usize = 96;
struct RecentKey {
    len: u8,
    id: [u8; SHORT_ID],
    key: [u8; 64],
}

pub(super) fn recent_key(id: &BlockId) -> Option<[u8; 64]> {
    thread_local! {
        static LAST: std::cell::RefCell<Option<RecentKey>> = const { std::cell::RefCell::new(None) };
    }
    let bytes = id.0.as_bytes();
    if bytes.len() > SHORT_ID {
        return None;
    }
    LAST.try_with(|last| {
        let slot = &mut *last.borrow_mut();
        if let Some(saved) = slot
            && &saved.id[..saved.len as usize] == bytes
        {
            return saved.key;
        }
        let key = encode_key(id);
        let mut saved = RecentKey {
            len: bytes.len() as u8,
            id: [0; SHORT_ID],
            key,
        };
        saved.id[..bytes.len()].copy_from_slice(bytes);
        *slot = Some(saved);
        key
    })
    .ok()
}

// Use the same per-thread counter assignment as the per-drive RAM cache.
#[derive(Default)]
pub(super) struct Counters([ReadLane; crate::READ_LANES]);

#[derive(Default)]
#[repr(align(128))]
struct ReadLane {
    hits: AtomicU64,
    service_ns: AtomicU64,
}

impl Counters {
    pub(super) fn record(&self, hits: u64, started: std::time::Instant) {
        let lane = &self.0[crate::read_lane()];
        lane.hits.fetch_add(hits, Ordering::Relaxed);
        lane.service_ns
            .fetch_add(elapsed_ns(started), Ordering::Relaxed);
    }

    pub(super) fn add_to(&self, stats: &mut DiskCacheStats) {
        for lane in &self.0 {
            let hits = lane.hits.load(Ordering::Relaxed);
            stats.hits = stats.hits.saturating_add(hits);
            stats.hot_hits = stats.hot_hits.saturating_add(hits);
            stats.read_service_nanoseconds = stats
                .read_service_nanoseconds
                .saturating_add(lane.service_ns.load(Ordering::Relaxed));
        }
    }
}

// Cover the default chunk size while bounding the copy on the async read path.
const MAX_HOT_PAYLOAD: usize = 64 << 10;

#[derive(Default)]
pub(super) struct Slot {
    data: arc_swap::ArcSwapOption<Vec<u8>>,
    referenced: AtomicBool,
    // Set under the queue lock. A reservation stays charged and cannot be
    // evicted while its payload is being copied outside the critical section.
    promoting: AtomicBool,
}
impl Slot {
    fn publish(&self, bytes: &[u8]) {
        self.data.store(Some(Arc::new(bytes.to_vec())));
        self.promoting.store(false, Ordering::Release);
    }

    pub fn load(&self) -> arc_swap::Guard<Option<Arc<Vec<u8>>>> {
        let bytes = self.data.load();
        if bytes.is_some() {
            self.referenced.store(true, Ordering::Relaxed);
        }
        bytes
    }
}
#[derive(Default)]
struct Queue {
    used: usize,
    order: VecDeque<(Weak<Entry>, usize)>,
}
pub(super) struct HotCache {
    limit: usize,
    queue: ParkCell<Queue>,
}
impl HotCache {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            queue: Default::default(),
        }
    }
    pub fn admit(&self, entry: &Arc<Entry>, bytes: &[u8], reuse_gap: u64) {
        if let Some(slot) = self.reserve(entry, reuse_gap) {
            // Keep the entry alive but let other promotions proceed during
            // the allocation and copy. A hot read needs only the data slot.
            slot.publish(bytes);
        }
    }

    fn reserve<'a>(&self, entry: &'a Arc<Entry>, reuse_gap: u64) -> Option<&'a Slot> {
        let hot = entry.source.hot_slot()?;
        let charge = entry.size as usize;
        if charge > self.limit || charge > HEADER + MAX_HOT_PAYLOAD {
            return None;
        }
        // Avoid parking an async executor for a best-effort promotion.
        let mut queue = self.queue.try_lock()?.ok()?;
        if hot.promoting.load(Ordering::Acquire) || hot.data.load().is_some() {
            return None;
        }
        let target = self.limit - charge;
        if queue.used > target {
            // A single scan must not push out a frequently read working set.
            // Wait for reuse before replacing a live entry.
            if !hot.referenced.swap(true, Ordering::Relaxed)
                && queue
                    .order
                    .front()
                    .is_some_and(|(item, _)| item.strong_count() != 0)
            {
                return None;
            }
            // Bound the work per read even if every entry has been touched.
            for _ in 0..32 {
                let Some((weak, size)) = queue.order.pop_front() else {
                    break;
                };
                if let Some(victim) = weak.upgrade()
                    && let Some(slot) = victim.source.hot_slot()
                {
                    if slot.promoting.load(Ordering::Acquire)
                        || slot.referenced.swap(false, Ordering::Relaxed)
                    {
                        queue.order.push_back((weak, size));
                        // A long interval suggests a scan wider than the queue.
                        // Stop at one second chance. A quickly reused key (or
                        // a one-slot cache) can still displace the old set.
                        if queue.order.len() > 1 && reuse_gap > queue.order.len() as u64 {
                            return None;
                        }
                        continue;
                    }
                    slot.data.store(None);
                }
                queue.used -= size;
                if queue.used <= target {
                    break;
                }
            }
            if queue.used > target {
                return None;
            }
        }
        queue.used += charge;
        queue.order.push_back((Arc::downgrade(entry), charge));
        hot.referenced.store(false, Ordering::Relaxed);
        hot.promoting.store(true, Ordering::Relaxed);
        Some(hot)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CHARGE: usize = HEADER + 1;

    #[test]
    fn last_key_checks_the_entire_id_and_bypasses_oversize_ids() {
        let reader = Reader {
            hot: Some(Arc::new(HotCache::new(4096))),
            ..Default::default()
        };
        for text in [
            String::new(),
            "same".into(),
            "same\0".into(),
            "same".into(),
            "name".into(),
            "é".repeat(SHORT_ID / 2),
            "x".repeat(SHORT_ID + 1),
        ] {
            let id = BlockId(text);
            let expected = digest(id.0.as_bytes());
            for _ in 0..2 {
                assert_eq!(reader.lookup_key(&id), expected.as_bytes());
            }
            assert_eq!(recent_key(&id).is_some(), id.0.len() <= SHORT_ID);
        }
    }

    fn entry(row: i64) -> Arc<Entry> {
        Arc::new(Entry {
            touched: AtomicU64::new(0),
            size: CHARGE as u64,
            source: Source::inline(row),
        })
    }

    fn read(entry: &Entry) -> Option<Vec<u8>> {
        entry.source.hot_slot().unwrap().load().as_deref().cloned()
    }

    #[test]
    fn pending_copy_keeps_one_charge_and_allows_other_promotions() {
        let cache = HotCache::new(2 * CHARGE);
        let (a, b, c) = (entry(1), entry(2), entry(3));
        let pending = cache.reserve(&a, 1).unwrap();
        assert!(cache.reserve(&a, 1).is_none());
        assert!(read(&a).is_none());
        cache.admit(&b, b"b", 1);
        assert_eq!(read(&b).unwrap(), b"b");
        // With A still copying, the only possible victim is B.
        cache.admit(&c, b"c", 1);
        cache.admit(&c, b"c", 1);
        pending.publish(b"a");
        assert_eq!(read(&a).unwrap(), b"a");
        assert_eq!(read(&c).unwrap(), b"c");
        assert!(read(&b).is_none());
        let queue = cache.queue.lock().unwrap();
        assert_eq!(queue.used, 2 * CHARGE);
        assert_eq!(queue.order.len(), 2);
    }

    #[test]
    fn broad_scan_defers_at_recent_entry_but_short_reuse_can_replace_it() {
        let cache = HotCache::new(2 * CHARGE);
        let (a, b, c) = (entry(1), entry(2), entry(3));
        cache.admit(&a, b"a", 1);
        cache.admit(&b, b"b", 1);
        assert!(read(&a).is_some() && read(&b).is_some());
        cache.admit(&c, b"c", 3);
        cache.admit(&c, b"c", 3);
        assert!(read(&c).is_none());
        assert!(read(&a).is_some() && read(&b).is_some());
        cache.admit(&c, b"c", 1);
        assert_eq!(read(&c).unwrap(), b"c");
        assert_ne!(read(&a).is_some(), read(&b).is_some());
    }
}
