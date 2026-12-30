//! Byte-bounded second-chance queue for verified hybrid hits. Entries own
//! their bytes. The queue keeps only weak references, so invalidation and
//! replacement immediately retire the corresponding generation.
use super::*;
use mount_rs_core::park_cell::ParkCell;
use std::collections::VecDeque;

// Cover the default chunk size while bounding the copy on the async read path.
const MAX_HOT_PAYLOAD: usize = 64 << 10;

#[derive(Default)]
pub(super) struct Slot {
    data: arc_swap::ArcSwapOption<Vec<u8>>,
    referenced: AtomicBool,
}
impl Slot {
    pub fn get(&self) -> Option<Vec<u8>> {
        let data = self.data.load();
        let bytes = data.as_ref()?;
        self.referenced.store(true, Ordering::Relaxed);
        Some((**bytes).clone())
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
    pub fn admit(&self, entry: &Arc<Entry>, bytes: &[u8]) {
        let Some(hot) = entry.source.hot_slot() else {
            return;
        };
        let charge = entry.size as usize;
        if charge > self.limit || charge > HEADER + MAX_HOT_PAYLOAD {
            return;
        }
        // Avoid parking an async executor for a best-effort promotion.
        let Some(Ok(mut queue)) = self.queue.try_lock() else {
            return;
        };
        if hot.data.load().is_some() {
            return;
        }
        let target = self.limit - charge;
        if queue.used > target {
            // A single scan must not push out a frequently read working set.
            // Admit on the second probe when the queue is already full.
            if !hot.referenced.swap(true, Ordering::Relaxed)
                && queue
                    .order
                    .front()
                    .is_some_and(|(item, _)| item.strong_count() != 0)
            {
                return;
            }
            // Bound the work per read even if every entry has been touched.
            for _ in 0..32 {
                let Some((weak, size)) = queue.order.pop_front() else {
                    break;
                };
                if let Some(victim) = weak.upgrade()
                    && let Some(slot) = victim.source.hot_slot()
                {
                    if slot.referenced.swap(false, Ordering::Relaxed) {
                        queue.order.push_back((weak, size));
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
                return;
            }
        }
        queue.used += charge;
        queue.order.push_back((Arc::downgrade(entry), charge));
        hot.referenced.store(false, Ordering::Relaxed);
        hot.data.store(Some(Arc::new(bytes.to_vec())));
    }
}
