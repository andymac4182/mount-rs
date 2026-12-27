//! Immutable advisory route snapshots. Readers do not take a map mutex.
use crate::{VolumeRoute, transport::PeerDestination};
use arc_swap::ArcSwap;
use mesh_cache::expiry::ExpiryHint;
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::time::Instant;

pub(crate) struct CachedRoute {
    born: Instant,
    last_use_ns: AtomicU64,
    pub(crate) route: VolumeRoute,
    // The pool key belongs to this immutable route, never to a connection.
    pub(crate) destination: PeerDestination,
    pub(crate) header: Option<http::HeaderValue>,
    initial_expiry: Instant,
    extension_ns: AtomicU64,
}
impl CachedRoute {
    fn expires_at(&self) -> Instant {
        let extra = self.extension_ns.load(Ordering::Acquire);
        if extra == 0 {
            self.initial_expiry
        } else {
            self.initial_expiry + Duration::from_nanos(extra)
        }
    }

    // An entry can only extend its initial deadline. Compare the cutoff
    // inside the CAS so a racing confirmation cannot reopen an older window.
    fn extend_before(&self, until: Instant, cutoff: Instant) -> bool {
        let elapsed = until.saturating_duration_since(self.initial_expiry);
        let Ok(next) = u64::try_from(elapsed.as_nanos()) else {
            // After 584 years on one entry use a fresh registry lookup.
            return false;
        };
        let _ = self
            .extension_ns
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |old| {
                (old < next && self.initial_expiry + Duration::from_nanos(old) <= cutoff)
                    .then_some(next)
            });
        true
    }

    // Renewal may extend expiry without a new registry lookup. Equal clock
    // ticks cannot prove that this entry was created after the caller began.
    pub(crate) fn published_after(&self, since: Instant) -> bool {
        self.born > since
    }
    fn can_refresh(&self, now: Instant, idle: Duration) -> bool {
        now < self.expires_at()
            && now.saturating_duration_since(
                self.born + Duration::from_nanos(self.last_use_ns.load(Ordering::Relaxed)),
            ) < idle
    }
    pub(crate) fn confirm(&self, started: Instant, ttl: Duration) -> bool {
        let now = Instant::now();
        if now >= self.expires_at() || now >= started + ttl {
            return false;
        }
        let until = started + ttl;
        self.extend_before(until, until)
    }
}

pub(crate) enum Publication {
    Inserted(Arc<CachedRoute>),
    Superseded(Arc<CachedRoute>),
    Uncached(Arc<CachedRoute>),
}

// Publishing or invalidating one route copies a snapshot. Keep the
// unchanged names shared with its readers instead of reallocating each one.
type Routes = BTreeMap<Arc<str>, Arc<CachedRoute>>;
// Publish the bound and the entries in the same compare-and-swap. Renew
// and confirm only extend lifetimes. Removing an entry or extending it
// can therefore trigger an early sweep but never delay one.
#[derive(Clone, Default)]
struct Snapshot {
    entries: Routes,
    expiry: ExpiryHint<Instant>,
}

impl std::ops::Deref for Snapshot {
    type Target = Routes;

    fn deref(&self) -> &Self::Target {
        &self.entries
    }
}

#[derive(Default)]
pub(crate) struct RouteCache {
    routes: ArcSwap<Snapshot>,
    // An older negative observation must not outlive any intervening cache
    // publication or invalidation. Unrelated changes merely cost a reread.
    revision: AtomicU64,
}
impl RouteCache {
    pub(crate) fn revision(&self) -> u64 {
        self.revision.load(Ordering::Acquire)
    }
    pub(crate) fn get(&self, volume: &str, now: Instant) -> Option<Arc<CachedRoute>> {
        self.routes
            .load()
            .get(volume)
            .filter(|entry| now < entry.expires_at())
            .cloned()
    }
    pub(crate) fn can_refresh(
        &self,
        entry: &Arc<CachedRoute>,
        now: Instant,
        idle: Duration,
    ) -> bool {
        // A streaming response may still hold a removed or replaced entry.
        // Only the exact snapshot currently serving lookups needs a Redis read.
        entry.can_refresh(now, idle)
            && self
                .routes
                .load()
                .get(entry.route.volume.as_str())
                .is_some_and(|current| Arc::ptr_eq(current, entry))
    }
    /// Keep the TTL and the next check on the same clock. Sleeping a full
    /// interval after Redis replies would charge two round trips against
    /// one TTL. Skip missed periods instead of issuing catch-up reads.
    pub(crate) async fn refresh_while_active<
        F: Future<Output = Result<bool, crate::RegistryError>>,
    >(
        cache: Weak<Self>,
        entry: Weak<CachedRoute>,
        mut started: Instant,
        interval: Duration,
        ttl: Duration,
        idle: Duration,
        mut matches: impl FnMut() -> F,
    ) {
        loop {
            let due = started + interval;
            let now = Instant::now();
            tokio::time::sleep_until(if due <= now { now + interval } else { due }).await;
            let (Some(entry), Some(cache)) = (entry.upgrade(), cache.upgrade()) else {
                return;
            };
            started = Instant::now();
            if !cache.can_refresh(&entry, started, idle) {
                return;
            }
            match matches().await {
                Ok(true) if entry.confirm(started, ttl) => {}
                Ok(false) => {
                    cache.discard_entry(&entry);
                    return;
                }
                _ => return,
            }
        }
    }

    pub(crate) fn get_active(&self, volume: &str, now: Instant) -> Option<Arc<CachedRoute>> {
        let snapshot = self.routes.load();
        let entry = snapshot.get(volume)?;
        if now >= entry.expires_at() {
            return None;
        }
        entry.last_use_ns.fetch_max(
            now.saturating_duration_since(entry.born).as_nanos() as u64,
            Ordering::Relaxed,
        );
        Some(entry.clone())
    }
    #[cfg(test)]
    pub(crate) fn insert(
        &self,
        route: VolumeRoute,
        expires: Instant,
        maximum: usize,
    ) -> Arc<CachedRoute> {
        match self.publish(route, expires, maximum) {
            Publication::Inserted(entry)
            | Publication::Superseded(entry)
            | Publication::Uncached(entry) => entry,
        }
    }

    #[cfg(test)]
    pub(crate) fn publish(
        &self,
        route: VolumeRoute,
        expires: Instant,
        maximum: usize,
    ) -> Publication {
        let record = crate::RouteRecord::new("test", &route).unwrap();
        self.publish_record(route, &record, expires, maximum)
    }

    pub(crate) fn publish_record(
        &self,
        route: VolumeRoute,
        record: &crate::RouteRecord,
        expires: Instant,
        maximum: usize,
    ) -> Publication {
        let entry = Arc::new(CachedRoute {
            born: Instant::now(),
            last_use_ns: AtomicU64::new(0),
            header: record
                .encoded
                .get(crate::ROUTE_PREFIX_BYTES..)
                .and_then(|json| json.parse().ok()),
            destination: PeerDestination::new(route.address, route.tls_server_name.clone()),
            route,
            initial_expiry: expires,
            extension_ns: AtomicU64::new(0),
        });
        let route = &entry.route;
        let mut current = self.routes.load();
        loop {
            let now = Instant::now();
            // A delayed reply must not displace a live successor or
            // shorten a newer observation of the exact same route.
            if let Some(winner) = current.get(route.volume.as_str()) {
                let until = winner.expires_at();
                if now < until
                    && (winner.route.fence > route.fence
                        || (expires < until && winner.route == *route))
                {
                    return Publication::Superseded(winner.clone());
                }
            } else if expires <= now && current.len() >= maximum {
                // A slow positive read can still serve this caller and must
                // supersede any in-flight negative observation. Avoid copying
                // a full map or evicting a live route for an expired result.
                self.revision.fetch_add(1, Ordering::Release);
                return Publication::Uncached(entry);
            }

            let mut routes = (**current).clone();
            if routes.expiry.due(now) {
                let mut live = ExpiryHint::default();
                routes
                    .entries
                    .retain(|_, entry| live.retain_if(now, entry.expires_at(), || true));
                routes.expiry = live;
            }
            if routes.len() >= maximum && !routes.contains_key(route.volume.as_str()) {
                routes.entries.pop_first();
            }
            routes.expiry.observe(expires);
            routes
                .entries
                .insert(Arc::from(route.volume.as_str()), entry.clone());
            let previous = self.routes.compare_and_swap(&*current, Arc::new(routes));
            if Arc::ptr_eq(&previous, &current) {
                self.revision.fetch_add(1, Ordering::Release);
                return Publication::Inserted(entry);
            }
            current = previous;
        }
    }
    pub(crate) fn discard_entry(&self, expected: &Arc<CachedRoute>) {
        self.remove_if(&expected.route.volume, |entry| Arc::ptr_eq(entry, expected));
    }
    pub(crate) fn invalidate(&self, route: &VolumeRoute) {
        self.remove_if(&route.volume, |entry| entry.route == *route);
    }

    // Many in-flight requests can fail together. Copy the map only for a
    // matching entry, rechecking against any concurrent publication.
    fn remove_if(&self, volume: &str, matches: impl Fn(&Arc<CachedRoute>) -> bool) {
        let mut current = self.routes.load();
        while current.get(volume).is_some_and(&matches) {
            let mut routes = (**current).clone();
            routes.entries.remove(volume);
            let previous = self.routes.compare_and_swap(&*current, Arc::new(routes));
            if Arc::ptr_eq(&current, &previous) {
                break;
            }
            current = previous;
        }
        // A failed response can invalidate an entry while a lookup is in
        // flight, even if that entry is already gone from this snapshot.
        self.revision.fetch_add(1, Ordering::Release);
    }

    /// Renew only a still-present exact route after a trusted peer response.
    /// Never recreate an invalidated/evicted record or replace a new owner.
    pub(crate) fn renew(
        &self,
        route: &VolumeRoute,
        started: Instant,
        now: Instant,
        ttl: std::time::Duration,
    ) {
        let expires = started + ttl;
        if expires <= now {
            return;
        }
        let refresh_before = now + ttl / 2;
        let routes = self.routes.load();
        let Some(entry) = routes.get(route.volume.as_str()) else {
            return;
        };
        if entry.route != *route || entry.expires_at() > refresh_before {
            return;
        }
        // Route identity is immutable. Renew only this entry, without copying
        // the volume map. Concurrent invalidation/replacement can detach it;
        // updating a detached entry cannot resurrect it or affect its successor.
        entry.extend_before(expires, refresh_before);
        self.revision.fetch_add(1, Ordering::Release);
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    fn route(volume: String, fence: u64) -> VolumeRoute {
        VolumeRoute {
            volume,
            fence,
            node: "node".into(),
            boot: "boot".into(),
            registration: "registration".into(),
            address: "127.0.0.1:1234".parse().unwrap(),
            tls_server_name: "localhost".into(),
            protocols: crate::PeerProtocolRange::SUPPORTED,
        }
    }
    #[test]
    fn a_successor_gets_its_own_pool_key_and_old_readers_keep_theirs() {
        let cache = RouteCache::default();
        let expires = Instant::now() + Duration::from_secs(30);
        let original = cache.insert(route("volume".into(), 1), expires, 1);
        let cached = cache.get("volume", Instant::now()).unwrap();
        assert!(std::ptr::eq(&original.destination, &cached.destination));
        let mut moved = route("volume".into(), 2);
        moved.address.set_port(2345);
        moved.tls_server_name = "other.test".into();
        let replacement = cache.insert(moved, expires, 1);
        assert_eq!(replacement.destination.address.port(), 2345);
        assert_eq!(replacement.destination.server_name, "other.test");
        assert_eq!(original.destination.address.port(), 1234);
        assert_eq!(original.destination.server_name, "localhost");
    }

    #[test]
    fn concurrent_publications_preserve_other_volumes_and_newer_fences() {
        let cache = RouteCache::default();
        let expiry = Instant::now() + Duration::from_secs(60);
        std::thread::scope(|scope| {
            for i in 0..32 {
                let cache = &cache;
                scope.spawn(move || {
                    cache.insert(route(format!("v{i}"), 1), expiry, 64);
                    cache.insert(route("shared".into(), i + 1), expiry, 64);
                });
            }
        });
        for i in 0..32 {
            assert!(cache.get(&format!("v{i}"), Instant::now()).is_some());
        }
        assert_eq!(cache.get("shared", Instant::now()).unwrap().route.fence, 32);
        cache.invalidate(&route("shared".into(), 1));
        assert_eq!(cache.get("shared", Instant::now()).unwrap().route.fence, 32);
        cache.invalidate(&route("shared".into(), 32));
        assert!(cache.get("shared", Instant::now()).is_none());
    }
    #[tokio::test(start_paused = true)]
    async fn an_earlier_expiry_is_pruned_before_evicting_a_live_route() {
        let cache = RouteCache::default();
        let second = Duration::from_secs(1);
        let now = Instant::now();
        let a = cache.insert(route("a".into(), 1), now + second * 10, 2);
        cache.insert(route("z".into(), 1), now + second, 2);
        tokio::time::advance(second).await;
        cache.insert(route("b".into(), 1), now + second * 4, 2);
        // Without the sweep the first name, a, would have been evicted.
        assert!(Arc::ptr_eq(&a, &cache.get("a", Instant::now()).unwrap()));
        let snapshot = cache.routes.load();
        assert!(!snapshot.contains_key("z"));
        assert_eq!(snapshot.expiry.earliest(), Some(now + second * 4));
    }

    #[tokio::test(start_paused = true)]
    async fn extending_or_removing_the_first_deadline_can_only_wake_a_sweep_early() {
        let cache = RouteCache::default();
        let second = Duration::from_secs(1);
        let now = Instant::now();
        let a = cache.insert(route("a".into(), 1), now + second, 3);
        assert!(a.confirm(now, second * 10));
        tokio::time::advance(second).await;
        let b = cache.insert(route("b".into(), 1), now + second * 2, 3);
        assert_eq!(
            cache.routes.load().expiry.earliest(),
            Some(now + second * 2)
        );
        cache.discard_entry(&b);
        tokio::time::advance(second).await;
        cache.insert(route("c".into(), 1), now + second * 12, 3);
        assert!(Arc::ptr_eq(&a, &cache.get("a", Instant::now()).unwrap()));
        assert_eq!(
            cache.routes.load().expiry.earliest(),
            Some(now + second * 10)
        );
    }

    #[test]
    fn retained_snapshots_share_surviving_volume_names() {
        let cache = RouteCache::default();
        let expiry = Instant::now() + Duration::from_secs(60);
        cache.insert(route("active".into(), 1), expiry, 2);
        let before = cache.routes.load_full();
        let (name, entry) = before.get_key_value("active").unwrap();
        let other = cache.insert(route("other".into(), 1), expiry, 2);
        let both = cache.routes.load_full();
        cache.discard_entry(&other);
        let after = cache.routes.load_full();
        for snapshot in [&both, &after] {
            let (key, route) = snapshot.get_key_value("active").unwrap();
            assert!(Arc::ptr_eq(key, name));
            assert!(Arc::ptr_eq(route, entry));
        }
        assert!(both.contains_key("other"));
        assert!(!after.contains_key("other"));
    }

    #[test]
    fn late_failures_leave_missing_and_replaced_snapshots_untouched() {
        let cache = RouteCache::default();
        let expiry = Instant::now() + Duration::from_secs(60);
        let old = route("volume".into(), 1);
        let detached = cache.insert(old.clone(), expiry, 2);
        let replacement = cache.insert(old.clone(), expiry, 2);
        let snapshot = cache.routes.load_full();
        cache.discard_entry(&detached);
        assert!(Arc::ptr_eq(&snapshot, &cache.routes.load_full()));
        cache.discard_entry(&replacement);
        assert!(cache.get("volume", Instant::now()).is_none());

        let absent = cache.routes.load_full();
        cache.invalidate(&old);
        assert!(Arc::ptr_eq(&absent, &cache.routes.load_full()));

        cache.insert(route("volume".into(), 2), expiry, 2);
        let newer = cache.routes.load_full();
        cache.invalidate(&old);
        assert!(Arc::ptr_eq(&newer, &cache.routes.load_full()));
    }

    #[test]
    fn concurrent_publication_is_checked_again_before_removal() {
        let cache = RouteCache::default();
        let expiry = Instant::now() + Duration::from_secs(60);
        let old = route("volume".into(), 1);
        cache.insert(old.clone(), expiry, 2);
        // Force the snapshot to change between matching and publication.
        cache.remove_if(&old.volume, |entry| {
            if entry.route != old {
                return false;
            }
            cache.insert(route("volume".into(), 2), expiry, 2);
            true
        });
        assert_eq!(cache.get("volume", Instant::now()).unwrap().route.fence, 2);
    }

    #[test]
    fn response_renewal_cannot_resurrect_or_replace_routes() {
        let cache = RouteCache::default();
        let now = Instant::now();
        let old = route("volume".into(), 1);
        cache.insert(old.clone(), now + Duration::from_secs(1), 2);
        let snapshot = cache.routes.load_full();
        cache.renew(
            &old,
            now,
            now + Duration::from_secs(1),
            Duration::from_secs(3),
        );
        assert!(Arc::ptr_eq(&snapshot, &cache.routes.load_full()));
        assert!(cache.get("volume", now + Duration::from_secs(2)).is_some());
        cache.invalidate(&old);
        cache.renew(
            &old,
            now,
            now + Duration::from_secs(1),
            Duration::from_secs(3),
        );
        assert!(cache.get("volume", now).is_none());
        let new = route("volume".into(), 2);
        cache.insert(new, now + Duration::from_secs(1), 2);
        cache.renew(
            &old,
            now,
            now + Duration::from_secs(1),
            Duration::from_secs(3),
        );
        assert_eq!(cache.get("volume", now).unwrap().route.fence, 2);
        assert!(cache.get("volume", now + Duration::from_secs(2)).is_none());
    }

    #[test]
    fn delayed_response_cannot_extend_route_past_request_deadline() {
        let cache = RouteCache::default();
        let start = Instant::now();
        let ttl = Duration::from_secs(4);
        let old = route("volume".into(), 1);
        for age in [ttl, ttl + Duration::from_secs(1)] {
            cache.insert(old.clone(), start + ttl / 2, 2);
            cache.renew(&old, start, start + age, ttl);
            assert!(cache.get("volume", start + ttl / 2).is_none());
        }
        cache.renew(&old, start, start + ttl / 2, ttl);
        assert!(
            cache
                .get("volume", start + ttl - Duration::from_millis(1))
                .is_some()
        );
        assert!(cache.get("volume", start + ttl).is_none());
    }

    #[test]
    fn streaming_references_do_not_keep_background_lookups_running() {
        let cache = RouteCache::default();
        let ttl = Duration::from_secs(1);
        let now = Instant::now();
        let old = route("volume".into(), 1);
        let held: Vec<_> = (0..16)
            .map(|_| cache.insert(old.clone(), now + ttl, 1))
            .collect();
        assert_eq!(
            held.iter()
                .filter(|entry| cache.can_refresh(entry, now, ttl))
                .count(),
            1
        );
        let current = held.last().unwrap();
        assert!(cache.can_refresh(current, now, ttl));
        assert!(!cache.can_refresh(current, now + ttl, ttl));

        let other = cache.insert(route("other".into(), 1), now + ttl, 1);
        assert!(!cache.can_refresh(current, now, ttl));
        assert!(cache.can_refresh(&other, now, ttl));
        cache.invalidate(&other.route);
        assert!(!cache.can_refresh(&other, now, ttl));
    }

    #[tokio::test(start_paused = true)]
    async fn expiry_extensions_keep_exact_cutoffs_and_never_round_up() {
        let cache = RouteCache::default();
        let now = Instant::now();
        let ns = Duration::from_nanos;
        let first = now + ns(13);
        let entry = cache.insert(route("v".into(), 1), first, 1);
        assert!(entry.confirm(now, ns(14)));
        assert!(cache.get("v", first).is_some());
        assert!(cache.get("v", now + ns(14)).is_none());
        assert!(entry.confirm(now, ns(9)));
        assert_eq!(entry.expires_at(), now + ns(14));
        // A short response saw the first deadline before the confirmation.
        entry.extend_before(now + ns(21), first);
        assert_eq!(entry.expires_at(), now + ns(14));
        entry.extend_before(now + ns(21), now + ns(14));
        assert_eq!(entry.expires_at(), now + ns(21));
        assert!(cache.get("v", now + ns(20)).is_some());
        assert!(cache.get("v", now + ns(21)).is_none());
        if let Some(far) = first.checked_add(Duration::from_nanos(u64::MAX) + ns(1)) {
            assert!(!entry.extend_before(far, far));
            assert_eq!(entry.expires_at(), now + ns(21));
        }
    }

    #[test]
    fn competing_confirmations_keep_the_latest_deadline_on_the_original_route() {
        let cache = RouteCache::default();
        let now = Instant::now();
        let ttl = Duration::from_secs(60);
        let entry = cache.insert(route("v".into(), 1), now + ttl, 1);
        std::thread::scope(|scope| {
            for i in 0..8 {
                let entry = &entry;
                scope.spawn(move || {
                    for j in 0..128 {
                        assert!(entry.confirm(now, ttl + Duration::from_nanos(8 * j + i)));
                    }
                });
            }
        });
        assert_eq!(entry.expires_at(), now + ttl + Duration::from_nanos(1023));
    }

    #[test]
    fn background_confirmation_is_bounded_and_cannot_modify_a_replacement() {
        let cache = RouteCache::default();
        let now = Instant::now();
        let ttl = Duration::from_secs(1);
        let route = route("active".into(), 1);
        let detached = cache.insert(route.clone(), now + ttl / 4, 1);
        let replacement = cache.insert(route.clone(), now + ttl / 2, 1);
        assert!(detached.confirm(now, ttl));
        cache.discard_entry(&detached);
        assert!(cache.get("active", now + ttl / 2).is_none());
        assert!(cache.get_active("active", now).is_some());
        assert!(replacement.confirm(now, ttl));
        assert!(cache.get("active", now + ttl).is_none());
        assert!(!replacement.can_refresh(now + ttl / 2, ttl / 3));
        cache.discard_entry(&replacement);
        let expired = cache.insert(route, now, 1);
        assert!(!expired.confirm(Instant::now(), ttl));
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_reply_for_the_same_route_cannot_shorten_a_newer_confirmation() {
        let cache = RouteCache::default();
        let old_start = Instant::now();
        let ttl = Duration::from_secs(1);
        let route = route("volume".into(), 1);
        tokio::time::advance(ttl / 2).await;
        let fresh_until = Instant::now() + ttl;
        let newer = cache.insert(route.clone(), fresh_until, 1);
        let revision = cache.revision();
        // Test both a still-usable but shorter observation and an expired one.
        for delay in [Duration::ZERO, ttl / 2] {
            tokio::time::advance(delay).await;
            let Publication::Superseded(retained) =
                cache.publish(route.clone(), old_start + ttl, 1)
            else {
                panic!("a late reply replaced a more recent confirmation");
            };
            assert!(Arc::ptr_eq(&newer, &retained));
            assert_eq!(cache.revision(), revision);
            assert_eq!(newer.expires_at(), fresh_until);
        }
        assert!(cache.get("volume", Instant::now()).is_some());
        assert!(cache.get("volume", fresh_until).is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn refresh_uses_dispatch_time_and_late_confirmation_cannot_extend_expiry() {
        let cache = Arc::new(RouteCache::default());
        let ms = Duration::from_millis;
        let start = Instant::now();
        let ttl = ms(100);
        let entry = cache.insert(route("active".into(), 1), start + ttl, 1);
        // The foreground lookup took 15 ms. Waiting another 80 ms from
        // here would make even the first 10 ms confirmation arrive late.
        tokio::time::advance(ms(15)).await;
        let mut reads = Vec::new();
        RouteCache::refresh_while_active(
            Arc::downgrade(&cache),
            Arc::downgrade(&entry),
            start,
            ms(80),
            ttl,
            ttl * 5,
            || {
                reads.push(Instant::now() - start);
                let delay = [10, 15, 25][reads.len() - 1];
                async move {
                    tokio::time::sleep(ms(delay)).await;
                    Ok(true)
                }
            },
        )
        .await;
        assert_eq!(reads.len(), 3);
        // The last read took too long. Only the first two refreshed.
        assert_eq!(entry.expires_at(), start + reads[1] + ttl);
        assert!(cache.get("active", Instant::now()).is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn overdue_refresh_skips_catch_up_and_leaves_a_replacement_alone() {
        let cache = Arc::new(RouteCache::default());
        let start = Instant::now();
        let ttl = Duration::from_millis(100);
        let period = Duration::from_millis(70);
        let entry = cache.insert(route("active".into(), 1), start + ttl, 1);
        // A peer response kept the entry alive while the first read ran
        // past its period. The next attempt must still wait a full period.
        let mut count = 0;
        RouteCache::refresh_while_active(
            Arc::downgrade(&cache),
            Arc::downgrade(&entry),
            start,
            period,
            ttl,
            ttl * 5,
            || {
                count += 1;
                let attempt = count;
                let cache = &cache;
                let entry = &entry;
                async move {
                    let now = Instant::now();
                    match attempt {
                        1 => {
                            for pause in [Duration::from_millis(10), period] {
                                tokio::time::sleep(pause).await;
                                let at = Instant::now();
                                cache.renew(&entry.route, at, at, ttl);
                            }
                            Ok(true)
                        }
                        2 => {
                            assert!(now >= start + 3 * period + Duration::from_millis(10));
                            cache.insert(route("active".into(), 2), now + ttl, 1);
                            Ok(false)
                        }
                        _ => panic!("refresh continued after replacement"),
                    }
                }
            },
        )
        .await;
        assert_eq!(count, 2);
        assert_eq!(cache.get("active", Instant::now()).unwrap().route.fence, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn redis_hiccup_does_not_renew_or_evict_a_confirmed_route() {
        let cache = Arc::new(RouteCache::default());
        let start = Instant::now();
        let ttl = Duration::from_millis(100);
        let entry = cache.insert(route("active".into(), 1), start + ttl, 1);
        let mut checks = Vec::new();
        RouteCache::refresh_while_active(
            Arc::downgrade(&cache),
            Arc::downgrade(&entry),
            start,
            Duration::from_millis(60),
            ttl,
            ttl * 5,
            || {
                checks.push(Instant::now());
                let attempt = checks.len();
                async move {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    match attempt {
                        1 => Ok(true),
                        2 => Err(crate::RegistryError::Unavailable),
                        _ => panic!("a failed check should stop the refresher"),
                    }
                }
            },
        )
        .await;

        assert_eq!(checks.len(), 2);
        let expiry = checks[0] + ttl;
        assert!(Instant::now() < expiry);
        assert!(Arc::ptr_eq(
            &cache
                .get("active", expiry - Duration::from_millis(1))
                .unwrap(),
            &entry
        ));
        assert!(cache.get("active", expiry).is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn only_a_later_insertion_counts_as_new_discovery() {
        let cache = RouteCache::default();
        let now = Instant::now();
        let route = route("volume".into(), 1);
        let ttl = Duration::from_secs(1);
        let first = cache.insert(route.clone(), now + ttl, 1);
        assert!(!first.published_after(now));
        tokio::time::advance(ttl / 2).await;
        assert!(first.confirm(Instant::now(), ttl));
        assert!(!first.published_after(now));
        let second = cache.insert(route, Instant::now() + ttl, 1);
        assert!(second.published_after(now));
    }

    #[tokio::test(start_paused = true)]
    async fn a_read_that_outlives_its_ttl_does_not_evict_a_live_volume() {
        let cache = RouteCache::default();
        let now = Instant::now();
        let ttl = Duration::from_secs(1);
        let live = cache.insert(route("live".into(), 1), now + ttl, 1);
        let revision = cache.revision();
        let snapshot = cache.routes.load_full();
        let expired = route("delayed".into(), 1);
        let Publication::Uncached(answer) = cache.publish(expired.clone(), now, 1) else {
            panic!("an expired result displaced a live volume")
        };
        assert_eq!(answer.route, expired);
        assert_ne!(cache.revision(), revision);
        assert!(Arc::ptr_eq(&snapshot, &cache.routes.load_full()));
        assert!(!cache.can_refresh(&answer, now, ttl));
        cache.renew(&expired, now, now, ttl);
        assert!(cache.get("delayed", now).is_none());
        assert!(Arc::ptr_eq(&cache.get("live", now).unwrap(), &live));
        // Normal replacement at capacity still works after Redis recovers.
        cache.insert(expired, now + ttl, 1);
        assert!(cache.get("live", now).is_none());
        assert!(cache.get("delayed", now).is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn a_late_result_at_capacity_still_respects_the_observed_fence() {
        let cache = RouteCache::default();
        let now = Instant::now();
        let ttl = Duration::from_secs(1);
        let current = cache.insert(route("volume".into(), 2), now + ttl, 1);
        let revision = cache.revision();
        let Publication::Superseded(winner) = cache.publish(route("volume".into(), 1), now, 1)
        else {
            panic!("a delayed predecessor displaced a live successor")
        };
        assert!(Arc::ptr_eq(&winner, &current));
        assert_eq!(cache.revision(), revision);

        // An expired observation of a successor still rules out serving the
        // older cached fence, including after a late successful response.
        cache.publish(route("volume".into(), 3), now, 1);
        cache.renew(&current.route, now, now, ttl);
        assert_ne!(cache.revision(), revision);
        assert!(cache.get("volume", now).is_none());
    }

    #[test]
    fn expiry_and_capacity_remain_bounded() {
        let cache = RouteCache::default();
        let now = Instant::now();
        cache.insert(route("expired".into(), 1), now, 2);
        assert!(cache.get("expired", now).is_none());
        for i in 0..10 {
            cache.insert(route(format!("v{i}"), 1), now + Duration::from_secs(60), 2);
        }
        assert_eq!(cache.routes.load().len(), 2);
    }
}
