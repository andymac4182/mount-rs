//! Bounded owner-local sessions. The transport supplies an authenticated client
//! identity, schedules `expire_idle`, and joins `close` before SDK shutdown.
//! This is not an authentication implementation or a network protocol.
use crate::OwnedHandleSession;
use mount_rs_core::{ErrorCode, FsError, Result};
use mount_rs_sdk::Filesystem;
use std::{
    collections::BTreeMap,
    fmt,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

/// Random session reference. Never log the wire representation. Possession
/// alone is insufficient: lookup also requires the bound authenticated identity.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct SessionToken([u8; 32]);
impl fmt::Debug for SessionToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SessionToken(<redacted>)")
    }
}
impl SessionToken {
    pub fn to_wire(&self) -> String {
        self.0.iter().map(|byte| format!("{byte:02x}")).collect()
    }
    pub fn from_wire(value: &str) -> Result<Self> {
        if value.len() != 64
            || !value
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(failure(ErrorCode::Einval));
        }
        let mut bytes = [0; 32];
        for (index, byte) in bytes.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&value[index * 2..index * 2 + 2], 16)
                .map_err(|_| failure(ErrorCode::Einval))?;
        }
        Ok(Self(bytes))
    }
}
struct Record {
    _budget: Option<tokio::sync::OwnedSemaphorePermit>,
    principal: String,
    session: Arc<OwnedHandleSession>,
    created: Instant,
    /// Nanoseconds since `created` of the latest admission, shifted left one
    /// bit, with `CLOSING` in the low bit. Admission and expiry both decide
    /// with one compare-and-swap on this word, so a request is either admitted
    /// before the session is retired or refused; neither side needs a lock.
    life: AtomicU64,
    #[cfg(test)]
    backdated_ns: AtomicU64,
}
const CLOSING: u64 = 1;
const EXPIRY_BATCH: usize = 32;
impl Record {
    fn now_ns(&self) -> u128 {
        let now = self.created.elapsed().as_nanos();
        #[cfg(test)]
        let now = now + self.backdated_ns.load(Ordering::Relaxed) as u128;
        now
    }
    fn expired_at(life: u64, now_ns: u128, timeout: Duration) -> bool {
        // Fail closed if the nanosecond counter ever overflows (after ~292
        // years). Never wrap or round timestamps at the expiry boundary.
        now_ns > (u64::MAX >> 1) as u128
            || now_ns.saturating_sub((life >> 1) as u128) >= timeout.as_nanos()
    }
    /// Admits one request at `now_ns` unless the session is closing or idle
    /// past `timeout`. Concurrent admissions can finish in reverse timestamp
    /// order; the maximum keeps an older one from shortening the lifetime.
    fn admit(&self, now_ns: u128, timeout: Duration) -> bool {
        let mut life = self.life.load(Ordering::Acquire);
        loop {
            if life & CLOSING != 0 || Self::expired_at(life, now_ns, timeout) {
                return false;
            }
            let touched = life.max((now_ns as u64) << 1);
            if touched == life {
                return true;
            }
            match self.life.compare_exchange_weak(
                life,
                touched,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(current) => life = current,
            }
        }
    }
    /// Retires the session if it is already closing or idle past `timeout`.
    fn retire_if_idle(&self, now_ns: u128, timeout: Duration) -> bool {
        let mut life = self.life.load(Ordering::Acquire);
        loop {
            if life & CLOSING != 0 {
                return true;
            }
            if !Self::expired_at(life, now_ns, timeout) {
                return false;
            }
            match self.life.compare_exchange_weak(
                life,
                life | CLOSING,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(current) => life = current,
            }
        }
    }
    fn retire(&self) {
        self.life.fetch_or(CLOSING, Ordering::AcqRel);
    }
}
/// Share one instance across a server's volume registries to bound admitted
/// and closing sessions. Does not bound request buffers or provider caches.
#[derive(Clone)]
pub struct SessionBudget(Arc<tokio::sync::Semaphore>);
impl SessionBudget {
    pub fn new(max_sessions: usize) -> Result<Self> {
        if !(1..=65536).contains(&max_sessions) {
            return Err(failure(ErrorCode::Einval));
        }
        Ok(Self(Arc::new(tokio::sync::Semaphore::new(max_sessions))))
    }
}
type Bucket = BTreeMap<SessionToken, Arc<Record>>;
const FLAT_LIMIT: usize = 32;
const BUCKETS: usize = 64;

#[derive(Clone)]
struct BucketRange {
    start: u8,
    records: Arc<Bucket>,
}

/// Split only a full tree touched by an insertion. A bucket owns consecutive
/// first bytes starting at its lower bound, so iteration stays in token order.
/// Neither the split threshold nor the bucket count limits admission.
#[derive(Clone)]
enum SessionMap {
    Flat(Bucket),
    Split {
        len: usize,
        buckets: Vec<BucketRange>,
    },
}

impl SessionMap {
    fn new() -> Self {
        Self::Flat(Bucket::new())
    }

    fn len(&self) -> usize {
        match self {
            Self::Flat(map) => map.len(),
            Self::Split { len, .. } => *len,
        }
    }

    fn index(buckets: &[BucketRange], token: &SessionToken) -> usize {
        // The first bucket starts at zero and remains present even if empty.
        buckets.partition_point(|b| b.start <= token.0[0]) - 1
    }

    fn get(&self, token: &SessionToken) -> Option<&Arc<Record>> {
        match self {
            Self::Flat(map) => map.get(token),
            Self::Split { buckets, .. } => buckets[Self::index(buckets, token)].records.get(token),
        }
    }

    fn contains_key(&self, token: &SessionToken) -> bool {
        self.get(token).is_some()
    }

    fn iter(&self) -> impl Iterator<Item = (&SessionToken, &Arc<Record>)> {
        let (mut current, mut rest) = match self {
            Self::Flat(map) => (map.iter(), [].iter()),
            Self::Split { buckets, .. } => (buckets[0].records.iter(), buckets[1..].iter()),
        };
        std::iter::from_fn(move || {
            loop {
                if let Some(entry) = current.next() {
                    return Some(entry);
                }
                current = rest.next()?.records.iter();
            }
        })
    }

    fn split_at(map: &mut Bucket, first_byte: u8) -> BucketRange {
        let mut boundary = SessionToken([0; 32]);
        boundary.0[0] = first_byte;
        BucketRange {
            start: first_byte,
            records: Arc::new(map.split_off(&boundary)),
        }
    }

    fn insert(&mut self, token: SessionToken, record: Arc<Record>) -> Option<Arc<Record>> {
        match self {
            Self::Flat(map) => {
                let replaced = map.insert(token, record);
                if map.len() > FLAT_LIMIT {
                    let len = map.len();
                    let right = Self::split_at(map, 128);
                    let left = BucketRange {
                        start: 0,
                        records: Arc::new(std::mem::take(map)),
                    };
                    *self = Self::Split {
                        len,
                        buckets: vec![left, right],
                    };
                }
                replaced
            }
            Self::Split { len, buckets } => {
                let i = Self::index(buckets, &token);
                let start = usize::from(buckets[i].start);
                let end = buckets.get(i + 1).map_or(256, |b| usize::from(b.start));
                let bucket = Arc::make_mut(&mut buckets[i].records);
                let replaced = bucket.insert(token, record);
                *len += usize::from(replaced.is_none());
                if bucket.len() > FLAT_LIMIT && end - start > 256 / BUCKETS {
                    let right = Self::split_at(bucket, start.midpoint(end) as u8);
                    buckets.insert(i + 1, right);
                }
                replaced
            }
        }
    }

    fn remove(&mut self, token: &SessionToken) -> Option<Arc<Record>> {
        match self {
            Self::Flat(map) => map.remove(token),
            Self::Split { len, buckets } => {
                let i = Self::index(buckets, token);
                let removed = Arc::make_mut(&mut buckets[i].records).remove(token)?;
                *len -= 1;
                if *len == 0 {
                    *self = Self::new();
                }
                Some(removed)
            }
        }
    }
}

/// An immutable registry snapshot. Requests read the current one without a
/// lock; creating or removing a session installs a modified copy.
struct State {
    closing: bool,
    sessions: SessionMap,
}
impl State {
    fn with_sessions(&self, sessions: SessionMap) -> Arc<Self> {
        Arc::new(Self {
            closing: self.closing,
            sessions,
        })
    }
}
/// Per-volume bound; a multi-volume server must additionally enforce a global
/// session/resource budget. Failed or cancelled cleanup keeps its registry slot
/// and remains denied to clients until a later cleanup attempt succeeds.
pub struct VolumeSessions {
    filesystem: Arc<Filesystem>,
    max_sessions: usize,
    handles_per_session: usize,
    idle_timeout: Duration,
    budget: Option<SessionBudget>,
    state: arc_swap::ArcSwap<State>,
}
fn failure(code: ErrorCode) -> FsError {
    FsError::new(code).with_syscall("session")
}

struct ExpiryGuard<'a>(&'a VolumeSessions);
impl Drop for ExpiryGuard<'_> {
    fn drop(&mut self) {
        // An aborted/failed worker must not leave a registry admitting new
        // sessions indefinitely without an expiry owner. Handles stay retained
        // for the server's explicit drain retry.
        self.0.stop_admission();
    }
}
impl VolumeSessions {
    /// Inactivity limit advertised to authenticated clients for keepalive scheduling.
    pub fn idle_timeout(&self) -> Duration {
        self.idle_timeout
    }

    pub fn new(
        filesystem: Arc<Filesystem>,
        max_sessions: usize,
        handles_per_session: usize,
        idle_timeout: Duration,
    ) -> Result<Self> {
        if !(1..=4096).contains(&max_sessions)
            || !(1..=4096).contains(&handles_per_session)
            || !(Duration::from_secs(1)..=Duration::from_secs(3600)).contains(&idle_timeout)
        {
            return Err(failure(ErrorCode::Einval));
        }
        Ok(Self {
            filesystem,
            max_sessions,
            handles_per_session,
            idle_timeout,
            budget: None,
            state: arc_swap::ArcSwap::from_pointee(State {
                closing: false,
                sessions: SessionMap::new(),
            }),
        })
    }
    pub fn new_with_budget(
        filesystem: Arc<Filesystem>,
        max_sessions: usize,
        handles_per_session: usize,
        idle_timeout: Duration,
        budget: SessionBudget,
    ) -> Result<Self> {
        let mut registry = Self::new(filesystem, max_sessions, handles_per_session, idle_timeout)?;
        registry.budget = Some(budget);
        Ok(registry)
    }
    pub async fn create(&self, authenticated_principal: &str) -> Result<SessionToken> {
        if authenticated_principal.is_empty() || authenticated_principal.len() > 256 {
            return Err(failure(ErrorCode::Einval));
        }
        // Reserve before any asynchronous owner check; cancellation/error drops
        // the reservation. Once inserted, cleanup retains it through close.
        let permit = self
            .budget
            .as_ref()
            .map(|budget| {
                budget
                    .0
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| failure(ErrorCode::Enfile))
            })
            .transpose()?;
        let session = Arc::new(
            OwnedHandleSession::new(self.filesystem.clone(), self.handles_per_session).await?,
        );
        let mut bytes = [0; 32];
        getrandom::fill(&mut bytes).map_err(|_| failure(ErrorCode::Eio))?;
        let token = SessionToken(bytes);
        let principal = authenticated_principal.to_owned();
        let record = Arc::new(Record {
            _budget: permit,
            principal,
            session,
            created: Instant::now(),
            life: AtomicU64::new(0),
            #[cfg(test)]
            backdated_ns: AtomicU64::new(0),
        });
        let mut refused = None;
        self.state.rcu(|state| {
            refused = if state.closing {
                Some(ErrorCode::Ebadf)
            } else if state.sessions.len() >= self.max_sessions {
                Some(ErrorCode::Enfile)
            } else if state.sessions.contains_key(&token) {
                Some(ErrorCode::Eagain)
            } else {
                None
            };
            if refused.is_some() {
                return Arc::clone(state);
            }
            let mut sessions = state.sessions.clone();
            sessions.insert(token.clone(), Arc::clone(&record));
            state.with_sessions(sessions)
        });
        match refused {
            Some(code) => Err(failure(code)),
            None => Ok(token),
        }
    }
    /// Trusted transport use only: do not retain the returned Arc across client
    /// requests. Every new request must pass through this authorization/expiry
    /// check. Idle expiry measures request admission, not request completion.
    pub fn lookup(
        &self,
        authenticated_principal: &str,
        token: &SessionToken,
    ) -> Result<Arc<OwnedHandleSession>> {
        let state = self.state.load();
        if state.closing {
            return Err(failure(ErrorCode::Ebadf));
        }
        let record = state
            .sessions
            .get(token)
            .filter(|r| r.principal == authenticated_principal)
            .ok_or_else(|| failure(ErrorCode::Eacces))?;
        // A snapshot may still list a session that expiry or close has since
        // retired; the record itself refuses the admission then.
        if !record.admit(record.now_ns(), self.idle_timeout) {
            return Err(failure(ErrorCode::Estale));
        }
        Ok(record.session.clone())
    }
    /// Publish only successful closes. A concurrent explicit close can remove
    /// a token and a later create can reuse it. Check the session identity
    /// against the latest snapshot on every retry, retaining concurrent edits.
    fn publish_closed(&self, closed: &[(SessionToken, Arc<OwnedHandleSession>)]) {
        if closed.is_empty() {
            return;
        }
        self.state.rcu(|state| {
            let mut sessions = None;
            for (token, session) in closed {
                if state
                    .sessions
                    .get(token)
                    .is_some_and(|r| Arc::ptr_eq(&r.session, session))
                {
                    sessions
                        .get_or_insert_with(|| state.sessions.clone())
                        .remove(token);
                }
            }
            // Each permit stays with its record until the last snapshot
            // listing it is dropped, even after publication.
            sessions.map_or_else(
                || Arc::clone(state),
                |sessions| state.with_sessions(sessions),
            )
        });
    }
    pub async fn close_session(
        &self,
        authenticated_principal: &str,
        token: &SessionToken,
    ) -> Result<()> {
        let session = {
            let state = self.state.load();
            let record = state
                .sessions
                .get(token)
                .filter(|r| r.principal == authenticated_principal)
                .ok_or_else(|| failure(ErrorCode::Eacces))?;
            record.retire();
            record.session.clone()
        };
        session.close().await?;
        self.publish_closed(&[(token.clone(), session)]);
        Ok(())
    }
    /// One bounded sweep; caller controls scheduling and timeout. Cancellation
    /// cannot discard a session that still owns handles.
    pub async fn expire_idle(&self) -> Result<usize> {
        self.expire_with(OwnedHandleSession::close).await
    }

    async fn expire_with(
        &self,
        mut close: impl AsyncFnMut(&OwnedHandleSession) -> Result<()>,
    ) -> Result<usize> {
        // Retire the full set before awaiting any closes. Keep session
        // references, never the registry snapshot, across suspension.
        let expired: Vec<_> = {
            let state = self.state.load();
            state
                .sessions
                .iter()
                .filter(|(_, record)| record.retire_if_idle(record.now_ns(), self.idle_timeout))
                .map(|(token, record)| (token.clone(), record.session.clone()))
                .collect()
        };
        if let [(_, session)] = expired.as_slice() {
            close(session).await?;
            self.publish_closed(&expired);
            return Ok(1);
        }

        let total = expired.len();
        let mut closed = Vec::with_capacity(EXPIRY_BATCH.min(total));
        let mut completed = 0;
        let mut error = None;
        for (index, (token, session)) in expired.into_iter().enumerate() {
            // A blocked close must not retain earlier successes. Flush them
            // before returning Pending, including when the caller cancels.
            let result = {
                let mut closing = std::pin::pin!(close(&session));
                std::future::poll_fn(|cx| {
                    let result = closing.as_mut().poll(cx);
                    if result.is_pending() {
                        self.publish_closed(&closed);
                        closed.clear();
                    }
                    result
                })
                .await
            };
            match result {
                Ok(()) => {
                    closed.push((token, session));
                    completed += 1;
                }
                Err(failure) => {
                    error.get_or_insert(failure);
                }
            }
            // Count attempts so a run of immediately failing closes also
            // gives the caller's cancellation and deadline a chance to run.
            if (index + 1).is_multiple_of(EXPIRY_BATCH) && index + 1 < total {
                self.publish_closed(&closed);
                closed.clear();
                tokio::task::yield_now().await;
            }
        }
        self.publish_closed(&closed);
        error.map_or(Ok(completed), Err)
    }
    pub(crate) fn stop_admission(&self) {
        // Every session is in the snapshot this replaces or was refused by
        // the closing one, so none escapes retirement.
        let stopped = self.state.rcu(|state| {
            Arc::new(State {
                closing: true,
                sessions: state.sessions.clone(),
            })
        });
        for (_, record) in stopped.sessions.iter() {
            record.retire();
        }
    }

    /// Caller-owned expiry task. Cancellation drains all sessions before
    /// returning; failures/abort stop admission and retain cleanup state.
    /// The caller must retain the registry and join this task before shutting
    /// down the filesystem, retrying `close` if the task fails or is aborted.
    /// A stuck backend close can delay completion; server shutdown policy owns
    /// its timeout and must not mistake an aborted drain for successful cleanup.
    pub async fn run_expiry(
        &self,
        cancel: tokio_util::sync::CancellationToken,
        cadence: Duration,
    ) -> Result<()> {
        if cadence.is_zero() || cadence > self.idle_timeout / 2 {
            return Err(failure(ErrorCode::Einval));
        }
        let _guard = ExpiryGuard(self);
        let mut interval = tokio::time::interval(cadence);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return self.close().await,
                result = async {
                    interval.tick().await;
                    self.expire_idle().await
                } => { result?; }
            }
        }
    }

    pub async fn close(&self) -> Result<()> {
        self.stop_admission();
        self.expire_idle().await.map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    async fn fixture(limit: usize) -> (Arc<Filesystem>, VolumeSessions) {
        let fs = Arc::new(
            Filesystem::split(mount_rs_sdk::SplitOptions::memory("sessions", 4096))
                .await
                .unwrap(),
        );
        let sessions = VolumeSessions::new(fs.clone(), limit, 2, Duration::from_secs(60)).unwrap();
        (fs, sessions)
    }
    impl VolumeSessions {
        /// Ages one session past the fixture's idle timeout.
        fn backdate(&self, token: &SessionToken) {
            self.state
                .load()
                .sessions
                .get(token)
                .unwrap()
                .backdated_ns
                .store(Duration::from_secs(61).as_nanos() as u64, Ordering::Relaxed);
        }
    }
    async fn populated(
        n: usize,
    ) -> (
        Arc<Filesystem>,
        Arc<VolumeSessions>,
        SessionBudget,
        Vec<SessionToken>,
    ) {
        let (fs, mut registry) = fixture(n).await;
        let budget = SessionBudget::new(n).unwrap();
        registry.budget = Some(budget.clone());
        let mut tokens = Vec::with_capacity(n);
        for _ in 0..n {
            tokens.push(registry.create("client").await.unwrap());
        }
        tokens.sort();
        (fs, Arc::new(registry), budget, tokens)
    }

    fn expect_pending(future: std::pin::Pin<&mut impl Future>) {
        use std::task::{Context, Waker};
        assert!(
            future
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
    }

    #[tokio::test]
    async fn split_snapshots_share_untouched_buckets_and_keep_token_order() {
        let (fs, registry, _, tokens) = populated(2).await;
        {
            let state = registry.state.load();
            let first = state.sessions.get(&tokens[0]).unwrap();
            let second = state.sessions.get(&tokens[1]).unwrap();
            let mut sessions = SessionMap::new();
            let mut keys = Vec::new();
            // Fill one prefix past the nominal average bucket size, then
            // cover every first byte. Insert out of order across the split.
            for i in (0..4096u16).rev() {
                let mut bytes = [0; 32];
                bytes[0] = u8::try_from(i).unwrap_or(0);
                bytes[30..].copy_from_slice(&i.to_be_bytes());
                let key = SessionToken(bytes);
                assert!(sessions.insert(key.clone(), first.clone()).is_none());
                keys.push(key);
                if keys.len() == FLAT_LIMIT {
                    assert!(matches!(sessions, SessionMap::Flat(_)));
                } else if keys.len() == FLAT_LIMIT + 1 {
                    // All the keys so far fall in the lower half. Splitting
                    // that half again must leave the upper half shared.
                    let SessionMap::Split { buckets, .. } = &sessions else {
                        panic!()
                    };
                    assert_eq!(buckets.len(), 2);
                    let mut fork = sessions.clone();
                    let extra = SessionToken([0; 32]);
                    assert!(fork.insert(extra.clone(), second.clone()).is_none());
                    assert!(!sessions.contains_key(&extra));
                    let SessionMap::Split { buckets: next, .. } = &fork else {
                        panic!()
                    };
                    assert_eq!(next.len(), 3);
                    assert_eq!(next[1].start, 64);
                    assert_eq!(next[2].start, 128);
                    assert!(Arc::ptr_eq(&buckets[1].records, &next[2].records));
                }
            }
            keys.sort();
            let pinned = sessions.clone();
            assert!(pinned.iter().map(|(key, _)| key).eq(&keys));

            let old = sessions.insert(keys[0].clone(), second.clone()).unwrap();
            assert!(Arc::ptr_eq(&old, first));
            assert_eq!(sessions.len(), keys.len());
            assert!(Arc::ptr_eq(sessions.get(&keys[0]).unwrap(), second));
            assert!(Arc::ptr_eq(pinned.get(&keys[0]).unwrap(), first));
            let SessionMap::Split {
                buckets: before, ..
            } = &pinned
            else {
                panic!()
            };
            let SessionMap::Split { buckets: after, .. } = &sessions else {
                panic!()
            };
            assert_eq!(before.len(), after.len());
            assert!(before.len() <= BUCKETS);
            for (old, new) in before.iter().zip(after) {
                assert_eq!(old.start, new.start);
                assert_eq!(Arc::ptr_eq(&old.records, &new.records), old.start != 0);
            }

            for key in &keys {
                assert!(sessions.remove(key).is_some());
            }
            assert!(matches!(sessions, SessionMap::Flat(_)));
            assert_eq!(sessions.len(), 0);
            assert!(pinned.iter().map(|(key, _)| key).eq(&keys));
        }
        registry.close().await.unwrap();
        fs.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn bulk_expiry_preserves_new_admissions_and_reused_tokens() {
        let (fs, registry, budget, mut tokens) = populated(2 * EXPIRY_BATCH + 3).await;
        let active = tokens.pop().unwrap();
        for token in &tokens {
            registry.backdate(token);
        }
        let pinned = registry.state.load_full();
        let mut sweep = std::pin::pin!(registry.expire_idle());
        expect_pending(sweep.as_mut());
        assert_eq!(registry.state.load().sessions.len(), EXPIRY_BATCH + 3);
        assert_eq!(budget.0.available_permits(), 0);
        assert_eq!(
            registry.create("new").await.unwrap_err().code,
            ErrorCode::Enfile
        );
        drop(pinned);
        assert_eq!(budget.0.available_permits(), EXPIRY_BATCH);
        assert!(registry.lookup("client", &active).is_ok());

        // Explicitly reclaim a session still in the sweep. Force token
        // reuse so the outstanding close cannot evict its replacement.
        let reused = &tokens[EXPIRY_BATCH];
        registry.close_session("client", reused).await.unwrap();
        let fresh = registry.create("replacement").await.unwrap();
        let replacement = registry.lookup("replacement", &fresh).unwrap();
        registry.state.rcu(|state| {
            let mut sessions = state.sessions.clone();
            let record = sessions.remove(&fresh).unwrap();
            assert!(sessions.insert(reused.clone(), record).is_none());
            state.with_sessions(sessions)
        });

        let writer = registry.clone();
        let admissions = tokio::spawn(async move {
            let mut admitted = Vec::new();
            for _ in 0..EXPIRY_BATCH {
                admitted.push(writer.create("new").await.unwrap());
            }
            admitted
        });
        assert_eq!(sweep.await.unwrap(), tokens.len());
        for token in admissions.await.unwrap() {
            assert!(registry.lookup("new", &token).is_ok());
        }
        assert!(Arc::ptr_eq(
            &registry.lookup("replacement", reused).unwrap(),
            &replacement
        ));
        assert!(registry.lookup("client", &active).is_ok());
        assert_eq!(registry.state.load().sessions.len(), EXPIRY_BATCH + 2);
        assert_eq!(budget.0.available_permits(), EXPIRY_BATCH + 1);
        assert_eq!(registry.expire_idle().await.unwrap(), 0);
        registry.close().await.unwrap();
        assert_eq!(budget.0.available_permits(), 2 * EXPIRY_BATCH + 3);
        fs.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn late_explicit_close_cannot_retire_a_reopened_session_after_the_last_bucket_drains() {
        let (fs, registry, budget, tokens) = populated(FLAT_LIMIT + 1).await;
        let token = &tokens[0];
        let old = registry.lookup("client", token).unwrap();
        let handle = old.open("/held", "w+", 0o600).await.unwrap();
        let pinned = registry.state.load_full();
        let mut first = std::pin::pin!(registry.close_session("client", token));
        let mut late = std::pin::pin!(registry.close_session("client", token));
        {
            // Force both explicit closes to capture the same session.
            let (entered, started) = tokio::sync::oneshot::channel();
            let mut operation = std::pin::pin!(old.with_driver(|_| async move {
                entered.send(()).unwrap();
                std::future::pending::<Result<()>>().await
            }));
            tokio::select! {
                result = &mut operation => panic!("operation exited early: {result:?}"),
                result = started => result.unwrap(),
            }
            expect_pending(first.as_mut());
            expect_pending(late.as_mut());
        }
        first.await.unwrap();
        assert_eq!(old.stat(handle).await.unwrap_err().code, ErrorCode::Ebadf);
        for other in &tokens[1..] {
            registry.close_session("client", other).await.unwrap();
        }
        assert_eq!(registry.state.load().sessions.len(), 0);
        assert_eq!(budget.0.available_permits(), 0);
        drop(pinned);
        assert_eq!(budget.0.available_permits(), tokens.len());

        // Simulate reuse of the exact token and principal, this time in a flat map.
        let fresh = registry.create("client").await.unwrap();
        let replacement = registry.lookup("client", &fresh).unwrap();
        let reopened = replacement.open("/held", "r", 0).await.unwrap();
        registry.state.rcu(|state| {
            let mut sessions = state.sessions.clone();
            let record = sessions.remove(&fresh).unwrap();
            assert!(sessions.insert(token.clone(), record).is_none());
            state.with_sessions(sessions)
        });
        late.await.unwrap();
        assert!(Arc::ptr_eq(
            &registry.lookup("client", token).unwrap(),
            &replacement
        ));
        replacement.stat(reopened).await.unwrap();
        assert_eq!(budget.0.available_permits(), tokens.len() - 1);
        registry.close().await.unwrap();
        assert_eq!(budget.0.available_permits(), tokens.len());
        fs.shutdown().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn timed_out_expiry_publishes_successes_before_a_blocked_close() {
        check_blocked_close(5).await;
        check_blocked_close(FLAT_LIMIT + 1).await;
    }

    async fn check_blocked_close(count: usize) {
        let (fs, registry, budget, tokens) = populated(count).await;
        let session = registry.lookup("client", &tokens[2]).unwrap();
        let handle = session.open("/file", "w+", 0o600).await.unwrap();
        {
            // Hold a real path admission. The third close must wait for it.
            let (entered, started) = tokio::sync::oneshot::channel();
            let mut operation = std::pin::pin!(session.with_driver(|_| async move {
                entered.send(()).unwrap();
                std::future::pending::<Result<()>>().await
            }));
            tokio::select! {
                result = &mut operation => panic!("operation exited early: {result:?}"),
                result = started => result.unwrap(),
            }
            for token in &tokens {
                registry.backdate(token);
            }
            let mut sweep = std::pin::pin!(registry.expire_idle());
            expect_pending(sweep.as_mut());
            assert_eq!(budget.0.available_permits(), 2);
            assert!(
                tokio::time::timeout(Duration::from_millis(10), sweep)
                    .await
                    .is_err()
            );
        }
        assert_eq!(budget.0.available_permits(), 2);
        assert_eq!(registry.state.load().sessions.len(), count - 2);
        for token in &tokens[2..] {
            assert!(
                matches!(registry.lookup("client", token), Err(e) if e.code == ErrorCode::Estale)
            );
        }
        assert_eq!(registry.expire_idle().await.unwrap(), count - 2);
        assert_eq!(
            session.stat(handle).await.unwrap_err().code,
            ErrorCode::Ebadf
        );
        assert_eq!(budget.0.available_permits(), count);
        registry.close().await.unwrap();
        fs.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn failed_batch_yields_retains_first_error_and_retries_only_failures() {
        let (fs, registry, budget, tokens) = populated(EXPIRY_BATCH + 2).await;
        for token in &tokens {
            registry.backdate(token);
        }
        let mut calls = 0;
        let mut sweep = std::pin::pin!(registry.expire_with(async |session| {
            calls += 1;
            match calls {
                1 => Err(failure(ErrorCode::Eio)),
                2..=EXPIRY_BATCH => Err(failure(ErrorCode::Eagain)),
                _ => session.close().await,
            }
        }));
        expect_pending(sweep.as_mut());
        assert_eq!(budget.0.available_permits(), 0);
        assert_eq!(sweep.await.unwrap_err().code, ErrorCode::Eio);
        assert_eq!(budget.0.available_permits(), 2);
        for token in &tokens[..EXPIRY_BATCH] {
            assert!(
                matches!(registry.lookup("client", token), Err(e) if e.code == ErrorCode::Estale)
            );
        }
        assert_eq!(registry.expire_idle().await.unwrap(), EXPIRY_BATCH);
        assert_eq!(budget.0.available_permits(), tokens.len());
        registry.close().await.unwrap();
        fs.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn lookup_overlaps_shared_admission_and_timestamp_never_regresses() {
        let (fs, registry) = fixture(2).await;
        let token = registry.create("alice").await.unwrap();
        {
            let guard = registry.state.load();
            let record = guard.sessions.get(&token).unwrap();
            // Explicit boundary and overflow checks do not depend on wall-clock sleeps.
            let idle = Duration::from_nanos(10);
            record.life.store(100 << 1, Ordering::Relaxed);
            assert!(record.admit(50, idle));
            assert_eq!(record.life.load(Ordering::Relaxed), 100 << 1);
            assert!(record.admit(109, idle));
            assert_eq!(record.life.load(Ordering::Relaxed), 109 << 1);
            assert!(!Record::expired_at(100 << 1, 109, idle));
            assert!(Record::expired_at(100 << 1, 110, idle));
            assert!(!record.admit(119, idle));
            assert!(!record.retire_if_idle(118, idle));
            assert!(Record::expired_at(
                0,
                (u64::MAX >> 1) as u128 + 1,
                Duration::from_secs(60)
            ));
            record.life.store(0, Ordering::Relaxed);
            let (send, receive) = std::sync::mpsc::channel();
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    send.send(registry.lookup("alice", &token).is_ok()).unwrap();
                });
                let admitted = receive.recv_timeout(Duration::from_secs(2));
                // Release before joining even on failure, so regression cannot hang.
                drop(guard);
                assert!(admitted.unwrap());
            });
        }
        registry.stop_admission();
        assert!(matches!(registry.lookup("alice", &token), Err(e) if e.code == ErrorCode::Ebadf));
        registry.close().await.unwrap();
        fs.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn expiry_worker_reclaims_idle_and_cancellation_drains_active() {
        let (fs, registry) = fixture(2).await;
        let registry = Arc::new(registry);
        let expired = registry.create("idle").await.unwrap();
        let active = registry.create("active").await.unwrap();
        let session = registry.lookup("active", &active).unwrap();
        let id = session.open("/file", "w+", 0o600).await.unwrap();
        registry.backdate(&expired);
        let stop = tokio_util::sync::CancellationToken::new();
        let worker_stop = stop.clone();
        let worker = registry.clone();
        let task = tokio::spawn(async move {
            worker
                .run_expiry(worker_stop, Duration::from_millis(10))
                .await
        });
        tokio::time::timeout(Duration::from_secs(1), async {
            while registry.state.load().sessions.contains_key(&expired) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(registry.lookup("active", &active).is_ok());
        stop.cancel();
        task.await.unwrap().unwrap();
        assert_eq!(session.stat(id).await.unwrap_err().code, ErrorCode::Ebadf);
        assert_eq!(registry.state.load().sessions.len(), 0);
        fs.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn aborting_expiry_stops_admission_and_retains_cleanup_state() {
        let (fs, registry) = fixture(2).await;
        let registry = Arc::new(registry);
        let expired = registry.create("idle").await.unwrap();
        let active = registry.create("active").await.unwrap();
        registry.backdate(&expired);
        let worker = registry.clone();
        let task = tokio::spawn(async move {
            worker
                .run_expiry(
                    tokio_util::sync::CancellationToken::new(),
                    Duration::from_millis(10),
                )
                .await
        });
        tokio::time::timeout(Duration::from_secs(1), async {
            while registry.state.load().sessions.contains_key(&expired) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(registry.lookup("active", &active).is_err());
        assert_eq!(
            registry.create("new").await.unwrap_err().code,
            ErrorCode::Ebadf
        );
        assert!(registry.state.load().sessions.contains_key(&active));
        registry.close().await.unwrap();
        assert_eq!(registry.state.load().sessions.len(), 0);
        fs.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn cleanup_releases_budget_after_unlocking_registry() {
        use std::{
            future::Future,
            sync::atomic::{AtomicBool, Ordering},
            task::{Context, Wake, Waker},
        };
        struct Probe {
            registry: Arc<VolumeSessions>,
            token: SessionToken,
            unlocked: AtomicBool,
            woke: AtomicBool,
        }
        impl Wake for Probe {
            fn wake(self: Arc<Self>) {
                // The permit must outlive the session's registry entry.
                let listed = self
                    .registry
                    .state
                    .load()
                    .sessions
                    .contains_key(&self.token);
                self.unlocked.store(!listed, Ordering::SeqCst);
                self.woke.store(true, Ordering::SeqCst);
            }
        }
        let (fs, _) = fixture(2).await;
        let budget = SessionBudget::new(1).unwrap();
        let registry = Arc::new(
            VolumeSessions::new_with_budget(
                fs.clone(),
                2,
                2,
                Duration::from_secs(60),
                budget.clone(),
            )
            .unwrap(),
        );
        let token = registry.create("client").await.unwrap();
        let probe = Arc::new(Probe {
            registry: registry.clone(),
            token: token.clone(),
            unlocked: AtomicBool::new(false),
            woke: AtomicBool::new(false),
        });
        let waker = Waker::from(probe.clone());
        let mut waiting = Box::pin(budget.0.clone().acquire_owned());
        assert!(
            waiting
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        registry.close_session("client", &token).await.unwrap();
        assert!(probe.woke.load(Ordering::SeqCst));
        assert!(
            probe.unlocked.load(Ordering::SeqCst),
            "permit released while the session was still registered"
        );
        drop(waiting.await.unwrap());
        assert_eq!(budget.0.available_permits(), 1);
        registry.close().await.unwrap();
        fs.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn shared_budget_bounds_distinct_volumes_and_releases_after_cleanup() {
        let (first_fs, _) = fixture(2).await;
        let (second_fs, _) = fixture(2).await;
        let budget = SessionBudget::new(1).unwrap();
        let first = VolumeSessions::new_with_budget(
            first_fs.clone(),
            2,
            2,
            Duration::from_secs(60),
            budget.clone(),
        )
        .unwrap();
        let second = VolumeSessions::new_with_budget(
            second_fs.clone(),
            2,
            2,
            Duration::from_secs(60),
            budget.clone(),
        )
        .unwrap();
        let token = first.create("first").await.unwrap();
        assert_eq!(
            second.create("second").await.unwrap_err().code,
            ErrorCode::Enfile
        );
        // Marked-for-close sessions retain their reservation until drain.
        first.stop_admission();
        assert_eq!(
            second.create("second").await.unwrap_err().code,
            ErrorCode::Enfile
        );
        first.close_session("first", &token).await.unwrap();
        let token = second.create("second").await.unwrap();
        second.backdate(&token);
        assert_eq!(second.expire_idle().await.unwrap(), 1);
        assert_eq!(budget.0.available_permits(), 1);
        // Rejection after reserving capacity must not leak that permit.
        first.close().await.unwrap();
        assert_eq!(
            first.create("closed").await.unwrap_err().code,
            ErrorCode::Ebadf
        );
        assert_eq!(budget.0.available_permits(), 1);
        second.close().await.unwrap();
        first_fs.shutdown().await.unwrap();
        second_fs.shutdown().await.unwrap();
    }

    #[test]
    fn token_wire_is_canonical_and_debug_redacted() {
        let token = SessionToken([0xab; 32]);
        assert_eq!(SessionToken::from_wire(&token.to_wire()).unwrap(), token);
        assert!(!format!("{token:?}").contains("ab"));
        for invalid in ["", "ab", &"AB".repeat(32), &"é".repeat(32)] {
            assert!(SessionToken::from_wire(invalid).is_err());
        }
    }
    #[tokio::test]
    async fn identity_binding_capacity_and_registry_isolation() {
        let (fs, registry) = fixture(1).await;
        let token = registry.create("alice").await.unwrap();
        assert!(registry.lookup("bob", &token).is_err());
        assert_eq!(
            registry
                .close_session("bob", &token)
                .await
                .unwrap_err()
                .code,
            ErrorCode::Eacces
        );
        assert_eq!(
            registry.create("bob").await.unwrap_err().code,
            ErrorCode::Enfile
        );
        let other = VolumeSessions::new(fs.clone(), 1, 2, Duration::from_secs(60)).unwrap();
        assert!(other.lookup("alice", &token).is_err());
        let session = registry.lookup("alice", &token).unwrap();
        let id = session.open("/file", "w+", 0o600).await.unwrap();
        registry.close_session("alice", &token).await.unwrap();
        assert_eq!(session.stat(id).await.unwrap_err().code, ErrorCode::Ebadf);
        assert!(registry.lookup("alice", &token).is_err());
        let next = registry.create("bob").await.unwrap();
        assert_ne!(next, token);
        registry.close().await.unwrap();
        assert_eq!(
            registry.create("alice").await.unwrap_err().code,
            ErrorCode::Ebadf
        );
        other.close().await.unwrap();
        fs.shutdown().await.unwrap();
    }
    #[tokio::test]
    async fn idle_expiry_denies_access_and_reclaims_handles() {
        let (fs, registry) = fixture(2).await;
        let token = registry.create("alice").await.unwrap();
        let active = registry.create("bob").await.unwrap();
        let session = registry.lookup("alice", &token).unwrap();
        let id = session.open("/file", "w+", 0o600).await.unwrap();
        registry
            .state
            .load()
            .sessions
            .get(&token)
            .unwrap()
            .backdated_ns
            .store(Duration::from_secs(61).as_nanos() as u64, Ordering::Relaxed);
        assert!(registry.lookup("alice", &token).is_err());
        assert!(registry.lookup("bob", &active).is_ok());
        assert_eq!(registry.expire_idle().await.unwrap(), 1);
        assert_eq!(session.stat(id).await.unwrap_err().code, ErrorCode::Ebadf);
        assert_eq!(registry.expire_idle().await.unwrap(), 0);
        registry.close().await.unwrap();
        fs.shutdown().await.unwrap();
    }
}
