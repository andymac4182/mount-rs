//! The on-disk authority and namespace change together. The per-volume
//! turn follows a submitted operation onto the worker. Cancelling its
//! caller cannot release the turn while the durable outcome is unknown.
use crate::{blocks::Pack, invalid, log::Journal, overflow, workers::Workers};
use async_trait::async_trait;
use mount_rs_core::turn_gate::TurnLock;
use mount_rs_core::{
    ErrorCode, FsError, Result,
    storage::{
        BlockFlushTarget, BlockId, FencedMetadataFlush, LoadedMetadata, MetadataStore, Namespace,
        NodeData, WriterLease,
    },
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    sync::{Arc, Weak},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::mpsc;

mod validation;

fn now() -> Result<u64> {
    let d = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| invalid("journal clock before Unix epoch"))?;
    u64::try_from(d.as_millis()).map_err(|_| overflow())
}

fn expires(start: u64, ttl: Duration) -> Result<u64> {
    let ms = u64::try_from(ttl.as_millis()).map_err(|_| overflow())?;
    if ms == 0 {
        return Err(FsError::new(ErrorCode::Einval));
    }
    start.checked_add(ms).ok_or_else(overflow)
}

fn require_live(expiry: u64) -> Result<()> {
    if expiry <= now()? {
        return Err(FsError::new(ErrorCode::Estale));
    }
    Ok(())
}

const MAX_OWNER: usize = 4096;

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Authority {
    pub revision: u64,
    pub fence: u64,
    pub holder: Option<(String, u64)>,
}

impl Authority {
    pub fn validate(&self) -> Result<()> {
        if (self.fence == 0 && (self.revision != 0 || self.holder.is_some()))
            || self.holder.as_ref().is_some_and(|(owner, expiry)| {
                owner.is_empty() || owner.len() > MAX_OWNER || *expiry == 0
            })
        {
            return Err(invalid("invalid journal writer record"));
        }
        Ok(())
    }

    pub fn can_change_to(&self, next: &Self) -> bool {
        self.revision == next.revision
            && ((self.fence.checked_add(1) == Some(next.fence) && next.holder.is_some())
                || (self.fence == next.fence
                    && self.holder.as_ref().is_some_and(|(old, _)| {
                        next.holder.as_ref().is_none_or(|(new, _)| new == old)
                    })))
    }

    pub fn can_publish(&self, next: &Self) -> bool {
        self.holder.is_some()
            && self.holder == next.holder
            && self.fence == next.fence
            && self.revision.checked_add(1) == Some(next.revision)
    }

    fn is_current(&self, lease: &WriterLease) -> Result<bool> {
        Ok(self.fence == lease.fence
            && self.holder.as_ref().is_some_and(|(owner, expiry)| {
                *owner == lease.owner && *expiry == lease.expires_at_ms
            })
            && lease.expires_at_ms > now()?)
    }

    fn check(&self, lease: &WriterLease) -> Result<()> {
        if !self.is_current(lease)? {
            return Err(FsError::new(ErrorCode::Estale));
        }
        Ok(())
    }
}

#[derive(Clone, Default)]
pub(crate) struct State {
    pub auth: Authority,
    pub namespace: Option<Namespace>,
}

struct Inner {
    log: Journal,
    // Keep the volume locked even after the last block handle is dropped.
    pack: Arc<Pack>,
}

/// Coalesced requests for a scan of all live block references.
pub struct Recycling {
    pub requests: mpsc::Receiver<()>,
    pub reclaimer: Reclaimer,
}

/// Holds neither the volume lock nor the filesystem alive.
pub struct Reclaimer(Weak<TurnLock<Inner>>);

fn durable_roots(log: &Journal) -> impl Iterator<Item = &BlockId> {
    log.state
        .namespace
        .iter()
        .flat_map(|ns| ns.nodes.iter())
        .filter_map(|(_, node)| match &node.data {
            NodeData::File(layout) => Some(&layout.extents),
            _ => None,
        })
        .flatten()
        .map(|extent| &extent.block)
}

impl Reclaimer {
    /// Call only under the exclusive owner's lifecycle and mutation
    /// gates. Include unpublished streams, pinned downloads and open
    /// unlinked files. The durable namespace is an independent check
    /// against a stale or incomplete scan.
    pub fn apply(&self, lease: &WriterLease, revision: u64, live: BTreeSet<BlockId>) -> Result<()> {
        let inner = self
            .0
            .upgrade()
            .ok_or_else(|| FsError::new(ErrorCode::Ebadf))?;
        // A detached metadata worker can still own this turn after
        // cancellation. A subsequent scan can retry without guessing.
        let Some(guard) = inner.try_lock() else {
            return Ok(());
        };
        let Inner { log, pack } = &*guard;
        if log.failed {
            return Err(invalid("journal requires recovery"));
        }
        log.state.auth.check(lease)?;
        if revision != log.state.auth.revision || durable_roots(log).any(|id| !live.contains(id)) {
            return Err(invalid("journal scan does not cover the durable revision"));
        }
        pack.recycle(live)
    }
}

/// The metadata half of a [local journal volume](crate::open).
pub struct JournalMetadata {
    inner: Arc<TurnLock<Inner>>,
    workers: Arc<Workers>,
}

impl JournalMetadata {
    /// Alternate two small checkpoints with up to three deltas after
    /// each one. If an update no longer fits, resume the ordinary log.
    /// Call before giving this store to the filesystem. All mounts can
    /// recover either format, including when this option is off.
    pub async fn enable_paired_checkpoints(&mut self) {
        self.inner.lock().await.log.prefer_pair = true;
    }

    pub(crate) fn enable_reuse(&mut self, threshold: u64) -> Result<Recycling> {
        // Before either store escapes there are no volatile pins. The
        // recovered namespace is the complete set of live references.
        let inner = Arc::get_mut(&mut self.inner)
            .ok_or_else(|| invalid("journal already shared"))?
            .get_mut();
        let requests = inner.pack.enable_reuse(threshold)?;
        inner
            .pack
            .recycle(durable_roots(&inner.log).cloned().collect())?;
        Ok(Recycling {
            requests,
            reclaimer: Reclaimer(Arc::downgrade(&self.inner)),
        })
    }

    pub(crate) fn new(log: Journal, pack: Arc<Pack>, workers: Arc<Workers>) -> Self {
        Self {
            inner: Arc::new(TurnLock::new(Inner { log, pack })),
            workers,
        }
    }

    async fn run<T: Send + 'static>(
        &self,
        op: impl FnOnce(&mut Journal, &Pack) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let mut guard = self.inner.clone().lock_owned().await;
        self.workers
            .metadata
            .run_grouped(guard.pack.take_batch_turn(), move || {
                let Inner { log, pack } = &mut *guard;
                if log.failed {
                    return Err(invalid("journal requires recovery"));
                }
                op(log, pack)
            })
            .await
    }

    async fn flush_fenced(
        &self,
        lease: Arc<WriterLease>,
        blocks: Option<BlockFlushTarget>,
    ) -> Result<bool> {
        // The volume lock and metadata turn protect this authority until
        // the barrier returns. A slow sync can still run past expiry.
        self.run(move |log, pack| {
            if !log.state.auth.is_current(&lease)? {
                return Ok(false);
            }
            if let Some(target) = blocks {
                if !target.matches(pack) {
                    return Ok(false);
                }
                pack.flush()?;
                // The block sync can outlive the lease. Check it again
                // before starting the metadata barrier, just as when
                // dispatching the two flushes to separate workers.
                if !log.state.auth.is_current(&lease)? {
                    return Ok(false);
                }
            }
            pack.check_prefix()?;
            log.flush()?;
            Ok(lease.expires_at_ms > now()?)
        })
        .await
    }
}

#[async_trait]
impl FencedMetadataFlush for JournalMetadata {
    async fn flush_if_current(&self, lease: Arc<WriterLease>) -> Result<bool> {
        self.flush_fenced(lease, None).await
    }

    async fn flush_pair_if_current(
        &self,
        lease: Arc<WriterLease>,
        blocks: BlockFlushTarget,
    ) -> Result<bool> {
        self.flush_fenced(lease, Some(blocks)).await
    }
}

#[async_trait]
impl MetadataStore for JournalMetadata {
    fn fenced_flush(&self) -> Option<&dyn FencedMetadataFlush> {
        Some(self)
    }

    fn durable(&self) -> bool {
        true
    }
    fn publish_includes_flush_barrier(&self) -> bool {
        true
    }
    async fn load(&self) -> Result<LoadedMetadata> {
        self.run(|log, _| {
            Ok(LoadedMetadata {
                revision: log.state.auth.revision,
                namespace: log.state.namespace.clone(),
            })
        })
        .await
    }

    async fn acquire_writer(&self, owner: &str, ttl: Duration) -> Result<WriterLease> {
        if owner.is_empty() || owner.len() > MAX_OWNER {
            return Err(FsError::new(ErrorCode::Einval));
        }
        let owner = owner.to_owned();
        self.run(move |log, pack| {
            let start = now()?;
            let mut next = log.state.clone();
            if next
                .auth
                .holder
                .as_ref()
                .is_some_and(|(_, expiry)| *expiry > start)
            {
                return Err(FsError::new(ErrorCode::Eagain));
            }
            let fence = next.auth.fence.checked_add(1).ok_or_else(overflow)?;
            let expires_at_ms = expires(start, ttl)?;
            next.auth.fence = fence;
            next.auth.holder = Some((owner.clone(), expires_at_ms));
            pack.check_prefix()?;
            log.commit(next, || require_live(expires_at_ms))?;
            Ok(WriterLease {
                owner,
                fence,
                expires_at_ms,
            })
        })
        .await
    }

    async fn renew_writer(&self, lease: &WriterLease, ttl: Duration) -> Result<WriterLease> {
        let lease = lease.clone();
        self.run(move |log, pack| {
            log.state.auth.check(&lease)?;
            // The heartbeat also drives HTTP readiness on idle volumes.
            // A reachable metadata log alone cannot establish ownership.
            pack.check_prefix()?;
            let expires_at_ms = expires(now()?, ttl)?;
            let mut next = log.state.clone();
            next.auth.holder = Some((lease.owner.clone(), expires_at_ms));
            log.commit(next, || {
                require_live(lease.expires_at_ms.min(expires_at_ms))
            })?;
            Ok(WriterLease {
                expires_at_ms,
                ..lease
            })
        })
        .await
    }

    async fn release_writer(&self, lease: &WriterLease) -> Result<()> {
        let lease = lease.clone();
        self.run(move |log, _| {
            log.state.auth.check(&lease)?;
            let mut next = log.state.clone();
            next.auth.holder = None;
            log.commit(next, || require_live(lease.expires_at_ms))
        })
        .await
    }

    async fn publish(
        &self,
        expected_revision: u64,
        lease: &WriterLease,
        namespace: Namespace,
    ) -> Result<u64> {
        let lease = lease.clone();
        self.run(move |log, pack| {
            let mut auth = log.state.auth.clone();
            auth.check(&lease)?;
            if auth.revision != expected_revision {
                return Err(FsError::new(ErrorCode::Eagain));
            }
            let revision = expected_revision.checked_add(1).ok_or_else(overflow)?;
            validation::validate_update(log.state.namespace.as_ref(), &namespace)?;
            pack.check_update(log.state.namespace.as_ref(), &namespace)?;
            auth.revision = revision;
            let next = State {
                auth,
                namespace: Some(namespace),
            };
            log.commit(next, || require_live(lease.expires_at_ms))?;
            Ok(revision)
        })
        .await
    }

    async fn flush(&self) -> Result<()> {
        self.run(|log, _| log.flush()).await
    }
}

#[cfg(test)]
#[tokio::test]
async fn grouped_turns_can_commit_and_reuse_space_while_other_drives_are_queued() {
    use crate::{JournalBlocks, PAGE, tests::namespace};
    use mount_rs_core::storage::BlockStore;
    use std::task::Poll;
    use tokio::time::timeout;

    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("drive");
    let limit = Some(9 * PAGE);
    let (mut metadata, _, recycle) = crate::open_with_reuse(&path, limit, None, PAGE)
        .await
        .unwrap();
    // Control both queues without affecting any other test.
    let workers = Arc::new(Workers::new(1, 1, 1).unwrap());
    metadata.workers = workers.clone();
    let blocks = JournalBlocks::new(metadata.inner.lock().await.pack.clone(), workers.clone());
    let lease = metadata
        .acquire_writer("writer", Duration::from_secs(60))
        .await
        .unwrap();
    let start = workers.writes.pause();
    let mut pending = Vec::new();
    for _ in 0..8 {
        let mut put = blocks.put(b"one");
        std::future::poll_fn(|cx| {
            assert!(put.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        pending.push(put);
    }
    drop(pending.remove(0));
    start.send(()).unwrap();
    let first = pending.pop().unwrap().await.unwrap();
    for put in pending {
        put.await.unwrap();
    }
    assert_eq!(
        std::fs::metadata(path.join("blocks.pack")).unwrap().len(),
        8 * PAGE + 3
    );

    let writes = workers.writes.pause_with_backlog();
    let commits = workers.metadata.pause_with_backlog();
    let second = timeout(Duration::from_secs(5), async {
        let rev = metadata
            .publish(0, &lease, namespace(Some(&first)))
            .await
            .unwrap();
        recycle
            .reclaimer
            .apply(&lease, rev, [first.clone()].into())
            .unwrap();
        // The batch filled the pack, including the cancelled caller's page.
        blocks.put(b"two").await.unwrap()
    })
    .await
    .unwrap();
    writes.send(()).unwrap();
    commits.send(()).unwrap();
    assert_eq!(blocks.get(&first).await.unwrap(), b"one");
    assert_eq!(
        metadata
            .publish(1, &lease, namespace(Some(&second)))
            .await
            .unwrap(),
        2
    );
    metadata.release_writer(&lease).await.unwrap();
    drop((metadata, blocks, workers, recycle));
    let (metadata, blocks, _) = crate::open_with_reuse(&path, limit, None, PAGE)
        .await
        .unwrap();
    let state = metadata.load().await.unwrap();
    assert_eq!(state.revision, 2);
    assert_eq!(
        serde_json::to_value(state.namespace).unwrap(),
        serde_json::to_value(namespace(Some(&second))).unwrap()
    );
    assert_eq!(blocks.get(&second).await.unwrap(), b"two");
}

#[cfg(test)]
#[tokio::test]
async fn cancelling_after_submission_does_not_release_the_turn_or_lose_the_fence() {
    use std::task::Poll;
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("drive");
    let (mut metadata, _) = crate::open(&path, None).await.unwrap();
    metadata.workers = Arc::new(Workers::new(1, 1, 1).unwrap());
    let release = metadata.workers.metadata.pause();
    let ttl = Duration::from_secs(60);
    let mut acquire = metadata.acquire_writer("first", ttl);
    std::future::poll_fn(|cx| {
        assert!(acquire.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    drop(acquire);
    assert!(metadata.inner.try_lock().is_none());
    release.send(()).unwrap();
    assert_eq!(
        metadata
            .acquire_writer("second", ttl)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Eagain
    );
    drop(metadata);
    let (reopened, _) = crate::open(&path, None).await.unwrap();
    assert_eq!(
        reopened
            .acquire_writer("second", ttl)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Eagain
    );
}
