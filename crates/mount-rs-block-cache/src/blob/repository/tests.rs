use super::*;
use crate::blob::{LocalCacheConfig, ScopeIdentity};
use mount_rs_core::{
    S_IFREG, Stats,
    chunking::{Chunker, FixedSizeChunker},
    storage::FileLayout,
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    time::Instant,
};

#[derive(Default)]
struct Backing {
    bytes: ParkCell<BTreeMap<BlockId, Vec<u8>>>,
    authority: Option<ConcurrentBackingId>,
    stale: AtomicBool,
    fetches: AtomicUsize,
    verifications: AtomicUsize,
    parked: ParkCell<Option<BlockId>>,
    entered: tokio::sync::Notify,
}

fn identity() -> ConcurrentBackingId {
    ConcurrentBackingId::from_bytes([1; 16]).unwrap()
}

#[async_trait]
impl BlockStore for Backing {
    fn durable(&self) -> bool {
        true
    }
    fn uses_sha256_block_ids(&self) -> bool {
        true
    }
    async fn prepare_concurrent_backing(&self) -> Result<ConcurrentBackingId> {
        panic!("cache must never provision the authority")
    }
    async fn verify_concurrent_backing(&self, id: ConcurrentBackingId) -> Result<()> {
        self.verifications.fetch_add(1, Ordering::Relaxed);
        if self.stale.load(Ordering::Acquire) || id != self.authority.unwrap_or_else(identity) {
            Err(FsError::new(ErrorCode::Estale))
        } else {
            Ok(())
        }
    }
    async fn put(&self, bytes: &[u8]) -> Result<BlockId> {
        let id = BlockId(format!("b{}", hex::encode(Sha256::digest(bytes))));
        self.bytes
            .lock()
            .unwrap()
            .insert(id.clone(), bytes.to_vec());
        Ok(id)
    }
    async fn get(&self, id: &BlockId) -> Result<Vec<u8>> {
        self.fetches.fetch_add(1, Ordering::Relaxed);
        if self.parked.lock().unwrap().as_ref() == Some(id) {
            self.entered.notify_one();
            return std::future::pending().await;
        }
        self.bytes
            .lock()
            .unwrap()
            .get(id)
            .cloned()
            .ok_or_else(crate::blob::error)
    }
    async fn flush(&self) -> Result<()> {
        Ok(())
    }
    async fn delete(&self, id: &BlockId) -> Result<()> {
        self.bytes.lock().unwrap().remove(id);
        Ok(())
    }
}

struct Fixture {
    _dir: tempfile::TempDir,
    local: Arc<LocalCache>,
    backing: Arc<Backing>,
    scope: CacheScope,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let local = LocalCache::new(LocalCacheConfig {
            directory: dir.path().into(),
            memory_bytes: 8 * 1024 * 1024,
            disk_bytes: 0,
            max_entries: 4096,
            max_blob_bytes: 64 * 1024,
        })
        .unwrap();
        Self {
            _dir: dir,
            local,
            backing: Arc::new(Backing::default()),
            scope: CacheScope {
                identity: ScopeIdentity {
                    cluster: "cluster".into(),
                    partition: "tenant".into(),
                    drive: "repo".into(),
                },
                backing: identity(),
            },
        }
    }
    async fn open(&self, scope: &CacheScope) -> Result<RepositoryCache> {
        RepositoryCache::open(
            self.backing.clone(),
            self.local.clone(),
            scope.clone(),
            IntegrityPolicy::Sha256Prefixed,
            None,
        )
        .await
    }
    fn fetches(&self) -> usize {
        self.backing.fetches.load(Ordering::Relaxed)
    }
}

fn node(extents: Vec<BlockExtent>, size: u64) -> Arc<NodeMetadata> {
    Arc::new(NodeMetadata {
        stats: Stats {
            dev: 1,
            ino: 2,
            mode: S_IFREG | 0o644,
            nlink: 1,
            uid: 0,
            gid: 0,
            rdev: 0,
            size,
            blksize: 4096,
            blocks: size.div_ceil(512),
            atime_ms: 0,
            mtime_ms: 0,
            ctime_ms: 0,
            birthtime_ms: 0,
        },
        data: NodeData::File(FileLayout {
            chunker: FixedSizeChunker::new(4096).unwrap().config(),
            extents,
        }),
    })
}

fn extent(id: &BlockId, file_offset: u64, block_offset: u64, length: u64) -> BlockExtent {
    BlockExtent {
        file_offset,
        block: id.clone(),
        block_offset,
        length,
    }
}

#[tokio::test]
async fn verified_scope_stays_bound_and_recheck_failure_disables_live_grants() {
    let f = Fixture::new();
    let mut wrong = f.scope.clone();
    wrong.backing = ConcurrentBackingId::from_bytes([2; 16]).unwrap();
    assert_eq!(f.open(&wrong).await.err().unwrap().code, ErrorCode::Estale);
    let repo = f.open(&f.scope).await.unwrap();
    assert!(repo.uses_sha256_block_ids());
    assert_eq!(repo.prepare_concurrent_backing().await.unwrap(), identity());
    assert_eq!(f.backing.verifications.load(Ordering::Relaxed), 3);
    assert_eq!(
        repo.verify_concurrent_backing(wrong.backing)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Estale
    );
    let id = f.backing.put(b"data").await.unwrap();
    let reader = repo
        .file(
            &f.scope,
            "main",
            node(vec![extent(&id, 0, 0, 4)], 4),
            PrefetchPolicy::default(),
            |_, _, _| Ok(()),
        )
        .unwrap();
    reader.prefetch(0, 4).await.unwrap();
    assert_eq!(repo.get(&id).await.unwrap(), b"data");
    let other = repo.clone();
    f.backing.stale.store(true, Ordering::Release);
    assert_eq!(
        repo.verify_concurrent_backing(identity())
            .await
            .unwrap_err()
            .code,
        ErrorCode::Estale
    );
    f.backing.stale.store(false, Ordering::Release);
    assert_eq!(
        reader.read_at(0, &mut [0; 4]).await.unwrap_err().code,
        ErrorCode::Estale
    );
    assert_eq!(other.get(&id).await.unwrap_err().code, ErrorCode::Estale);
    assert!(other.prepare_concurrent_backing().await.is_err());
    assert_eq!(f.fetches(), 1);
    f.local.shutdown().await;
}

#[tokio::test]
async fn cache_hits_require_same_authority_repository_and_tenant_and_never_alias_drives() {
    let f = Fixture::new();
    let id = f.backing.put(b"public").await.unwrap();
    let repo = f.open(&f.scope).await.unwrap();
    let ordinary = CachedBlockStore::new(
        f.backing.clone(),
        f.local.clone(),
        f.scope.identity.clone(),
        IntegrityPolicy::Sha256Prefixed,
    );
    ordinary
        .verify_concurrent_backing(identity())
        .await
        .unwrap();
    ordinary.get(&id).await.unwrap();
    assert_eq!(repo.get(&id).await.unwrap(), b"public");
    assert_eq!(f.fetches(), 2);
    let reopened = f.open(&f.scope).await.unwrap();
    assert_eq!(reopened.get(&id).await.unwrap(), b"public");
    assert_eq!(f.fetches(), 2);
    let mut tenant = f.scope.clone();
    tenant.identity.partition = "tenant2".into();
    let mut other = f.scope.clone();
    other.identity.drive = "repo2".into();
    let mut cluster = f.scope.clone();
    cluster.identity.cluster = "cluster2".into();
    for different in [tenant, other, cluster] {
        let foreign = f.open(&different).await.unwrap();
        assert!(
            repo.file(
                &different,
                "main",
                node(vec![], 0),
                PrefetchPolicy::default(),
                |_, _, _| panic!("scope mismatch")
            )
            .is_err()
        );
        foreign.get(&id).await.unwrap();
        assert_eq!(foreign.metrics().snapshot().backing_fetches, 1);
    }
    let mut forged = f.scope.clone();
    forged.identity.drive = format!(
        "{TAG}{}",
        hex::encode(crate::blob::raw_digest(&[b"sha256-b", b"repo"]))
    );
    assert!(
        f.local
            .register_scope(forged.clone(), IntegrityPolicy::Sha256Prefixed)
            .is_err()
    );
    assert!(f.open(&forged).await.is_err());
    let imposter = CachedBlockStore::new(
        f.backing.clone(),
        f.local.clone(),
        forged.identity,
        IntegrityPolicy::Sha256Prefixed,
    );
    imposter
        .verify_concurrent_backing(identity())
        .await
        .unwrap();
    imposter.get(&id).await.unwrap();
    assert_eq!(imposter.metrics().snapshot().local_hits, 0);
    assert_eq!(f.fetches(), 6);
    let mut swapped = f.scope.clone();
    swapped.backing = ConcurrentBackingId::from_bytes([42; 16]).unwrap();
    let independent = Arc::new(Backing {
        authority: Some(swapped.backing),
        ..Default::default()
    });
    assert_eq!(independent.put(b"public").await.unwrap(), id);
    let replacement = RepositoryCache::open(
        independent,
        f.local.clone(),
        swapped,
        IntegrityPolicy::Sha256Prefixed,
        None,
    )
    .await
    .unwrap();
    assert_eq!(replacement.get(&id).await.unwrap(), b"public");
    assert_eq!(replacement.metrics().snapshot().backing_fetches, 1);
    let opaque = RepositoryCache::open(
        f.backing.clone(),
        f.local.clone(),
        f.scope.clone(),
        IntegrityPolicy::Opaque,
        None,
    )
    .await
    .unwrap();
    assert_eq!(opaque.get(&id).await.unwrap(), b"public");
    assert_eq!(opaque.metrics().snapshot().backing_fetches, 1);
    f.local.shutdown().await;
}

#[tokio::test]
async fn file_capabilities_bound_sparse_ranges_and_check_revocation_on_warm_hits() {
    let f = Fixture::new();
    let repo = f.open(&f.scope).await.unwrap();
    let id = f.backing.put(b"xxYES!SECRET").await.unwrap();
    let snapshot = node(vec![extent(&id, 1, 2, 3), extent(&id, 5, 5, 1)], 7);
    let live = Arc::new(AtomicBool::new(true));
    let check = {
        let live = live.clone();
        move |scope: &CacheScope, branch: &str, node: &NodeMetadata| {
            if scope.identity.partition == "tenant"
                && branch == "feature"
                && node.stats.ino == 2
                && live.load(Ordering::Acquire)
            {
                Ok(())
            } else {
                Err(FsError::new(ErrorCode::Eacces))
            }
        }
    };
    let policy = PrefetchPolicy::default();
    assert!(
        repo.file(&f.scope, "denied", snapshot.clone(), policy, check.clone())
            .is_err()
    );
    assert_eq!(f.fetches(), 0);
    let main = repo
        .file(&f.scope, "main", snapshot.clone(), policy, |_, _, _| Ok(()))
        .unwrap();
    let feature = repo
        .file(&f.scope, "feature", snapshot, policy, check)
        .unwrap();
    assert_eq!(
        main.prefetch(0, u64::MAX).await.unwrap(),
        PrefetchReport {
            blocks: 1,
            bytes: 12
        }
    );
    let mut buf = [9; 8];
    assert_eq!(feature.read_at(0, &mut buf).await.unwrap(), 7);
    assert_eq!(&buf, b"\0YES\0!\0\x09");
    assert_eq!(feature.read_at(u64::MAX, &mut buf).await.unwrap(), 0);
    assert_eq!(repo.metrics().snapshot().local_hits, 2);
    live.store(false, Ordering::Release);
    assert_eq!(
        feature.read_at(0, &mut buf).await.unwrap_err().code,
        ErrorCode::Eacces
    );
    assert_eq!(
        feature.prefetch(0, 7).await.unwrap_err().code,
        ErrorCode::Eacces
    );
    assert_eq!(repo.metrics().snapshot().local_hits, 2);
    assert_eq!(f.fetches(), 1);
    f.local.shutdown().await;
}

#[tokio::test]
async fn prefetch_stops_at_dirty_barrier_then_observes_flushed_block() {
    let f = Fixture::new();
    let repo = f.open(&f.scope).await.unwrap();
    let id = repo.put(b"pending").await.unwrap();
    let reader = repo
        .file(
            &f.scope,
            "agent",
            node(vec![extent(&id, 0, 0, 7)], 7),
            PrefetchPolicy::default(),
            |_, _, _| Ok(()),
        )
        .unwrap();
    assert_eq!(reader.prefetch(0, 7).await.unwrap().blocks, 0);
    assert_eq!(f.local.usage(), (0, 0, 0));
    repo.clone().flush().await.unwrap();
    assert_eq!(reader.prefetch(0, 7).await.unwrap().blocks, 1);
    assert_eq!(f.fetches(), 0);
    f.local.shutdown().await;
}

async fn sequential_node(backing: &Backing, count: usize, size: usize) -> Arc<NodeMetadata> {
    let mut extents = Vec::new();
    for i in 0..count {
        let id = backing.put(&vec![i as u8; size]).await.unwrap();
        extents.push(extent(&id, (i * size) as u64, 0, size as u64));
    }
    node(extents, (size * count) as u64)
}

#[tokio::test]
async fn seeks_do_not_prefetch_and_sequential_reads_warm_a_bounded_window() {
    let f = Fixture::new();
    let repo = f.open(&f.scope).await.unwrap();
    let snapshot = sequential_node(&f.backing, 12, 4).await;
    let policy = PrefetchPolicy {
        window_bytes: 12,
        max_blocks: 2,
        sequential: true,
    };
    let reader = repo
        .file(&f.scope, "agent", snapshot, policy, |_, _, _| Ok(()))
        .unwrap();
    let mut buf = [0; 4];
    reader.read_at(0, &mut buf).await.unwrap();
    reader.read_at(12, &mut buf).await.unwrap();
    assert!(reader.stream.lock().unwrap().task.is_none());
    assert_eq!(f.fetches(), 2);
    reader.read_at(16, &mut buf).await.unwrap();
    let task = reader.stream.lock().unwrap().task.take().unwrap();
    task.await.unwrap();
    assert_eq!(f.fetches(), 5);
    reader.read_at(24, &mut buf).await.unwrap();
    assert_eq!(buf, [6; 4]);
    assert_eq!(f.fetches(), 5);
    assert_eq!(reader.prefetch(32, 1).await.unwrap().blocks, 1);
    assert_eq!(reader.prefetch(32, 0).await.unwrap().blocks, 0);
    assert_eq!(reader.prefetch(32, u64::MAX).await.unwrap().blocks, 2);
    assert_eq!(f.fetches(), 7);
    f.local.shutdown().await;
}

/// Reproducible matched request-count profile. One sequential reader per
/// branch, same SHA-256 backing, no speculative reads, no network latency.
#[tokio::test]
async fn branch_fanout_request_profile() {
    const BRANCHES: usize = 8;
    const BLOCKS: usize = 32;
    const CHUNK: usize = 4096;
    for shared in [false, true] {
        let f = Fixture::new();
        let file = sequential_node(&f.backing, BLOCKS, CHUNK).await;
        let mut stores = Vec::new();
        for branch in 0..BRANCHES {
            let mut scope = f.scope.clone();
            if !shared {
                scope.identity.drive = format!("isolated-{branch}");
            }
            stores.push((f.open(&scope).await.unwrap(), scope));
        }
        let mut times = Vec::new();
        let mut buf = vec![0; CHUNK];
        let start = Instant::now();
        for (i, (store, scope)) in stores.iter().enumerate() {
            let reader = store
                .file(
                    scope,
                    &format!("branch-{i}"),
                    file.clone(),
                    PrefetchPolicy {
                        sequential: false,
                        ..Default::default()
                    },
                    |_, _, _| Ok(()),
                )
                .unwrap();
            for block in 0..BLOCKS {
                let now = Instant::now();
                assert_eq!(
                    reader
                        .read_at((block * CHUNK) as u64, &mut buf)
                        .await
                        .unwrap(),
                    CHUNK
                );
                times.push(now.elapsed());
                assert!(buf.iter().all(|&b| b == block as u8));
            }
        }
        let elapsed = start.elapsed();
        times.sort_unstable();
        println!(
            "shared={shared} branches={BRANCHES} q=1 reads={} chunk={CHUNK} backing_gets={} backing_bytes={} p50={:?} p99={:?} reads_per_second={:.0}",
            times.len(),
            f.fetches(),
            f.fetches() * CHUNK,
            times[times.len() / 2],
            times[times.len() * 99 / 100],
            times.len() as f64 / elapsed.as_secs_f64()
        );
        assert_eq!(f.fetches(), if shared { BLOCKS } else { BRANCHES * BLOCKS });
        f.local.shutdown().await;
    }
}

#[tokio::test]
async fn speculative_reads_never_queue_and_release_a_stalled_fetch_on_seek_or_close() {
    let f = Fixture::new();
    let repo = f.open(&f.scope).await.unwrap();
    let snapshot = sequential_node(&f.backing, 8, 4).await;
    let file = || {
        repo.file(
            &f.scope,
            "agent",
            snapshot.clone(),
            PrefetchPolicy::default(),
            |_, _, _| Ok(()),
        )
        .unwrap()
    };
    let mut buf = [0; 4];

    let all = repo
        .slots
        .acquire_many(PREFETCH_SLOTS as u32)
        .await
        .unwrap();
    let busy = file();
    busy.read_at(0, &mut buf).await.unwrap();
    busy.read_at(4, &mut buf).await.unwrap();
    assert!(busy.stream.lock().unwrap().task.is_none());
    drop(all);

    let NodeData::File(layout) = &snapshot.data else {
        unreachable!()
    };
    *f.backing.parked.lock().unwrap() = Some(layout.extents[2].block.clone());
    for seek in [true, false] {
        let reader = file();
        reader.read_at(0, &mut buf).await.unwrap();
        reader.read_at(4, &mut buf).await.unwrap();
        tokio::time::timeout(Duration::from_secs(3), f.backing.entered.notified())
            .await
            .unwrap();
        if seek {
            assert_eq!(reader.read_at(u64::MAX, &mut buf).await.unwrap(), 0);
        } else {
            drop(reader);
        }
        let all = tokio::time::timeout(
            Duration::from_secs(3),
            repo.slots.acquire_many(PREFETCH_SLOTS as u32),
        )
        .await
        .unwrap()
        .unwrap();
        drop(all);
    }
    f.local.shutdown().await;
}
