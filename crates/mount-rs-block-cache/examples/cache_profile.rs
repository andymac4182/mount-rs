//! With no arguments, measure 4 KiB RAM hits. To compare reads of a
//! 256 KiB block use e.g. `cache_profile peer 512 count`. Replace `count`
//! with `time` to disable allocator counters. Other sources are `peer-full`,
//! `ram`, `disk`, `empty` and `saturated`. The peer and backing are local
//! fixtures. These timings exclude networking, Redis and provider I/O.
//! Use `cache_profile layouts 6` for six alternating pairs of file and
//! default hybrid runs with recovery, verified disk hits and RAM hits.
#[path = "cache_profile/layouts.rs"]
mod layouts;

use async_trait::async_trait;
use mount_rs_block_cache::blob::*;
use mount_rs_core::{
    Result,
    storage::{BlockId, BlockStore, ConcurrentBackingId},
};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Instant,
};
struct Counter;
static ENABLED: AtomicBool = AtomicBool::new(false);
static ALLOCS: AtomicU64 = AtomicU64::new(0);
static BYTES: AtomicU64 = AtomicU64::new(0);
unsafe impl GlobalAlloc for Counter {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if ENABLED.load(Ordering::Relaxed) {
            ALLOCS.fetch_add(1, Ordering::Relaxed);
            BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);
        }
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        if ENABLED.load(Ordering::Relaxed) {
            ALLOCS.fetch_add(1, Ordering::Relaxed);
            BYTES.fetch_add(n as u64, Ordering::Relaxed);
        }
        unsafe { System.realloc(p, l, n) }
    }
}
#[global_allocator]
static ALLOCATOR: Counter = Counter;
struct Backing {
    bytes: Vec<u8>,
    gets: AtomicU64,
}
#[async_trait]
impl BlockStore for Backing {
    fn durable(&self) -> bool {
        true
    }
    async fn prepare_concurrent_backing(&self) -> Result<ConcurrentBackingId> {
        ConcurrentBackingId::from_bytes([1; 16])
    }
    async fn verify_concurrent_backing(&self, _: ConcurrentBackingId) -> Result<()> {
        Ok(())
    }
    async fn put(&self, _: &[u8]) -> Result<BlockId> {
        Ok(BlockId("opaque".into()))
    }
    async fn get(&self, _: &BlockId) -> Result<Vec<u8>> {
        self.gets.fetch_add(1, Ordering::Relaxed);
        Ok(self.bytes.clone())
    }
    async fn flush(&self) -> Result<()> {
        Ok(())
    }
    async fn delete(&self, _: &BlockId) -> Result<()> {
        Ok(())
    }
}
async fn measure(name: &str, store: &dyn BlockStore, id: &BlockId, n: u64) {
    ALLOCS.store(0, Ordering::Relaxed);
    BYTES.store(0, Ordering::Relaxed);
    ENABLED.store(true, Ordering::Relaxed);
    let started = Instant::now();
    for _ in 0..n {
        let b = store.get(id).await.unwrap();
        std::hint::black_box(b);
    }
    let elapsed = started.elapsed();
    ENABLED.store(false, Ordering::Relaxed);
    println!(
        "CACHE_PROFILE name={name} reads={n} elapsed_us={} reads_per_second={:.0} allocs_per_read={:.3} allocated_bytes_per_read={:.3}",
        elapsed.as_micros(),
        n as f64 / elapsed.as_secs_f64(),
        ALLOCS.load(Ordering::Relaxed) as f64 / n as f64,
        BYTES.load(Ordering::Relaxed) as f64 / n as f64
    );
}
struct RepeatPeer {
    value: bytes::Bytes,
    gets: AtomicU64,
}

#[async_trait]
impl PeerTransport for RepeatPeer {
    async fn get(&self, _: &PeerId, _: &CacheScope, _: &BlockId) -> Result<Option<Vec<u8>>> {
        panic!("the shared peer read is required")
    }
    async fn get_shared(
        &self,
        _: &PeerId,
        _: &CacheScope,
        _: &BlockId,
    ) -> Result<Option<bytes::Bytes>> {
        self.gets.fetch_add(1, Ordering::Relaxed);
        Ok(Some(self.value.clone()))
    }
    async fn put(&self, _: &PeerId, _: &CacheScope, _: &BlockId, _: &[u8]) -> Result<()> {
        panic!("a peer hit must not enqueue a placement")
    }
}

// Each case uses one verified output shape and a fresh cache. A block the
// size of max_blob_bytes cannot fit its pending reservation plus overhead
// in a cache with zero RAM, so misses below stay cold with no writer race.
async fn miss_profile(case: &str, n: u64, count: bool) {
    const BLOCK: usize = 256 * 1024;
    const RANGE: usize = 4096;
    const OFFSET: usize = 1009;
    assert!(n > 0);
    let full = case == "peer-full";
    let disk = case == "disk";
    let ram = case == "ram";
    let peer = case == "peer" || full;
    let busy = case == "saturated";
    assert!(ram || disk || peer || busy || case == "empty");
    let dir = tempfile::tempdir().unwrap();
    let payload = bytes::Bytes::from((0..BLOCK).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    let local = LocalCache::new(LocalCacheConfig {
        directory: dir.path().join("cache"),
        memory_bytes: if ram { 2 * BLOCK } else { 0 },
        disk_bytes: 2 * (BLOCK + 80),
        max_entries: 32,
        max_blob_bytes: BLOCK,
    })
    .unwrap();
    let identity = ScopeIdentity {
        cluster: "bench".into(),
        partition: "p".into(),
        drive: "d".into(),
    };
    let id = BlockId("opaque".into());
    let backing = Arc::new(Backing {
        bytes: payload.to_vec(),
        gets: AtomicU64::new(0),
    });
    let replica = Arc::new(RepeatPeer {
        value: payload.clone(),
        gets: AtomicU64::new(0),
    });
    let mut store = CachedBlockStore::new(
        backing.clone(),
        local.clone(),
        identity.clone(),
        IntegrityPolicy::Opaque,
    );
    let runtime = if peer {
        let me = PeerId("local".into());
        let d = FixedDiscovery::new(vec![me.clone(), PeerId("source".into())], 2).unwrap();
        let runtime =
            DistributedRuntime::new(d, replica.clone(), me, DistributedConfig::default()).unwrap();
        store = store.with_runtime(runtime.clone());
        Some(runtime)
    } else {
        None
    };
    let scope = CacheScope {
        identity,
        backing: store.prepare_concurrent_backing().await.unwrap(),
    };
    if ram {
        local
            .insert_memory_shared(
                &scope,
                &id,
                Arc::from(payload.as_ref()),
                IntegrityPolicy::Opaque,
            )
            .unwrap();
    } else if disk {
        local
            .insert(&scope, &id, &payload, IntegrityPolicy::Opaque)
            .unwrap();
        assert_eq!(local.usage(), (0, BLOCK + 80, 1));
    } else {
        assert!(local.reserve_pending(BLOCK).is_none());
    }
    let mut held = Vec::new();
    if busy {
        for _ in 0..8 {
            held.push(local.io_permit().await.unwrap());
        }
    }
    let warm = if busy { 1 } else { 16 };
    let mut output = [0u8; RANGE];
    let metrics = store.metrics();
    let dynamic: &dyn BlockStore = &store;
    for (timed, reads) in [(false, warm), (true, n)] {
        let before = metrics.snapshot();
        let backing0 = backing.gets.load(Ordering::Relaxed);
        let peer0 = replica.gets.load(Ordering::Relaxed);
        ALLOCS.store(0, Ordering::Relaxed);
        BYTES.store(0, Ordering::Relaxed);
        ENABLED.store(timed && count, Ordering::Relaxed);
        let start = Instant::now();
        for _ in 0..reads {
            if full {
                let got = dynamic.get(&id).await.unwrap();
                assert_eq!(got.as_slice(), payload.as_ref());
                std::hint::black_box(got);
            } else {
                output.fill(255);
                dynamic.read_into(&id, OFFSET, &mut output).await.unwrap();
                assert_eq!(&output[..], &payload[OFFSET..OFFSET + RANGE]);
                std::hint::black_box(&output);
            }
        }
        let elapsed = start.elapsed();
        ENABLED.store(false, Ordering::Relaxed);
        let allocations = ALLOCS.load(Ordering::Relaxed);
        let bytes = BYTES.load(Ordering::Relaxed);
        let after = metrics.snapshot();
        let fetched = backing.gets.load(Ordering::Relaxed) - backing0;
        let replicas = replica.gets.load(Ordering::Relaxed) - peer0;
        let local_hits = after.local_hits - before.local_hits;
        assert_eq!(fetched, if busy || case == "empty" { reads } else { 0 });
        assert_eq!(replicas, if peer { reads } else { 0 });
        assert_eq!(local_hits, if ram || disk { reads } else { 0 });
        assert_eq!(after.peer_hits - before.peer_hits, replicas);
        assert_eq!(after.backing_fetches - before.backing_fetches, fetched);
        assert_eq!(
            after.hit_bytes - before.hit_bytes,
            (local_hits + replicas) * BLOCK as u64
        );
        assert_eq!(after.cache_errors, before.cache_errors);
        if timed {
            println!(
                "CACHE_MISS case={case} count={count} reads={reads} elapsed_ns={} allocs={allocations} bytes={bytes} backing={fetched} peers={replicas} local={local_hits}",
                elapsed.as_nanos()
            );
        }
    }
    drop(held);
    if let Some(runtime) = runtime {
        runtime.shutdown().await;
    }
    local.shutdown().await;
}

fn main() {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if let [mode, pairs] = args.as_slice()
        && mode == "layouts"
    {
        layouts::compare(pairs.parse().unwrap());
        return;
    }
    profile(args);
}

#[tokio::main(flavor = "current_thread")]
async fn profile(args: Vec<String>) {
    if let [case, n, mode] = args.as_slice() {
        assert!(mode == "count" || mode == "time");
        miss_profile(case, n.parse().unwrap(), mode == "count").await;
        return;
    }
    assert!(args.is_empty(), "expected CASE READS count|time");
    let dir = tempfile::tempdir().unwrap();
    let backing = Arc::new(Backing {
        bytes: vec![42; 4096],
        gets: AtomicU64::new(0),
    });
    let local = LocalCache::new(LocalCacheConfig {
        directory: dir.path().join("cache"),
        memory_bytes: 4 * 1024 * 1024,
        disk_bytes: 16 * 1024 * 1024,
        max_entries: 1000,
        max_blob_bytes: 4096,
    })
    .unwrap();
    let cache = CachedBlockStore::new(
        backing.clone(),
        local.clone(),
        ScopeIdentity {
            cluster: "bench".into(),
            partition: "p".into(),
            drive: "d".into(),
        },
        IntegrityPolicy::Opaque,
    );
    cache.prepare_concurrent_backing().await.unwrap();
    let id = BlockId("opaque".into());
    cache.get(&id).await.unwrap();
    local.shutdown().await;
    measure("uncached_memory_provider", backing.as_ref(), &id, 100_000).await;
    let before = backing.gets.load(Ordering::Relaxed);
    measure("warm_ram_cache", &cache, &id, 100_000).await;
    println!(
        "CACHE_PROFILE warm_backing_gets={} cache_hits={}",
        backing.gets.load(Ordering::Relaxed) - before,
        cache.metrics().snapshot().local_hits
    );
}
