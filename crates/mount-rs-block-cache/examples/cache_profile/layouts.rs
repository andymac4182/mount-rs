//! Replay identical IDs on private directories and alternate layout order.
//! This measures the local blob API. The backing should see zero GETs.
use super::*;
use mount_rs_block_cache::DiskCacheLayout;
use sha2::{Digest, Sha256};
use tokio::{sync::Barrier, task::JoinSet};

const POLICY: IntegrityPolicy = IntegrityPolicy::Sha256Prefixed;

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
pub(super) async fn compare(pairs: usize) {
    assert!(pairs > 0);
    println!(
        "pair,layout,tier,bytes,keys,clients,reads,reads_s,p50_us,p99_us,inserts_s,reopen_us,backing_gets"
    );
    for pair in 1..=pairs {
        let mut layouts = [DiskCacheLayout::Files, DiskCacheLayout::Auto];
        if pair % 2 == 0 {
            layouts.reverse();
        }
        for (size, keys, reads) in [(4096, 1024, 8192), (65536, 256, 2048), (1048576, 32, 128)] {
            let records = (0..keys)
                .map(|i: usize| {
                    let mut payload = vec![(i % 251) as u8; size];
                    payload[..8].copy_from_slice(&(i as u64).to_le_bytes());
                    let id = BlockId(format!("b{}", hex::encode(Sha256::digest(&payload))));
                    (id, Arc::<[u8]>::from(payload))
                })
                .collect::<Vec<_>>();
            for layout in layouts {
                run(pair, layout, &records, reads).await;
            }
        }
    }
}

async fn run(pair: usize, layout: DiskCacheLayout, records: &[(BlockId, Arc<[u8]>)], reads: usize) {
    let dir = tempfile::tempdir().unwrap();
    let size = records[0].1.len();
    let keys = records.len();
    let mut config = LocalCacheConfig {
        directory: dir.path().to_owned(),
        memory_bytes: 0,
        disk_bytes: (size + 80) * keys,
        max_entries: keys,
        max_blob_bytes: size,
    };
    let scope = CacheScope {
        identity: ScopeIdentity {
            cluster: "bench".into(),
            partition: "local".into(),
            drive: "profile".into(),
        },
        backing: ConcurrentBackingId::from_bytes([1; 16]).unwrap(),
    };
    let cache = LocalCache::open_with_layout(config.clone(), layout).unwrap();
    let format = match cache.layout().unwrap() {
        DiskCacheLayout::Hybrid if layout == DiskCacheLayout::Auto => "hybrid",
        DiskCacheLayout::Files if layout == DiskCacheLayout::Files => "files",
        _ => panic!("unexpected resolved format"),
    };
    let start = Instant::now();
    for (id, bytes) in records {
        cache
            .insert_shared(&scope, id, bytes.clone(), POLICY)
            .unwrap();
    }
    let inserts_s = keys as f64 / start.elapsed().as_secs_f64();
    assert_eq!(cache.usage().2, keys);
    drop(cache);

    let ids = Arc::new(records.iter().map(|(id, _)| id.clone()).collect::<Vec<_>>());
    for tier in ["disk", "ram"] {
        if tier == "ram" {
            config.memory_bytes = keys * size;
        }
        let start = Instant::now();
        let local = LocalCache::new(config.clone()).unwrap();
        let reopen_us = start.elapsed().as_micros();
        assert_eq!(local.usage().2, keys);
        let backing = Arc::new(Backing {
            bytes: Vec::new(),
            gets: AtomicU64::new(0),
        });
        let store = Arc::new(CachedBlockStore::new(
            backing.clone(),
            local.clone(),
            scope.identity.clone(),
            POLICY,
        ));
        assert_eq!(
            store.prepare_concurrent_backing().await.unwrap(),
            scope.backing
        );
        for (id, bytes) in records {
            assert_eq!(store.get(id).await.unwrap().as_slice(), bytes.as_ref());
        }
        assert_eq!(local.usage().0, config.memory_bytes);
        for clients in [1, 8] {
            let mut tasks = JoinSet::new();
            let start = Arc::new(Barrier::new(clients + 1));
            for worker in 0..clients {
                let (ids, store, start) = (ids.clone(), store.clone(), start.clone());
                tasks.spawn(async move {
                    let mut latencies = Vec::with_capacity(reads / clients);
                    start.wait().await;
                    for i in (worker..reads).step_by(clients) {
                        let index = (i * 31) % ids.len();
                        let then = Instant::now();
                        let data = store.get(&ids[index]).await.unwrap();
                        latencies.push(then.elapsed().as_nanos() as u64);
                        assert_eq!(data.len(), size);
                        assert_eq!(&data[..8], &(index as u64).to_le_bytes());
                        assert_eq!(data[size - 1], (index % 251) as u8);
                    }
                    latencies
                });
            }
            let mut times = Vec::with_capacity(reads);
            let then = Instant::now();
            start.wait().await;
            while let Some(sample) = tasks.join_next().await {
                times.extend(sample.unwrap());
            }
            let rate = reads as f64 / then.elapsed().as_secs_f64();
            assert_eq!(times.len(), reads);
            times.sort_unstable();
            let percentile = |p: usize| times[(p * reads).div_ceil(100) - 1] as f64 / 1000.0;
            let gets = backing.gets.load(Ordering::Relaxed);
            assert_eq!(gets, 0);
            println!(
                "{pair},{format},{tier},{size},{keys},{clients},{reads},{rate:.2},{:.3},{:.3},{inserts_s:.2},{reopen_us},{gets}",
                percentile(50),
                percentile(99)
            );
        }
    }
}
