//! Run in release mode with a scope count (1, 2 or 4) and a traffic pattern
//! (single, warm, continuous, large, wide, skew, mixed, mixed16 or fill).
//! Output columns are case, scopes, clients, bytes, total slots, reads,
//! backing gets, puts, evictions, reads/s, p50 ms and p99 ms.
//! The RAM tier is disabled. Worker and fill limits are shared. Each scope
//! has its own SQLite page cache, so additional scopes can use more memory.
#[path = "cache_support/backing.rs"]
mod backing;

use backing::Backing;
use mount_rs_core::storage::{BlockId, BlockStore};
use mount_rs_host::{DiskCacheBudget, DiskCachedBlockStore};
use std::{
    sync::{Arc, atomic::Ordering},
    time::Instant,
};

// One private WAL database per scope. Hold the drive payload and worker
// allowance constant and distribute read keys by number. The synthetic
// writer IDs represent distinct blocks assigned to the writer's scope.
#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let mut args = std::env::args().skip(1);
    let scopes: usize = args.next().expect("expected scope count").parse().unwrap();
    assert!(matches!(scopes, 1 | 2 | 4));
    let traffic = args.next().expect("expected traffic pattern");
    let case = traffic.as_str();
    let (size, clients, rounds, capacity, stream): (usize, usize, usize, usize, bool) = match case {
        "warm" => (4096, 24, 1600, 64, false),
        "continuous" => (4096, 24, 2400, 64, true),
        "large" => (16384, 24, 1200, 64, true),
        "single" => (4096, 1, 10000, 64, true),
        "wide" => (4096, 24, 1600, 1024, true),
        "skew" => (4096, 24, 1600, 1024, true),
        "mixed" => (4096, 20, 400, 64, false),
        "mixed16" => (16384, 20, 240, 64, false),
        "fill" => (4096, 24, 200, 64, false),
        _ => panic!("unknown traffic"),
    };
    let mixed = case.starts_with("mixed");
    let wide = case == "wide";
    let skew = case == "skew";
    let fill = case == "fill";
    let root = tempfile::tempdir().unwrap();
    let backing = Arc::new(Backing::new(size, false));
    let budget = DiskCacheBudget::new(4, 4)
        .unwrap()
        .with_hybrid(true)
        .with_open_files(128);
    let mut stores = Vec::with_capacity(scopes);
    for id in 0..scopes {
        stores.push(
            DiskCachedBlockStore::open_with_budget(
                backing.clone(),
                root.path(),
                &format!("part-{id}"),
                ((size + 80) * (capacity / scopes)) as u64,
                capacity / scopes,
                budget.clone(),
            )
            .await
            .unwrap(),
        );
    }
    let stores = Arc::new(stores);
    let preload = if wide || skew {
        capacity
    } else if fill {
        0
    } else {
        clients
    };
    let key = |n| BlockId(format!("read-{n}"));
    for n in 0..preload {
        stores[n % scopes].get(&key(n)).await.unwrap();
    }
    assert_eq!(backing.gets.swap(0, Ordering::Relaxed), preload);
    let barrier = Arc::new(tokio::sync::Barrier::new(clients));
    let mut tasks = tokio::task::JoinSet::new();
    let start = Instant::now();
    for client in 0..clients {
        let (stores, backing, barrier) = (stores.clone(), backing.clone(), barrier.clone());
        tasks.spawn(async move {
            let mut times = Vec::with_capacity(rounds);
            for round in 0..rounds {
                let serial = round * clients + client;
                let n = if fill {
                    serial
                } else if skew && client < 18 {
                    4 * ((round * 18 + client) * 619 % (capacity / 4))
                } else if wide || skew {
                    (serial * 619) % capacity
                } else {
                    client
                };
                let id = key(n);
                let store = &stores[n % scopes];
                if round == 0 || !stream {
                    barrier.wait().await;
                }
                let read = async {
                    let now = Instant::now();
                    let bytes = store.get(&id).await.unwrap();
                    times.push(now.elapsed().as_secs_f64() * 1000.);
                    assert_eq!(bytes[..8], (n as u64).to_le_bytes());
                    assert_eq!(bytes[8..], backing.data[8..]);
                };
                if mixed && client % 5 == 0 {
                    let ((), put) = tokio::join!(read, store.put(&backing.data));
                    put.unwrap();
                } else {
                    read.await;
                }
            }
            times
        });
    }
    let mut times = Vec::new();
    while let Some(t) = tasks.join_next().await {
        times.extend(t.unwrap());
    }
    let elapsed = start.elapsed().as_secs_f64();
    let count = times.len();
    assert_eq!(count, clients * rounds);
    times.sort_by(f64::total_cmp);
    let gets = backing.gets.load(Ordering::Relaxed);
    let puts = backing.puts.load(Ordering::Relaxed);
    assert_eq!(gets, if fill { count } else { 0 });
    assert_eq!(puts, if mixed { count / 5 } else { 0 });
    let (mut evictions, mut hits, mut attempts) = (0, 0, 0);
    for store in stores.iter() {
        let s = store.stats().await.unwrap();
        assert!(!s.disabled && s.corruptions == 0 && s.io_failures == 0 && s.hot_hits == 0);
        evictions += s.evictions;
        hits += s.hits;
        attempts += s.fill_attempts;
    }
    assert_eq!(hits as usize, count - gets);
    assert_eq!(attempts as usize, preload + gets + puts);
    assert_eq!(
        evictions as usize,
        (preload + gets + puts).saturating_sub(capacity)
    );
    println!(
        "{case},{scopes},{clients},{size},{capacity},{count},{gets},{puts},{evictions},{:.2},{:.5},{:.5}",
        count as f64 / elapsed,
        times[count / 2],
        times[(count * 99).div_ceil(100) - 1]
    );
}
