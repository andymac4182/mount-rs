//! Reopen a real disk cache over a local, syncing block store. Example:
//! `disk_cache_reopen hybrid 4096 1024` (layout, bytes per block, key count).
//! Run in release mode on a Unix test volume. Linux requests page eviction
//! on these cache files only. No run can guarantee a cold storage device.
use mount_rs_core::storage::BlockStore;
use mount_rs_host::{DiskCacheBudget, DiskCachedBlockStore, LocalBlockStore};
use std::{sync::Arc, time::Instant};

const CLIENTS: usize = 25;

#[cfg(target_os = "linux")]
mod cache_support;

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let mut args = std::env::args().skip(1);
    let layout = args.next().expect("expected default, portable or hybrid");
    let size: usize = args.next().unwrap().parse().unwrap();
    let keys: usize = args.next().unwrap().parse().unwrap();
    assert!(args.next().is_none() && (8..=16 << 20).contains(&size));
    assert!(keys.is_power_of_two() && (CLIENTS..=65536).contains(&keys));
    assert!(size <= (256 << 20) / keys);
    let source = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let backing = Arc::new(LocalBlockStore::open(source.path()).unwrap());
    let open = || {
        let budget = DiskCacheBudget::new(4, 4).unwrap();
        let budget = match layout.as_str() {
            "portable" => budget.with_hybrid(false),
            "default" => budget,
            "hybrid" => budget.with_hybrid(true).with_open_files(128),
            _ => panic!("expected default, portable or hybrid"),
        };
        DiskCachedBlockStore::open_with_budget(
            backing.clone(),
            root.path(),
            "restart",
            ((size + 80) * keys) as u64,
            keys,
            budget,
        )
    };
    let cache = open().await.unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    let start = Instant::now();
    for client in 0..CLIENTS {
        let cache = cache.clone();
        tasks.spawn(async move {
            let mut batch = Vec::new();
            let mut data = vec![0x5a; size];
            for i in (client..keys).step_by(CLIENTS) {
                data[..8].copy_from_slice(&(i as u64).to_le_bytes());
                batch.push((i, cache.put(&data).await.unwrap()));
            }
            batch
        });
    }
    let mut ids = Vec::with_capacity(keys);
    while let Some(task) = tasks.join_next().await {
        ids.extend(task.unwrap());
    }
    let put_rate = keys as f64 / start.elapsed().as_secs_f64();
    ids.sort_unstable_by_key(|(i, _)| *i);
    assert_eq!(ids.len(), keys);
    let ids = Arc::new(ids);
    // Drain maintenance and checkpoint the WAL before dropping the scope.
    // The sentinel never occupied one of the measured cache slots.
    let marker = backing.put(b"x").await.unwrap();
    cache.delete(&marker).await.unwrap();
    let stats = cache.stats().await.unwrap();
    assert_eq!(stats.resident_entries, keys);
    assert_eq!(stats.fill_attempts, keys as u64);
    assert!(!stats.disabled && stats.io_failures == 0 && stats.evictions == 0);
    drop(cache);
    #[cfg(target_os = "linux")]
    cache_support::advise_eviction(root.path());
    let started = Instant::now();
    let cache = open().await.unwrap();
    let open_ms = started.elapsed().as_secs_f64() * 1000.;
    println!(
        "layout,bytes,keys,clients,advice,puts_s,open_ms,pass,reads_s,p50_ms,p99_ms,hits,misses"
    );
    for pass in 1..=2 {
        let mut tasks = tokio::task::JoinSet::new();
        let start = Instant::now();
        for client in 0..CLIENTS {
            let (ids, cache) = (ids.clone(), cache.clone());
            tasks.spawn(async move {
                let mut times = Vec::new();
                for i in (client..keys).step_by(CLIENTS) {
                    // An odd stride visits each power-of-two slot once.
                    let index = (i * 619) % keys;
                    let now = Instant::now();
                    let data = cache.get(&ids[index].1).await.unwrap();
                    times.push(now.elapsed().as_secs_f64() * 1000.);
                    assert_eq!(data.len(), size);
                    assert_eq!(&data[..8], &(index as u64).to_le_bytes());
                    assert!(data[8..].iter().all(|&byte| byte == 0x5a));
                }
                times
            });
        }
        let mut times = Vec::with_capacity(keys);
        while let Some(task) = tasks.join_next().await {
            times.extend(task.unwrap());
        }
        let rate = keys as f64 / start.elapsed().as_secs_f64();
        assert_eq!(times.len(), keys);
        times.sort_by(f64::total_cmp);
        let stats = cache.stats().await.unwrap();
        assert_eq!((stats.hits, stats.misses), (pass * keys as u64, 0));
        assert!(!stats.disabled && stats.io_failures == 0 && stats.corruptions == 0);
        println!(
            "{layout},{size},{keys},{CLIENTS},{},{put_rate:.1},{open_ms:.4},{pass},{rate:.1},{:.4},{:.4},{},{}",
            cfg!(target_os = "linux"),
            times[keys / 2],
            times[(keys * 99).div_ceil(100) - 1],
            stats.hits,
            stats.misses
        );
    }
}
