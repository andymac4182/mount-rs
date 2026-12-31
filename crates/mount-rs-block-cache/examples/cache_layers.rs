//! Compare a shared hybrid hot budget with a per-store RAM cache over the
//! same warm hybrid store. Run in release mode with one mode and case, e.g.
//! `--example cache_layers -- hot range`. Set CACHE_REPEAT to lengthen a run
//! or CACHE_ROTATE=1 to cycle through every key instead of reusing one per
//! client. All data lives in temporary stores.
use mount_rs_block_cache::{BlockCacheOptions, CacheLayers, DiskCacheBudget, DiskCacheOptions};
use mount_rs_core::storage::{BlockExtent, BlockStore};
use mount_rs_memory::MemoryBlockStore;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::Barrier;

const CLIENTS: usize = 25;
const RAM: usize = 8 << 20;
const RANGE: usize = 4096;

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let mut args = std::env::args().skip(1);
    let mode = args.next().expect("disk, hot or ram");
    let case = args.next().expect("small, range, share or large");
    let (block_bytes, keys, rounds) = match case.as_str() {
        "small" => (4096, CLIENTS, 4000),
        "range" => (65536, CLIENTS, 4000),
        "share" => (65536, CLIENTS, 1600),
        "large" => (1 << 20, 4, 100),
        _ => panic!("expected small, range, share or large"),
    };
    let repeat = std::env::var("CACHE_REPEAT").map_or(1, |s| s.parse::<usize>().unwrap());
    assert!((1..=16).contains(&repeat));
    let rounds = rounds * repeat;
    let rotate = std::env::var("CACHE_ROTATE").is_ok_and(|s| s == "1");
    let (ram, hot) = match mode.as_str() {
        "disk" => (0, 0),
        "hot" => (0, RAM),
        "ram" => (RAM, 0),
        _ => panic!("expected disk, hot or ram"),
    };
    let root = tempfile::tempdir().unwrap();
    let layers = CacheLayers {
        block_cache: (ram != 0).then_some(BlockCacheOptions {
            max_bytes: ram,
            max_entries: 2048,
        }),
        disk_cache: Some(DiskCacheOptions {
            root: root.path().to_owned(),
            scope: "scratch".into(),
            max_bytes: 64 << 20,
            max_entries: 2048,
        }),
        budget: DiskCacheBudget::new(4, 4)
            .unwrap()
            .with_hybrid(true)
            .with_open_files(128)
            .with_hot_bytes(hot),
    };
    let backing = Arc::new(MemoryBlockStore::new());
    let mut blocks = Vec::new();
    for key in 0..keys {
        let data: Vec<u8> = (0..block_bytes)
            .map(|i| (i ^ (i >> 9) ^ key) as u8)
            .collect();
        let id = backing.put(&data).await.unwrap();
        blocks.push((
            [BlockExtent {
                block: id,
                file_offset: 0,
                block_offset: 0,
                length: block_bytes as u64,
            }],
            data,
        ));
    }
    let (store, controls) = layers.open(backing).await.unwrap();
    // First read fills the persistent cache, second can promote verified data.
    for (extents, data) in &blocks {
        for _ in 0..2 {
            assert_eq!(store.get(&extents[0].block).await.unwrap(), *data);
        }
    }
    let ram_before = controls.block_cache_stats().await.map_or(0, |s| s.hits);
    let before = controls.disk_cache_stats().await.unwrap().unwrap();
    assert_eq!(before.resident_entries, keys);
    let blocks = Arc::new(blocks);
    let barrier = Arc::new(Barrier::new(CLIENTS));
    let mut tasks = Vec::new();
    for client in 0..CLIENTS {
        let blocks = blocks.clone();
        let (barrier, store, case) = (barrier.clone(), store.clone(), case.clone());
        tasks.push(tokio::spawn(async move {
            let mut buffer = vec![0; RANGE];
            let mut samples = Vec::with_capacity(rounds);
            let mut pins = 0;
            barrier.wait().await;
            let started = Instant::now();
            for round in 0..rounds {
                let key = (client + if rotate { round } else { 0 }) % keys;
                let (extents, expected) = &blocks[key];
                let id = &extents[0].block;
                let offset = (round * 197 + client) % (block_bytes - RANGE + 1);
                let start = Instant::now();
                if case == "range" || case == "large" {
                    store.read_into(id, offset, &mut buffer).await.unwrap();
                    samples.push(start.elapsed());
                    assert_eq!(buffer, expected[offset..offset + RANGE]);
                } else if case == "share"
                    && let Some(data) = store.try_share_blocks(extents)
                {
                    samples.push(start.elapsed());
                    assert_eq!(data.len(), 1);
                    assert_eq!(data[0].as_ref(), expected.as_slice());
                    pins += 1;
                } else {
                    let data = store.get(id).await.unwrap();
                    samples.push(start.elapsed());
                    assert_eq!(data, *expected);
                }
                if round % 32 == 31 {
                    tokio::task::yield_now().await;
                }
            }
            (samples, pins, started, Instant::now())
        }));
    }
    let mut times = Vec::with_capacity(CLIENTS * rounds);
    let mut pinned = 0;
    let mut start = None;
    let mut end = None;
    for task in tasks {
        let (samples, pins, started, finished) = task.await.unwrap();
        start = Some(start.map_or(started, |s: Instant| s.min(started)));
        times.extend(samples);
        pinned += pins;
        end = Some(end.map_or(finished, |e: Instant| e.max(finished)));
    }
    let after = controls.disk_cache_stats().await.unwrap().unwrap();
    assert_eq!(after.misses, before.misses);
    assert!(!after.disabled && after.corruptions == 0 && after.io_failures == 0);
    let hot_hits = after.hot_hits - before.hot_hits;
    let ram_hits = controls
        .block_cache_stats()
        .await
        .map_or(0, |s| s.hits - ram_before);
    times.sort_unstable();
    let n = times.len();
    assert_eq!(n, CLIENTS * rounds);
    assert_eq!(ram_hits + (after.hits - before.hits), n as u64);
    let rate = n as f64 / (end.unwrap() - start.unwrap()).as_secs_f64();
    let us = |p: usize| times[(n * p).div_ceil(100) - 1].as_secs_f64() * 1e6;
    println!(
        "mode,case,rotate,clients,block_bytes,reads,reads_s,p50_us,p99_us,ram_hits,hot_hits,pinned"
    );
    println!(
        "{mode},{case},{rotate},{CLIENTS},{block_bytes},{n},{rate:.1},{:.3},{:.3},{ram_hits},{hot_hits},{pinned}",
        us(50),
        us(99)
    );
}
