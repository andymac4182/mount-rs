//! Exercise the SQLite owner and the exclusive segment writer on the same
//! scope, with a real backing directory and a bounded descriptor cache.
#![cfg(unix)]

use mount_rs_core::storage::BlockStore;
use mount_rs_host::{DiskCacheBudget, DiskCachedBlockStore, LocalBlockStore};
use std::sync::Arc;
use std::time::Duration;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hybrid_cache_recovers_mixed_size_reads_and_deletion() {
    let source = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let backing = Arc::new(LocalBlockStore::open(source.path()).unwrap());
    let budget = DiskCacheBudget::new(4, 4)
        .unwrap()
        .with_hybrid(true)
        .with_open_files(2);
    let open = || {
        DiskCachedBlockStore::open_with_budget(
            backing.clone(),
            root.path(),
            "local-generation",
            256 << 10,
            4,
            budget.clone(),
        )
    };
    let mut blocks = Vec::new();
    for (n, size) in [16384, 16385, 65536, 65537, 4096, 32768, 98304, 131072]
        .into_iter()
        .enumerate()
    {
        let data = vec![n as u8; size];
        blocks.push((backing.put(&data).await.unwrap(), Arc::new(data)));
    }

    let cache = open().await.unwrap();
    tokio::time::timeout(Duration::from_secs(60), async {
        for _ in 0..8 {
            let mut tasks = tokio::task::JoinSet::new();
            for (id, data) in &blocks {
                let (cache, id, data) = (cache.clone(), id.clone(), data.clone());
                tasks.spawn(async move {
                    assert_eq!(cache.get(&id).await.unwrap(), *data);
                });
            }
            while let Some(result) = tasks.join_next().await {
                result.unwrap();
            }
        }
        // An exclusive operation also waits for admitted maintenance.
        cache.delete(&blocks[7].0).await.unwrap();
    })
    .await
    .expect("mixed fills or compaction stalled");

    let stats = cache.stats().await.unwrap();
    assert!(!stats.disabled);
    assert_eq!((stats.corruptions, stats.io_failures), (0, 0));
    assert!(stats.compactions > 0 && stats.evictions > 0);
    assert!(stats.resident_entries <= 4 && stats.resident_bytes <= 256 << 10);

    // Establish known survivors from all three write paths. A backing fetch
    // could mask a broken locator, so also check the post-reopen hit counts.
    cache.clear().await.unwrap();
    for (id, data) in &blocks[..4] {
        assert_eq!(cache.get(id).await.unwrap(), **data);
    }
    let deleted = &blocks[1].0;
    cache.delete(deleted).await.unwrap();
    drop(cache);

    let cache = open().await.unwrap();
    assert_eq!(cache.stats().await.unwrap().resident_entries, 3);
    for n in [0, 2, 3] {
        let (id, data) = &blocks[n];
        assert_eq!(cache.get(id).await.unwrap(), **data);
    }
    let stats = cache.stats().await.unwrap();
    assert_eq!((stats.hits, stats.misses), (3, 0));
    assert!(cache.get(deleted).await.is_err());
}
