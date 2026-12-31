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

#[tokio::test]
async fn layout_changes_use_fresh_scopes_and_refill_from_the_authority() {
    let source = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let backing = Arc::new(LocalBlockStore::open(source.path()).unwrap());
    let open = |scope: &'static str, hybrid| {
        DiskCachedBlockStore::open_with_budget(
            backing.clone(),
            root.path(),
            scope,
            4 << 20,
            256,
            DiskCacheBudget::default().with_hybrid(hybrid),
        )
    };
    let small = vec![11; 4096];
    let large = vec![23; 65536];
    let files = open("files", false).await.unwrap();
    let a = files.put(&small).await.unwrap();
    let b = files.put(&large).await.unwrap();
    drop(files);

    // A failed switch must leave the previous owner's files intact.
    assert!(open("files", true).await.is_err());
    let files = open("files", false).await.unwrap();
    assert_eq!(files.get(&a).await.unwrap(), small);
    assert_eq!(files.get(&b).await.unwrap(), large);
    assert_eq!(files.stats().await.unwrap().hits, 2);
    drop(files);

    let hybrid = open("hybrid", true).await.unwrap();
    assert_eq!(hybrid.get(&a).await.unwrap(), small);
    assert_eq!(hybrid.get(&b).await.unwrap(), large);
    assert_eq!(hybrid.stats().await.unwrap().misses, 2);
    hybrid.delete(&a).await.unwrap();
    drop(hybrid);
    assert!(backing.get(&a).await.is_err());

    // Even a rollback must start cold. The original scope missed the delete.
    let rollback = open("rollback", false).await.unwrap();
    assert!(rollback.get(&a).await.is_err());
    assert_eq!(rollback.get(&b).await.unwrap(), large);
    assert_eq!(rollback.stats().await.unwrap().hits, 0);
}
