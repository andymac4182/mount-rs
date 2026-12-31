#![cfg(all(feature = "ram", feature = "disk"))]

use mount_rs_block_cache::{BlockCacheOptions, CacheLayers};
use mount_rs_core::ErrorCode;
use mount_rs_core::storage::BlockStore;
use mount_rs_memory::MemoryBlockStore;
use std::sync::Arc;
use std::time::Duration;

const RAM: BlockCacheOptions = BlockCacheOptions {
    max_bytes: 2 << 20,
    max_entries: 32,
};

#[tokio::test]
async fn empty_configuration_keeps_the_authoritative_store() {
    let backing: Arc<dyn BlockStore> = Arc::new(MemoryBlockStore::new());
    let (store, controls) = CacheLayers::default().open(backing.clone()).await.unwrap();
    assert!(Arc::ptr_eq(&store, &backing));
    assert!(controls.block_cache_stats().await.is_none());
    assert!(controls.disk_cache_stats().await.unwrap().is_none());
    assert!(!controls.clear_idle_block_cache(Duration::ZERO));
    let id = store.put(b"data").await.unwrap();
    controls.clear_block_cache().await;
    controls.clear_disk_cache().await.unwrap();
    assert_eq!(store.get(&id).await.unwrap(), b"data");
}

#[tokio::test]
async fn standalone_ram_accepts_large_blocks_and_preserves_idle_expiry() {
    let backing = Arc::new(MemoryBlockStore::new());
    let layers = CacheLayers {
        block_cache: Some(RAM),
        ..Default::default()
    };
    let (store, controls) = layers.open(backing.clone()).await.unwrap();
    let bytes = vec![42; 1 << 20];
    let id = store.put(&bytes).await.unwrap();
    let mut range = [0; 4096];
    store.read_into(&id, 8192, &mut range).await.unwrap();
    assert_eq!(range, [42; 4096]);
    let stats = controls.block_cache_stats().await.unwrap();
    assert_eq!((stats.hits, stats.resident_bytes), (1, bytes.len()));
    assert!(controls.disk_cache_stats().await.unwrap().is_none());
    assert!(!controls.clear_idle_block_cache(Duration::ZERO));
    assert!(controls.clone().clear_idle_block_cache(Duration::ZERO));
    assert_eq!(
        controls.block_cache_stats().await.unwrap().resident_entries,
        0
    );
    assert_eq!(backing.get(&id).await.unwrap(), bytes);
}

#[cfg(unix)]
#[tokio::test]
async fn explicit_layers_clear_separately_and_delete_together() {
    use mount_rs_block_cache::{DiskCacheBudget, DiskCacheOptions};
    let root = tempfile::tempdir().unwrap();
    for (scope, outer) in [("hot", None), ("both", Some(RAM))] {
        let layers = CacheLayers {
            block_cache: outer,
            disk_cache: Some(DiskCacheOptions {
                root: root.path().into(),
                scope: scope.into(),
                max_bytes: 2 << 20,
                max_entries: 128,
            }),
            budget: DiskCacheBudget::default().with_hot_bytes(1 << 20),
        };
        let backing = Arc::new(MemoryBlockStore::new());
        let (store, controls) = layers.clone().open(backing.clone()).await.unwrap();
        assert!(controls.disk_cache_stats().await.unwrap().unwrap().hybrid);
        let bytes = vec![73; 65536];
        let id = store.put(&bytes).await.unwrap();
        assert_eq!(backing.get(&id).await.unwrap(), bytes);
        assert_eq!(
            controls.block_cache_stats().await.is_some(),
            outer.is_some()
        );
        for _ in 0..2 {
            controls.clear_block_cache().await;
            assert_eq!(store.get(&id).await.unwrap(), bytes);
        }
        let stats = controls.disk_cache_stats().await.unwrap().unwrap();
        assert_eq!((stats.hits, stats.hot_hits), (2, 1));
        controls.clear_disk_cache().await.unwrap();
        assert_eq!(store.get(&id).await.unwrap(), bytes);
        let stats = controls.disk_cache_stats().await.unwrap().unwrap();
        assert_eq!(stats.hot_hits, 1);
        assert_eq!(stats.misses, u64::from(outer.is_none()));
        controls.clear_block_cache().await;
        for _ in 0..2 {
            assert_eq!(store.get(&id).await.unwrap(), bytes);
            controls.clear_block_cache().await;
        }
        assert_eq!(store.get(&id).await.unwrap(), bytes);
        store.delete(&id).await.unwrap();
        assert_eq!(backing.get(&id).await.unwrap_err().code, ErrorCode::Enoent);
        assert_eq!(store.get(&id).await.unwrap_err().code, ErrorCode::Enoent);
        drop(store);
        // Controls retain the same exclusive scope until their last drop.
        assert!(layers.clone().open(backing.clone()).await.is_err());
        drop(controls);
        let (store, _controls) = layers.open(backing).await.unwrap();
        assert_eq!(store.get(&id).await.unwrap_err().code, ErrorCode::Enoent);
    }
}

#[tokio::test]
async fn invalid_ram_limits_are_rejected_before_opening_any_disk_cache() {
    for (max_bytes, max_entries) in [(0, 1), (1, 0)] {
        let layers = CacheLayers {
            block_cache: Some(BlockCacheOptions {
                max_bytes,
                max_entries,
            }),
            disk_cache: Some(mount_rs_block_cache::DiskCacheOptions {
                root: "nonexistent-cache-root".into(),
                scope: "cold".into(),
                max_bytes: 512,
                max_entries: 1,
            }),
            ..Default::default()
        };
        let error = layers
            .open(Arc::new(MemoryBlockStore::new()))
            .await
            .err()
            .unwrap();
        assert_eq!(error.code, ErrorCode::Einval);
    }
}
