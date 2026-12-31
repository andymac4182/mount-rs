use crate::{
    BlockCacheOptions, BlockCacheStats, CachedBlockStore, DiskCacheBudget, DiskCacheOptions,
    DiskCacheStats, DiskCachedBlockStore,
};
use mount_rs_core::Result;
use mount_rs_core::storage::BlockStore;
use std::sync::Arc;
use std::time::Duration;

/// Owner-local caches for one backing generation, in read order.
///
/// To use only the shared hybrid RAM tier, omit `block_cache` and set
/// [`DiskCacheBudget::with_hot_bytes`] on an automatically detected or
/// explicitly selected hybrid scope.
/// Setting both RAM budgets explicitly reserves two independent caches.
#[derive(Clone, Default)]
pub struct CacheLayers {
    /// Optional per-store RAM cache, also usable without a disk cache.
    pub block_cache: Option<BlockCacheOptions>,
    /// Optional persistent cache beneath the per-store RAM cache.
    pub disk_cache: Option<DiskCacheOptions>,
    /// Clone one configured budget across stores to share admission and hot RAM.
    pub budget: DiskCacheBudget,
}

/// Administration handles for one opened store. Drop these and all store
/// clones to release the disk scope. Clearing a cache never deletes backing data.
#[derive(Clone, Default)]
pub struct CacheControls {
    ram: Option<Arc<CachedBlockStore<dyn BlockStore>>>,
    disk: Option<Arc<DiskCachedBlockStore<dyn BlockStore>>>,
}

impl CacheLayers {
    /// Wrap the authoritative store once per configured layer. All normal I/O,
    /// including deletion, must use the returned store. With no layers this
    /// returns the original store without an extra dispatch on each request.
    pub async fn open(
        self,
        mut store: Arc<dyn BlockStore>,
    ) -> Result<(Arc<dyn BlockStore>, CacheControls)> {
        if let Some(options) = self.block_cache {
            options.validate()?;
        }
        let mut controls = CacheControls::default();
        if let Some(options) = self.disk_cache {
            let cache = Arc::new(
                DiskCachedBlockStore::open_with_budget(
                    store,
                    options.root,
                    &options.scope,
                    options.max_bytes,
                    options.max_entries,
                    self.budget,
                )
                .await?,
            );
            store = cache.clone();
            controls.disk = Some(cache);
        }
        if let Some(options) = self.block_cache {
            let cache = Arc::new(CachedBlockStore::from_shared(
                store,
                options.max_bytes,
                options.max_entries,
            ));
            store = cache.clone();
            controls.ram = Some(cache);
        }
        Ok((store, controls))
    }
}

impl CacheControls {
    /// Per-store RAM statistics. Hybrid hits belong to the disk statistics.
    pub async fn block_cache_stats(&self) -> Option<BlockCacheStats> {
        Some(self.ram.as_ref()?.stats().await)
    }

    /// Drop per-store RAM copies, retaining the disk cache and its hot tier.
    pub async fn clear_block_cache(&self) {
        if let Some(cache) = &self.ram {
            cache.clear().await;
        }
    }

    /// Sample the per-store RAM cache and clear it after an idle period.
    pub fn clear_idle_block_cache(&self, period: Duration) -> bool {
        self.ram
            .as_ref()
            .is_some_and(|cache| cache.clear_if_idle(period))
    }

    /// Persistent cache statistics, including shared hot-tier hits for this store.
    pub async fn disk_cache_stats(&self) -> Result<Option<DiskCacheStats>> {
        match &self.disk {
            Some(cache) => cache.stats().await.map(Some),
            None => Ok(None),
        }
    }

    /// Drop this store's disk entries and their hot copies, retaining any
    /// separate per-store RAM cache. Quiesce I/O before clearing for a cold audit.
    pub async fn clear_disk_cache(&self) -> Result<()> {
        if let Some(cache) = &self.disk {
            cache.clear().await?;
        }
        Ok(())
    }
}
