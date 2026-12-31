//! Local and distributed caches for immutable [block stores](mount_rs_core::storage::BlockStore).
//!
//! The `ram` feature provides the per-store write-through cache. The `disk`
//! feature provides both ordinary files and hybrid SQLite/segment storage,
//! including the optional shared hot budget. With both features enabled,
//! `CacheLayers` opens the configured combination in one call. Route every
//! delete through the outermost store and use a fresh scope for a new backing
//! generation or layout. New disk scopes default to SQLite and segments.
//! The `blob` feature adds repository and distributed caching on this engine.

#![cfg_attr(all(doctest, feature = "ram", feature = "disk"), doc = include_str!("../README.md"))]

/// Repository, branch and peer caches for verified backing stores.
#[cfg(feature = "blob")]
pub mod blob;

#[cfg(feature = "ram")]
pub mod ram;
#[cfg(feature = "ram")]
pub use ram::{BlockCacheOptions, BlockCacheStats, CachedBlockStore};

/// Maximum concurrent block puts in a chunked write. Bounds the RAM
/// cache's pending insertions to at most one such batch.
#[cfg(feature = "ram")]
pub const MAX_WRITE_PUTS: usize = 64;

#[cfg(feature = "disk")]
mod disk_cache;
#[cfg(feature = "disk")]
pub use disk_cache::{DiskCacheBudget, DiskCacheOptions, DiskCacheStats, DiskCachedBlockStore};

/// On-disk record format. Choosing a format never enables disk caching by itself.
#[cfg(feature = "disk")]
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum DiskCacheLayout {
    /// Create a hybrid cache. Reopen existing caches in their original format.
    #[default]
    Auto,
    /// Require SQLite for inline records and the segment catalog.
    Hybrid,
    /// Require the original per-key files (including per-key segment locators).
    Files,
}

#[cfg(feature = "disk")]
impl DiskCacheLayout {
    /// Map an optional configuration override to the corresponding layout policy.
    pub fn from_hybrid(enabled: Option<bool>) -> Self {
        match enabled {
            None => Self::Auto,
            Some(true) => Self::Hybrid,
            Some(false) => Self::Files,
        }
    }
}

/// Largest payload accepted by local block files and disk cache records.
#[cfg(feature = "disk")]
pub const LOCAL_MAX_BLOCK_BYTES: usize = 16 * 1024 * 1024;

#[cfg(all(feature = "ram", feature = "disk"))]
mod layers;
#[cfg(all(feature = "ram", feature = "disk"))]
pub use layers::{CacheControls, CacheLayers};

// Space eight sets of counters 128 bytes apart to avoid false sharing (1 KiB total).
// A thread chooses its lane once for all caches. Threads can share a
// lane, and a task may switch lanes when it resumes on a different thread.
#[cfg(any(feature = "ram", feature = "disk"))]
const READ_LANES: usize = 8;

#[cfg(any(feature = "ram", feature = "disk"))]
fn read_lane() -> usize {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static LANE: usize = NEXT.fetch_add(1, Ordering::Relaxed) % READ_LANES;
    }
    LANE.try_with(|lane| *lane).unwrap_or(0)
}

// A partial hit must fall back to the regular read path. Account for hits in
// the caller only after every whole extent was pinned successfully.
#[cfg(any(feature = "ram", feature = "disk"))]
fn pin_blocks(
    extents: &[mount_rs_core::storage::BlockExtent],
    mut get: impl FnMut(&mount_rs_core::storage::BlockId) -> Option<std::sync::Arc<Vec<u8>>>,
) -> Option<Vec<mount_rs_core::storage::SharedBlock>> {
    if extents.is_empty() {
        return None;
    }
    let mut pinned = Vec::new();
    for extent in extents {
        if extent.block_offset != 0 {
            return None;
        }
        let bytes = get(&extent.block)?;
        if extent.length != bytes.len() as u64 {
            return None;
        }
        if pinned.is_empty() {
            pinned.reserve_exact(extents.len());
        }
        pinned.push(mount_rs_core::storage::SharedBlock(bytes));
    }
    Some(pinned)
}
