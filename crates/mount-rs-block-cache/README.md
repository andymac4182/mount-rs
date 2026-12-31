# Block caching for mount-rs

`mount-rs-block-cache` wraps an immutable `BlockStore`. The SDK uses the same
`CacheLayers::open` path as direct callers. With no options it returns the original
store. The backing store is responsible for durability. Send all reads, writes,
flushes and deletions through the returned store.

| Requirement | Configuration |
| --- | --- |
| RAM without disk, large blocks, idle expiry or a per-volume limit | Set `block_cache` with positive byte and entry limits. |
| Persistent SQLite records and segments | Set `disk_cache` with an existing private root, a new scope and local limits. This is the default disk format. |
| Persistent copies in individual files | Use `with_hybrid(false)` on a fresh scope. |
| One RAM allowance shared by hybrid stores | Set `with_hot_bytes` **before cloning the budget** and omit `block_cache`. |
| Shared repository content, read-ahead and authenticated peers | Enable `blob` and use [the repository and peer API](BLOB.md). |

The default crate features include `ram` and `disk`. For a RAM-only
dependency, disable default features and select `ram`. For persistent caching,
including the hybrid hot tier, select `disk`. The optional Linux `io-uring`
feature enables explicit ring setup. Enabling a feature never opens a cache.
The original `mount_rs_chunked::cache`, `mount_rs_host` and SDK imports still work.

## Open a hybrid store

```rust
use mount_rs_block_cache::{CacheLayers, DiskCacheBudget, DiskCacheOptions};
use mount_rs_core::storage::BlockStore;
use std::sync::Arc;

async fn example(
    backing: Arc<dyn BlockStore>,
    private_root: std::path::PathBuf,
) -> mount_rs_core::Result<()> {
    let budget = DiskCacheBudget::new(4, 4)?
        .with_open_files(128)
        .with_hot_bytes(32 << 20);
    let layers = CacheLayers {
        block_cache: None,
        disk_cache: Some(DiskCacheOptions {
            root: private_root,
            scope: "volume-42-generation-7-hybrid-1".into(),
            max_bytes: 1 << 30,
            max_entries: 16_384,
        }),
        budget: budget.clone(),
    };
    let (blocks, controls) = layers.open(backing).await?;
    let id = blocks.put(b"example").await?;
    assert_eq!(blocks.get(&id).await?, b"example");
    let stats = controls.disk_cache_stats().await?.unwrap();
    assert!(stats.hybrid);
    assert_eq!(stats.read_probes, 1);
    Ok(())
}
```

One SQLite owner per drive stores payloads up to 16 KiB inline. Larger records
use segments. A budget keeps up to eight hybrid segment readers open across
its clones. `with_open_files(0)` disables retention. The SQLite pager target
is 12 MiB per hybrid scope. The optional shared RAM tier admits verified disk hits through
64 KiB, charging payload length plus an 80-byte header. Both RAM paths support
range reads and sharing complete resident blocks. A caller holding a shared
block keeps its allocation alive after eviction.

The independent per-volume RAM cache remembers successful puts and reads. If
both RAM options are explicit, the per-volume cache is checked first and both
limits apply. Clear it with `clear_block_cache`. Use `clear_disk_cache` for
persistent entries and their attached hot copies. Quiesce I/O and clear both
for a cold application-cache measurement. The operating system may still cache
file data.

## Existing caches and layout changes

`DiskCacheLayout::Auto` detects the layout under the directory lock. New
disk caches use hybrid. Existing per-key files, including packed locators,
reopen in place. An explicit `with_hybrid(true)` or `with_hybrid(false)`
requires the selected format. A conflicting catalog fails to open. Inspect
`DiskCacheStats.hybrid` for the active layout. The optional hot budget stays
off unless configured and applies only to hybrid stores. Neither a disk
directory nor a RAM allowance is created for an unconfigured store.

1. Stop the owner and drop all store and control handles to release its lock.
2. Use a **fresh scope** for the same authoritative generation and refill on
   demand. Never reuse the old scope after a switch, even on rollback. A
   detached cache cannot observe subsequent deletions.
3. Change the scope again if the backing generation changes. Independent stores
   must never share the same scope.

See the [HTTP cache settings](../../docs/serve-http-runbook.md#disk-cache-scheduling)
for capacity planning and the [cache comparison](../../docs/benchmarks/cache-layout/README.md)
for measurements. The `blob` feature uses the same SQLite and segment
engine. It adds backing verification, scope registration and publication
rules for shared repositories and peers. Its configured RAM budget is the
only payload tier for those clients.
