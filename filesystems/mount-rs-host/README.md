# Host filesystem and local block storage

`LocalBlockStore` is durable, SHA-256-addressed backing storage. It syncs successful
puts before acknowledgment. `DiskCachedBlockStore` is a separate, optional cache
for any immutable `BlockStore`, including providers with opaque block IDs.
This crate re-exports its disk types from
[`mount-rs-block-cache`](../../crates/mount-rs-block-cache/README.md),
where the RAM, disk and hybrid implementations share one setup API.

## Persistent content cache (library layer)

```rust,ignore
let disk = DiskCachedBlockStore::open(
    backing,                // Arc<B>, B: BlockStore
    cache_root,             // existing, application-owned directory
    "volume-42-generation-7", // stable, non-secret backing identity
    1024 * 1024 * 1024,      // encoded bytes, including entry headers
    16_384,                 // entry bound
).await?;
```

Share one instance through clones or `Arc`. A file lock rejects a second
owner of a scope. Use a different scope for every volume and backing
generation. Never reuse a scope if an old block ID can return different bytes.
The SDK exposes `split_with_disk_cache` and `split_with_disk_cache_budget`.
See the [HTTP runbook](../../docs/serve-http-runbook.md#disk-cache-scheduling)
for configuration and sizing.

### Storage choices

New disk scopes default to hybrid. Existing caches reopen using the
detected layout, including packed file locators. Inspect `DiskCacheStats.hybrid`
for the active format. `with_hybrid(false)` requests individual files.
Combine it with `with_segment_bytes(8 << 20)` to keep a locator file per key.
`with_hybrid(true)` requires the SQLite catalog. Conflicting formats fail
to open. Stop the owner and use a fresh scope to switch or roll back.
An inactive cache can miss invalidations.

A cloned budget shares up to eight retained hybrid segment descriptors.
Individual files default to no retention. `with_open_files(128)` allows up
to 128 descriptors across both layouts. `with_open_files(0)` disables reuse.

One dedicated worker per drive owns a SQLite WAL database. Payloads up to
16 KiB live in the database. Larger payloads live in segments with locators
in that database. The default hybrid segment target is the smaller of 8 MiB
and one eighth of the drive byte budget. Set `with_segment_bytes` to
override it. One large record can occupy a segment on its own.

```rust,ignore
let budget = DiskCacheBudget::new(4, 4)?
    .with_open_files(128)
    .with_hot_bytes(8 << 20);
let disk = DiskCachedBlockStore::open_with_budget(
    backing, cache_root, "volume-42-generation-8", 1 << 30, 16_384, budget.clone(),
).await?;
```

The optional RAM tier holds verified hybrid records with payloads up to
64 KiB, including the default chunk size. The first read checks the SQLite
row or segment before promotion. Larger reads always go to disk. Scopes
share the byte limit, which charges payload plus the 80-byte header.
A second-chance queue reserves space before copying the payload and
skips promotion when busy. A scan that reuses keys infrequently gives
recently read blocks priority. Omit `with_hot_bytes` to verify every
hit from disk or when another RAM cache sits above the wrapper. SQLite
separately targets 12 MiB of pager memory per hybrid drive.

### Persistence and limits

Successful puts reach the authoritative provider before entering the cache.
Flush reaches that provider and propagates failure. The file layout uses
atomic rename. The hybrid layout uses WAL with NORMAL synchronization.
A crash can lose recent fills. Hybrid invalidation also requires a successful
WAL checkpoint before backing deletion.
Reopened entries verify format, key, length and SHA-256 payload checksum before
use. Corrupt entries are removed and fetched again. Cache I/O failures disable
cache reads/admission until reopen; they do not turn a failed backing write into
success. Worker failure or poisoned state still returns an error.

Eviction and `clear()` remove cache copies only. Authoritative reclamation must
use the wrapper's `delete()`, which invalidates and syncs the cache directory
**before** starting backing deletion. Failed invalidation prevents backing
deletion, and cancelled backing deletion cannot leave a cache hit. Reclamation
outside the wrapper requires an equivalent invalidation/generation policy.

Indexed bytes include headers. Entry and byte limits cover reservations
and live data. Oversized blocks bypass admission. Reopen prunes excess
entries, removes interrupted temporary files and rebuilds the eviction
order. Default admission allows four workers and four fill copies per cache.
Hits use an index snapshot and publish recency to that entry alone. Under
pressure an admitted worker can take up to seven additional small file
reads. When all slots are busy, one small reader waits for a permit.
The next reader checks for a free slot as soon as that worker starts.
Up to 32 queued inline reads and fills through 64 KiB can share
one SQLite worker permit. Each fill still occupies a fill slot. The
worker appends payloads above the 16 KiB inline cutoff to segments
and commits their locators with queued inline writes and evictions.
Larger appends and compaction take exclusive access to the writer.
A queued read or write keeps its invalidation guard after caller cancellation.

Allow extra disk space for temporary files, unlinked files with outstanding
readers, locators, SQLite free pages, WAL and compaction. Once segment bytes
exceed 1.5 times the live byte budget, maintenance rewrites sparse segments.
This threshold triggers cleanup. It does not cap physical disk usage.

This implementation currently requires Unix directory synchronization. It is
not a sandbox against a hostile process modifying the application-owned cache
directory. Unit/integration tests are not power-loss recovery qualification, and
local RustFS tier measurements are recorded in the
[read audit](../../benchmarks/read-audit/AUDIT_STATUS.md). They do not meet the
all-reads-under-10ms target or qualify AWS performance.

### Diagnostics

`stats()` reports hits, misses, corruptions, I/O failures, evictions,
admission rejections, residency and the disabled state. `descriptor_hits`
counts descriptor reuse. `hot_hits` counts reads served by the optional
hybrid RAM tier and is included in `hits`. A range hit copies just the
requested bytes. A successful shared snapshot counts one hit per complete
block pinned. A partial snapshot falls back to the regular reader and
adds no hits of its own. `compactions` counts segment cleanups.
`compaction_bytes_written` counts the record bytes copied during cleanup,
including headers. It excludes the original append and SQLite traffic.

`read_queue_nanoseconds` includes admission and blocking dispatch. File time
includes the SQLite or ring round trip when used. Service time includes
verification. A hot hit bypasses worker admission and disk I/O. Stats
requests, backing reads and fills do not count as read probes. These
cumulative elapsed times overlap across callers. Use the
[workload diagnostic](examples/disk_cache_workloads.rs) to measure latency
percentiles and throughput together.

Fill diagnostics expose `fill_attempts`, `fill_wait_and_copy_nanoseconds` and
`fill_service_nanoseconds`. A put always reaches the backing store. If it
returns an immutable ID that is already resident with the same length,
the cache updates recency and skips the local rewrite. These puts increment
`duplicate_puts` and do not count as fill attempts. This check does not
verify a file or promote it to RAM. Reads still verify records before use.
Other puts and miss fills count as attempts even when admission is rejected
or caching is disabled. Preparation includes admission, copying, worker
dispatch and mutex waiting. Service includes checksum, eviction
and insertion filesystem operations. Completed blocking attempts are counted
even if their async caller was cancelled. Authoritative backing I/O is excluded.

To share disk admission across volumes, construct one `DiskCacheBudget::new(
workers, fill_copies)` and pass clones to `DiskCachedBlockStore::open_with_budget`.
The budget includes directory opening and disk workers. Fill admission happens
before copying and remains held through insertion; each temporary fill copy is
at most 16 MiB. Worker permits remain held after async caller cancellation until
the blocking closure actually finishes. Existing `open` creates a private 4/4
budget. Shared admission does not bound total resident cache bytes, authoritative
provider buffers, returned read buffers, or unrelated runtime blocking tasks.

`LocalBlockStore::open_with_write_budget(path, budget)` optionally shares a
`LocalWriteBudget` across volumes. Construct one budget per server/storage domain
and clone it into each store. Limits are 1..1024 active mutations. Puts acquire
before copying their payload; puts and deletes retain permits inside their
blocking workers through completion, including after request cancellation.
Reads bypass this budget. This does not bound waiting requests or provide a
separate read thread pool. Ordinary `open` remains unrestricted; no production
limit has yet been selected or qualified by load tests.
