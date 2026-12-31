# Disk cache layout experiments

## Recommendation

Start with the [macOS and Linux comparison](results.md) and
[server settings](../../serve-http-runbook.md#disk-cache-scheduling).
New disk scopes default to hybrid. Existing file and packed caches reopen
in place. To compare layouts, use a **fresh, private local scope** for
each one and keep the same backing generation. Measure with the application RAM
tier off first. That isolates the benefit of SQLite and the segments.
Operating system and SQLite page caches can still serve the reads.

| Question | Evidence |
|---|---|
| How fast is the new default for blobs and split stores? | [Matched reads, writes and restart costs](unified.md) |
| Why did small reads slow down? | [Scheduling and contention](queues.md), [waiting for new worker slots](fairness.md) and [Linux ring handoff](initial-results.md#small-requests-with-io_uring-enabled) |
| Should one drive use several SQLite files? | [One, two and four scopes under the same worker budget](scopes.md) |
| Why do some Linux misses take longer? | [Checkpoint timing, WAL size and the worker experiment](linux-checkpoints.md) |
| How much does SQLite read at startup? | [Time through the first sweep](results.md#reopening-a-populated-cache) and [page size, index and WAL measurements](catalog.md) |
| Which RAM cache and how many bytes? | [Shared and per-drive RAM measurements](ram.md) |
| What happens when the working set outgrows RAM? | [Promotion and eviction trials](promotions.md) |
| How much does writing cost? | [Grouped writes, distinct fills and segment cleanup](write-batching.md) |
| Which other designs were tested? | [SQLite and segments](hybrid.md) and [worker, cursor and buffer comparisons](performance.md) |

## Earlier comparison of files and packed segments

The following results are from `afa65fa2` plus the layout prototypes.
They predate the hybrid layout and the queue changes. The per-block
file layout in these trials retained zero descriptors by default.

In these earlier portable runs, packing improved median
4 KiB throughput by 28% on the hot set and 35% on the wide set. With mixed
traffic it lost 39% and p99 rose from 4.98 to 12.18 ms. That workload recorded
a median of ten compactions per packed run.

The 128-descriptor cache reused files on 9,975 of 10,000 hot reads and zero
wide reads. The packed layout reused a descriptor on 9,999 reads in each.
For hot reads the median run's mean file time fell from 15.9 to 6.0 µs with
packing, while mean worker admission still took about 816 µs. This led to the
[scheduling trials](queues.md). The shared host
also introduces noise. At 4 KiB the ring and corresponding portable modes
use the same read path in the standard build, so differences between those
columns give a sense of run-to-run variation.

## Linux results

| Workload | Per file | Held | Packed | Ring | Held + ring | Packed + ring |
|---|---:|---:|---:|---:|---:|---:|
| 4 KiB hot | 9,090 / 6.73 | 10,206 / 7.33 | 11,653 / 4.53 | 9,185 / 5.55 | 10,125 / 5.46 | 10,692 / 7.14 |
| 4 KiB wide | 8,144 / 7.34 | 7,196 / 9.89 | 10,990 / 4.76 | 9,207 / 6.32 | 8,285 / 6.28 | 10,305 / 5.12 |
| 4 KiB mixed | 8,007 / 4.98 | 6,164 / 9.15 | 4,919 / 12.18 | 4,969 / 10.62 | 6,131 / 7.01 | 5,669 / 7.80 |
| 4 KiB miss | 53,092 / 1.26 | 35,440 / 2.83 | 38,912 / 2.28 | 36,409 / 2.43 | 60,664 / 1.14 | 40,434 / 1.98 |
| 1 MiB hot | 547 / 58.05 | 488 / 65.61 | 522 / 64.56 | 414 / 84.75 | 391 / 92.04 | 434 / 71.86 |
| 1 MiB cold advice | 376 / 83.35 | 395 / 79.97 | 402 / 81.93 | 401 / 77.55 | 385 / 80.43 | 547 / 51.38 |

[Raw Linux samples](linux.csv) give execution order and per-request timing
breakdowns. Each cell is median reads/s and median run p99 in ms over four
passes. The three layouts are the current portable path, 128 retained read
descriptors, and 8 MiB append-only segment files with 128 retained descriptors.
For all three, the ring variants use the same Linux backend. It duplicates
retained descriptors for ownership by Tokio Uring and passes an explicit
offset. The shipped backend bypasses the ring at 4 KiB and below.

| Workload | Per file | Held | Packed | Ring | Held + ring | Packed + ring |
|---|---:|---:|---:|---:|---:|---:|
| 4 KiB hot | 7,824 / 7.14 | 8,566 / 6.88 | 7,846 / 7.03 | 2,503 / 22.61 | 2,333 / 27.73 | 3,714 / 16.48 |
| 4 KiB wide | 7,503 / 7.42 | 5,862 / 11.42 | 9,082 / 6.12 | 3,319 / 17.66 | 2,519 / 22.89 | 3,980 / 13.96 |
| 4 KiB mixed | 4,823 / 8.78 | 7,088 / 6.26 | 3,938 / 11.64 | 2,160 / 33.44 | 1,729 / 41.98 | 3,241 / 14.04 |

[Separate forced-ring samples](forced.csv) came from a disposable build in
which both `size > 4096` guards were changed to `size > 0`. The portable
controls ran alongside it. This series overlapped another Rust build.
Compare within each series. The ring timings include scheduling and the
round trip to the ring thread as well as the kernel read.

### Method

- Rust 1.95 release, Linux ARM64 Docker Desktop VM on a shared Mac.
  The isolated container had no network and permitted ring syscalls.
  The build used the core and host packages in a reduced workspace.
  The cache used the container filesystem and a synthetic memory provider.
  The test does not measure physical NVMe, kernel mounts or network service.
- Each run used 25 clients synchronizing before every round, four Tokio threads,
  four worker permits and four fill slots. The 4 KiB warm case cycles 25 keys.
  The wide case walks all 1,024 keys in a fixed permutation before repeating.
  Both issue 10,000 reads. The 1 MiB warm case issues 1,000 reads.
  The cold-advice case syncs 100 files or records, requests page eviction
  with POSIX_FADV_DONTNEED and reads each record once. Host caching persists.
- Mixed runs issue 2,000 reads plus 400 distinct inserts into a 64-entry cache.
  Read latency excludes the concurrent put. Throughput includes waiting for
  both operations and validating returned bytes. Maintenance can continue
  after the timed region. The miss workload measures coalescing with 80 keys
  and 2,000 requests, so it is not a disk hit benchmark.
- The packed implementation retains one atomic locator per block for durable
  invalidation. It reduces read opens and shares descriptors across keys.
  It still incurs metadata writes and directory space per key. Compaction
  serializes with appends and can increase tail latency.

Run on a Linux runner permitting ring creation. Omit the feature and the
ring modes for portable testing. Append `wide` to select just that workload.

```sh
./scripts/cargo-shared build --locked --release -p mount-rs-host --features io-uring --example disk_cache_workloads
for mode in portable held packed ring held-ring packed-ring \
            packed-ring held-ring ring packed held portable \
            packed portable held packed-ring ring held-ring \
            held-ring ring packed-ring held portable packed
do
    ./scripts/cargo-shared run --locked --release -p mount-rs-host --features io-uring --example disk_cache_workloads -- "$mode"
done
```

## SQLite comparison

One database delivered 2.8 times the read rate of reopening files. Retained
files and a packed file both read faster. Four databases increased replacement
throughput by 34% over one, but read throughput fell 18% and replacement p99
rose 66%. A single database is a reasonable next experiment for replacing
per-key locators if write churn matters. Measure checkpoint stalls, recovery,
invalidation and a working set larger than memory before adopting it.


| Layout | Reads/s | Read p99 µs | Replacements/s | Replacement p99 µs |
|---|---:|---:|---:|---:|
| Per-file open or replace | 50,392 | 314 | 2,762 | 25,303 |
| Retained files | 651,394 | 45 | — | — |
| Packed file | 515,998 | 47 | — | — |
| SQLite × 1 | 140,400 | 237 | 10,304 | 2,761 |
| SQLite × 4 | 115,016 | 271 | 13,800 | 4,572 |

[Native macOS samples](sqlite.csv) from [layout.c](layout.c) use four threads,
128 warm keys, deterministic random 4 KiB payload accesses and SHA-256.
Each read pass does 40,000 operations. Each write pass does 2,000 replacements
with changing contents. The file write case uses a temporary file and rename
without fsync. SQLite 3.54.0 uses WAL, synchronous NORMAL, an integer primary
key, one connection per thread per database, prepared statements and one
transaction per operation. Sharding uses key modulo four. This compares
storage primitives with different crash guarantees. It omits the Rust index,
Tokio, cache admission, eviction, verification of provider keys and compaction.
Do not compare these rates directly with the Linux results.

In the CSV, -2 means reopen or replace each file, -1 is a packed file,
0 is retained individual files and positive numbers count SQLite databases.

```sh
scratch=$(mktemp -d)
clang -O3 docs/benchmarks/cache-layout/layout.c -lsqlite3 -o "$scratch/layout"
(cd "$scratch" && ulimit -n 512 && ./layout)
```

SQLite's [small BLOB experiment](https://www.sqlite.org/fasterthanfs.html)
attributes its gains partly to opening files less often. Its older
[internal versus external BLOB experiment](https://www.sqlite.org/intern-v-extern-blob.html)
also found that results depend on object size. Neither establishes a
universal crossover. [WAL](https://sqlite.org/wal.html) permits concurrent
readers and a single writer per database, which motivated testing shards.
[RocksDB BlobDB](https://github.com/meta/rocksdb/wiki/BlobDB) is a precedent
for separating large values from their index and reclaiming garbage by
relocating live records during compaction.
