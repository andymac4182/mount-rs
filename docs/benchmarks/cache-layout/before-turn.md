# Disk cache results before waiting readers rechecked the queue

See [the updated results](results.md) for the current implementation.

With 25 clients reading warm 4 KiB blocks, the hybrid cache delivered
**6.40× the original file throughput on macOS and 4.76× on Linux**.
Median latency fell from 260 to 32 µs on the Mac and from 281 to 55 µs
on Linux. Every one of those hits fetched the record from SQLite and
verified its key, size and payload. The optional application RAM tier
was off.

The **10× target** depends on the workload. With the separate RAM tier,
warm 4 KiB reads reached 997,321/s on the Mac (19.86×) and 592,018/s on
Linux (17.04×). A RAM hit copies previously verified data. Without that
tier the Mac also cleared 10× on reads during repeated puts of the same
immutable ID. Mixed reads with distinct writes improved 3.93× on the Mac
and 2.21× on Linux. Large blocks saw much smaller gains.

### Configuration

Use a **fresh, private, local cache scope** for one immutable backing
generation. Keep the default file layout when existing scopes must remain
readable. To try hybrid with the same budget, set
[`http.disk_cache_budget`](../../serve-http-runbook.md#disk-cache-scheduling)
to the following object.

```json
{"workers":4,"fill_copies":4,"hybrid":true,"open_files":128}
```

Add `"hot_bytes":8388608` for the RAM column. The pager target is per drive
and the optional payload budget is shared. Both are in addition to index
overhead. Allow disk headroom for WAL and compaction. The cache is
rebuildable. A power failure can lose recent fills under WAL NORMAL.
Explicit delete and clear require a successful checkpoint.

The [queue measurements](queues.md) explain the small-read regression.
Readers used to wait behind other callers for access to a queue even
when actual I/O was short. In this series both file and SQLite readers tried
to join an existing batch once before waiting on the asynchronous
worker budget. A [follow-up](fairness.md) lets queued file readers
use newly available slots. On Linux, the
[ring threshold experiment](initial-results.md#small-requests-with-io_uring-enabled)
also found a separate cost from handing a small request to the ring
thread. Small reads through 64 KiB stay on the admitted worker.

See the [one versus several database comparison](scopes.md) for the
choice of one SQLite owner per drive, and the [RAM admission trials](promotions.md)
for performance when the working set changes or exceeds the allowance.

## How to read the results

The comparison uses the file cache at `5b97cd43` and the host code at
`0a5527f1`. Updated files use the current default layout. Hybrid uses
one SQLite owner per drive with WAL, a 16 KiB inline cutoff, a 12 MiB
pager target and up to 128 retained file descriptors. Larger payloads
are in append-only segments. Only the RAM column enables the extra
8 MiB allowance for previously verified blocks up to 64 KiB.

The main tables show **reads/s and p99 in milliseconds**. Each number is
a median of per-run values. Rate ratios divide the hybrid median by the
original median. Wins count paired trials in which hybrid served more
reads per second. Both comparisons exclude the RAM tier. A dash means
a configuration was omitted. The 25 clients synchronize before each
round unless marked continuous. The timed read ends when `get` returns.
Throughput also includes client synchronization, byte checks and waiting
for concurrent writes.

- Warm runs use one key per client. Wide runs permute a larger set.
  Each mixed run performs one distinct put per five reads. Repeated puts
  exercise an already resident immutable ID, with the authoritative put
  still executed. Neither workload incurs a backing read.
- Distinct misses include the backing call, insertion and eviction. Each
  sample reads 2,000 distinct blocks into 64 slots. The simulated backing
  store in these tables isolates cache overhead. The separate reopen
  comparison includes real local writes.
- All runs use four Tokio threads, four worker permits and four fill
  slots. The native Apple M1 Pro runs used Rust 1.95.0. The arm64 Linux
  VM on the same Mac used two CPUs, 2 GiB RAM and Rust 1.100.1. Linux
  builds included the ring feature but left it disabled in these tables.
  The OS and SQLite can satisfy reads from resident pages. Other processes
  shared the machine. Small differences and isolated p99 changes need
  confirmation on the deployment host.

## macOS

Six alternating passes. See the [main samples](selected-matched.csv),
[64 KiB reads](selected-chunks.csv) and [misses and repeated puts](selected-fill.csv).

| Workload | Original files | Updated files | Hybrid | Hybrid + RAM | Hybrid rate ratio | Wins |
|---|---:|---:|---:|---:|---:|---:|
| 4 KiB, warm | 50,220 / 0.60 | 60,032 / 0.48 | 321,581 / 0.0925 | 997,321 / 0.0023 | 6.40× | 6/6 |
| 4 KiB, 1,024 keys | 46,542 / 0.65 | 56,107 / 0.62 | 305,108 / 0.0922 | 855,672 / 0.0489 | 6.56× | 6/6 |
| 4 KiB, mixed | 18,004 / 1.19 | 20,307 / 0.77 | 70,795 / 0.11 | 72,935 / 0.0032 | 3.93× | 6/6 |
| 4 KiB, repeated put | 19,355 / 1.05 | 58,245 / 0.51 | 334,483 / 0.0808 | — | 17.28× | 6/6 |
| 4 KiB, distinct misses | 5,832 / 5.36 | 6,296 / 4.91 | 14,920 / 4.82 | — | 2.56× | 6/6 |
| 64 KiB, warm | 35,103 / 0.87 | 34,254 / 1.47 | 60,457 / 0.73 | 360,969 / 0.0142 | 1.72× | 6/6 |
| 64 KiB, mixed | 13,618 / 2.08 | 15,949 / 1.34 | 26,176 / 0.67 | 34,850 / 0.0199 | 1.92× | 6/6 |
| 64 KiB, repeated put | 15,241 / 1.35 | 36,907 / 0.71 | 62,783 / 0.46 | — | 4.12× | 6/6 |
| 64 KiB, distinct misses | 5,006 / 8.00 | 5,640 / 5.49 | 8,022 / 4.80 | — | 1.60× | 6/6 |
| 1 MiB, warm | 4,535 / 6.08 | 4,831 / 5.48 | 5,185 / 5.06 | — | 1.14× | 6/6 |

A [second series](selected-recheck.csv) rotated the starting layout
and reversed the order after three passes. Hybrid again won all six
warm 4 KiB pairs. The medians were 49,901 and 330,288 reads/s.
The median process CPU time per read, including startup, preload and
teardown, fell from 70.5 to 9.0 µs. For 1 MiB reads, the paired rate
gain was just 1.05× in the repeat.

In the [continuous tests](selected-traffic.csv), clients issued the
next request as soon as each read completed. One reader gained 3.33×
from hybrid. At 25 clients the gain was 8.23× for a small working set
and 6.01× for the scan. The 4,096-key scan visits about 16 MiB of
payload, beyond the 12 MiB pager target.

| 4 KiB access pattern | Original files | Updated files | Hybrid | Hybrid + RAM |
|---|---:|---:|---:|---:|
| One reader | 25,494 / 0.0786 | 25,425 / 0.0794 | 84,774 / 0.0279 | 1,831,933 / 0.0004 |
| 25 continuous readers | 55,470 / 0.7133 | 74,847 / 1.8055 | 456,450 / 0.1628 | 2,374,247 / 0.0023 |
| 25 continuous readers, 4,096 keys | 42,395 / 1.0099 | 52,185 / 3.0072 | 254,944 / 0.1890 | 418,980 / 0.1671 |

The updated file layout traded latency for throughput under continuous
load. In the separate repeat, it won all six 4,096-key scan pairs on
rate, but the median run p99 rose from 0.87 to 2.85 ms. Synchronized
4 KiB reads in the same repeat improved on both measures. This led to
the [file queue change](fairness.md) in `fd3b7ad0`.

## Linux

Four alternating passes in the [Linux series](linux-selected.csv).
The last row requests eviction of each cache file from the guest page
cache before reading. The underlying host can still cache data.

| Workload | Original files | Updated files | Hybrid | Hybrid + RAM | Hybrid rate ratio | Wins |
|---|---:|---:|---:|---:|---:|---:|
| 4 KiB, warm | 34,751 / 1.01 | 78,148 / 0.42 | 165,276 / 0.21 | 592,018 / 0.0048 | 4.76× | 4/4 |
| 4 KiB, 1,024 keys | 35,032 / 0.89 | 79,847 / 0.48 | 181,961 / 0.20 | 357,588 / 0.19 | 5.19× | 4/4 |
| 4 KiB, 4,096 keys, continuous | 27,788 / 2.69 | 64,916 / 3.32 | 150,968 / 0.36 | — | 5.43× | 4/4 |
| 4 KiB, mixed | 20,897 / 0.83 | 36,197 / 0.50 | 46,140 / 0.27 | 49,498 / 0.0979 | 2.21× | 4/4 |
| 4 KiB, repeated put | 24,657 / 2.07 | 77,676 / 0.54 | 206,035 / 0.15 | — | 8.36× | 4/4 |
| 4 KiB, distinct misses | 11,211 / 4.28 | 12,737 / 2.92 | 12,930 / 10.09 | — | 1.15× | 2/4 |
| 64 KiB, warm | 18,175 / 3.34 | 23,678 / 2.54 | 27,728 / 1.13 | 98,503 / 0.0698 | 1.53× | 4/4 |
| 64 KiB, mixed | 11,397 / 3.75 | 13,647 / 3.59 | 18,367 / 0.89 | 32,750 / 0.13 | 1.61× | 4/4 |
| 64 KiB, repeated put | 14,361 / 6.33 | 20,010 / 2.84 | 42,605 / 0.83 | — | 2.97× | 4/4 |
| 64 KiB, distinct misses | 8,246 / 21.11 | 8,495 / 18.75 | 9,203 / 6.91 | — | 1.12× | 3/4 |
| 1 MiB, warm | 2,383 / 42.24 | 2,409 / 48.18 | 2,469 / 53.02 | — | 1.04× | 3/4 |
| 1 MiB, page eviction advice | 2,139 / 12.14 | 2,480 / 10.11 | 2,468 / 11.80 | — | 1.15× | 3/4 |

Hybrid beat the original on all four 4 KiB mixed pairs, including
the wait for 400 distinct writes per sample. Distinct 4 KiB misses
were less consistent. The rate improved in two pairs, and median run
p99 rose from 4.28 to 10.09 ms. Warm 1 MiB reads gained only 4% on
median rate, with a higher p99. Test a representative mix before
choosing the layout.

## Reopening a populated cache

The [reopen benchmark](../../../filesystems/mount-rs-host/examples/disk_cache_reopen.rs)
uses a real syncing `LocalBlockStore`. Each run writes distinct blocks,
deletes a separate marker to drain maintenance and checkpoint the WAL,
drops the cache and opens it again. The put rate includes the backing
writes. The marker, close and any eviction advice are outside the
measurements. This is a clean restart inside one process. It does not
exercise crash recovery.

Twenty-five clients read every key exactly once in a permuted order,
then repeat that sweep. Both sweeps check every byte. The run fails on
a cache miss, an eviction, a disabled cache or an I/O error. The
working sets are 1,024 × 4 KiB and 512 × 64 KiB. No application payload
cache is enabled. Linux syncs the cache files and requests page eviction
using `POSIX_FADV_DONTNEED` before reopening. macOS leaves the pages
alone. These measurements cannot establish physical SSD latency.

Each cell is a median across six rotated trials. Read columns give
reads/s and p99 in ms. Total is the time to open the cache and finish
the first sweep, computed per trial. The paired ratio divides that
time for the original layout by the time for the row, then takes the
median across trials. See the [Mac](restart-mac.csv) and
[Linux](restart-linux.csv) samples.

| Platform | Block | Layout | Puts/s | Open ms | Sweep 1 | Sweep 2 | Total ms | Paired ratio |
|---|---:|---|---:|---:|---:|---:|---:|---:|
| macOS | 4 KiB | Original | 97 | 15.06 | 4,395 / 15.42 | 17,387 / 5.64 | 246.25 | 1.00× |
| macOS | 4 KiB | Files | 110 | 8.95 | 13,204 / 9.86 | 34,524 / 3.06 | 88.73 | 2.81× |
| macOS | 4 KiB | Hybrid | 111 | 23.58 | 73,150 / 1.35 | 201,505 / 0.30 | 41.81 | 9.25× |
| macOS | 64 KiB | Original | 86 | 6.31 | 4,639 / 12.59 | 14,032 / 3.52 | 117.05 | 1.00× |
| macOS | 64 KiB | Files | 72 | 5.47 | 7,647 / 18.70 | 17,787 / 6.60 | 75.07 | 2.22× |
| macOS | 64 KiB | Hybrid | 80 | 3.25 | 10,979 / 12.52 | 33,183 / 2.77 | 55.68 | 1.94× |
| Linux | 4 KiB | Original | 1,582 | 17.00 | 16,075 / 3.73 | 42,144 / 1.46 | 78.04 | 1.00× |
| Linux | 4 KiB | Files | 1,485 | 11.41 | 23,188 / 7.26 | 85,814 / 1.15 | 56.00 | 1.34× |
| Linux | 4 KiB | Hybrid | 1,594 | 40.71 | 197,572 / 0.45 | 243,822 / 0.35 | 51.00 | 1.66× |
| Linux | 64 KiB | Original | 1,030 | 8.86 | 8,856 / 5.95 | 27,408 / 1.64 | 66.28 | 1.00× |
| Linux | 64 KiB | Files | 1,040 | 6.03 | 8,989 / 17.72 | 30,467 / 4.03 | 63.20 | 1.16× |
| Linux | 64 KiB | Hybrid | 1,214 | 3.73 | 10,253 / 11.87 | 23,386 / 4.09 | 55.52 | 1.68× |

Both platforms finished the first 4 KiB sweep faster with hybrid in
five of six pairs including open time. There was considerable variation.
Paired speedups ranged from 0.27× to 16.78× on the Mac and 0.72× to
6.10× on Linux. SQLite took longer to open the 4 KiB cache on both
platforms. On Linux the first sweep alone ran at 197,572 reads/s versus
16,075 originally, but including open time reduced the paired speedup to
1.66×. On the 64 KiB Linux repeat sweep the hybrid rate fell below the
original file rate.

## Checks at the size cutoffs

A [separate Linux run](size-checks.csv) checked 1,303,200 reads from
8 bytes through 1 MiB. It included the sizes one byte below, at and
one byte above the 16 KiB SQLite cutoff and 64 KiB RAM cutoff. All
bytes matched. No read went back to the backing store. With RAM enabled,
only blocks at or below 64 KiB had RAM hits.

These are correctness checks under concurrent build load. To repeat
them use the release workload example with each row's backend and
workload. Set `CACHE_STREAM=1`, `CACHE_KEYS=137`, `CACHE_CLIENTS` to
the row's client count and both `CACHE_SIZE` and `CACHE_BLOCK_BYTES`
to its byte count. The 1 MiB case only uses the warm pattern.

## HTTP restarts and validation

The [HTTP regression test](../../../apps/mount-rs-cli/tests/http_subprocess.rs#L3469)
starts a new server process over the same backing store and cache, then
checks that a verified disk hit populates the RAM tier. The
[host integration test](../../../filesystems/mount-rs-host/tests/hybrid_cache.rs)
uses a syncing local store, mixed sizes, eviction, deletion and reopen.

A separate loopback run used a split-store drive with SQLite metadata
and backing blocks. It wrote twelve files per configuration, read them
three times with up to eight clients, stopped the server and repeated the
reads after restart. The file layout, hybrid and hybrid plus RAM each
ran at 4 KiB and 64 KiB. All 432 responses matched the original bytes,
with no cache misses, I/O failures or corruptions. Of the 96 reads
eligible for RAM reuse after a first hit, 95 used the RAM tier. Promotion
can skip a busy queue. This check exercised the HTTP path for correctness.
The performance tables measure the block cache directly.

## Reproduction

See the [workload counts, environment and original comparison commands](initial-results.md#measuring-the-same-work).
The [scheduling experiments](queues.md) compare individual changes
against the first hybrid release. The [write experiments](write-batching.md)
cover eviction, segment appends and transaction boundaries.

To repeat the reopen test, generate the baseline example by running
`python3 docs/benchmarks/cache-layout/baseline.py --reopen` in the current
checkout. Write the output to
`filesystems/mount-rs-host/examples/disk_cache_reopen.rs` in a disposable
checkout of `5b97cd43`. Build both examples with
`./scripts/cargo-shared build --release --locked -p mount-rs-host --example disk_cache_reopen`
in their respective checkouts. Pass the two absolute executable paths to
[the driver](reopen.py). It rotates the three layouts and reverses
the order halfway through the six trials.

```sh
python3 docs/benchmarks/cache-layout/reopen.py "$REOPEN_BEFORE" "$REOPEN_AFTER"
```

Use a local test volume with room for both the backing store and the
cache. Run each series without competing builds where possible. Compare
paired runs on the intended filesystem and CPU before changing a
deployment.
