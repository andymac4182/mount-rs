# Disk cache performance

With 25 clients and four worker permits, the hybrid cache delivered
**4.93× the original warm 4 KiB throughput on macOS and 4.36× on Linux**.
Median latency fell from 302 to 50 µs on the Mac and from 362 to 103 µs
on Linux. Every hit in that comparison fetched a record from SQLite and
checked the key, length and payload. Operating system and SQLite pages
could be resident.

The **10× goal** depends on the workload. Adding an 8 MiB RAM tier for
verified blocks raised warm throughput to 921,759 reads/s on macOS
(35.38×) and 480,229 on Linux (16.50×). A RAM hit copies previously
verified bytes and avoids the disk path. Without this tier the Mac also
crossed 10× on reads during repeated puts of the same immutable ID.
With distinct writes, hybrid delivered 4.12× on the Mac and 1.58× on
Linux. Large blocks saw much smaller gains. Distinct 4 KiB Linux misses
had worse tail latency.

The default file path also improved. With 25 continuous readers scanning
4,096 keys, the updated files delivered 1.40× the original rate on the Mac
and 3.17× on Linux. Read p99 fell from 4.03 to 2.29 ms and 3.49 to
1.38 ms respectively.

## Configuration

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

The [queue measurements](queues.md) explain the original small-read
regression. Under contention, readers used to wait for access to a
queue even when the I/O itself was short. Readers now try to join a
batch without blocking the runtime. If a file worker has no open
slot, one caller waits for a worker permit and the next one
[rechecks the queue](fairness.md) as soon as that worker starts.
On Linux, [measuring the ring handoff](initial-results.md#small-requests-with-io_uring-enabled)
showed why reads up to 64 KiB should stay on the admitted worker.

See the [one versus several database comparison](scopes.md) for the
choice of one SQLite owner per drive, the [page and index trials](catalog.md)
for restart and write costs, and the [RAM admission trials](promotions.md)
for changing working sets. The [previous run](before-turn.md)
records performance before file readers started rechecking the queue.
Host load changed substantially between runs. Use the paired experiments
to evaluate a specific change.

## How to read the results

The comparison uses the file cache at `5b97cd43` and the host code in
`2608be96`. Linux built the same host source before a workspace lockfile
update for unrelated transport dependencies. The 626 samples included
7,982,192 reads across the workload and reopen examples. Updated files
use the default layout. Hybrid uses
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
  buffers. Up to three fills can occupy workers at once. The native
  Apple M1 Pro runs used Rust 1.95.0. The arm64 Linux VM on the same
  Mac used two CPUs, 2 GiB RAM and Rust 1.100.1. Linux builds included
  the ring feature but left it disabled in these tables.
  The OS and SQLite can satisfy reads from resident pages. Other processes
  shared the machine. Small differences and isolated p99 changes need
  confirmation on the deployment host.

## macOS

Six alternating passes. See the [main samples](release-mac.csv),
[64 KiB reads](release-chunks.csv) and [misses and repeated puts](release-fill.csv).

| Workload | Original files | Updated files | Hybrid | Hybrid + RAM | Hybrid rate ratio | Wins |
|---|---:|---:|---:|---:|---:|---:|
| 4 KiB, warm | 26,054 / 2.35 | 36,065 / 1.99 | 128,320 / 0.95 | 921,759 / 0.0030 | 4.93× | 6/6 |
| 4 KiB, 1,024 keys | 24,660 / 3.27 | 34,574 / 1.81 | 101,270 / 2.08 | 581,935 / 0.14 | 4.11× | 6/6 |
| 4 KiB, mixed | 7,254 / 5.48 | 9,425 / 3.35 | 29,889 / 1.55 | 21,968 / 0.0077 | 4.12× | 6/6 |
| 4 KiB, repeated put | 7,952 / 4.66 | 45,735 / 1.36 | 156,714 / 0.58 | — | 19.71× | 6/6 |
| 4 KiB, distinct misses | 2,835 / 15.60 | 3,550 / 12.69 | 12,503 / 3.97 | — | 4.41× | 6/6 |
| 64 KiB, warm | 11,972 / 5.88 | 18,083 / 3.93 | 25,602 / 2.89 | 202,710 / 0.0130 | 2.14× | 6/6 |
| 64 KiB, mixed | 5,001 / 7.37 | 7,230 / 5.14 | 10,152 / 3.15 | 8,453 / 0.0521 | 2.03× | 6/6 |
| 64 KiB, repeated put | 7,633 / 4.48 | 25,951 / 1.61 | 37,671 / 1.24 | — | 4.94× | 6/6 |
| 64 KiB, distinct misses | 2,530 / 16.39 | 3,027 / 16.63 | 5,628 / 8.74 | — | 2.22× | 6/6 |
| 1 MiB, warm | 3,086 / 12.12 | 2,969 / 12.71 | 2,975 / 13.37 | — | 0.96× | 3/6 |

A [second series](release-recheck.csv) rotated the starting layout and
reversed the order after three passes. Hybrid won all six warm 4 KiB
pairs again. The medians were 35,327 and 211,222 reads/s. Median
process CPU per read including startup, preload and teardown fell from
49.9 to 7.8 µs. The 1 MiB repeat favored hybrid in five pairs at a
median paired rate ratio of 1.10×. The main comparison was slightly
slower at that size.

The [continuous series](release-traffic.csv) let clients start the next
request immediately. The one-reader control had no other clients to
wait for. At 25 clients the small working set gained 7.76× with hybrid
while the 4,096-key scan gained 4.03×. That scan visits about 16 MiB
of payload, beyond the 12 MiB pager target.

| 4 KiB access pattern | Original files | Updated files | Hybrid | Hybrid + RAM |
|---|---:|---:|---:|---:|
| One reader | 8,411 / 0.8335 | 7,827 / 0.9847 | 16,670 / 0.7070 | 1,596,533 / 0.0006 |
| 25 continuous readers | 23,844 / 4.9505 | 46,362 / 2.1526 | 184,952 / 0.8738 | 2,183,621 / 0.0024 |
| 25 continuous readers, 4,096 keys | 24,694 / 4.0250 | 34,484 / 2.2923 | 99,603 / 1.7832 | 110,457 / 1.6767 |

The default file path improved rate in all six 25-client pairs for
both patterns. The 4,096-key scan also improved in five of six pairs
in the separate repeat. The one-client medians and synchronized warm
p50 show that small reads did not improve for every access pattern.
The RAM tier also gave up throughput in the two synchronized mixed
cases despite much lower read latency. The rate includes the time
spent waiting for writes.

## Linux

Four alternating passes in the [Linux series](release-linux.csv).
The last row requests eviction of each cache file from the guest page
cache before reading. The underlying host can still cache data.

| Workload | Original files | Updated files | Hybrid | Hybrid + RAM | Hybrid rate ratio | Wins |
|---|---:|---:|---:|---:|---:|---:|
| 4 KiB, warm | 29,113 / 2.01 | 87,551 / 0.56 | 126,915 / 0.55 | 480,229 / 0.0112 | 4.36× | 4/4 |
| 4 KiB, 1,024 keys | 30,019 / 1.47 | 78,112 / 0.69 | 113,355 / 0.57 | 308,526 / 0.25 | 3.78× | 4/4 |
| 4 KiB, 4,096 keys, continuous | 24,308 / 3.49 | 77,032 / 1.38 | 121,670 / 0.55 | — | 5.01× | 4/4 |
| 4 KiB, mixed | 19,891 / 1.78 | 27,644 / 0.58 | 31,387 / 0.66 | 35,660 / 0.12 | 1.58× | 4/4 |
| 4 KiB, repeated put | 15,804 / 4.45 | 51,400 / 1.30 | 141,300 / 0.45 | — | 8.94× | 4/4 |
| 4 KiB, distinct misses | 8,046 / 5.10 | 8,416 / 5.85 | 9,999 / 14.10 | — | 1.24× | 3/4 |
| 64 KiB, warm | 12,696 / 4.83 | 19,418 / 2.68 | 20,634 / 2.45 | 94,356 / 0.0927 | 1.63× | 4/4 |
| 64 KiB, mixed | 7,556 / 5.73 | 12,342 / 3.03 | 13,706 / 2.55 | 20,347 / 0.18 | 1.81× | 4/4 |
| 64 KiB, repeated put | 9,762 / 5.69 | 18,904 / 3.55 | 27,357 / 1.69 | — | 2.80× | 4/4 |
| 64 KiB, distinct misses | 5,522 / 9.38 | 5,664 / 7.25 | 6,972 / 7.44 | — | 1.26× | 3/4 |
| 1 MiB, warm | 1,798 / 47.89 | 2,058 / 44.86 | 1,959 / 40.35 | — | 1.09× | 3/4 |
| 1 MiB, page eviction advice | 1,164 / 23.17 | 1,333 / 23.79 | 1,576 / 16.63 | — | 1.35× | 3/4 |

Hybrid won all four mixed 4 KiB pairs, including the wait for 400
distinct writes per sample. The 4 KiB distinct-miss case had 2,000
backing reads, 2,000 cache insertions and 1,936 evictions. Its median
latency fell from 1.57 to 0.92 ms and throughput improved 24%, yet
p99 rose from 5.10 to 14.10 ms. The [earlier comparison](before-turn.md#linux)
also saw a p99 regression in that case. See the
[Linux checkpoint diagnostic](linux-checkpoints.md) for the follow-up.

Warm 1 MiB throughput improved only 9%. Linux page eviction advice
helped distinguish the effect of the guest cache. The test cannot
establish a cold physical device.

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
median across trials. See the [Mac](release-restart-mac.csv) and
[Linux](release-restart-linux.csv) samples.

| Platform | Block | Layout | Puts/s | Open ms | Sweep 1 | Sweep 2 | Total ms | Paired ratio |
|---|---:|---|---:|---:|---:|---:|---:|---:|
| macOS | 4 KiB | Original | 101 | 8.60 | 23,747 / 2.04 | 29,340 / 1.31 | 51.15 | 1.00× |
| macOS | 4 KiB | Files | 106 | 7.16 | 29,281 / 2.35 | 38,275 / 1.46 | 43.34 | 1.25× |
| macOS | 4 KiB | Hybrid | 147 | 5.48 | 227,451 / 0.21 | 228,147 / 0.31 | 9.98 | 5.09× |
| macOS | 64 KiB | Original | 111 | 3.57 | 19,233 / 1.82 | 23,886 / 1.51 | 30.15 | 1.00× |
| macOS | 64 KiB | Files | 119 | 4.07 | 21,502 / 2.34 | 24,346 / 1.92 | 27.44 | 1.01× |
| macOS | 64 KiB | Hybrid | 141 | 1.50 | 44,397 / 1.86 | 42,923 / 1.09 | 13.04 | 2.08× |
| Linux | 4 KiB | Original | 1,852 | 12.75 | 23,004 / 1.76 | 49,015 / 0.98 | 56.93 | 1.00× |
| Linux | 4 KiB | Files | 1,524 | 8.10 | 36,488 / 1.16 | 170,006 / 0.41 | 35.55 | 1.67× |
| Linux | 4 KiB | Hybrid | 1,645 | 13.55 | 227,709 / 0.24 | 275,881 / 0.21 | 18.09 | 3.01× |
| Linux | 64 KiB | Original | 1,953 | 5.87 | 13,230 / 3.31 | 24,413 / 1.60 | 45.13 | 1.00× |
| Linux | 64 KiB | Files | 1,907 | 3.58 | 16,617 / 2.30 | 46,833 / 0.95 | 34.56 | 1.31× |
| Linux | 64 KiB | Hybrid | 1,690 | 2.97 | 19,587 / 3.05 | 49,656 / 0.90 | 30.74 | 1.44× |

Hybrid finished the first sweep including open time faster in every
pair for both sizes on both systems. The 4 KiB total improved by a
median paired 5.09× on the Mac and 3.01× on Linux. Individual paired
gains ranged from 1.64× to 5.85× and 1.56× to 4.49× respectively.
On Linux, opening the 4 KiB hybrid database took slightly longer than
opening the original files. The faster sweep paid for the extra time.
At 64 KiB the gains were 2.08× and 1.44×. Backing puts on Linux were
slower with hybrid in both size classes. The
[previous restart measurements](before-turn.md#reopening-a-populated-cache)
show how much these ratios can vary on a shared machine.

## Checks at the size cutoffs

A [separate Linux run](release-sizes.csv) checked 1,303,200 reads from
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
with no cache misses, I/O failures or corruptions. All 96 reads eligible
for RAM reuse after a first hit used the RAM tier. Promotion can skip
a busy queue. This check exercised the HTTP path for correctness.
The performance tables measure the block cache directly.

On `2608be96`, the locked workspace suite passed 3,405 tests with 235
ignored. The all-features host runs passed 81 active tests on each
platform. Separate runs passed both release diagnostics on macOS,
both Linux ring tests and 568 Linux repetitions of queue, cancellation,
invalidation and churn checks. Linux ran the host and core in an
isolated workspace. The Windows check cross-compiled the host targets.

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
