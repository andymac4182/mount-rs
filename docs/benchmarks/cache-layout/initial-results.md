# Disk cache results before the admission changes

See [updated measurements](results.md) for the current implementation.

At `ae8822d6`, the hybrid cache served warm 4 KiB reads **2.61× as fast
on macOS and 5.28× as fast on Linux** as the original files at `5b97cd43`.
Median read latency fell to 91 µs on both systems. This path looks up
each block in SQLite and verifies its header, key and SHA-256. SQLite
and the operating system can keep pages resident.

The 10× warm-read target was reached on both systems with a separate
8 MiB RAM tier. It served 833,651 reads/s on macOS (30.03×) and 484,483
on Linux (18.01×). A RAM hit reuses bytes verified by a previous read.
The disk-backed path also exceeded 10× on the Mac in a workload with
repeated writes of the same immutable block. Neither result predicts
physical SSD throughput, cold start or mounted filesystem latency.

Use the [disk cache settings](../../serve-http-runbook.md#disk-cache-scheduling)
on a **fresh, private local cache scope**. The individual file layout
remains the default. The measured hybrid configuration for
`http.disk_cache_budget` was
`{"workers":4,"fill_copies":4,"hybrid":true,"open_files":128}`.
Add `"hot_bytes":8388608` for the RAM column. Allow for the SQLite
pager, WAL and unused segment space. Stop the old cache before switching
and retire its scope permanently before deleting backing data.

## Reading the tables

Cells show **median reads/s / median per-run read p99 in milliseconds**
with 25 clients unless indicated. The rate ratio divides the hybrid
median by the original median. Wins count passes where hybrid beat
the original on rate. Both comparisons exclude the RAM tier.
The dash marks a configuration omitted from the comparison.
Throughput includes concurrent writes, while latency measures each
`get` call. A repeated-put row measures read throughput during writes.

## macOS

See [4 KiB and 1 MiB](final-matched.csv), [64 KiB](final-chunks.csv)
and [distinct misses and repeated puts](final-fill.csv) for all samples.

| Workload | Original files | Updated files | Hybrid | Hybrid + RAM | Hybrid rate ratio | Wins |
|---|---:|---:|---:|---:|---:|---:|
| 4 KiB, warm | 27,761 / 2.49 | 27,826 / 3.10 | 72,554 / 2.06 | 833,651 / 0.0034 | 2.61× | 6/6 |
| 4 KiB, 1,024 keys | 23,704 / 3.70 | 22,410 / 5.21 | 38,479 / 5.04 | 264,750 / 0.50 | 1.62× | 5/6 |
| 4 KiB, mixed | 6,647 / 4.89 | 8,615 / 4.17 | 10,701 / 15.70 | 13,886 / 0.0301 | 1.61× | 4/6 |
| 4 KiB, repeated put | 8,505 / 3.94 | 44,388 / 1.12 | 196,839 / 0.35 | — | 23.14× | 6/6 |
| 4 KiB, distinct misses | 1,754 / 31.56 | 1,685 / 47.73 | 4,309 / 38.31 | — | 2.46× | 6/6 |
| 64 KiB, warm | 13,769 / 5.89 | 10,620 / 12.47 | 21,808 / 5.02 | 176,295 / 0.0338 | 1.58× | 6/6 |
| 64 KiB, mixed | 5,572 / 9.45 | 5,715 / 6.46 | 6,766 / 6.00 | 7,002 / 0.10 | 1.21× | 4/6 |
| 64 KiB, repeated put | 6,615 / 4.84 | 20,652 / 2.56 | 33,173 / 2.28 | — | 5.02× | 6/6 |
| 64 KiB, distinct misses | 1,618 / 45.69 | 1,791 / 41.57 | 2,294 / 57.38 | — | 1.42× | 5/6 |
| 1 MiB, warm | 3,138 / 14.56 | 2,720 / 17.68 | 2,399 / 25.30 | — | 0.76× | 1/6 |

### What repeated on the Mac

- Hybrid improved warm 4 KiB throughput in all six main passes. Median
  read latency fell from 0.362 to 0.091 ms. A [separate six-pass
  repeat](final-recheck.csv) rotated the starting layout and reversed
  the order halfway through. It also won all six pairs, with median
  rates of 25,719 and 109,047 reads/s, a 4.24× gain.
  Median process CPU per read fell from 56.7 to 8.5 µs. This includes
  child startup, preload and teardown.
- At 1 MiB the main series lost five of six pairs and the repeat won
  four. In the repeat, the original ran at 2,639 reads/s with 14.97 ms
  p99 and hybrid at 2,920 with 11.24 ms p99. Process CPU was 866 and
  833 µs/read. The evidence does not establish a reliable large-read
  speedup. The optional RAM tier skips this size.
- For 4 KiB mixed traffic, median read latency fell from 0.896 to
  0.141 ms, while p99 rose from 4.89 to 15.70 ms. Individual hybrid
  p99 measurements ranged from 7.74 to 59.38 ms. Both distinct-miss
  sizes also had higher median p99 despite faster completion rates.
- At 64 KiB, hybrid won all six warm comparisons. Updated individual
  files split the six pairs with the original and had a lower median
  throughput. The 8 MiB RAM tier served a median of 29,967 of 30,000
  warm 64 KiB reads. This is a different memory budget from hybrid alone.

[Additional traffic patterns](final-traffic.csv) use the same builds.
Continuous clients synchronize once at the beginning. The large sweep
covers about 16 MiB of payload before database and record overhead,
exceeding the 12 MiB SQLite pager target.

| 4 KiB workload | Original files | Updated files | Hybrid | Hybrid + RAM |
|---|---:|---:|---:|---:|
| Single client, 8,000 reads | 8,743 / 1.10 | 9,182 / 1.04 | 34,799 / 0.25 | 1,747,180 / 0.0004 |
| Continuous, 25 clients, 60,000 reads | 28,711 / 4.04 | 42,745 / 4.24 | 117,395 / 1.99 | 2,373,487 / 0.0026 |
| Continuous, 4,096 keys, 40,000 reads | 27,918 / 3.91 | 32,939 / 4.91 | 60,057 / 3.78 | 72,303 / 3.31 |

The larger sweep was sensitive to load. The CPU repeat measured 24,468
and 31,267 reads/s for original files and hybrid, with p99 of 5.24 and
12.87 ms. Use more than one working set when evaluating a deployment.

## Linux

The [Linux data](linux-final.csv) include both synchronized clients and
a continuous 4,096-key sweep. The ring backend was off in this table.

| Workload | Original files | Updated files | Hybrid | Hybrid + RAM | Hybrid rate ratio | Wins |
|---|---:|---:|---:|---:|---:|---:|
| 4 KiB, warm | 26,904 / 2.37 | 34,629 / 1.66 | 142,025 / 0.36 | 484,483 / 0.0089 | 5.28× | 4/4 |
| 4 KiB, 1,024 keys | 23,253 / 2.73 | 39,027 / 1.75 | 134,394 / 0.33 | 230,423 / 0.28 | 5.78× | 4/4 |
| 4 KiB, 4,096 keys, continuous | 26,387 / 2.66 | 10,556 / 17.18 | 97,570 / 2.27 | — | 3.70× | 4/4 |
| 4 KiB, mixed | 20,506 / 1.27 | 25,946 / 1.08 | 31,155 / 0.38 | 37,723 / 0.0712 | 1.52× | 3/4 |
| 4 KiB, repeated put | 18,289 / 2.58 | 56,141 / 1.02 | 113,681 / 0.48 | — | 6.22× | 4/4 |
| 4 KiB, distinct misses | 8,553 / 5.47 | 9,725 / 3.66 | 9,935 / 14.05 | — | 1.16× | 2/4 |
| 64 KiB, warm | 13,498 / 4.14 | 21,565 / 2.19 | 25,418 / 1.67 | 102,550 / 0.0621 | 1.88× | 4/4 |
| 64 KiB, mixed | 9,110 / 4.65 | 13,711 / 2.55 | 15,580 / 1.99 | 23,155 / 0.20 | 1.71× | 4/4 |
| 64 KiB, repeated put | 13,373 / 3.59 | 26,286 / 1.96 | 32,909 / 1.35 | — | 2.46× | 4/4 |
| 64 KiB, distinct misses | 6,836 / 6.28 | 6,368 / 8.49 | 6,352 / 8.77 | — | 0.93× | 1/4 |
| 1 MiB, warm | 2,402 / 50.86 | 2,141 / 50.52 | 2,137 / 44.89 | — | 0.89× | 1/4 |
| 1 MiB, page eviction advice | 1,729 / 19.32 | 1,708 / 21.90 | 1,936 / 17.08 | — | 1.12× | 2/4 |

Hybrid won every warm 4 KiB pair, including both larger working sets.
For warm reads on 25 keys, median latency fell from 0.389 to 0.091 ms.
At 64 KiB, hybrid improved both warm and mixed rates in all four pairs.
Distinct misses were 7% slower and p99 rose by 2.49 ms at that size.
See [the write experiments](write-batching.md) for why queued segment
writes now share a transaction with their index updates and evictions.

The 1 MiB warm case lost three pairs. In the advisory test we synced
files, requested page eviction with `POSIX_FADV_DONTNEED` and read 100
distinct 1 MiB records once. This cannot establish a cold device or
flush every layer of a virtualized storage stack.

### Small requests with io_uring enabled

The [Linux cutoff comparison](ring-cutoff.csv) changed only the point
at which the admitted worker hands a file read to the dedicated ring
runtime. `previous-cutoff` hands off above 4 KiB and `proposed` above
64 KiB. Both builds enabled io_uring. Each warm sample read 10,000
blocks, with zero backing reads. Gains below are median within-pass
ratios over four pairs. They isolate the overhead of this particular
round trip, including descriptor duplication and channels.

| Warm read | Above 4 KiB | Above 64 KiB | Paired rate ratio | Wins |
|---|---:|---:|---:|---:|
| 8 KiB file | 10,654 / 4.91 | 39,272 / 1.39 | 3.91× | 4/4 |
| 16 KiB file | 8,037 / 6.56 | 25,307 / 1.70 | 3.21× | 4/4 |
| 32 KiB file | 8,734 / 5.93 | 30,819 / 2.36 | 3.09× | 4/4 |
| 64 KiB file | 7,424 / 7.23 | 16,155 / 3.43 | 2.16× | 4/4 |
| 64 KiB segment | 10,108 / 4.78 | 18,934 / 2.39 | 2.23× | 4/4 |

At 64 KiB, the median file interval including handoff fell from 425 to
44 µs. With page eviction advice the paired rate gain fell to 1.56×
for files and 1.26× for segments. Segment p99 rose from 3.24 to 4.84 ms
in that test. See [the Linux backend notes](../../disk-cache-performance.md).

## Do checkpoints explain mixed latency?

[SQLite's default WAL policy](https://www.sqlite.org/wal.html#ckpt)
can run checkpoint work on the committing thread. The same thread
serves inline reads. A [diagnostic Mac build](checkpoint.csv)
timed the database worker's `apply` calls and varied
`PRAGMA wal_autocheckpoint` on its connection. The database used
8 KiB pages. Each of six passes rotated the three thresholds, reversing
the order for the last three passes. Mixed samples made 20,000 reads
at 4 KiB and 8,000 at 64 KiB, with one distinct write per five reads.
Fill samples made 4,000 distinct reads. No RAM tier was enabled.

| Workload | 256 pages | 1,000 pages (default) | 4,096 pages |
|---|---:|---:|---:|
| 4 KiB mixed | 30,075 / 1.67 | 28,327 / 1.54 | 21,900 / 2.35 |
| 4 KiB distinct misses | 11,113 / 5.99 | 9,320 / 11.73 | 7,722 / 12.42 |
| 64 KiB mixed | 10,032 / 2.92 | 11,023 / 3.15 | 11,407 / 3.17 |

At the default threshold, transactions taking at least 1 ms consumed
a median 42% of time in `apply` for 4 KiB mixed traffic. This interval
includes scheduling delays and all transaction work. It does not
identify which commits checkpointed. The large p99 spikes in the
main comparison did not consistently recur here. Lowering the threshold
improved 4 KiB distinct-miss p99 in five pairs and worsened 4 KiB mixed
p99 in five. Raising it lost all six throughput pairs for both 4 KiB
cases. Keep the default and the separate checked checkpoint on explicit
delete and clear. Compare thresholds within this trial only.

## Measuring the same work

The reference uses the file cache from `5b97cd43`. Both sides have the same
SHA-256 algorithm and run the same workload loop. These are release builds
of `disk_cache_workloads`. Every invocation opens a fresh local cache.
The harness compares every returned byte against the expected block and
fails on cache corruption, I/O failure or a disabled cache. The comparison
also checks the requested reads, backing calls, puts and evictions.

- Native arm64 macOS 27.0 on an Apple M1 Pro used Rust 1.95.0. The
  reference cache source was compiled into the example with the current
  dependency set. Six passes reversed the order on alternate passes.
  The host also ran unrelated workloads. The `load` field is the one-minute
  load average after a sample, so it cannot correct for scheduler variation.
- The Linux series used arm64 Linux 7.0.14 in Docker Desktop on the same
  Mac, with two CPUs, 2 GiB memory and Rust 1.100.1. Each revision used
  its own core and host sources in a reduced workspace. The Linux build
  included `io-uring`. Only the dedicated ring comparison enabled it.
  Four passes alternated the order of the configurations.
- Each layout used four Tokio threads, four worker permits and four fill
  slots. Hybrid used a 16 KiB inline cutoff, 128 retained read descriptors,
  automatic segment sizing and a 12 MiB SQLite pager target per scope.
  The RAM column also allowed 8 MiB of verified payloads and headers
  for records through 64 KiB. The other columns read and verify the file
  or database for every hit, including hits on pages the OS keeps resident.
- Each warm pass reads 25 keys. Wide passes permute 1,024 keys. Clients
  synchronize at the start of each round unless marked continuous.
  Setup, preload and teardown are outside the timed region. Timed read
  latency ends at return from `get`. Throughput includes byte comparisons,
  client synchronization and waiting for any concurrent writes.
- The 4 KiB warm and wide cases perform 30,000 reads per Mac sample
  and 10,000 on Linux. Mixed traffic uses one distinct put per five reads
  and 64 slots. The 4 KiB mixed runs have 6,000 reads on Mac and 2,000 on
  Linux. At 64 KiB both systems use 30,000 warm or 6,000 mixed reads.
  Warm 1 MiB samples perform 3,000 reads on Mac and 1,000 on Linux.
- A distinct-miss sample makes 2,000 backing reads, fills all 2,000
  blocks and evicts 1,936. Repeated-put samples still perform all 400
  authoritative writes. The cache can reuse an already resident immutable
  block after the backing put succeeds. Neither path enables background
  fills. The backing fixture is in memory, so these timings exclude
  provider network and persistence costs.

## Reproduction

Use [the reference adapter](baseline.py) to generate the equivalent
example for a scratch checkout of `5b97cd43`. Build the example from both
revisions using `./scripts/cargo-shared build --locked --release -p mount-rs-host --example disk_cache_workloads`.
Set `BEFORE` and `AFTER` to the resulting executable paths. Run the
[comparison driver](compare.py) from the current checkout.

```sh
python3 docs/benchmarks/cache-layout/compare.py "$BEFORE" "$AFTER"
python3 docs/benchmarks/cache-layout/compare.py "$BEFORE" "$AFTER" --block-bytes 65536 --block-repeats 3
python3 docs/benchmarks/cache-layout/compare.py "$BEFORE" "$AFTER" --fills
python3 docs/benchmarks/cache-layout/compare.py "$BEFORE" "$AFTER" --recheck
python3 docs/benchmarks/cache-layout/compare.py "$BEFORE" "$AFTER" --traffic
```

For the Linux series use four passes. Run the default workload with
`CACHE_REPEAT=1`, the 64 KiB pair with `CACHE_REPEAT=3`, and the
`fill` and `duplicate` filters once per size with no repeat multiplier.
Set `CACHE_STREAM=1 CACHE_KEYS=4096` for the larger `wide` case.
The Linux runs grouped cases by configuration, reversing the order
between passes. See the [workload source](../../../filesystems/mount-rs-host/examples/disk_cache_workloads.rs)
and [earlier design trials](performance.md).
