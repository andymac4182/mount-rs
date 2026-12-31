# Disk cache implementation experiments

See the [latest macOS and Linux results](results.md) and the
[comparison of grouped and individual writes](write-batching.md).

The file cache in `5b97cd43` already includes the SHA-256 upgrade. This
experiment holds the hash algorithm and toolchain fixed and compares it
with the cache code in `748060ac`. The [64 KiB comparison](#default-64-kib-chunks)
also includes the combined segment transaction in `e97124e6`. These are calls to `BlockStore::get` with
warm OS pages, including all cache work up to returning a verified byte
vector. They exclude mount traffic and network latency. The hybrid column
does a database or segment read on each hit. The RAM column adds a separate
8 MiB budget for verified inline records. SQLite also has a 12 MiB pager
target per hybrid drive.

## Results

Cells show median reads/s and median run p99 in milliseconds. Throughput
includes byte comparisons, barriers, and waiting for writes. Per-read
latencies exclude comparisons, barriers and the separate concurrent put. [All six passes](matched.csv) include
p50, admission, dispatch, file and checksum timings, plus backing and RAM
hit counts. Every warm, wide and mixed sample had zero backing reads.

| Workload | Original files | Updated files | Hybrid | Hybrid + RAM |
|---|---:|---:|---:|---:|
| Warm 4 KiB | 15,081 / 9.7528 | 38,340 / 2.9851 | 209,247 / 0.5464 | 894,127 / 0.0025 |
| 1,024 keys, 4 KiB | 5,862 / 33.2141 | 34,845 / 3.3438 | 123,368 / 1.6019 | 276,441 / 0.3846 |
| Mixed 4 KiB | 5,292 / 15.6021 | 5,496 / 8.7464 | 29,346 / 1.4225 | 44,846 / 0.0242 |
| Same-key misses, 4 KiB | 14,655 / 16.8298 | 28,173 / 7.4769 | 33,604 / 6.6023 | 62,829 / 4.1973 |
| Warm 1 MiB | 2,864 / 20.2140 | 2,525 / 26.7943 | 2,529 / 26.9726 | 2,199 / 32.7721 |

The hybrid median rate was 13.9× the original on warm 4 KiB reads,
21.0× on 1,024 keys and 5.5× in mixed traffic. The original and hybrid
warm rates ranged from 1,942 to 49,244 and from 31,720 to 302,646 reads/s
respectively. Within each of the six passes, hybrid beat original files
on warm 4 KiB reads. The paired ratios ranged from 1.04× to 93.46×.
Four of six pairs cleared 10×. Dividing the total times for equal
amounts of work gives 14.85× warm and 2.10× mixed. The mixed run lost
one of six pairs. Load and scheduling varied enough to rule out a
general 10× claim.

For 1 MiB the hybrid median rate fell 12%. The paired ratios split
three wins and three losses with a median ratio of 1.00×. Hybrid and
hybrid + RAM take the same segment path here. The large differences
between them give an indication of run noise.

### Different access patterns

[Four additional passes](traffic.csv) cover a single client and continuous
traffic with 25 clients. Continuous clients synchronize only before the first
request. The larger sweep spans roughly 16 MiB of payload plus SQLite and
record overhead, exceeding the configured pager target.

| Workload | Original files | Updated files | Hybrid | Hybrid + RAM |
|---|---:|---:|---:|---:|
| One client, warm 4 KiB | 3,365 / 2.9020 | 2,886 / 4.3492 | 6,861 / 2.0357 | 1,439,289 / 0.0004 |
| Continuous, warm 4 KiB | 15,566 / 12.6496 | 28,944 / 7.7197 | 107,369 / 3.7282 | 1,789,117 / 0.0029 |
| Continuous, 4,096 keys | 12,378 / 20.8163 | 7,394 / 49.1576 | 10,996 / 37.5747 | 18,001 / 22.4440 |

The one-client and continuous small hot read gains were 2.0× and
6.9× without the RAM tier. On the 4,096-key sweep the hybrid median
rate was 11% lower and p99 rose. Hybrid won three of the four paired
comparisons. The file layout was the default in these runs. Test these access
patterns against real traces before changing the layout of a drive.

### Default 64 KiB chunks

[Six alternating passes](chunks.csv) use the revised segment writer with
combined transactions. The file cache from `5b97cd43` was compiled as a
module in the same example crate using the same workload loop. Each warm
pass reads 10,000 blocks. Each mixed pass reads 2,000 and writes 400. All
modes returned the expected data without a backing read in the timed region.

| Workload | Original files | Updated files | Hybrid |
|---|---:|---:|---:|
| Warm | 11,798 / 6.78 | 12,905 / 6.09 | 22,591 / 3.88 |
| Mixed | 4,025 / 13.19 | 4,519 / 11.03 | 5,798 / 4.95 |

The hybrid segment path improved warm throughput by 91% and mixed
throughput by 44%. Mixed median read latency dropped from 1.77 to 0.70 ms.
This size was above the inline threshold and bypassed the RAM tier in this version.

### Repeat with CPU accounting

[Six more passes](recheck.csv) rotate the starting layout and then reverse
the order. The one-minute host load ranged from 23.5 to 33.7. CPU
is the median sum of user and system time for the entire child process
divided by its timed read count. It includes startup, preloading and
cleanup. For 4,096 keys that includes creating 4,096 files or records
before each sweep. Timed read rates and p99 still exclude setup.

| Workload | Original files | Updated files | Hybrid | CPU µs/read, original → hybrid |
|---|---:|---:|---:|---:|
| Warm 1 MiB | 2,609 / 13.75 | 2,823 / 15.65 | 2,779 / 21.04 | 865 → 790 |
| Warm 4 KiB | 20,898 / 3.83 | 31,874 / 1.99 | 105,564 / 1.39 | 60.4 → 8.6 |
| Continuous, 4,096 keys | 20,830 / 4.60 | 31,889 / 5.08 | 53,232 / 5.69 | 131 → 25 |

The hybrid 1 MiB rate was 6.6% higher in this repeat. Median file time
fell from 287 to 205 µs per read. SHA-256 time was similar at 748 and
752 µs, and waiting for admission took about 3.8–4.0 ms. Both series had
a higher hybrid p99 at 1 MiB. The 4,096-key rate also recovered, with a
higher p99. The warm 4 KiB gain was 5.1× here. Rates vary substantially
even with the same code and workload.

## Reproduction

Native arm64 macOS, Rust 1.95 release, four Tokio threads, four shared
worker permits and four fill slots. The machine also ran unrelated jobs.
Each run opened a fresh local scope. Tests ran in alternating forward and
reverse order. The `load` column samples the one-minute load average after
each invocation. It cannot separate out scheduling or memory pressure.

- Each main run used 25 clients with a barrier before each round and
  `CACHE_REPEAT=3`. Warm 4 KiB repeats 25 keys over 30,000 reads. Wide
  permutes 1,024 keys over 30,000 reads. Warm 1 MiB has 3,000 reads.
- Mixed has 6,000 reads, 1,200 unique puts and 64 slots. Shared misses
  issue 6,000 reads of 240 successive keys to a yielding memory backend.
  The latter measures coalescing and filling. It is not a read-hit rate.
- Preloading and setup are outside the timed region. The harness checks
  both a key-specific prefix and every remaining payload byte, and fails
  on corruption, disabled cache or I/O errors. Each hybrid drive uses
  128 retained descriptors and 8 MiB segments. The hot tier holds at most
  8 MiB shared across the budget.
- Save a release binary of the workload example from each revision.
  Generate the equivalent example with the first command below from the
  candidate. Place its output at `filesystems/mount-rs-host/examples/disk_cache_workloads.rs`
  in a scratch checkout of `5b97cd43`. It removes unsupported modes and
  reports zero for the four new counters, leaving the old cache intact.
- Run the following commands from the candidate checkout. `BEFORE` and
  `AFTER` refer to those executables. The second command builds the
  release example. Run it in each checkout with isolated targets.

```sh
python3 docs/benchmarks/cache-layout/baseline.py > /tmp/disk_cache_workloads.rs
./scripts/cargo-shared build --release --locked -p mount-rs-host --example disk_cache_workloads
python3 docs/benchmarks/cache-layout/compare.py "$BEFORE" "$AFTER" > /tmp/matched.csv
python3 docs/benchmarks/cache-layout/compare.py "$BEFORE" "$AFTER" --traffic --passes 4 > /tmp/traffic.csv
python3 docs/benchmarks/cache-layout/compare.py "$BEFORE" "$AFTER" --recheck > /tmp/recheck.csv
python3 docs/benchmarks/cache-layout/compare.py "$BEFORE" "$AFTER" --block-bytes 65536 > /tmp/chunks.csv
python3 docs/benchmarks/cache-layout/compare.py "$BEFORE" "$AFTER" --fills > /tmp/fills.csv
CACHE_SIZE=65536 CACHE_BLOCK_BYTES=65536 "$AFTER" hybrid warm
CACHE_BLOCK_BYTES=65536 CACHE_REPEAT=2 "$AFTER" hybrid mixed
```

## What changed

### File reads

Workers can take up to seven additional waiting reads when all permits
are busy. There is no timer. An idle worker immediately gives up its permit.
This lowers the number of blocking tasks while keeping a bound on the
work ahead of a waiting writer. Positional reads scatter directly into the
header and the result on macOS and Linux. Retained descriptors also avoid
building a filename on a hit.

In the [first dispatch experiment](dispatch.csv), `initial` used one blocking
task per read. `queue` allowed groups of eight. Both used the same checksums
and layouts. Across four alternating passes of 10,000 warm 4 KiB reads,
median throughput rose from 18,932 to 23,043 reads/s for files, 40,825 to
68,851 for retained files, and 37,997 to 80,991 for segments. On 1,024
keys, ordinary files stayed around 18,000 reads/s and p99 rose from 3.27
to 3.99 ms. Retained and packed reads improved in that case.

A [second experiment](cutoff.csv) tested where to stop grouping. The
control grouped reads up to 16 KiB. The candidate extended that to 128 KiB.
Each cell gives median completed reads/s and median read p99 in milliseconds
from four alternating runs of 10,000 requests per size.

| Payload | Files, individual | Files, grouped | Hybrid segments, individual | Hybrid segments, grouped |
|---|---:|---:|---:|---:|
| 32 KiB | 13,609 / 5.69 | 13,568 / 4.64 | 17,568 / 4.68 | 29,737 / 2.16 |
| 64 KiB | 8,502 / 10.74 | 12,942 / 5.56 | 9,346 / 10.00 | 17,762 / 5.22 |
| 128 KiB | 7,091 / 15.01 | 6,856 / 9.01 | 8,270 / 10.72 | 9,421 / 10.57 |

The implementation groups up to 64 KiB. This includes the default 64 KiB
chunk size. At 128 KiB the portable rate slipped and the hybrid tail changed
little. In the CSV, `compact-exe` is the control and `burst-exe` the candidate.

### Segment compaction

The SQLite worker updates up to 64 segment locators in a single transaction.
It updates existing rows only. The source file stays in place until all
locator batches for that file have committed. Readers pin an open descriptor
or retry if a location changed. Compaction and inline reservations exclude
one another so compaction cannot bring back an evicted locator.

[Matched compaction runs](relocation.csv) compared a transaction per move
(`fast-exe`) with batched updates and a reusable copy buffer (`compact-exe`).
This experiment used individual reads at both sizes. Each pass had 4,000
reads, 800 puts and 64 cache slots. Both versions returned the expected bytes
without any backing reads in the timed region.

| Mixed traffic | Before, reads/s | After, reads/s | Before p99, ms | After p99, ms |
|---|---:|---:|---:|---:|
| 32 KiB | 2,300 | 3,526 | 12.70 | 9.44 |
| 64 KiB | 1,920 | 4,062 | 14.09 | 9.91 |

These are medians of four passes. The final version also copies records in
offset order and uses positional reads. The separate experiments isolate
different changes. Their ratios cannot be multiplied.

### Inline records

Reads reuse an in-process SQLite row number from startup or the most recent
committed insert. Row numbers can change or be reused, so the index is
rebuilt on open. Every disk hit checks the record header, expected key, size
and SHA-256 before returning bytes or admitting them to the optional RAM
tier. See [SQLite rowid tables](https://sqlite.org/rowidtable.html).

Small writes go straight to the same dedicated SQLite owner. It groups
waiting changes into one transaction with no timer. Cache fills and reads
retain their admission and invalidation guards if a caller cancels.
Explicit delete and clear require the worker to commit their changes
and finish a checked WAL checkpoint before reporting success.

The [reader experiment](strategy.csv) compared a reusable SQL statement
(`query-exe`), a [reusable BLOB cursor](https://sqlite.org/c3ref/blob_reopen.html)
(`selected-exe`), and a combination (`refined-exe`). The combination uses
the statement for up to 32 reads since the last write batch. Longer runs
use the cursor, which closes before the next transaction or checkpoint.
It had the best mixed median in this series, 44,343 reads/s against
35,632 and 24,393 respectively. On 1,024 keys it placed last, although
only the first 32 of 50,000 reads differ from the cursor-only path. The
results are sensitive to host scheduling.

### Checking the path before opening a file

A [six-pass experiment](open-ab.csv) removed the path metadata call from
successful ordinary file reads. Both builds opened with no-follow and
nonblocking flags, checked the opened file type and length, and verified
the checksums. The prototype checked the path if open failed. The control
(`medium-hot`) and candidate (`direct-open`) used the same default file
layout with no retained descriptors or RAM tier.

Warm 4 KiB throughput rose from 21,591 to 24,673 reads/s, with four
wins. On 1,024 keys it fell from 20,794 to 17,966 reads/s with only one
win, and median p99 rose from 3.93 to 7.35 ms. Warm 64 KiB split three
wins each. The default path keeps its initial check.

### Snapshot index

The cache publishes an immutable entry map so hits can read while a fill
updates membership. Copying an ordered map node also copied each owned
key in that node. The [index experiment](index-layout.csv) held a previous
snapshot during every change and varied the map and key representation.
The independent eviction order uses a separate recency index.

Each process ran 64 and 8,192 entries. It inserted a set of precomputed
64-character digest keys, performed 288,000 successful lookups in a fixed
permutation, then replaced 24,000 entries, publishing the removal and the
addition separately. Values were shared integers. Eight passes rotated
the starting layout and reversed the second half. Each duration is median
elapsed time per operation, including host scheduling. CPU is user plus
system time for the **whole process** across both sizes, recorded once
on each row. This isolates map work and excludes actual disk I/O.

| 8,192 entries | Insert, µs | Lookup, µs | Replace, µs | CPU, s |
|---|---:|---:|---:|---:|
| Ordered, owned keys | 15.34 | 1.106 | 45.88 | 0.505 |
| Ordered, shared keys | 1.99 | 0.713 | 16.32 | 0.274 |
| Hash, owned keys | 2.53 | 0.203 | 11.40 | 0.196 |
| Hash, shared keys | 1.39 | 0.117 | 5.05 | 0.140 |

At the [cache API](index-ab.csv) each variant won three of six pairs
for each workload. This measured the hybrid layout with 25 clients.
The comparison used the medium-block code with the RAM tier disabled.
`medium-hot` is the ordered control and `hash_arc` uses shared keys
and a hash map for resident entries.

| Workload | Ordered reads/s | Hash reads/s | Median paired ratio | Process CPU µs/read, ordered → hash |
|---|---:|---:|---:|---:|
| Warm 4 KiB | 125,126 | 121,057 | 1.13× | 9.94 → 9.63 |
| Continuous, 4,096 keys | 66,378 | 61,313 | 0.97× | 33.14 → 30.70 |
| Mixed 4 KiB | 48,351 | 30,492 | 0.95× | 25.96 → 27.31 |
| Mixed 64 KiB | 6,801 | 7,668 | 1.03× | 129.00 → 126.23 |

The paired ratio uses each pass separately. CPU includes setup. This
series did not reproduce the isolated map speedup for repeated reads.
It motivated measuring distinct misses where every read updates
the index.

A [three-way comparison](miss-ab.csv) also tried the hash map on the
short-lived table that coalesces concurrent misses. The six passes rotated
the order and then reversed it. These are medians of the **per-pass**
throughput ratios against ordered maps, with 25 clients and no RAM tier.
`ordered` uses both ordered maps, `resident` changes the resident index
and `flight` changes both maps.

| Workload | Reads | Slots | Resident only | Both maps |
|---|---:|---:|---:|---:|
| 4 KiB, shared misses | 6,000 | 64 | 1.46× | 1.49× |
| 4 KiB, distinct misses | 4,000 | 64 | 0.97× | 0.87× |
| 4 KiB, distinct misses | 8,000 | 4,096 | 1.04× | 0.91× |
| 64 KiB, distinct misses | 2,000 | 64 | 1.00× | 0.89× |
| 4 KiB, mixed | 6,000 | 64 | 1.40× | 0.98× |

The resident index uses shared keys and a hash map. Its isolated update
cost and CPU usage fell, and p99 for the larger fill workload fell from
31.34 to 20.68 ms. Rates for unique misses changed little. Using the
same map on active misses lost at least four of six pairs on every
distinct-miss workload, so those short-lived entries keep the ordered map.

### Eviction when appending a segment record

The hybrid writer originally made two trips to SQLite for an insertion at
capacity. One removed evicted keys, and another inserted the new locator.
The segment writer already excludes concurrent reservations across the
append. Combining both changes in a single transaction also gives recovery
a consistent set of rows. The file-only layout still unlinks victims outside
the index lock.

[Six alternating passes](joint-writes.csv) compare the earlier writer
(`final` in the CSV) with this change (`combined-exe`). Each pass has
6,000 reads, 1,200 puts and 64 slots. The 64 KiB change won all six
throughput comparisons. Both versions had zero backing reads.

| Mixed traffic | Earlier reads/s | Combined reads/s | Earlier p99, ms | Combined p99, ms |
|---|---:|---:|---:|---:|
| 32 KiB | 5,227 | 6,480 | 3.77 | 4.90 |
| 64 KiB | 4,993 | 6,541 | 5.74 | 4.67 |
| 128 KiB | 3,570 | 4,732 | 12.73 | 9.89 |

### Repeated puts of one immutable block

The backing store must acknowledge every put, including repeated data.
Once it returns an ID that is still resident with the same length, the
cache can refresh recency and skip the local rewrite. This leaves read
verification in place. A stale or corrupt file still causes a refetch.

[Six alternating passes](reuse-ab.csv) compare `d30bbac4` (`resident`)
with `971f444d` (`reuse`). Both use the same test loop. Each run has 25
clients, 4,000 checked reads and 800 puts. One case always acknowledges
the same preloaded ID. The other issues unique IDs. The memory provider
only counts and acknowledges writes. The throughput includes waiting for
the puts. The latency column measures the reads. There were no timed
backing reads.

| Repeated block | Before reads/s | After reads/s | Before p99, ms | After p99, ms |
|---|---:|---:|---:|---:|
| Files, 4 KiB | 8,840 | 44,457 | 4.54 | 1.58 |
| Files, 64 KiB | 8,122 | 23,122 | 4.68 | 2.07 |
| Hybrid, 4 KiB | 36,561 | 177,825 | 1.25 | 0.76 |
| Hybrid, 64 KiB | 6,797 | 34,099 | 4.60 | 2.77 |

Repeated puts drove zero cache fills after the change and 800 before,
with higher throughput in all 24 pairs. Unique puts still drove 800
fills per run. In hybrid mode they used 26.6 versus 25.4 CPU µs/read
at 4 KiB and 109.5 versus 109.2 at 64 KiB. Median paired rate ratios
were 0.95× and 1.62× respectively. The workload does not model remote
provider latency, which can dominate the savings.

### Large buffer experiment

A separate [eight-pass comparison](spare-read.csv) tried reading the
header first, then filling a vector's spare capacity with positional reads
(`spare-exe`). This saves zeroing the payload but needs more calls.
At 1 MiB, median throughput fell from 2,606 to 2,477 reads/s for files and
from 2,620 to 2,460 for hybrid segments. At 128 KiB the file layout lost
14% and the hybrid layout gained 10%, with four wins in eight paired runs.
The candidate saved less than 1% of hybrid process CPU at 1 MiB. The
shipped version retains a single vectored read in the common case.

### Dedicated file workers

In six alternating passes, the time spent dispatching work usually rose
when four private OS threads took over the file reads. The shipped code
uses Tokio's blocking pool for file I/O. The dedicated SQLite worker still
owns its connection in both versions.

| Workload | Shared reads/s | Private reads/s | Shared p99, ms | Private p99, ms |
|---|---:|---:|---:|---:|
| Files, warm 4 KiB | 34,387 | 23,747 | 2.34 | 3.36 |
| Files, 1,024 keys | 30,072 | 21,880 | 1.93 | 3.42 |
| Files, mixed 4 KiB | 7,290 | 5,849 | 3.74 | 5.83 |
| Retained files, warm 4 KiB | 102,134 | 75,705 | 1.00 | 1.07 |
| Hybrid, warm 64 KiB | 31,296 | 18,529 | 2.29 | 4.48 |
| Hybrid, mixed 64 KiB | 6,588 | 6,144 | 5.84 | 7.08 |
| Hybrid, warm 1 MiB | 3,311 | 1,927 | 10.77 | 35.34 |

Both examples compiled the same `e97124e6` host code as a module. The
prototype started four threads on the first file read in a budget.
Idle workers waited for a single-use notification. A FIFO held admitted
batches when all threads were busy. Both versions retained the same four
permits, burst limits, writes, SHA-256 and validation. This compares one
specific queue and wake-up design. See the raw [file](pool-portable.csv),
[retained file](pool-held.csv) and [segment](pool-hybrid.csv) results,
including the single-client retained file case.

### Running segment writes on the SQLite thread

A prototype moved appends up to 64 KiB onto the thread that commits
the locator. This saved a worker handoff, but the thread then had to
write the data before it could handle the next database request. The
control used the blocking pool to append each record, then submitted
its locator and evictions in one transaction. Both used the same limits
and checksums. Inline writes already used the database queue in both.

Six alternating passes per size used 25 clients, 6,000 verified reads and
1,200 puts. Cells give median reads/s and median read p99 in milliseconds.
The last column counts pairs where moving the append improved throughput.
See [eight records per segment](actor-capped.csv) and
[fixed 8 MiB targets](actor-fixed.csv). The CSV labels are
`with-movement` for the control and `with-actor` for the prototype.

| Payload and target | Blocking pool | SQLite thread | Wins |
|---|---:|---:|---:|
| 32 KiB, eight records | 2,021 / 11.37 | 2,490 / 13.18 | 4 of 6 |
| 64 KiB, eight records | 2,062 / 11.42 | 1,557 / 19.23 | 0 of 6 |
| 64 KiB, 8 MiB | 2,014 / 15.30 | 1,660 / 20.70 | 1 of 6 |
| 4 KiB, inline control | 5,351 / 15.13 | 4,999 / 33.78 | 3 of 6 |

Median p99 rose at both segment sizes. The inline comparison shows
the scheduling noise even when the write path did the same work.
This version kept segment appends on the blocking pool. A later
[grouped write experiment](write-batching.md) removed the exclusive
lease between medium appends and changed the decision through 64 KiB.

## Linux on ARM64

[Four alternating passes](linux-matched.csv) compare the previous file
cache and the combined writer. The local Docker Desktop VM ran Linux
7.0.14 with a two-CPU quota and 2 GiB memory limit on the same shared Mac.
Rust 1.100.1 compiled both release examples with the ring feature enabled
in a reduced core and host workspace. The examples used 25 clients,
four permits, four fill slots and the container filesystem. The 4 KiB
cases and warm 64 KiB runs have 10,000 reads, with 2,000 reads and 400
puts for mixed traffic. The large warm case has 1,000 reads. The cold
case syncs files and advises page eviction before 100 single-pass reads.
The VM and host may still cache those pages.

| Workload | Original files | Updated files | Hybrid | Hybrid + RAM |
|---|---:|---:|---:|---:|
| Warm 4 KiB | 7,818 / 8.84 | 12,911 / 6.21 | 87,113 / 1.26 | 339,617 / 0.02 |
| 1,024 keys, 4 KiB | 11,130 / 7.70 | 8,056 / 6.51 | 63,932 / 1.53 | 155,456 / 0.66 |
| Mixed 4 KiB | 4,932 / 14.27 | 5,552 / 6.70 | 13,460 / 4.83 | 12,146 / 0.53 |
| Continuous, 4,096 keys | 10,224 / 12.24 | 6,316 / 32.21 | 24,830 / 15.96 | — |
| Warm 64 KiB | 7,863 / 9.35 | 7,261 / 6.87 | 11,539 / 6.26 | — |
| Mixed 64 KiB | 5,817 / 9.78 | 8,364 / 5.03 | 2,398 / 9.52 | — |
| Warm 1 MiB | 1,084 / 46.81 | 1,177 / 41.83 | 1,087 / 33.51 | 1,049 / 39.88 |
| Cold advice 1 MiB | 950 / 40.43 | 1,222 / 26.70 | 1,599 / 16.46 | 1,165 / 26.80 |

Hybrid returned 11.1× the warm 4 KiB rate and 2.7× the mixed rate.
Wide sweeps slowed down for ordinary files. The warm 1 MiB rates were
similar. The hybrid and tiered paths do identical work for 1 MiB, so the
difference under cold advice indicates substantial variability. The
64 KiB mixed result triggered a separate segment sizing experiment.

### Linux ring comparison

The [default Docker profile](https://docs.docker.com/engine/security/seccomp/)
rejected ring setup. The same binaries then ran as an unprivileged user
with no network or capabilities in a separate container whose syscall
allowlist included the three ring calls. Both explicit ring tests passed,
including packed offsets and refetch after corruption. The [four-pass
ring series](ring-cases.csv) compares the same updated cache with and
without the ring. Compare pairs within this series. Its timings include
handing the request to the ring runtime and returning the result.

| Mode | Warm 64 KiB | Warm 1 MiB | Cold advice 1 MiB |
|---|---:|---:|---:|
| Files | 8,020 / 7.23 | 1,346 / 39.22 | 482 / 82.76 |
| Files + ring | 2,412 / 23.32 | 725 / 55.47 | 954 / 30.68 |
| Retained | 8,770 / 7.23 | 1,421 / 51.39 | 755 / 43.30 |
| Retained + ring | 2,891 / 20.73 | 904 / 45.84 | 679 / 46.57 |
| Packed | 5,754 / 8.16 | 1,105 / 41.38 | 938 / 39.38 |
| Packed + ring | 3,448 / 14.99 | 685 / 54.99 | 867 / 34.31 |

The ring reduced warm throughput in all three layouts. It improved
cold-advice throughput with individual file opens, but that advantage
did not extend to the other two layouts. This series used the earlier
4 KiB cutoff. The ring remains opt-in. Inline reads use SQLite.

## Segment sizing under churn

In the 64 KiB mixed case the original 8 MiB segment target exceeded
the entire 4,199,424-byte live-record allowance. That put the long-lived
read set and short-lived writes in one file. Reclaiming that file copied
all the survivors. Smaller segments let compaction remove dead files and
skip densely occupied ones.

Six runs per setting rotated the starting layout and reversed every
other pass. Each run included 6,000 verified reads and 1,200 unique puts,
equivalent to 75.09 MiB of inserted records with headers. The table shows
median reads/s and median run p99 in ms. The last column gives the extra
record bytes copied during compaction. It excludes SQLite, filesystem
overhead and the original append. All six runs on both systems agreed
on these byte counts. See [macOS samples](segment-macos.csv) and
[Linux samples](segment-linux.csv).

| Layout | macOS | Linux | Copied per run |
|---|---:|---:|---:|
| Original files | 3,056 / 25.58 | 2,240 / 21.57 | 0 |
| Updated files | 3,322 / 16.43 | 3,260 / 14.57 | 0 |
| Hybrid, 8 MiB | 2,430 / 9.16 | 1,706 / 10.26 | 140.17 MiB |
| Hybrid, one quarter of capacity | 2,830 / 8.79 | 1,740 / 11.89 | 33.54 MiB |
| Hybrid, one eighth | 2,607 / 8.04 | 2,566 / 9.22 | 1.13 MiB |
| Hybrid, one sixteenth | 2,306 / 7.49 | 2,529 / 7.58 | 7.26 MiB |

One eighth cut compaction traffic by 99.2% and beat the 8 MiB rate in
four of six pairs on each system. It gave the best Linux throughput
among these hybrid settings and the least copying. Updated individual
files still had a higher median rate on both systems. The threshold is
a starting point for small drives. Other record sizes, eviction patterns
and live sets will produce different results.

The default hybrid target is now the smaller of 8 MiB and one eighth of
the configured drive byte budget. Explicit targets are honored. The main
and Linux comparisons above used the earlier 8 MiB target. Use
`CACHE_SEGMENT_BYTES=8388608` with the example to force it. The sweep
uses explicit targets and can be repeated with the following command.

```sh
python3 docs/benchmarks/cache-layout/compare.py "$BEFORE" "$AFTER" --segments > /tmp/segments.csv
```
