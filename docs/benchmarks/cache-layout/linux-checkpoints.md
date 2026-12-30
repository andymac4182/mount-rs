# Why Linux cache misses can stall

The [release comparison](results.md#linux) improved throughput on
distinct 4 KiB misses by 24% but raised p99 from 5.10 to 14.10 ms.
A cache miss writes a block into the cache and typically evicts one.
The client waits for the database worker to finish that transaction.
When SQLite also checkpoints its write-ahead log (WAL), the same
worker has to copy pages back to the database and can delay other
requests.

## Measuring the overlap

In the median synchronized run at 1,000 pages, just **4% of reads**
overlapped a checkpoint, including **100% of the slowest 1%**.
Those reads spent 74% of their aggregate time inside checkpoint
windows. Continuous clients showed the same pattern. In the mixed
test, clients read existing keys while other requests wrote new
keys. Waiting for writes affects throughput even when the timed
reads finish before a checkpoint starts.

The [timing samples](linux-checkpoint.csv) cover 1,040,000 reads
in 160 fresh processes. The arm64 Linux VM used two CPUs and 2 GiB
on a shared Mac. These are separate runs from the release comparison.
All trials used the [hybrid workload](../../../filesystems/mount-rs-host/examples/disk_cache_workloads.rs)
at `2608be96` with diagnostic instrumentation, 25 clients, four worker
permits, four fill buffers, 64 entries, 8 KiB SQLite pages and no
application RAM tier. The backing store is simulated. Every read
checks the full payload. Counts of reads, backing calls, puts,
insertions and evictions must agree with the workload.

- Fill reads 4,000 distinct keys. Clients either synchronize at the
  start of every round or continue independently after the first.
- Mixed uses one distinct write per five reads. There are 12,000 reads
  for 4 KiB and 6,000 for 64 KiB.
- Each of eight passes rotates the starting configuration. The last
  four reverse direction. Reported rates, latency and fractions are
  medians across runs. Ratios use paired samples in the same pass.

A disposable build used the rusqlite
[WAL hook](https://www.sqlite.org/c3ref/wal_hook.html) in place of
[automatic checkpointing](https://www.sqlite.org/c3ref/wal_autocheckpoint.html).
After commit, the hook recorded the frame count. At or above the chosen
threshold it timed a [passive checkpoint](https://www.sqlite.org/c3ref/wal_checkpoint_v2.html)
on the same connection. The native control (`pages=-1`) kept SQLite's
own 1,000-page policy and recorded only client timestamps. Zero disabled
automatic checkpoints for the duration of the experiment.

The timer wraps each `get`. After the clients finish, sort their
intervals by duration and intersect them with the checkpoint intervals.
Count each overlapping read once. Sum the intersections for the slowest
1% and divide by the summed durations of those reads. Concurrent reads
can cover the same checkpoint. A window includes descheduling time and
cannot establish how much of each delay SQLite caused. Waiting in the
queue can also extend beyond a window.

| Workload | Pages | Reads/s | p99 ms | Wall time in checkpoints | Reads overlapping | Slowest 1% overlapping | Share of slowest 1% time |
|---|---:|---:|---:|---:|---:|---:|---:|
| 4 KiB fill | native | 8,165 | 23.68 | — | — | — | — |
| 4 KiB fill | 1000 | 7,530 | 19.04 | 38% | 4% | 100% | 74% |
| 4 KiB fill | 256 | 5,139 | 20.34 | 48% | 16% | 100% | 71% |
| 4 KiB fill | 4096 | 8,624 | 13.03 | 19% | 1% | 85% | 89% |
| 4 KiB fill | 0 | 10,623 | 3.89 | 0% | 0% | 0% | 0% |
| 4 KiB fill continuous | native | 9,027 | 18.20 | — | — | — | — |
| 4 KiB fill continuous | 1000 | 8,986 | 23.43 | 40% | 9% | 100% | 77% |
| 4 KiB fill continuous | 256 | 5,787 | 23.55 | 50% | 33% | 100% | 63% |
| 4 KiB fill continuous | 4096 | 11,631 | 28.33 | 32% | 2% | 100% | 91% |
| 4 KiB fill continuous | 0 | 14,271 | 3.11 | 0% | 0% | 0% | 0% |
| 4 KiB mixed | 1000 | 34,835 | 0.54 | 29% | 0% | 0% | 0% |
| 64 KiB mixed | 1000 | 16,321 | 2.12 | 6% | 0% | 0% | 0% |

At 4,096 pages, synchronized fills saw only three checkpoints in
the median run. Their paired p99 ratio fell to 0.38×, but continuous
fill p99 rose to 1.43×. A few long stalls can move outside p99.
[On macOS](initial-results.md#do-checkpoints-explain-mixed-latency)
that larger threshold lost all six throughput pairs at 4 KiB for
both fills and mixed traffic.

Turning checkpoints off moved work past the end of the timer.
The log reached 16,414 frames, about 128 MiB of page data for a
cache holding just 256 KiB of payload. The apparent 1.56× rate
gain on synchronized fills omits the final flush and gives no bound
on long-running growth.

## Does a second connection help?

A second [set of samples](linux-worker.csv) measured through a final
checked flush. After all clients returned, the database worker received
an empty invalidation, so every policy had to finish a
`wal_checkpoint(TRUNCATE)` without a busy result or unflushed frames.
The new `drained_s` field includes this step. The original `reads_s`
ends at the last client response. Both exclude cache setup and preload.
Read percentiles still measure individual `get` calls.

The second trial retained the fill and mixed workloads and added 20,000
warm 4 KiB reads per process. It rotated five configurations over eight
passes. The first three used SQLite's own automatic checkpoints.

| Mode | Locking | Policy in WAL pages |
|---|---|---|
| original | Exclusive | Checkpoint at 1,000, as shipped |
| shared | Normal | Checkpoint at 1,000 with a single connection |
| wide | Exclusive | Checkpoint at 4,096 |
| async | Normal | Request at 1,000 and wait at 2,048 |
| early | Normal | Request at 256 and wait at 1,000 |

The two experimental workers used a second SQLite connection on a
dedicated thread. Each post-commit hook could queue one passive
checkpoint in addition to the one running. A request at the higher
threshold waited for a complete checkpoint. The threshold can be
exceeded by the last transaction. The final flush first waited for
the worker and checked its result. Both connections used WAL and
`synchronous=NORMAL`. Only the worker had a 512 KiB pager target.
The [SQLite WAL documentation](https://www.sqlite.org/wal.html)
explains why an additional connection changes the locking and shared
memory requirements.

The initial prototype required every passive attempt to finish all
work. A trial failed that check while the writer was active. The
reported runs count a busy or partial background result in
`incomplete_soft` and still require a complete result on every
explicit wait. The `waits` column counts only waits at the higher
threshold. Every process verified the final flush.

The 200 processes completed 1,840,000 reads. The worker with the
higher thresholds encountered 16 incomplete soft attempts and 114
threshold waits. The early worker encountered 30 and 256 respectively.
The table shows paired ratios relative to the shipping policy. Rate
includes the flush. Lower latency ratios are better. Each entry is a
median of eight per-pass ratios, so dividing the two group medians in
the raw data may give a different result.

| Workload | Mode | Rate | p99 | p99.9 | Max latency | CPU time |
|---|---|---:|---:|---:|---:|---:|
| 4 KiB fill | shared | 1.02× | 0.94× | 0.98× | 1.00× | 1.01× |
| 4 KiB fill | wide | 1.12× | 0.73× | 2.62× | 2.43× | 1.02× |
| 4 KiB fill | async | 1.12× | 0.78× | 1.47× | 1.36× | 1.05× |
| 4 KiB fill | early | 1.00× | 0.81× | 0.64× | 0.65× | 1.09× |
| 4 KiB fill continuous | shared | 0.87× | 1.28× | 1.07× | 1.06× | 1.06× |
| 4 KiB fill continuous | wide | 0.98× | 1.07× | 3.89× | 3.88× | 1.03× |
| 4 KiB fill continuous | async | 1.02× | 0.84× | 1.50× | 1.50× | 1.06× |
| 4 KiB fill continuous | early | 0.84× | 0.90× | 0.96× | 0.95× | 1.13× |
| 4 KiB mixed | shared | 1.04× | 0.93× | 2.48× | 2.79× | 1.08× |
| 4 KiB mixed | wide | 1.10× | 0.93× | 0.94× | 0.95× | 1.07× |
| 4 KiB mixed | async | 1.02× | 1.36× | 1.96× | 1.23× | 1.08× |
| 4 KiB mixed | early | 0.84× | 1.15× | 1.43× | 1.58× | 1.20× |
| 64 KiB mixed | shared | 0.92× | 1.65× | 1.01× | 1.28× | 1.07× |
| 64 KiB mixed | wide | 0.94× | 1.48× | 1.79× | 1.37× | 1.10× |
| 64 KiB mixed | async | 0.91× | 1.05× | 3.00× | 2.13× | 1.09× |
| 64 KiB mixed | early | 0.83× | 1.04× | 0.79× | 0.62× | 1.02× |
| 4 KiB warm | shared | 1.12× | 0.85× | 0.78× | 0.78× | 0.94× |
| 4 KiB warm | wide | 1.19× | 0.87× | 0.83× | 0.84× | 0.94× |
| 4 KiB warm | async | 1.03× | 1.01× | 0.60× | 0.60× | 0.97× |
| 4 KiB warm | early | 0.97× | 0.90× | 0.48× | 0.75× | 0.94× |

The CPU column uses the container's cgroup CPU time for the whole
process, including setup, validation and cleanup. The warm control
does too little writing to reach any threshold after preload. Its
variation illustrates the noise on this shared host.

## Decision

Keep one database owner per drive, the 1,000-page default and the
checked checkpoint on explicit invalidation. At 4 KiB, the async
worker cut synchronized fill p99 in all eight pairs, by a median
22%. But p99.9 rose 47%, and 64 KiB mixed throughput dropped 9%.
The early worker lost throughput on continuous fills and both mixed
sizes. Changing to a 4,096-page threshold made continuous fill
p99.9 nearly four times as long. A p99-only comparison misses these
stalls.

For workloads dominated by distinct Linux misses with strict tail
latency requirements, measure the default files first. For workloads
dominated by small hits, try the hybrid layout on a fresh cache scope.
Neither prototype worker nor a checkpoint tuning switch ships in the
runtime.
