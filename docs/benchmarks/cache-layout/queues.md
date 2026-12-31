# Small-read scheduling experiments

At `681e85e0` both [file reads](../../../crates/mount-rs-block-cache/src/disk_cache/dispatch.rs)
and [SQLite requests](../../../crates/mount-rs-block-cache/src/disk_cache/hybrid.rs)
try to share an existing worker once. Contention sends the caller to the
async semaphore. A [follow-up experiment](fairness.md) changed the file
path so waiting readers can use newly available slots. The largest repeatable gain was on Linux under continuous
load. See [the complete comparison](results.md) for the cost of reopening
a cache and measurements against the original file layout.

The [initial comparison](initial-results.md) exposed a difference between clients
that synchronize every round and clients that issue their next request
as soon as the previous one completes. On Linux, the individual file
cache at `ae8822d6` improved synchronized 4 KiB reads, yet a continuous
4,096-key scan fell to 10,556 reads/s from 26,387 at `5b97cd43`.

We tested scheduling changes across 2,544 samples and 92,416,800 reads.
The experiments use fresh cache directories, 25 clients unless stated,
four Tokio threads, four worker permits and four fill slots.
The optional RAM tier and ring were off. All reads hit the disk cache.
The benchmark checked every byte.
The operating system and SQLite could keep pages resident. As in the
main experiment, these were release builds on a shared M1 Pro and an
arm64 Linux VM limited to two CPUs and 2 GiB. Native builds used
Rust 1.95 and Linux used Rust 1.100.1. Other tasks, including compiles,
shared the host. Compare variants **within** each experiment. Cells are
median reads/s and median per-run read p99 in milliseconds. A paired
ratio is the median of candidate / control rates within the same pass.

## File reads

A worker can process its own read plus up to seven more, returning the
permit when it runs out of work or exhausts the burst. A short critical
section accounts for the remaining slots and updates a FIFO. At
`ae8822d6`, a thread finding the section busy would spin briefly, then
queue and park using `ParkCell`. Both async callers and blocking workers
take that lock. Parking a runtime thread can also delay other ready tasks.

The [first Linux series](linux-dispatch.csv) rotated six implementations
and reversed the second half. Each pass used 30,000 warm reads at each
size and 40,000 continuous reads in the 4,096-key scan. The reference
is `5b97cd43` (`before`). The control is `ae8822d6` (`after`). The
`try` build joined the worker semaphore if the follower queue was busy.
The `turn` build replaced just the queue's lock with `TurnCell`, which
spins briefly then yields the thread if needed. Neither variant changes
the number of file reads or skips validation.

| Workload | Reference | Control | Try enqueue | Short turn |
|---|---:|---:|---:|---:|
| 4 KiB, synchronized | 21,322 / 2.94 | 22,697 / 2.03 | 58,540 / 1.26 | 64,578 / 1.10 |
| 4 KiB, continuous | 22,327 / 3.41 | 9,113 / 18.25 | 43,622 / 3.86 | 55,840 / 2.16 |
| 4 KiB, continuous scan | 19,653 / 3.92 | 7,386 / 25.00 | 29,908 / 5.30 | 48,800 / 2.54 |
| 64 KiB, synchronized | 14,939 / 3.29 | 17,653 / 2.90 | 19,274 / 3.25 | 21,500 / 1.52 |

On the continuous scan, median admission time fell from 2,156 to 331 µs
with `turn`, and dispatch fell from 965 to 79 µs. Both figures use the
mean time per read from each pass. The file interval
fell from 23 to 14 µs. These intervals include scheduling. The change
in queue time accounts for most of the gain. Reducing the follower count
to three (`smaller`) or increasing it to fifteen (`larger`) lost all six
scan pairs against the reference. The queue retained its limit of seven.

### Queue allocation and contention

Two more trials compared `turn` with boxing the queued operation before
entering the critical section (`outside`) and also skipping a busy
queue (`optimistic`). The [Linux data](linux-queue.csv) use six passes,
the [Mac data](queue-ab.csv) eight. Linux CPU time is the container's
change in `usage_usec` across the command. Mac CPU time is user plus
system time for the child. Both include preload and teardown. At 64
continuous clients, moving allocation outside the turn reduced Linux
CPU per read from 38.9 to 29.2 µs but had little effect on Mac CPU.
On the Mac that variant lost seven of eight high-concurrency pairs
against the parking lock at `ae8822d6`. Skipping the queue and preallocating
lost every Linux mixed pair against `turn`.

### When a reader finds the queue busy

We measured the same five variants on [Linux](linux-nonblocking.csv)
and [macOS](try-ab.csv). The baseline, `turn` and `try` have the same
meaning as above. Linux prefixes those names with `dispatch-` and uses
`after` for the baseline. The two new builds take the queue lock only
when it is immediately available in **both** async paths. A reader
unable to join a group waits asynchronously for a worker permit. A
new worker unable to advertise slots still serves its original read.
The blocking workers continue to drain and retire slots under the lock.
`free` uses `ParkCell`, and `yield` uses `TurnCell`. Linux prefixes
these with `p-`.

| Workload | Baseline | Free | Paired rate ratio | Rate wins | Lower p99 |
|---|---:|---:|---:|---:|---:|
| Linux, synchronized | 37,972 / 1.43 | 55,158 / 1.83 | 1.53× | 6/6 | 4/6 |
| Linux, continuous | 9,129 / 21.62 | 34,466 / 4.96 | 3.62× | 6/6 | 6/6 |
| Linux, continuous scan | 13,197 / 15.26 | 50,388 / 2.77 | 3.37× | 6/6 | 6/6 |
| Linux, 64 continuous clients | 12,743 / 57.64 | 58,383 / 7.32 | 3.95× | 6/6 | 6/6 |
| macOS, synchronized | 43,879 / 1.22 | 39,658 / 1.60 | 0.85× | 2/6 | 1/6 |
| macOS, continuous | 43,745 / 3.60 | 52,708 / 2.95 | 1.10× | 5/6 | 6/6 |
| macOS, continuous scan | 38,857 / 3.85 | 40,772 / 3.81 | 0.96× | 3/6 | 4/6 |
| macOS, 64 continuous clients | 47,717 / 10.35 | 49,420 / 9.61 | 1.06× | 3/6 | 4/6 |

All rows use 4 KiB. The scan covers 4,096 keys. Other rows use one
key per client. At 25 continuous clients, Linux CPU fell from 61.9 to
28.1 µs/read. On the Mac it rose from 53.9 to 55.2 µs/read. The
`yield` variant improved Linux continuous throughput even more but
lost four of six Mac scan pairs. At 64 KiB the two variants lost a
combined nine of twelve Mac pairs. This motivated testing a small,
fixed retry limit before falling back to the semaphore.

### Bounded retries

We compared one immediate attempt (`free`) with spinning for at most
eight or 32 attempts (`s8` and `s32`). Each [Linux](linux-spin.csv)
and [macOS](spin-mac.csv) workload ran eight times per variant. Linux
uses the same prefixes as above. The table compares the selected
single attempt with the original blocking queue at `ae8822d6`.
All rows use 4 KiB except where marked.

| Workload | Baseline | Selected | Paired rate ratio | Rate wins | Lower p99 |
|---|---:|---:|---:|---:|---:|
| Linux, synchronized | 31,062 / 2.86 | 52,943 / 1.47 | 1.76× | 8/8 | 7/8 |
| Linux, continuous | 10,309 / 20.91 | 61,482 / 2.39 | 4.31× | 8/8 | 8/8 |
| Linux, continuous scan | 20,220 / 8.94 | 68,131 / 2.36 | 3.13× | 8/8 | 8/8 |
| Linux, 64 continuous clients | 20,567 / 31.90 | 59,442 / 5.44 | 3.12× | 8/8 | 8/8 |
| Linux, mixed | 18,522 / 2.61 | 26,735 / 1.39 | 1.09× | 5/8 | 6/8 |
| Linux, 64 KiB synchronized | 19,638 / 2.57 | 20,818 / 2.38 | 1.11× | 4/8 | 4/8 |
| macOS, synchronized | 49,552 / 1.09 | 53,047 / 0.89 | 1.06× | 6/8 | 6/8 |
| macOS, continuous | 63,091 / 2.27 | 60,772 / 2.30 | 1.09× | 5/8 | 6/8 |
| macOS, continuous scan | 53,274 / 2.91 | 48,146 / 3.19 | 1.02× | 5/8 | 5/8 |
| macOS, 64 continuous clients | 55,396 / 8.64 | 59,769 / 7.26 | 1.04× | 6/8 | 4/8 |
| macOS, mixed | 14,951 / 1.48 | 15,382 / 1.87 | 0.95× | 4/8 | 2/8 |
| macOS, 64 KiB synchronized | 31,462 / 1.58 | 29,899 / 1.37 | 1.00× | 4/8 | 5/8 |

The 32-attempt version beat a single attempt on synchronized Linux
4 KiB throughput in seven of eight pairs (1.22×). It lost five of eight
for each of continuous scans, 64-client continuous reads, mixed traffic
and 64 KiB reads. On Mac the 32 attempts lost five of eight synchronized
4 KiB pairs. Results for eight attempts also varied. The single attempt
keeps the async path simple and avoids spending CPU retrying the lock
when a worker is descheduled.

The two single-attempt experiments agree on a Linux improvement for
continuous 4 KiB traffic. Mac changes are smaller, including mixed
results for synchronized reads. Compare paired ratios separately from
the ratio of column medians. For example, in the second Mac continuous
test, five individual pairs improved despite a lower median rate.

## SQLite reads

A different lock protects a weak reference and a count of at most 32
requests sharing one worker permit. Database operations still execute
on one owner thread. In [ten Linux](linux-inline.csv) and
[ten macOS](inline-ab.csv) passes we rotated five variants, reversing
the second half. The baseline was `ae8822d6`. Only `sqlturn` replaced
this lock with a short turn. The four other builds used `ParkCell`.

| Workload | Baseline | SQL short turn | Paired rate ratio | Wins |
|---|---:|---:|---:|---:|
| Linux, 4 KiB synchronized | 159,322 / 0.35 | 108,864 / 0.68 | 0.84× | 3/10 |
| Linux, 4 KiB continuous | 72,662 / 3.09 | 176,799 / 0.63 | 1.92× | 10/10 |
| macOS, 4 KiB synchronized | 108,053 / 1.04 | 98,286 / 1.05 | 1.04× | 7/10 |
| macOS, 4 KiB continuous | 95,305 / 2.45 | 200,918 / 0.96 | 1.50× | 9/10 |

The SQL short turn lowered continuous-read p99 in 19 of 20 pairs.
In the same test CPU fell from 15.4 to 10.8 µs/read on Linux and 8.6
to 7.9 on macOS. Results for synchronized reads varied by workload and
system. Each sample used 80,000 continuous or 60,000 synchronized warm
reads at 4 KiB. The 1,024-key case used 40,000 reads. Mixed samples
included 12,000 reads and 2,400 puts. The 16 KiB case used 30,000 reads.

- `cursors` used 32 [BLOB handles](https://sqlite.org/c3ref/blob_reopen.html)
  indexed by row number. All handles closed before writes. Linux 16 KiB
  reads won all ten pairs, while synchronized Linux 4 KiB reads lost eight.
  On the Mac the 1,024-key case also lost eight.
- `prealloc` allocated the result buffer in the caller before queueing
  the SQLite read. Linux 16 KiB reads won eight pairs. At 4 KiB the
  continuous Linux case lost six pairs and Mac process CPU rose.
- `reply16` sent ready replies together in groups of up to sixteen.
  It improved mixed Mac traffic in nine pairs, but lost all ten
  synchronized Linux 16 KiB pairs and eight continuous Linux 4 KiB pairs.

### Alternatives to waiting for the database batch

A [six-pass Linux comparison](linux-admission.csv) also included
publishing the weak reference with `ArcSwapOption` and claiming slots
with an atomic counter (`admit-atomic`), or taking the original lock
opportunistically when joining a group (`admit-join`). Both improved
continuous 4 KiB read throughput and p99. Atomic publication lost five
of six mixed pairs on throughput and all six on p99. The code for
`queue-sqlturn` was simpler. It won all six continuous pairs and four
of six mixed pairs on throughput. All three improved continuous scans
over 4,096 keys. The remaining variants combined the short turn with
caller-side allocation (`admit-combined`) or extra BLOB handles
(`admit-wide`).

### Keeping both admission paths nonblocking

The next [Linux](linux-skip.csv) and [macOS](skip-mac.csv) trials gave
each variant eight runs per workload. Two versions skipped the group
when it was busy, both when joining and when advertising a new worker.
`admit-skip` kept the parking lock at `ae8822d6`. The selected version,
`admit-skipturn`, calls only `TurnCell::try_lock`. The caller tries
each operation once. A busy group sends the caller through the normal async
semaphore. A caller that acquired a permit can still use it without
sharing. The upper bound remains 32 and the group holds a weak reference
so it cannot keep an idle permit.

| 4 KiB workload | Baseline | Selected | Paired rate ratio | Rate wins | Lower p99 |
|---|---:|---:|---:|---:|---:|
| Linux, synchronized | 118,677 / 0.74 | 119,168 / 0.77 | 1.06× | 5/8 | 3/8 |
| Linux, continuous | 68,583 / 4.40 | 153,223 / 0.68 | 2.78× | 8/8 | 8/8 |
| Linux, continuous scan | 70,642 / 3.50 | 103,107 / 1.03 | 1.45× | 6/8 | 7/8 |
| Linux, 64 continuous clients | 44,767 / 15.00 | 124,399 / 3.64 | 2.53× | 8/8 | 8/8 |
| Linux, mixed | 34,739 / 0.49 | 30,428 / 0.66 | 0.94× | 3/8 | 1/8 |
| macOS, synchronized | 148,278 / 0.68 | 143,248 / 0.84 | 0.97× | 3/8 | 4/8 |
| macOS, continuous | 115,756 / 1.91 | 127,885 / 1.93 | 1.22× | 5/8 | 4/8 |
| macOS, continuous scan | 57,790 / 5.25 | 63,228 / 4.48 | 1.22× | 5/8 | 5/8 |
| macOS, 64 continuous clients | 165,170 / 3.38 | 135,446 / 4.47 | 1.03× | 4/8 | 6/8 |
| macOS, mixed | 37,859 / 1.92 | 31,871 / 1.95 | 1.00× | 4/8 | 3/8 |

For continuous readers the other two contenders also improved throughput
in all eight Linux pairs at both client counts. On macOS the version
that waits for a turn lost all eight 4 KiB mixed pairs. It lost seven
on Linux. Skipping both operations avoids making any executor thread
wait for this lock. At 25 continuous clients, CPU fell from 15.4 to 10.3 µs per
read on Linux and from 8.5 to 7.7 on macOS. Mixed 4 KiB traffic lost some throughput on Linux. For synchronized
16 KiB reads, paired rate ratios were 0.94× on Linux and 0.93× on macOS.

### Grouping replies after a write

A final [Linux](linux-answers.csv) and [Mac](mixed-answers.csv) test
grouped ready results in batches of eight or sixteen during the first
32 reads at startup or after a write. The worker flushed ready replies at the end of
each drain without waiting for more requests. The control was
`queue-sqlturn`, which sends each result immediately.

At 25 clients the 16-reply variant improved mixed 16 KiB throughput on
Linux in eight of eight pairs, with a paired rate ratio of 1.26×.
On the Mac the same test split the pairs evenly at 1.01×. For mixed
4 KiB, it won three of eight Linux pairs at 0.99× and four of eight Mac
pairs at 1.02×. At ten clients it improved the Mac 4 KiB rate by a paired
1.47×, with a smaller 1.03× on Linux. The cache keeps immediate replies
to avoid extending the lifetime of read guards for workload-specific gains.
