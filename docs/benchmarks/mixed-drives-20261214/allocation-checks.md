# Memory and write latency on independent drives

The [release comparison](README.md#rechecking-the-smaller-cache-against-the-original)
measures completed HTTP requests against the original server.
This page tests specific memory changes in isolation. The
[workload and build instructions](../../request-performance.md#reproduce-the-journal-comparison)
describe how to run setting C. We used separate processes on the
same ten-core macOS host and a fresh volume per client. Rates
include loopback HTTP and storage waits. They exclude setup,
isolation checks, verification reads and restart.

Every ordinary cycle writes a file, reads another file and
deletes a third. The order rotates. The 1,000 clients have separate
tokens and drives. Seven of every ten clients use 4 KiB files,
two use 16 KiB and one uses 128 KiB.
The cache holds at most 768 KiB and 12 entries per drive unless
stated otherwise. Trials rotate the order of the builds. We keep
the same client executable in each comparison. The CSV files
include the binary digests. Tables report medians across runs.
Paired percentages use the median of the changes within runs
of the same round.

## Buffer allocation and resident memory

We sampled the server's allocator while it served the
[216-cycle workload](journal-alloc-allocators-long.csv).
At each end of the timed window and every tenth Rust sample
we collected the process's [malloc zone statistics and
resident memory](journal-alloc-allocators-long-allocator.csv).
The profiler used the macOS system allocator. It read all zones
in its own process and requested resident size with
`PROC_PIDTASKINFO`. The [per-run summaries](journal-alloc-allocators-long-allocator-summary.csv)
include the time spent in both calls. The counters are sampled
in succession. A request can finish between samples.

The [allocation calls](journal-alloc-allocators-long-counts.csv)
and [size classes](journal-alloc-allocators-long-sizes.csv) use
requested sizes. The [Rust samples](journal-alloc-allocators-long-live.csv)
record live bytes more often than the native heap samples.
We retained both the [simultaneous size breakdown](journal-alloc-allocators-long-peaks.csv)
at the highest Rust total and the [sampling intervals](journal-alloc-allocators-long-ranges.csv).
Allocator usage can include rounded sizes and allocations from
native libraries. Reserved pages may be idle or nonresident.
Process RSS also includes code, stacks and other mappings.
Subtracting any two of these measures cannot identify a leak.

We tested the earlier HTTP header change and a limit on each
HTTP/1 socket read. Hyper can grow the receive buffer when it
fills a read. The experiment capped individual reads at 16,383
bytes, just below the next growth threshold. It kept the same
request limits and left HTTP/2 unchanged. The combined build
used both changes. The control was the same production source
as `safeowner` at `c72b1bad`, before the [worker handoff repair](README.md#recovering-a-write-queue-when-a-worker-never-starts).

All 10,368,000 timed operations, 16,000 reopens and 96,000
cross-drive denials passed. There were 35,806 Rust samples and
3,603 native heap samples. Reading the allocator and resident
size together took 571 µs at p50 and 1,042 µs at p95. The median
fraction of time in these calls ranged from 0.51% to 0.60% per
build. These figures exclude the cost of counting allocations
and any effect on the other threads.

| Median | Control | Release headers | Limit reads | Both |
| --- | ---: | ---: | ---: | ---: |
| Allocation calls/op | 84.58 | 84.40 | 85.14 | 84.91 |
| Requested bytes/op | 60,472 | 53,670 | 51,569 | 50,022 |
| Peak Rust live MiB at 10 ms | 299.47 | 274.60 | 280.61 | 270.50 |
| Peak Rust live MiB at heap samples | 297.75 | 273.01 | 279.94 | 270.48 |
| Peak allocator in use MiB | 303.65 | 278.82 | 285.81 | 276.11 |
| Peak allocator reserved MiB | 442.27 | 422.27 | 432.27 | 522.27 |
| Peak resident MiB at heap samples | 392.95 | 378.73 | 416.14 | 455.23 |
| Peak resident MiB from client sampler | 393.01 | 381.11 | 416.20 | 454.41 |
| Rust live MiB at resident peak | 253.60 | 242.12 | 231.46 | 235.08 |
| Allocator in use MiB at resident peak | 259.45 | 247.41 | 237.01 | 240.70 |
| Final Rust live MiB | 236.04 | 238.86 | 225.67 | 225.97 |
| Final allocator in use MiB | 241.41 | 244.10 | 231.04 | 231.22 |
| Final resident MiB | 392.88 | 366.81 | 415.13 | 450.34 |
| Instrumented operations/s | 24,979 | 23,990 | 30,794 | 28,316 |
| Instrumented p99 ms | 180.17 | 233.98 | 189.12 | 181.00 |

Combining both changes saved 17.3% of requested bytes per
operation. In all four rounds the peak Rust total and peak
allocator usage fell, and the final resident size rose. The
median resident peak rose 13.4% within pairs. In the combined
build, the peak resident size ranged from 339 to 575 MiB. At
the instant of that peak, the allocator reported a median of
241 MiB in use, below its own peak of 276 MiB.

The read limit alone saved 14.7% of requested bytes in the
median pair. Peak RSS rose in three of four comparisons and
spanned 298 to 588 MiB, against 348 to 413 MiB for the control.
The independent process sampler agreed on the direction of
each comparison. These builds show a reduction in memory still
owned by the program. They give no evidence of a reliable cut
in process memory with this read limit. We kept the original
socket behaviour.

## Bounding a write batch while the queue refills

The queue allowed 1,024 waiting mutations. The worker returned a
slot at each removal, then kept taking new requests until it
found the queue empty. This let a single batch grow past the
queue limit. A busy producer could delay the first commit and
keep the first caller waiting while the vector grew.

To reproduce this, we filled the queue and reused each of the
first 1,024 freed slots once. With a test hook between removals
the original drain collected 2,048 requests. The candidate limits
the batch to the queue length at the start of the drain. The
regression test interleaves a refill after every removal, checks
FIFO order and confirms that the second batch contains 1,024
requests. It also checks the case with a single client. The worker
reserves one vector slot in that case. Cancellation walks the
same iterator without allocating a vector.

The first trial also changed ownership of two objects. A
preparation guard borrows its drive's counter. A successful
mutation passes one acknowledgement guard through the reply
channel. The guard shares the drive's state and avoids allocating
a committed flag per request. Dropping an unobserved committed
reply still marks the filesystem failed. Tests cancel an unlink before publication,
during publication and after the reply, then check an observed
reply and a missing file. This preserves the existing rule for
lost replies. The commit point stays the same.

The [six mixed pairs](journal-alloc-hotqueue-mixed.csv) compared
the queue and ownership changes (`hotqueue`) to `safeowner`.
They predate the separate task handoff fix. With 1,000 private
drives the client verified 1,296,000 timed operations, 12,000
reopens and 72,000 isolation denials. Median throughput rose
from 32,009 to 32,838 operations/s in that session, with four
pairs faster. The median p99 fell from 101.47 to 99.25 ms but
improved in only three pairs. Sampled peak server RSS was
335.38 and 335.55 MiB. No consistent RSS change is visible.

The [first](journal-alloc-writers-hotqueue.csv),
[second](journal-alloc-writers-againhotqueue.csv) and
[cached](journal-alloc-writers-cachehotqueue.csv) writer sets
used the same two release binaries. Across all their cases the
client checked 544,768 PUTs, 163,443 overlapping GETs and 7,192
files on reopen. The table selects 32 writers, 128 KiB PUTs and
64 KiB page reuse. One path also had four readers. Rates and
p99s are medians. The last two columns count pairs that improved.

| Cache KiB | Paths | Chunk KiB | Pairs | PUT/s before → after | PUT p99 ms before → after | Faster | Lower p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 32 | 16 | 16 | 4,649 → 4,534 | 28.90 → 21.52 | 8 | 5 |
| 0 | 32 | 64 | 16 | 6,189 → 6,527 | 15.41 → 18.75 | 6 | 8 |
| 0 | 1 | 16 | 12 | 1,808 → 1,923 | 23.72 → 22.85 | 6 | 7 |
| 0 | 1 | 64 | 12 | 2,542 → 2,428 | 17.39 → 21.76 | 4 | 3 |
| 768 | 32 | 16 | 8 | 5,366 → 5,394 | 12.13 → 12.31 | 5 | 5 |
| 768 | 32 | 64 | 8 | 8,305 → 8,361 | 10.18 → 7.63 | 5 | 5 |
| 768 | 1 | 16 | 8 | 2,389 → 2,311 | 19.76 → 20.04 | 3 | 4 |
| 768 | 1 | 64 | 8 | 3,129 → 3,383 | 18.72 → 11.62 | 8 | 8 |

Results for one path and 64 KiB chunks varied by session.
With the cache off, the median paired change was −9.6% for PUT
throughput and +44.4% for PUT p99. GET throughput fell in nine
of twelve pairs. With the cache on, every pair had higher PUT
throughput and lower PUT p99. Median GET throughput still fell
from 5,216 to 5,039/s. These builds predate the worker handoff
repair. A benefit on the cached drive alone cannot establish
how a release with that repair behaves.
