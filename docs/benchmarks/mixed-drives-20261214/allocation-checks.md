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

In the mixed journal comparisons on this page, **With setup**
adds the client's preparation time to the timed workload.
The [original server comparison](README.md#testing-the-wider-http-receive-window-against-the-original)
also includes server startup in that column. Each comparison
uses the same timing definition for all builds in its table.

## Replacement costs at a glance

- [Tracing the large requests](#where-the-large-allocations-come-from)
  attributed 38,108 of 38,147 allocations of exactly 256 KiB to
  HTTP reads. Limiting a single HTTP/1 read to 65,535 bytes cut
  [bytes requested per operation](#memory-with-all-1000-drives-active)
  by 6.61% across six pairs on 1,000 drives. Peak live Rust
  memory fell in every pair. Peak RSS fell in three. The
  [release tests](#rechecking-http1-uploads-in-release-builds)
  covered large headers, pipelined requests and interrupted uploads.
- [With 32 writers sharing a file](#shared-file-replacements-from-the-rust-client),
  the effect on latency depended on the number of readers and
  the write rate. On [1,000 separate drives](#mixed-requests-with-the-receive-limits),
  the 65,535-byte limit improved throughput in seven of eight
  pairs over the first two seconds and four over the full run.
- [Grouping syncs across drives](#sharing-syncs-across-drives)
  cut the number of metadata syncs from 72,000 to 1,140 in
  a storage experiment. Throughput fell by 15.99% and p99
  cycle time rose from 463 to 820 ms.
- [With 32 writers and 16 KiB chunks](#checking-the-queue-in-release-builds-with-32-writers),
  a smaller block record lost all twelve throughput comparisons
  without readers. We kept the current queue. For a shared file
  with 64 KiB chunks, [two sizes of allocation](#where-the-bytes-go-with-32-concurrent-writers)
  accounted for 74.85% of the requested bytes in the control.
  On [1,000 separate drives](#longer-release-runs-with-the-smaller-queue),
  the sign of the throughput change depended on run length.
- [With space for two versions of one file](#when-an-old-reader-holds-the-last-free-pages),
  `1c910a7f` returned 1,086 HTTP 507 responses in
  65,536 ordinary PUTs with 32 writers. A 1 ms grace period
  for older readers reduced this count to zero. Deliberately
  oversized writes still failed. Some accepted writes took
  longer. With no RAM cache, four readers and 16 KiB chunks,
  PUT p99 rose from 26.85 to 31.94 ms.
- [With 1,000 drives and the experimental 16-permit build](#repeating-the-comparison-on-1000-separate-drives),
  the paired median rate fell 10.66% over 14 short pairs
  and [6.60% over four longer pairs](#longer-runs-after-the-replacement-limit-change)
  against `1c910a7f`. We kept the previous server for this
  checkpoint. Both builds used the same 2 MiB pack limit.
  This makes same-path writes exclusive even in the experiment.
- [At 32 writers on one file](#checking-replacement-latency-in-the-selected-build),
  the Rust client went from 8,686 to 12,796 PUTs/s with
  64 KiB chunks and no readers. With four readers the total
  request rate fell 1.12% in the median pair. The
  [worker measurements](#where-the-32-writers-spent-their-time-after-the-limit-change)
  show how much time the writers spent waiting to enter.
- [For 128 KiB PUTs split into 32 blocks](#allocation-costs-with-sixteen-small-writes-per-path),
  the server made 342 → 236 allocations per PUT. Requested
  bytes fell 31.74% in the median pair. On 4 KiB files, the
  same change increased requested bytes by 0.54%.
- [With 1,000 drives](#repeating-the-address-comparison-in-six-orders),
  the build selected for `1c910a7f` gained 0.80% in throughput
  across 14 pairs against `ab582960`. Paired p99 fell 5.39%
  and peak RSS fell 1.64%. The earlier 10.10% gain covered
  eight pairs with a different build.
- [With 32 writers on one file](#what-32-writers-waited-for),
  most of the old handler time was spent waiting to write.
  Four overlapping replacements reduced that wait. Only an
  uncapped journal can take this path. The [comparison of four
  limits](#choosing-the-limit-for-a-busy-path) shows how a GET
  changes the trade-off between write throughput and read latency.
- [Writing the last 4 KiB of an 8 MiB file through a handle](#replacing-part-of-a-file-through-an-open-handle)
  went from 6,192 to 2,088 allocations in the memory store.
  Truncating it to zero went from 6,177 to 23. The cost depends
  on how many blocks are in the old layout.

The [comparison with the original server](README.md#rechecking-the-smaller-cache-against-the-original)
measures a separate change in storage and settings. These
percentages cannot be multiplied together.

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

## Repeating the queue comparison with the worker repair

Both builds now include the handoff fix. The [uncached runs](journal-alloc-writers-sentqueue.csv)
and [cached runs](journal-alloc-writers-cachesentqueue.csv)
compare `afterhandoff` with `sentqueue`. The latter limits the
batch size, borrows the preparation counter and sends the
acknowledgement with the reply. The client verified 339,968 PUTs,
114,553 overlapping GETs and 4,328 files on reopen across all
236 runs. The table selects the same 32-writer cases as above.

| Cache KiB | Paths | Chunk KiB | Pairs | PUT/s before → after | PUT p99 ms before → after | Faster | Lower p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 32 | 16 | 8 | 5,497 → 5,241 | 13.52 → 13.15 | 3 | 4 |
| 0 | 32 | 64 | 8 | 7,553 → 7,871 | 13.09 → 10.77 | 6 | 7 |
| 0 | 1 | 16 | 6 | 1,970 → 2,031 | 24.56 → 26.13 | 3 | 3 |
| 0 | 1 | 64 | 6 | 2,824 → 3,126 | 22.00 → 12.68 | 6 | 6 |
| 768 | 32 | 16 | 8 | 5,060 → 5,047 | 15.96 → 14.21 | 3 | 5 |
| 768 | 32 | 64 | 8 | 8,468 → 8,305 | 8.10 → 8.86 | 4 | 4 |
| 768 | 1 | 16 | 8 | 2,195 → 2,110 | 26.60 → 28.22 | 4 | 4 |
| 768 | 1 | 64 | 8 | 3,043 → 2,773 | 16.13 → 22.69 | 2 | 2 |

With the cache off, separate paths and 64 KiB chunks, the
candidate had higher throughput in six of eight pairs and
lower p99 in seven. Increasing the reuse threshold from 64 KiB
to 2 MiB reversed that pattern. Only two pairs had higher
throughput and three had lower p99. The one-path result also
changed direction across sessions. With the cache enabled it
improved throughput in two of eight pairs and p99 in two.

The [six paired trials with 1,000 private drives](journal-alloc-sentqueue-mixed.csv)
verified 1,296,000 operations, 12,000 reopens and 72,000 cross-drive
denials. The release servers measured 36,240 and 40,854 operations/s,
with p99 of 70.52 and 69.06 ms. The ratio of those two medians
overstates the typical change. Within pairs, the median difference
was +2.53% for throughput (five wins), −13.05% for p99 (four lower)
and +4.35% for sampled peak RSS (five higher). The median sampled
peaks were 334.44 and 351.27 MiB. This run gave no evidence of a
reduction in server RSS.

## Calibrating the one-file writer test

To estimate repeatability, we ran the [same binary from two
paths](journal-alloc-writers-control.csv). Both copies and the
original executable have SHA-256
`2e7e1a4fd842ab2d09d268ac8ace9f3f19b938f7781a6fc29d75240e1342cf7c`.
The client alternated which label ran first, reused the upload
payloads within each pair and gave each process a fresh journal.
Across all 136 runs we verified 204,800 PUTs, 50,414 concurrent
GETs and 2,864 files after reopening.

On one path with four concurrent readers, 32 writers, 128 KiB
PUTs, 64 KiB chunks and no cache, the first label won all six
pairs on both throughput and p99. The copies measured 2,920 and
2,789 PUTs/s, with p99 of 14.405 and 22.970 ms. The median paired
p99 difference was 58%. This gap occurred with identical code.

We also [reversed the labels](journal-alloc-writers-briefbackhandoff.csv)
in the [worker handoff comparison](README.md#recovering-a-write-queue-when-a-worker-never-starts).
The build with the fix won all six of the new one-path, 64 KiB
pairs. Across the three sessions, always using the old server as
the denominator, there were 18 pairs for that case. The median
paired changes were +0.38% for PUT throughput and +4.13% for PUT
p99. Ten pairs had higher throughput with the fix and eight had
lower p99. The change of sign between sessions rules out a
confident diagnosis from those short runs alone.

### Longer runs on one file

We ran 12 pairs of 1,024 PUTs and eight pairs of 4,096 PUTs per
comparison. Each server handled 32 writers and four readers on one
path, with 128 KiB PUTs, 64 KiB chunks, 64 KiB reuse and no block
cache. The two labels alternated which process started first. The
client checked all 360,448 PUTs, 628,229 concurrent reads and 160
files after restart. Each percentage is the median change within a
pair, using the first label as the denominator regardless of run
order. The number in parentheses counts wins out of the pairs.

| First and second labels | PUTs per run | PUT/s change (higher) | PUT p99 change (lower) | GET p99 change (lower) |
| --- | ---: | ---: | ---: | ---: |
| [Same path to one executable](journal-alloc-writers-samebinary.csv) | 1,024 | +4.74% (10) | −22.10% (11) | −18.47% (9) |
| Same path | 4,096 | +0.11% (4) | −3.76% (5) | −1.63% (4) |
| [Copy and original](journal-alloc-writers-reversecontrol.csv) | 1,024 | −5.79% (5) | +18.10% (4) | +24.13% (3) |
| Copy and original | 4,096 | −1.74% (4) | −14.36% (5) | +5.25% (3) |
| [Before and after the handoff fix](journal-alloc-writers-lengthhandoff.csv) | 1,024 | −3.64% (3) | +14.31% (3) | +4.55% (4) |
| Before and after | 4,096 | −3.16% (2) | +17.15% (1) | +6.58% (2) |
| [After the fix and the queue candidate](journal-alloc-writers-lengthsent.csv) | 1,024 | +3.07% (7) | −28.88% (7) | −4.43% (6) |
| After the fix and queue candidate | 4,096 | +2.02% (6) | −9.29% (5) | −5.58% (7) |

Running the very same executable twice still gave a 22% apparent
p99 improvement with the shorter test. Even with 4,096 PUTs, the
identical copies had a 14% p99 difference. With the handoff fix, seven of eight longer pairs had
higher p99. The earlier [admission counters](README.md#recovering-a-write-queue-when-a-worker-never-starts)
show why that difference alone does not implicate the handoff.
None of the one-file probes entered it. The longer queue trials
look better, but changes of that size also occurred in the controls.

## What stays allocated after the clients leave

The same instrumented server ran four 36-cycle trials with 1,000
private drives and the 12-entry, 768 KiB block cache on each
drive. Four more trials used the same server with the cache off.
These series ran consecutively. The allocation comparison holds
the binary and data mix fixed. Use the separate uninstrumented
runs for throughput.

Each trial included 108,000 timed requests. We disconnected all
clients, sampled at exit and after 0.1, 1 and 5 seconds, then ran
the file and isolation checks four times on new connections. Each
pass checked all 1,000 drives without restarting the server.
After the last pass we sampled at 0.1, 1, 5 and 15 seconds, then
restarted the server and verified every drive again.

The eight trials checked 864,000 timed operations, 8,000 reopens
after restart, 32,000 extra reconnects and 144,000 expected denials
across all phases. Every sample after the first disconnect had
3,011 open descriptors. This covers four reconnects per drive.
It cannot exclude slower growth over a longer deployment.

### Median server memory in MiB

| Phase | Cache | Live Rust | Native in use | Native reserved | RSS |
| --- | --- | ---: | ---: | ---: | ---: |
| Ready, before load | On | 30.85 | 32.10 | 72 | 52.95 |
| Ready, before load | Off | 27.56 | 28.81 | 68 | 49.53 |
| Clients left | On | 198.70 | 201.49 | 338 | 307.11 |
| Clients left | Off | 40.25 | 42.24 | 176 | 162.38 |
| Idle for 5 s | On | 198.70 | 201.49 | 338 | 285.33 |
| Idle for 5 s | Off | 40.25 | 42.24 | 176 | 149.70 |
| 100 ms after four reconnects | On | 212.76 | 215.56 | 360 | 308.18 |
| 100 ms after four reconnects | Off | 40.25 | 42.25 | 176 | 149.78 |
| 15 s after four reconnects | On | 212.76 | 215.56 | 360 | 153.60 |
| 15 s after four reconnects | Off | 40.25 | 42.25 | 176 | 149.77 |

The median live difference was 172.51 MiB at the last sample.
Allocations of exactly 4,096, 16,384 and 65,536 bytes accounted for
32.81, 53.13 and 75.00 MiB respectively with the cache on. The
same sizes together accounted for less than 0.01 MiB with it off.
Between the two idle points, the 16 KiB class grew by 14.06 MiB,
enough to explain the increase in live bytes. A size class can
include multiple types of allocation.

The cached server still owned 212.76 MiB even though median RSS
fell by 154.58 MiB between the last two cached rows. The resident
portion can change while the same allocations remain live. The
native measurement uses the process allocator and resident size
as in the peak study. File descriptors and threads are separate
samples. The instrumentation itself contributes to the totals.

### Input files

* With cache, [runs](journal-alloc-idles-mixed.csv), [allocator calls](journal-alloc-idles-mixed-counts.csv), [live bytes](journal-alloc-idles-mixed-live.csv),
  [sizes](journal-alloc-idles-mixed-sizes.csv), [peaks](journal-alloc-idles-mixed-peaks.csv), [ranges](journal-alloc-idles-mixed-ranges.csv),
  [native samples](journal-alloc-idles-mixed-allocator.csv), [native summary](journal-alloc-idles-mixed-allocator-summary.csv),
  [idle phases](journal-alloc-idles-mixed-phases.csv), [idle summary](journal-alloc-idles-mixed-idle.csv), [idle sizes](journal-alloc-idles-mixed-idle-sizes.csv).
* Without cache, [runs](journal-alloc-idleoff-mixed.csv), [allocator calls](journal-alloc-idleoff-mixed-counts.csv), [live bytes](journal-alloc-idleoff-mixed-live.csv),
  [sizes](journal-alloc-idleoff-mixed-sizes.csv), [peaks](journal-alloc-idleoff-mixed-peaks.csv), [ranges](journal-alloc-idleoff-mixed-ranges.csv),
  [native samples](journal-alloc-idleoff-mixed-allocator.csv), [native summary](journal-alloc-idleoff-mixed-allocator-summary.csv),
  [idle phases](journal-alloc-idleoff-mixed-phases.csv), [idle summary](journal-alloc-idleoff-mixed-idle.csv), [idle sizes](journal-alloc-idleoff-mixed-idle-sizes.csv).

## Releasing blocks on idle drives

Set `http.block_cache_idle_seconds` to a positive integer to try
this policy. The default keeps idle blocks until normal eviction
or shutdown. One timer samples all the open drives. A busy index
can defer a check. The first observation starts the interval.
Only a whole interval with no observed lookup or insertion makes a
drive eligible to drop its cached blocks. A read racing eviction
can finish on its existing reference. A later read may have to go
back to storage. See the [listener configuration](../../../apps/mount-rs-cli/README.md)
for the sampling interval.

In four pairs of trials, the same instrumented executable ran the
1,000-drive mix above, alternating which setting went first. Each
drive had a RAM block cache of 12 entries and 768 KiB. Only the
two-second idle setting varied. These trials verified 864,000
timed operations, 8,000 reopens after restart, 32,000 further
reconnects and 144,000 expected denials. There were 3,011 server
descriptors at every sample after the first disconnect.

### Server memory with expiry

All figures are medians in MiB. The final samples followed
four reconnects per drive. The sample 100 ms after those reconnects
lets the last connection handlers finish.

| Phase | Expiry | Live Rust | Native in use | Native reserved | RSS |
| --- | --- | ---: | ---: | ---: | ---: |
| Ready | Off | 30.87 | 32.12 | 72 | 52.85 |
| Ready | 2 s | 30.87 | 32.12 | 70 | 52.95 |
| Clients left | Off | 198.82 | 201.61 | 352 | 330.92 |
| Clients left | 2 s | 198.82 | 201.62 | 340 | 326.98 |
| Idle for 5 s | Off | 198.82 | 201.61 | 352 | 315.19 |
| Idle for 5 s | 2 s | 45.21 | 47.21 | 340 | 327.02 |
| 100 ms after reconnects | Off | 212.88 | 215.68 | 372 | 334.52 |
| 100 ms after reconnects | 2 s | 185.99 | 188.45 | 400 | 389.05 |
| 15 s after reconnects | Off | 212.88 | 215.68 | 372 | 299.49 |
| 15 s after reconnects | 2 s | 59.27 | 61.27 | 400 | 323.59 |

Expiry saved 153.61 MiB of live allocations at both idle points.
At the last sample that was a 72.2% reduction. Every pair reached
59.13–59.35 MiB with expiry and 212.76–212.98 MiB without it.
Native bytes in use also fell. The allocator reserved more space
after the cold rereads, and median resident memory finished
24.10 MiB higher with expiry. This setting makes memory available
for reuse inside the process. It gives no guarantee that RSS falls.

The first reconnect and verification pass across all 1,000 drives
took a median 227.9 ms with expiry off and 226.2 ms with it on.
The fourth took 194.8 and 192.7 ms respectively. These include
connection and verification work with local storage. They give
little information about a cold read on a high-latency provider.

Expiry comparison, [runs](journal-alloc-sweepcheck-mixed.csv), [allocator calls](journal-alloc-sweepcheck-mixed-counts.csv), [live bytes](journal-alloc-sweepcheck-mixed-live.csv),
[sizes](journal-alloc-sweepcheck-mixed-sizes.csv), [peaks](journal-alloc-sweepcheck-mixed-peaks.csv), [ranges](journal-alloc-sweepcheck-mixed-ranges.csv),
[native samples](journal-alloc-sweepcheck-mixed-allocator.csv), [native summary](journal-alloc-sweepcheck-mixed-allocator-summary.csv),
[idle phases](journal-alloc-sweepcheck-mixed-phases.csv), [idle summary](journal-alloc-sweepcheck-mixed-idle.csv), [idle sizes](journal-alloc-sweepcheck-mixed-idle-sizes.csv).

### Throughput with the idle policy

The release comparisons use the ordinary server without allocator
instrumentation. The control is the server code at `0b73437b`.
The candidate adds only the idle-cache change. Both use the same
load client, 1,000 isolated private journal drives, paired checkpoints,
64 KiB chunk and reuse settings, 12 cache entries and 768 KiB per
drive. There are ten runtime workers and at most 32 concurrent
drive setups. Neither server uses the Redis failover path in these
tests. All rows count successful HTTP operations per second.

The two short series alternated order within pairs. Each run had
36 cycles per client and 108,000 timed operations. The changes in
the last two columns are medians of the ratios within pairs.

| Comparison | Pairs | Control ops/s | New ops/s | Control p99 ms | New p99 ms | Paired rate | Paired p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| [2 s expiry](journal-alloc-sweepgain-mixed.csv) | 6 | 35,667 | 34,960 | 85.70 | 89.09 | −1.09% | +3.60% |
| [Default off](journal-alloc-sweepcost-mixed.csv) | 4 | 39,775 | 39,507 | 65.82 | 70.79 | −6.44% | +15.00% |

Every client completed work in the two-second active window. Both
series include slow controls. In round four of the first series,
the control reached 16,258 ops/s with p99 of 359.76 ms. In the second
series the control reached 25,654 ops/s in round two. These short
trials make it difficult to attribute a rate change to the setting.

### Sustained runs in all six orders

We repeated the comparison with 216 cycles per drive, 648,000
requests per run and a common 12-second activity window. Each
round ran all three configurations on fresh drives. Every order
occurred once, putting each configuration first twice and last
twice. The two new configurations used one release binary with
identical SHA-256. The [18 runs](journal-alloc-sweepdeep-long.csv)
are in execution order. We retained every result.

| Setting | Median ops/s | Range of ops/s | Active ops/s | p99 ms | Sampled peak RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Before expiry support | 30,841 | 25,877–44,101 | 31,693 | 248.52 | 427.93 |
| New default | 33,032 | 24,777–43,510 | 32,855 | 190.43 | 396.12 |
| 2 s expiry | 31,585 | 25,064–44,240 | 33,134 | 187.84 | 388.42 |

All 1,000 clients completed work during the common window in all
18 runs. Reopen and isolation checks passed. Together with the two
short series this covers 13,824,000 timed requests, 38,000 reopens
and 228,000 expected denials. These comparisons isolate the cache
policy on the journal. The original SQLite server is a separate
control in the [storage comparison](README.md).

The paired median for the new default versus the earlier build
was +0.68% throughput and −0.24% p99. The rate was higher in
three pairs and lower in three. With the same executable, enabling
two-second expiry changed throughput by −17.67% to +29.78% across
rounds, with a median of +2.63%. Paired p99 changed by a median
of −6.68%. Comparing expiry directly with the earlier build gave a
median rate change of −4.32%. The median of paired ratios can
differ in sign from the ratio of two medians.

Run-to-run variation on this shared development host was large.
The sustained trial did not reproduce a consistent default slowdown
or establish a speedup. Choose expiry based on idle memory demand
and the cost of a cold read. Keep the default for drives that
benefit from holding blocks across gaps in activity.

## Checking ownership preferences without sorting

Fail-back is opt-in. A drive owner used to collect, sort and
deduplicate all the candidates ranked ahead of it at each poll.
It needs only the name of the first one. A single pass over the
candidate names now identifies the winner with the same weight and
tie break. The owner remembers one name while another node leads.
The same node has to lead through the whole preference interval.
A different winner starts a new interval.

The [eight paired trials](journal-alloc-ranking.csv) isolate
`FailoverMachine::owner` in release builds with the same allocation
counter. The control uses the code in `186fd2f6`. Each trial set up
1,000 independent machines with an eight-byte node ID apiece.
Each machine owned a different volume, ranked last among the
candidates for that volume, and saw a stable membership list.
The lease was held. The first pass and 64 subsequent passes were
counted separately. Each pass advanced the supplied clock by one
second, well below the configured 3,600-second preference interval.
The counter wraps the Rust system allocator, counts each allocation
or resize and charges the full requested size. The time includes
the counter. Setup, Redis calls, storage and HTTP were outside the
measurement. The 16 runs cover 3,120,000 decisions.

### Per decision

| Candidates | Phase | Calls before | Calls after | Bytes before | Bytes after | Median ns before | Median ns after |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | First | 1 | 1 | 64 | 8 | 73.1 | 78.9 |
| 2 | Repeat | 1 | 0 | 64 | 0 | 67.9 | 65.6 |
| 8 | First | 2 | 1 | 192 | 8 | 266.8 | 174.7 |
| 8 | Repeat | 2 | 0 | 192 | 0 | 259.8 | 168.2 |
| 64 | First | 5 | 1 | 1,984 | 8 | 1,700.7 | 1,107.8 |
| 64 | Repeat | 5 | 0 | 1,984 | 0 | 1,702.6 | 1,085.4 |

For eight candidates each 64-pass repeat phase previously made
128,000 allocation requests for 12,288,000 bytes. All eight repeat
phases finished with no allocations after the change. Two-candidate
first observations took slightly longer. A preferred owner with
nobody ahead of it already avoided the temporary list allocation.
Other cluster work, including retrieving the candidate list, still
allocates.

## Finding retained memory after cold reads

The server starting at `73ef6a95` can evict idle blocks. A drive
still holds a table for coalescing simultaneous reads of the same
block. With a 12-entry cache, the first miss allocates 32 slots.
On this machine each slot took 512 bytes, including a 384-byte
`TurnGate`. Most of the gate's space was for the separately padded
head and tail of its waiter queue.

We tested two ways to save that space. The first allocated each
slot's gate on demand. The second kept a small gate in place and
allocated its queue only when someone had to wait. The latter probe
used `OnceLock` and two atomic swaps to publish the first queue.
It also affected gates outside the block cache.

All six server orders ran with the two-second expiry policy and
the same client against instrumented servers. The 18 trials verified 1,944,000
timed requests, 72,000 extra reconnects, 18,000 reopens after
restart and 324,000 expected denials. Every sample after the
first disconnect had 3,011 open descriptors.

| Per drive or median across 1,000 drives | Original | Gate per used slot | Queue on contention |
| --- | ---: | ---: | ---: |
| Bytes for a 32-slot table, excluding separate allocations | 16,384 | 1,024 | 1,280 |
| Live MiB at startup | 30.87 | 30.87 | 25.15 |
| Live MiB after 5 s idle | 45.26 | 44.93 | 37.57 |
| Live MiB 15 s after four reconnects | 59.32 | 48.18 | 38.67 |
| Native in-use MiB at that point | 61.32 | 51.33 | 40.29 |
| Resident MiB at that point | 370.26 | 369.08 | 370.23 |
| First batch of 1,000 reconnects, ms | 214.3 | 218.0 | 224.6 |
| Fourth batch, ms | 186.3 | 185.3 | 186.5 |

With the original layout, live 16,384-byte allocations went
from 1.56 MiB after the initial idle period to 15.63 MiB after
the reconnects. Cold reads populated tables on the remaining
drives. The smaller gate saved 20.65 MiB of live allocations
after reconnects, with almost no difference in final RSS.
The first reconnect batch took 10.3 ms longer in that probe.

Source data, [runs](journal-alloc-gatedram-mixed.csv), [allocator calls](journal-alloc-gatedram-mixed-counts.csv), [live bytes](journal-alloc-gatedram-mixed-live.csv),
[sizes](journal-alloc-gatedram-mixed-sizes.csv), [peaks](journal-alloc-gatedram-mixed-peaks.csv), [ranges](journal-alloc-gatedram-mixed-ranges.csv),
[native samples](journal-alloc-gatedram-mixed-allocator.csv), [native summary](journal-alloc-gatedram-mixed-allocator-summary.csv),
[idle phases](journal-alloc-gatedram-mixed-phases.csv), [idle summary](journal-alloc-gatedram-mixed-idle.csv), [idle sizes](journal-alloc-gatedram-mixed-idle-sizes.csv).

### Measuring handoff and cancellation separately

The [gate measurements](journal-alloc-gate-handoffs.csv) run
the same standalone Rust probe against `73ef6a95` and six
isolated changes. Each comparison alternates order in eight
pairs, four in each order. Each invocation constructs 1,000
gates. A single thread polls each waiter until pending, releases
the holder, and checks that each waiter can take its turn. The
32-waiter cancellation case drops every other waiter just after
it receives ownership. The counter charges allocations and
resizes at full requested size and checks that the live balance
returns to zero on drop.

The first two variants initialize with `OnceLock`. One uses an
atomic swap on release, the other publishes a separate ready
flag. The third publishes the queue with one compare-and-swap.
A fourth keeps the original queue and avoids cloning the waiter's
reference on each poll. The last two combine atomic publication
and borrowing, first for `TurnGate` alone, then also for the shared
waiters of `DrainGate`. The table below uses the last comparison.
It measures `TurnGate` directly. The corresponding `DrainGate`
layout went from 896 to 256 bytes.

| Phase | Units per trial | Original ns per unit | Candidate ns per unit |
| --- | ---: | ---: | ---: |
| Initialize in one vector | 1,000 | 36.35 | 1.90 |
| Try and release before first wait | 1,024,000 | 7.15 | 3.57 |
| First wait | 1,000 | 204.90 | 227.08 |
| Repeated one-waiter handoff | 64,000 | 146.97 | 126.74 |
| 32 queued, per waiter | 32,000 | 118.92 | 110.93 |
| 32 queued with cancellations, per waiter | 32,000 | 119.29 | 112.76 |
| Try and release after queue drained | 1,024,000 | 7.11 | 7.69 |
| Drop | 1,000 | 21.79 | 27.21 |

The vector shrank from 384,000 to 16,000 bytes. The first
wait per gate cost three allocations for 808 bytes, up from
two for 552 bytes. Subsequent waits and the cancellation case
made the same number of allocation calls for the same number
of bytes. Both uncontended phases allocated nothing.

A separate threaded check ran 32 workers through a `TurnLock`,
checking all 32,768 increments each time. The threaded times
include startup and scheduler variation. The table measures
the single-threaded cases and includes allocator bookkeeping.
Use the full HTTP measurements to assess request performance.

### Memory across 1,000 open files

The [footprint measurements](journal-alloc-gatemount.csv) compare
six release builds at 1, 32 and 1,000 drives. Each used the
in-memory metadata and block stores, one runtime thread, 64 KiB
chunks, the 12-entry cache and `noatime`. One 4 KiB file on each
drive was written, read from cache and read again after clearing
the cache. Every read was checked. We then held one file open on
each drive, read it, closed all the handles and shut down the
filesystems. The table shows live MiB at each step and allocation
calls, including resizes, during two of the steps.

| Build | Mounted | Cache hit | Cache miss | Handles open | Handles closed | Mount calls | Miss calls |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Control at `73ef6a95` | 26.92 | 39.54 | 55.17 | 64.10 | 62.98 | 62,011 | 17,000 |
| Gate per used slot | 26.92 | 39.54 | 40.89 | 49.82 | 48.70 | 62,011 | 18,000 |
| Turn gate | 23.90 | 36.52 | 37.50 | 46.06 | 45.31 | 62,011 | 17,000 |
| Both gates | 23.66 | 36.28 | 37.25 | 45.57 | 45.07 | 62,011 | 17,000 |
| Omit unused access-time table | 19.11 | 31.73 | 47.35 | 56.29 | 55.17 | 61,011 | 17,000 |
| Both gates and omit unused table | 15.84 | 28.46 | 29.44 | 37.76 | 37.25 | 61,011 | 17,000 |

Omitting the 1,024 access-time slots on each `noatime` drive
saved exactly 8,192,000 bytes in both comparisons. Strict mounts
still allocate their slots. With both changes, live bytes fell
41.15% on mount, 46.63% after the cache miss and 41.09% with one
open handle per drive. All six builds were 8,320 bytes above the
starting level 100 ms after shutdown. These are live allocations
above the initial snapshot, excluding the HTTP server and storage
provider processes.

Reproduce the footprint for the current checkout with

```sh
./scripts/cargo-shared run --locked --release -p mount-rs-core \
  --example dispatch_baseline -- --drive-footprint 1000
```

In 128 repetitions of the combined release tests, the first
`TurnGate` waiter raced release on 65,536 new gates and the first
shared reader raced the end of a transition on another 65,536.
Each pending future had to receive a wakeup and finish on its
next poll. The tests also forced eight threads to publish a queue
at once and checked that all eight waiters were freed on drop.

### Comparing the two releases with 32 writers

The release builds used the Rust sources and Cargo manifests
from `73ef6a95` (`swapnew`) and `b02a4b06` (`allcut`). We checked
all 556 pinned files against those commits and the binary digests
against the run records. Both builds used local journals. These
tests measure 32 writers on **one** drive. The comparison to
the original server uses 1,000 drives and a different workload.

The [uncached runs](journal-alloc-writers-allcut.csv) and
[cached runs](journal-alloc-writers-cacheallcut.csv) varied
the number of files, storage chunk size and reuse threshold.
These rows use 128 KiB PUTs and a 64 KiB reuse threshold.
In the one-file cases four readers checked overlapping writes.
Each pair ran in alternating order with fresh drives.

| Cache KiB | Files | Chunk KiB | Pairs | PUT/s before → after | PUT p99 ms before → after | Paired PUT/s | Paired p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 32 | 16 | 8 | 5,732 → 5,799 | 9.78 → 9.75 | +0.23% | −0.32% |
| 0 | 32 | 64 | 8 | 8,310 → 8,152 | 9.06 → 9.67 | −1.18% | +6.33% |
| 0 | 1 | 16 | 6 | 2,175 → 2,266 | 17.01 → 15.01 | +3.07% | −10.87% |
| 0 | 1 | 64 | 6 | 3,162 → 3,186 | 11.21 → 11.13 | +0.62% | −1.40% |
| 768 | 32 | 16 | 8 | 5,536 → 5,664 | 10.51 → 9.27 | +3.42% | −10.33% |
| 768 | 32 | 64 | 8 | 8,701 → 8,665 | 6.19 → 5.86 | +0.54% | −2.51% |
| 768 | 1 | 16 | 8 | 2,430 → 2,400 | 14.69 → 15.12 | −1.05% | +2.93% |
| 768 | 1 | 64 | 8 | 3,527 → 3,499 | 10.17 → 10.58 | −1.02% | +4.03% |

We [repeated the one-file test](journal-alloc-writers-lengthboth.csv)
without the cache. Over 12 pairs of 1,024 PUTs at 64 KiB per
chunk, paired throughput rose 0.44% and p99 rose 0.77%.
Over eight pairs of 4,096 PUTs it rose 4.05% and p99 fell
10.24%. Median PUT/s went from 3,020 to 3,142 over the longer
runs. Median writer p99 went from 13.50 to 12.13 ms, and
reader p99 from 1.58 to 1.51 ms.

A separate build (`proofcut`) kept eager queues for shared
readers while using lazy queues for exclusive turns and omitting
unused access-time slots. Switching from this build to `allcut`
isolates the remaining queue change. In the [longer uncached
runs](journal-alloc-writers-lengthreader.csv), median throughput
went from 3,178 to 3,179 PUT/s. Only two of eight pairs were
faster. Paired p99 rose 1.73%. With the [cache enabled](journal-alloc-writers-cachereader.csv)
and four overlapping readers, throughput rose in six of eight
pairs with 64 KiB chunks and three of eight with 16 KiB chunks.
The five datasets together cover 416 runs, 655,360 PUTs,
465,316 verified GETs and 5,872 file checks after reopen.
The consistent benefit was less memory per drive. Write
latency depended on cache settings, file sharing and run length.

### Release results with 1,000 independent clients

The [36-cycle runs](journal-alloc-queuesize-mixed.csv) and
[216-cycle runs](journal-alloc-queuesize-long.csv) used all six
orders of the two release builds and `atimecut`. That third build
omitted the unused access-time table and kept the previous
wait queues. Cache expiry was off. Each row gives the median
of six runs. The active column covers the first two or twelve
seconds respectively, with every client still working.

| Cycles | Build | Ops/s | Active ops/s | p99 ms | PUT p99 ms | GET p99 ms | DELETE p99 ms | Peak RSS MiB |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 36 | Previous | 30,744 | 26,946 | 217.66 | 254.40 | 16.74 | 97.19 | 364.65 |
| 36 | Table change | 19,593 | 30,673 | 389.32 | 436.69 | 14.31 | 295.51 | 364.98 |
| 36 | Both changes | 32,218 | 33,532 | 91.90 | 102.25 | 17.75 | 93.74 | 329.60 |
| 216 | Previous | 30,934 | 32,728 | 220.93 | 318.40 | 20.95 | 192.65 | 402.34 |
| 216 | Table change | 34,571 | 38,560 | 165.80 | 309.37 | 19.32 | 175.18 | 416.42 |
| 216 | Both changes | 28,194 | 34,153 | 282.80 | 358.00 | 19.21 | 229.48 | 361.90 |

Relative to `73ef6a95`, the median paired change in throughput
with both changes was +3.72% over 36 cycles and −7.23% over
216 cycles. Individual long pairs ranged from −40.0% to +63.9%.
The corresponding changes in p99 were −28.88% and +10.66%.
Median paired peak RSS fell 5.81% and 12.93% respectively,
with lower peaks in four of six pairs in each test. Peak RSS
includes retained allocator space and other process memory.

The [client and resource checks](journal-alloc-queuesize-clients.csv)
covered 13,608,000 timed operations, 36,000 reopens and 216,000
cross-drive denials. With both changes even the least active
client made 28 completions in the two-second interval and 168
in the twelve-second interval. The first client finished after
2.705 and 14.397 seconds at the earliest. The server reached
4,010 descriptors and 35 threads in the samples. The client
ran in a separate process on the same machine.

### Idle memory after the queue change

We repeated the disconnect and reconnect test with the same
three builds and the two-second block cache expiry policy. The
server allocation counters were on for these measurements. There
were six runs per build, one of each order. We checked 1,944,000
timed operations, 72,000 extra reconnects, 18,000 drives after
restart and 324,000 expected denials across all phases. Each
sample after the first disconnect showed 3,011 descriptors.

| Median across six runs | Previous | Table change | Both changes |
| --- | ---: | ---: | ---: |
| Rust allocations per request | 80.20 | 80.22 | 80.25 |
| Bytes requested per request | 60,612 | 60,618 | 60,070 |
| Peak sampled live MiB during traffic | 299.69 | 290.95 | 282.41 |
| Live MiB before connecting | 30.87 | 23.06 | 16.68 |
| Live MiB immediately after disconnect | 198.75 | 191.00 | 182.61 |
| Live MiB after 5 s idle | 45.14 | 37.39 | 29.00 |
| Live MiB 15 s after four reconnects | 59.21 | 51.45 | 29.88 |
| Native in-use MiB at that point | 61.20 | 53.45 | 31.81 |
| Resident MiB at that point | 428.25 | 414.88 | 391.56 |
| First batch of 1,000 reconnects, ms | 209.7 | 214.5 | 207.7 |
| Fourth batch, ms | 194.9 | 187.7 | 183.8 |

The main saving was in the memory still held between requests.
Live Rust allocations after the final rest ranged from 59.11 to
59.36 MiB for the previous build and from 29.44 to 29.91 MiB
for the new one. The median fell 49.5%. The former had 15.625
MiB of live 16,384-byte allocations after reconnects, consistent
with one 32-slot table per drive. The new build had none in that
size class. RSS fell 8.6% by the same comparison and remained
well above the amount the server had in use.

The inputs include [runs](journal-alloc-gatepubcut-mixed.csv), [allocator calls](journal-alloc-gatepubcut-mixed-counts.csv), [live bytes](journal-alloc-gatepubcut-mixed-live.csv),
[sizes](journal-alloc-gatepubcut-mixed-sizes.csv), [peaks](journal-alloc-gatepubcut-mixed-peaks.csv), [ranges](journal-alloc-gatepubcut-mixed-ranges.csv),
[native samples](journal-alloc-gatepubcut-mixed-allocator.csv), [native summary](journal-alloc-gatepubcut-mixed-allocator-summary.csv),
[idle phases](journal-alloc-gatepubcut-mixed-phases.csv), [idle summary](journal-alloc-gatepubcut-mixed-idle.csv), [idle sizes](journal-alloc-gatepubcut-mixed-idle-sizes.csv).

### Server allocations with one and 32 writers

The [allocation counters during PUTs](journal-alloc-writer-meter-allcut.csv)
covered 106,496 verified writes in 80 runs and 1,320 files
verified again after restart. Both builds used the cache. No
reader ran alongside the writers in this test. The counters
include work the server did on behalf of all the writers. The
table reports medians across trials, with 64 KiB chunks.

| Writers | Files | PUT KiB | Calls per PUT before → after | Bytes per PUT before → after | Peak live MiB before → after |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 128 | 166.12 → 165.99 | 623,438 → 632,261 | 1.45 → 1.47 |
| 32 | 32 | 128 | 143.62 → 143.51 | 701,548 → 699,856 | 17.66 → 17.03 |
| 32 | 1 | 128 | 163.80 → 163.87 | 681,119 → 680,105 | 14.38 → 14.05 |
| 32 | 32 | 4 | 122.52 → 122.39 | 48,205 → 47,624 | 1.48 → 1.52 |

The single writer requested more bytes per 128 KiB PUT in all
four pairs, while the call count barely moved. Changing the
queue layout leaves most of the allocation traffic in the
HTTP, block and metadata paths.

### Rechecking small writes with 32 separate files

With the cache disabled, the first six pairs in the
[uncached comparison](journal-alloc-writers-allcut.csv)
put the new build behind in every trial with 4 KiB payloads.
Median throughput fell from 10,396 to 9,785 PUT/s. PUT p99 rose
from 6.93 to 7.65 ms. With the cache on, the corresponding
medians went from 9,964 to 10,258 PUT/s and from 7.44 to 7.26 ms.

We repeated the uncached case with alternating run order in a
[forward comparison](journal-alloc-writers-minornew.csv) and a
[reverse comparison](journal-alloc-writers-minorreverse.csv). The [previous executable](journal-alloc-writers-minorcontrol.csv)
and [current executable](journal-alloc-writers-minorsame.csv)
also ran against themselves, using the same path for both labels.
The 192 additional runs verified 983,040 writes and 6,144 files
after restart. No outliers were removed.

| Writes per run | Pairs | Faster after | Paired PUT/s change | Paired p99 change | Typical absolute PUT/s gap for identical builds |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 2,048 | 24 | 7 | −0.81% | +2.05% | 0.80% previous, 3.18% current |
| 8,192 | 24 | 8 | −1.25% | +1.01% | 1.61% previous, 3.68% current |

Each control used 12 pairs. The last column is the median of
the absolute changes within each control. The repeat suggests
a smaller penalty than the first six pairs. Its size is hard to
separate from trial variation. The previous build reached 603 ms
p99 in one longer run. The new build fell to 3,456 PUT/s in
another while p99 stayed at 7.37 ms. A stall affecting less than
1% of requests can lengthen a run without moving p99 much.

### Repeating the long run with identical executables

We ran the [216-cycle HTTP comparison](journal-alloc-calibrated-long.csv)
in eight rounds of four. Each used two copies of `73ef6a95`
(A, `swapnew`) and two of `b02a4b06` (B, `allcut`). The
`repeat` labels used byte-identical server binaries, checked by
SHA-256. The load generator was identical throughout. Odd rounds
ran ABBA and even rounds BAAB, with a fresh storage directory for
each run. Both builds used local journals with the same sync,
page reuse and cache settings as the earlier release comparison.
Allocation counters were off.

The two build columns show medians over 16 runs each. Within
each round we divided the mean for B by the mean for A. The
next two columns show the median percentage change and how often
the new build had higher throughput or lower latency or memory
use. For the last column we divided the repeat by the other run
of the same build in each round and took the median absolute
percentage difference.

| Measure | Previous | Both changes | Paired change | Improved | Same build gap, A / B |
| --- | ---: | ---: | ---: | ---: | ---: |
| Mixed operations/s | 30,718 | 32,928 | −1.21% | 4/8 | 19.06% / 17.01% |
| First 12 s, operations/s | 25,891 | 28,761 | −1.76% | 4/8 | 20.66% / 33.26% |
| p99, ms | 212.80 | 262.14 | +17.54% | 3/8 | 48.09% / 24.56% |
| PUT p99, ms | 388.51 | 380.15 | +21.77% | 3/8 | 23.74% / 19.30% |
| GET p99, ms | 11.75 | 11.79 | −6.05% | 6/8 | 41.30% / 24.66% |
| DELETE p99, ms | 193.91 | 217.27 | +8.24% | 4/8 | 27.84% / 18.78% |
| Peak resident MiB | 412.82 | 426.55 | −0.87% | 4/8 | 7.81% / 21.12% |

The complete runs ranged from 20,780 to 48,286 operations/s
on the previous build and from 19,087 to 48,417 on the new one.
Dividing total operations by total measured seconds across
all 16 runs per build gave 30,614 and 29,807 operations/s.

The [per-client checks](journal-alloc-calibrated-clients.csv)
covered 20,736,000 requests, 32,000 reopens and 192,000
expected cross-drive denials. All 1,000 clients were still
active after 12 seconds. The least active client completed
at least 171 requests in this interval on A and 175 on B.

The new build won four of eight rounds on throughput. The
paired changes ranged from −32.30% to +32.28%. The sign of
the difference even depends on whether we compare the pooled
medians or all requests divided by total time. The gap between
identical executables was often larger than the observed
difference. These trials give no clear evidence of a throughput
gain. Overall p99 rose in five rounds, including one where it
rose almost sixfold. Peak RSS during traffic also varied widely.
The repeatable reduction was in live allocations after the
clients disconnected, measured separately above.

Both versions already contain the journal optimizations. For
the comparison with the original SQLite server defaults, see
[the earlier baseline runs](README.md#rechecking-the-smaller-cache-against-the-original).

## Where the 32 writers wait

We instrumented the previous journal server (`73ef6a95`,
`waitprior`) and the version with smaller idle queues
(`b02a4b06`, `waitcurrent`). Both used the 768 KiB cache,
paired checkpoints and page reuse after 64 KiB. A separate
client process issued one request at a time on each persistent
connection. The timer started after warmup and ended at the last
PUT reply. Each pair alternated which server ran first. These
builds count time and calls, so use the uninstrumented comparisons
for release throughput.

The [HTTP trials](journal-alloc-queue-writers-cut.csv) covered
344,064 PUTs, 190,801 overlapping GETs and 1,064 files verified
on reopen in 84 runs. The [worker timings](journal-alloc-queue-writers-cut-events.csv)
start at dispatch. They exclude waiting for an upload, a path
lock, a permit or a place in a drive's next batch. Service time
includes sync. Metadata sync counts include both the temporary
file and directory syncs on a checkpoint. The metadata write
counter covers ordinary appends and slot updates. Do not treat
the difference as missed writes.

The table shows medians over four runs per row on `waitcurrent`
with 128 KiB payloads. Rows with four readers used six runs
and one shared file. Other rows used one file per writer.
Mean latency uses the sum of all PUT durations divided by
the number of PUTs. Each worker delay is the mean across
dispatched jobs in a run, in microseconds.

| Chunk KiB | Writers | Readers | PUT/s | Mean ms | p99 ms | p99.9 ms | Block wait µs | Metadata wait µs | PUTs per metadata sync |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 | 1 | 0 | 2,454 | 0.407 | 0.485 | 0.613 | 2.6 | 2.7 | 1.00 |
| 16 | 8 | 0 | 4,182 | 1.899 | 4.665 | 8.525 | 7.3 | 5.8 | 2.63 |
| 16 | 32 | 0 | 4,680 | 6.829 | 19.265 | 27.157 | 9.5 | 10.7 | 7.11 |
| 16 | 32 | 4 | 2,270 | 14.041 | 21.190 | 26.573 | 7.6 | 8.7 | 1.00 |
| 64 | 1 | 0 | 2,405 | 0.415 | 0.580 | 0.720 | 3.5 | 3.8 | 1.00 |
| 64 | 8 | 0 | 4,725 | 1.703 | 6.450 | 16.300 | 8.7 | 8.3 | 2.27 |
| 64 | 32 | 0 | 8,153 | 3.863 | 8.125 | 10.286 | 9.7 | 15.1 | 6.30 |
| 64 | 32 | 4 | 3,124 | 10.190 | 15.065 | 17.191 | 8.4 | 7.5 | 1.00 |

With 16 KiB chunks, the move from 8 to 32 writers put about
four times as many requests in flight while increasing throughput
by only 12%. Mean time per block sync rose from 183 to 561 µs.
At 32 writers, moving to 64 KiB chunks reduced the blocks per
PUT from eight to two. Mean time per block sync fell to 328 µs.
The 64 KiB case used about 31.58 of the 32 connections on average,
calculated from summed PUT duration divided by elapsed time.

In the 32-file case with 64 KiB chunks, p99 fell in all four
pairs from a median 12.65 ms on `waitprior` to 8.125 ms on
`waitcurrent`. The shared-file case went the other way, from
14.265 to 15.065 ms. With one file, the HTTP server serializes
publication and the lookup of the resulting ETag under that
path's lock. Reading the tag before the next writer enters keeps
the response tied to the right write. There was one metadata
sync per PUT, even with 32 writers.

Across both builds, including the additional 4 KiB payload tests,
170 PUTs took at least 50 ms in eight runs. Two of those runs
also recorded a sync of at least 50 ms and three recorded a
write of that duration. No block or metadata dispatch wait
reached 10 ms and no PUT reached 100 ms. The worker counters alone cannot
attribute those delays to individual requests.

### Queue delays on 1,000 drives

The same worker clocks measured an independent workload using
one ordinary client per drive. We then added 32 writers to the
first drive. Each one wrote 216 random 128 KiB bodies to its
own path. Both tests used 216 ordinary mixed cycles and a
64 KiB chunk size. Each used four pairs of servers. These
measurements cover two journal releases. The original SQLite
baseline was measured separately.

| Extra writers | Build | Mixed operations/s | Mixed p99 ms | Block wait / service ms | Metadata wait / service ms | Peak RSS MiB |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 0 | Previous | 33,581 | 246.60 | 9.18 / 0.22 | 32.84 / 0.17 | 447.21 |
| 0 | Current | 32,611 | 221.71 | 5.15 / 0.21 | 36.04 / 0.18 | 369.75 |
| 32 | Previous | 26,744 | 338.28 | 11.42 / 0.32 | 42.17 / 0.22 | 494.57 |
| 32 | Current | 25,897 | 343.07 | 12.30 / 0.34 | 45.78 / 0.23 | 438.20 |

Wait and service show medians of the per-job means. Only jobs
that needed a worker enter those averages. A file read served
from memory can finish without a job. The four block workers and
four metadata workers on this Mac have many independent drives
to serve. Each pool can dispatch an additional worker for a batch
under heavy load. In the standard run, the longest block and
metadata syncs across the two builds reached 651 and 644 ms.
The host samples recorded no swap-out in either test.

Without the extra writers, the paired median changes were +2.69%
for throughput and −9.56% for p99. DELETE p99 rose 36.52%
and was worse in three pairs. Peak RSS fell in every pair.
With extra writers, ordinary throughput fell 8.85% within
pairs. In the first two seconds it fell in all four pairs,
by 37.97% at the median. The ordinary run uses a longer
12-second window. Those window rates should only be compared
within the same workload.

The extra writers ran for 3.28 to 10.71 seconds on the previous
server and 4.02 to 5.49 seconds on the current one. Their median
rates were 1,552 and 1,610 PUT/s while active. Their p99s were
175.68 and 165.22 ms. Do not add those rates to the mixed rates
in the table. The ordinary clients finished later.

The [client checks](journal-alloc-cutclock-clients.csv) covered
10,368,000 ordinary requests, 55,296 extra PUTs, 16,000 reopens,
256 extra files verified after restart and 96,000 expected
cross-drive denials. On the current build, even the least
active ordinary client made 242 requests in the first 12 seconds
alone and 25 in the two-second window with extra writers.

| Workload | Runs | Request intervals | Worker events by second | Host samples |
| --- | --- | --- | --- | --- |
| Ordinary | [Runs](journal-alloc-cutclock-long.csv) | [Requests](journal-alloc-cutclock-long-seconds.csv) | [Workers](journal-alloc-cutclock-long-journal.csv) | [Host](journal-alloc-cutclock-long-host.csv) |
| Extra writers | [Runs](journal-alloc-cutclock-busy.csv) | [Requests](journal-alloc-cutclock-busy-seconds.csv) | [Workers](journal-alloc-cutclock-busy-journal.csv) | [Host](journal-alloc-cutclock-busy-host.csv) |

### Repeating the extra-writer test without instrumentation

The [release runs](journal-alloc-hotalias-busy.csv) used the same
builds as the [earlier comparison with identical executables](#repeating-the-long-run-with-identical-executables).
Each of eight rounds ran two copies of the previous release
(A) and two copies of the version with smaller idle queues
(B). We alternated ABBA and BAAB. Both copies have the same
SHA-256 within each build. Columns A and B are medians over
16 runs per build. For the paired change we compare
the two medians within each round, then take the median
percentage change. The last column gives the typical absolute
change between copies of the same build. The first two seconds
include all 1,000 mixed clients and overlap with the extra PUTs.

| Measure | A | B | Paired change | Improved | Same build gap, A / B |
| --- | ---: | ---: | ---: | ---: | ---: |
| Mixed operations/s | 29,623 | 26,729 | −3.84% | 4/8 | 28.07% / 10.94% |
| First 2 s, operations/s | 23,876 | 19,716 | −10.41% | 2/8 | 23.95% / 23.00% |
| p99, ms | 305.53 | 307.88 | +2.26% | 4/8 | 18.65% / 31.25% |
| PUT p99, ms | 379.70 | 407.63 | −8.61% | 4/8 | 16.43% / 28.88% |
| GET p99, ms | 12.86 | 12.63 | −5.78% | 5/8 | 10.26% / 14.20% |
| DELETE p99, ms | 248.48 | 278.60 | +4.35% | 4/8 | 33.66% / 19.09% |
| Extra PUT/s | 1,785 | 1,643 | −12.69% | 2/8 | 17.43% / 6.33% |
| Extra PUT p99, ms | 103.58 | 125.32 | +25.76% | 2/8 | 39.50% / 34.25% |
| Mixed client on the busy drive, s | 12.37 | 14.03 | +3.91% | 3/8 | 16.24% / 9.75% |
| Peak resident MiB | 478.84 | 438.38 | −1.02% | 4/8 | 21.24% / 18.18% |

Across the full set of runs the mixed rates were
27,620 and 26,989 operations/s, dividing total operations
by total time. The 32 extra writers ran for
2.97 to 5.54 seconds on A and
2.64 to 5.06 seconds on B. Their rates by the same
calculation were 1,759 and 1,697 PUT/s over those shorter
intervals. The mixed client on the busy drive issued the same
648 operations as each of the other 999 clients.

[Client and restart checks](journal-alloc-hotalias-clients.csv)
covered 20,736,000 mixed requests, 221,184 extra PUTs,
32,000 reopens, 1,024 extra files and 192,000 expected
cross-drive denials. Every mixed client completed at least
30 operations on A and 28 on B within two seconds.

B won four rounds on total throughput but only two during
the first two seconds. The extra writers also had higher p99
in six rounds. The size of the gaps between identical binaries
makes it hard to isolate a cause. The smaller idle queues saved
memory after disconnect. This test gives no evidence of faster
writes with competing traffic.

## Canceling queued writes and waiting readers

The earlier reader gate added a waker to its queue every time
a blocked future was polled. Canceling a read or a pending turn
could keep the task alive until the owner left. A separate
race affected the metadata queue. The retiring runner gave
up its role before it collected requests to cancel. If the
next runner had already claimed the queue, the old runner
could cancel its request.

We paused a writer and polled 512 blocked readers, one per
gate. Each reader was polled 512 times before the gates reopened.
A counting allocator recorded the requested bytes, including
the new size on a reallocation. A shared test waker counted
outstanding references and wake calls. Each comparison used
12 alternating pairs of release executables. This small test
isolates the gate from storage, HTTP and the executor.

| Work per run | Previous | One registration per future | Reusable slots |
| --- | ---: | ---: | ---: |
| Reader future, bytes | 8 | 16 | 24 |
| First 512 blocked polls, heap bytes | 516,096 | 413,696 | 0 |
| 261,632 subsequent polls, heap bytes | 6,160,384 | 0 | 0 |
| Waker references after those polls | 262,144 | 512 | 512 |
| Wake calls on reopening | 262,144 | 512 | 512 |
| Waker references after 8,192 canceled reads | 8,192 | 0 | 0 |
| Waker references after 8,192 canceled turns | 8,192 | 0 | 0 |
| 4,096 groups of 32 waiting readers, allocations | 4,607 | 135,168 | 512 |
| Same groups, heap bytes | 3,464,464 | 8,355,840 | 380,928 |

The [per-future candidate](journal-alloc-readerpins.csv) used
a weak reference in the queue. It avoided repeated registration
but cost more for a first-time wait. The [slot candidate](journal-alloc-slotsmeter.csv)
keeps one waker in the gate. A second simultaneous reader
allocates room for 31 more wakers. The extra space stays with
that gate. Additional readers use the weak-reference queue.
Canceling a turn still leaves an entry in the queue until the
owner releases it, but the entry no longer holds the task.

There is a CPU cost. In the slot comparison, a group of 32
took a median 52.3 ns per admission before and 72.0 ns after.
One blocked reader took 67.2 and 111.5 ns. Reopening all 512
gates after repeated polls took 5,602 ns per gate before and
29 ns after. The allocator counters are active for these times.
One release with no remaining waiters was shorter than a clock
tick. The table files preserve that zero.

The [parked thread tests](journal-alloc-reader-parking.csv) ran
with 16, 32 and 64 threads, one and 32 counter stripes and
two possible wakers per thread. Each test began with a writer
holding the gate until every participant had blocked. The slot
version completed 2,289,790 reads, 298,732 writes and 32,918
cancellations. All threads finished without a timeout, overlapping
exclusive access or a retained waker after the drain.

The metadata queue test filled half the pending slots and
raced cancellation against a new runner claiming the queue.
The old code failed in 32 of 32 test processes. Limiting just
the ordinary batch size also failed in 32 of 32. Holding the
role and reservations through collection passed 128 runs of
32 attempts each. The new runner kept its request, all old
requests received EIO and the reservation count returned to zero.

### Tracing each PUT through the server

We compared the previous release (`b02a4b06`, `waithttp`) with
the bounded mutation queue and reusable reader slots
(`waitqhttp`). The [88 runs](journal-alloc-queue-writers-putphases.csv)
covered 344,064 PUTs, 120,635 overlapping verified GETs and 944
files checked again on restart. The timing builds recorded one
complete server trace for every timed PUT. No PUT needed a replay.
Of the 169,103 recorded page scans, seven ended after the timer
stopped. We excluded them from the scan duration statistics and
counted them separately.

Each case had four alternating pairs. These are medians of
per-run means in milliseconds for the new version. Each
connection waited for its own previous response. All requests
used 128 KiB PUTs except the last row, which used 4 KiB.
In the separate-file cases each writer had a different file
on the same drive. The shared-file cases used 32 writers,
with either zero or four concurrent readers.

| Chunks and workload | Client | Handler | Receive | Path lock | Page reuse | Blocks | Publish | ETag |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB, 1 writer | 0.394 | 0.282 | 0.047 | 0.000 | 0.000 | 0.171 | 0.055 | 0.005 |
| 16 KiB, 8 files | 1.657 | 1.347 | 0.200 | 0.000 | 0.242 | 0.723 | 0.168 | 0.006 |
| 16 KiB, 32 files | 5.763 | 4.822 | 0.523 | 0.000 | 1.597 | 2.364 | 0.316 | 0.007 |
| 16 KiB, shared | 7.893 | 7.817 | 0.044 | 7.532 | 0.000 | 0.175 | 0.057 | 0.006 |
| 16 KiB, shared + reads | 12.694 | 12.271 | 0.319 | 11.562 | 0.056 | 0.230 | 0.088 | 0.008 |
| 64 KiB, 1 writer | 0.386 | 0.266 | 0.048 | 0.000 | 0.000 | 0.158 | 0.055 | 0.002 |
| 64 KiB, 8 files | 1.205 | 0.938 | 0.165 | 0.000 | 0.185 | 0.420 | 0.148 | 0.003 |
| 64 KiB, 32 files | 3.548 | 2.743 | 0.450 | 0.000 | 0.811 | 1.230 | 0.241 | 0.004 |
| 64 KiB, shared | 7.487 | 7.410 | 0.047 | 7.134 | 0.000 | 0.169 | 0.053 | 0.004 |
| 64 KiB, shared + reads | 8.960 | 8.473 | 0.368 | 7.830 | 0.004 | 0.180 | 0.077 | 0.005 |
| 64 KiB, 32 files, 4 KiB PUT | 3.118 | 1.570 | 1.147 | 0.000 | 0.034 | 0.147 | 0.194 | 0.003 |

Client time includes work outside the handler. Receive covers
handler entry through body receipt, including budget admission.
Path lock includes the precondition check. Page reuse covers
waiting for admission as a block writer. Blocks includes writing
immutable chunks and waiting for the provider to confirm them.
Publish spans submission to the metadata queue through the
result. The ETag column includes looking up the published file
and releasing the lock. Values below half a microsecond round
to zero. The [phase totals](journal-alloc-queue-writers-putphases-phases.csv)
also include the smaller steps omitted from this table.

Three observations help explain the jump with 32 writers.

- **One path.** With 64 KiB chunks, the path lock accounted for
  96.3% of handler time without readers and 92.5% with readers.
  The ETag lookup itself took about 4 to 5 µs. Waiting for
  earlier writers to store blocks and publish dominated the delay.
- **Separate paths.** For each run we picked the slowest 1% of
  complete PUT handlers, rounding the count up. Waiting for
  page reuse consumed 60.0% of that time with 16 KiB chunks
  and 45.1% with 64 KiB chunks. A 64 KiB scan spent 1.50 ms
  waiting for writers already admitted and 0.029 ms collecting
  live blocks and updating the free list. Roughly 16 PUTs shared
  each scan. Scans and PUTs overlap, so these times cannot be added.
- **Small requests.** For the 4 KiB PUTs, 90.6% of the time
  in the slowest handlers preceded the path lock. This timing
  alone cannot separate waiting for bytes from task scheduling.

The old and new builds showed similar delays. With 32 separate
files and 64 KiB chunks, page admission averaged 0.791 and
0.811 ms respectively. With one shared file the path wait
averaged 7.144 and 7.134 ms. The new cancellation behavior
did little to change either delay. See also the
[worker counters](journal-alloc-queue-writers-putphases-events.csv)
from these same runs.

### What readers observed during replacement

The [shared-file checks](journal-alloc-guards-guardqueue.csv)
compared `allcut` with `safeslots` outside the timing runs.
Each of 32 writers sent 16 random 128 KiB bodies to the same
path. Four readers overlapped the writes. We mapped the ETag
on every 200 PUT to the SHA-256 digest of the uploaded bytes,
including an initial warmup. Each of 72,037 racing GETs returned
a matching tag and complete body. We then checked the final
body and tag again in a new process on each of 24 drives.

| Pack capacity excluding header | Chunk KiB | Previous HTTP 507 | New HTTP 507 |
| --- | ---: | ---: | ---: |
| 256 KiB | 16 | 193 / 1,024 | 217 / 1,024 |
| 256 KiB | 64 | 14 / 1,024 | 9 / 1,024 |
| 768 KiB | 16 or 64 | 0 / 2,048 | 0 / 2,048 |
| 8 MiB | 16 or 64 | 0 / 2,048 | 0 / 2,048 |

With space for only two full versions, the current one already
occupied half the pack. Another PUT could reach capacity before
a scan freed the previous version. These failures account for
433 of the 12,288 ordinary PUTs. We also sent 16 requests that
could never fit. All returned 507 and left the visible bytes
and ETag unchanged.

On the 8 MiB drives we left a separate request half sent.
We used 32 simultaneous writers to replace a matching ETag
or create a missing path, alternating the two cases. Each
of 64 groups had exactly one success and 31 responses with
status 412. Closing the eight partial uploads left the final
successful version intact. A conditional delete with that
version's tag succeeded after each restart.

### Allocation costs of the queue changes on separate drives

The [four-way comparison](journal-alloc-slotpath-mixed.csv)
used 36 PUT, GET and DELETE cycles on eight rotating paths
per drive. We changed the order of the four builds in each
round. The server counters covered 1,728,000 mixed requests
in 16 runs. Setup and verification were outside that interval.
We also checked 96,000 cross-drive denials and reopened 16,000
drives.

| Change | Build | Calls/op | Requested B/op | Peak live MiB | Final live MiB | Peak RSS MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Previous | `nativevalidator` | 80.34 | 59,901 | 256.84 | 220.32 | 324.63 |
| Mutation queue only | `nativejustheld` | 80.33 | 59,915 | 264.23 | 220.44 | 317.48 |
| Reader slots and turn cancellation only | `nativejustslot` | 80.35 | 59,951 | 256.77 | 220.33 | 314.02 |
| Both | `nativeholdshelf` | 80.33 | 59,857 | 257.53 | 220.51 | 323.16 |

The two changes together did little to reduce ordinary per-request
allocation. The benefit of reusable slots was concentrated in the
blocked-reader tests. The combined build gained 1.7% in the median
pair on throughput and reduced p99 by 6.0% in these instrumented
runs. Both improved in three of four pairs. The sampled resident
peak rose 0.4% within pairs. See [allocation calls](journal-alloc-slotpath-mixed-counts.csv),
[size classes](journal-alloc-slotpath-mixed-sizes.csv) and
[server samples](journal-alloc-slotpath-mixed-live.csv).

### Which allocation sizes dominate a PUT?

We repeated the [allocation measurements on one drive](journal-alloc-writer-meter-safeslots.csv)
without concurrent GETs. The 80 server runs covered 106,496
PUTs. We verified 1,320 files after restarting the server.
The two builds are `nativevalidator` and `nativeholdshelf`.
The table shows the median before and after the queue changes.
Each PUT sent 128 KiB unless specified. Each writer had its own
file except in the two shared cases.

| Writers | Chunk KiB | Pairs | Calls/PUT | Requested B/PUT | Peak live MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 16 | 4 | 315.01 → 315.01 | 692,769 → 693,367 | 0.85 → 0.75 |
| 32 | 16 | 6 | 277.36 → 277.04 | 702,457 → 699,511 | 15.73 → 14.19 |
| 32 shared | 16 | 6 | 311.81 → 311.70 | 716,481 → 718,756 | 14.38 → 15.42 |
| 1 | 64 | 4 | 165.03 → 164.97 | 669,151 → 670,699 | 1.34 → 1.47 |
| 32 | 64 | 6 | 143.80 → 143.85 | 704,548 → 709,119 | 16.55 → 15.38 |
| 32 shared | 64 | 6 | 162.68 → 162.77 | 693,079 → 690,062 | 14.99 → 14.99 |
| 32, 4 KiB PUT | 64 | 4 | 122.42 → 122.39 | 47,537 → 47,477 | 1.38 → 1.40 |
| 32, 2 MiB reuse | 4 | 4 | 775.51 → 776.12 | 833,302 → 832,936 | 17.93 → 15.55 |

With 32 files and 64 KiB chunks the new build requested
687,172 B per PUT in allocations of 4 KiB or more, about
97% of all requested bytes. The [exact size counts](journal-alloc-writer-buckets-safeslots.csv)
show 4.04 requests for 64 KiB, 2.48 for 128 KiB and 0.33
for 256 KiB per PUT. With 16 KiB chunks we measured 16.10
requests for exactly 16 KiB. Even the 4 KiB PUTs averaged
three 4 KiB and nearly two 8 KiB allocations.

These measurements count the entire new size on a successful
reallocation. They include buffers the server has already
freed. Peak live memory is the largest sampled balance across
the whole server, including the cache. Size alone cannot tell
which part of the server allocated a buffer.

### Release timing with the new queues

We compared `allcut` with `safeslots` without the profiler. The
[uncached](journal-alloc-writers-safeslots.csv), [cached](journal-alloc-writers-cachesafeslots.csv)
and [repeated shared-file](journal-alloc-writers-lengthsafeslots.csv)
runs completed 430,080 PUTs and 257,432 verified GETs. All 4,368
files checked after restart matched. The table covers 32 writers
sending 128 KiB PUTs to 32 separate files or one file with four
readers. The page reuse threshold was 64 KiB unless specified.
The percent changes compare each pair before taking the median.

| Cache | Chunk KiB | Files | PUTs/run | Pairs | PUT/s before → after | Rate change | p99 ms before → after | p99 change |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Off | 16 | 32 | 2,048 | 8 | 5,165 → 4,923 | −4.01% | 11.67 → 12.66 | +10.09% |
| Off | 16 | 32, 2 MiB reuse | 2,048 | 8 | 7,223 → 7,172 | +1.80% | 8.39 → 8.82 | −4.38% |
| Off | 64 | 32 | 2,048 | 8 | 8,367 → 8,285 | −0.95% | 7.03 → 6.89 | +7.46% |
| Off | 64 | 32, 2 MiB reuse | 2,048 | 8 | 9,415 → 9,442 | −0.32% | 6.66 → 6.52 | −4.13% |
| On | 16 | 32 | 2,048 | 8 | 5,365 → 5,381 | −0.62% | 11.32 → 11.09 | +0.85% |
| On | 64 | 32 | 2,048 | 8 | 8,386 → 8,568 | +1.91% | 8.46 → 6.69 | −3.05% |
| On | 16 | 1 | 1,024 | 8 | 2,506 → 2,506 | −0.96% | 13.81 → 14.21 | +0.70% |
| On | 64 | 1 | 1,024 | 8 | 3,543 → 3,551 | +0.16% | 10.12 → 10.18 | +0.80% |
| Off | 64 | 1 | 1,024 | 6 | 2,980 → 2,943 | −1.25% | 19.20 → 17.76 | −1.08% |
| Off, repeat | 64 | 1 | 1,024 | 12 | 3,165 → 3,153 | +0.11% | 11.50 → 11.59 | −0.28% |
| Off, repeat | 64 | 1 | 4,096 | 8 | 3,034 → 3,024 | −1.42% | 14.75 → 16.43 | +9.57% |

The change kept canceled work bounded. It did little for PUT
throughput and had mixed effects on the slowest requests.
With 16 KiB chunks and the cache off, separate files were
slower in six of eight pairs, and p99 rose in seven. In the
longer shared-file test GET throughput also fell 2.22% and
GET p99 rose 4.55% within pairs. With caching and 64 KiB
chunks, separate files were faster in five pairs, with lower
p99 in four. The difference between 64 KiB and 2 MiB reuse
was larger than most changes to the queues in this test.

### Mixed HTTP traffic and cancellation

For the [36-cycle check](journal-alloc-safeslots-mixed.csv)
we used the uninstrumented release builds with 1,000 private
drives. The six pairs completed 1,296,000 requests. We verified
12,000 reopens and 72,000 cross-drive denials. In each row,
the change is the median of the six paired changes. See also
the [client and process measurements](journal-alloc-safeslots-clients.csv).

| Metric | Before | New queues | Paired change |
| --- | ---: | ---: | ---: |
| Operations/s | 27,663 | 17,557 | −34.43% |
| First 2 s, operations/s | 26,220 | 22,113 | −14.57% |
| Including setup, operations/s | 22,432 | 15,952 | −27.35% |
| p99, ms | 330.09 | 332.10 | +11.19% |
| PUT p99, ms | 415.29 | 467.83 | +5.23% |
| GET p99, ms | 9.14 | 11.49 | +41.48% |
| DELETE p99, ms | 278.31 | 298.46 | +18.76% |
| Peak RSS, MiB | 408.53 | 359.47 | −13.02% |

Throughput fell in four pairs. Across the 12 runs, the fastest
completed over twice as many requests per second as the slowest.
All drives in a run used the same executable and saw the same
sequence of file sizes as in the other runs. We kept the slow
runs and repeated the comparison with duplicate executables.

The [216-cycle comparison](journal-alloc-slotpath-long.csv) used
four rounds with two copies each of A (`allcut`) and B
(`safeslots`). We alternated ABBA and BAAB. We verified that
copies had identical SHA-256 digests. The two build columns are
medians across eight measurements each. The paired changes
compare the two means in each round, then take the median across
rounds. The last column gives the median absolute difference
between a copy and its original as a percentage of the original.

| Measure | A | B | Paired change | Improved | Same build gap, A / B |
| --- | ---: | ---: | ---: | ---: | ---: |
| Mixed operations/s | 37,362 | 40,175 | +13.41% | 4/4 | 7.39% / 3.34% |
| First 12 s, operations/s | 37,903 | 40,447 | +18.73% | 3/4 | 13.45% / 3.20% |
| p99, ms | 77.09 | 70.52 | −20.12% | 3/4 | 17.78% / 13.45% |
| PUT p99, ms | 89.79 | 80.40 | −7.77% | 4/4 | 31.91% / 17.26% |
| GET p99, ms | 17.07 | 17.82 | −3.01% | 2/4 | 20.66% / 15.91% |
| DELETE p99, ms | 77.20 | 68.12 | −22.03% | 4/4 | 17.80% / 12.03% |
| Peak resident MiB | 342.05 | 346.02 | −1.18% | 2/4 | 8.12% / 8.88% |

[Client checks](journal-alloc-slotpath-clients.csv) covered
10,368,000 requests, 16,000 reopens and 96,000 expected denials.
The least active client completed at least 297 requests in the
first 12 seconds on A and 426 on B. The full rate improved
in all four rounds, by 0.51% to 35.06%. Total requests divided
by total seconds gave 33,858 and 39,461 operations/s.

One attempt at the third run of round two failed during setup.
Setup failed for 977 clients. The first failure reported no
available local socket address (macOS error 49). No timed
requests were counted for that attempt.
We increased the minimum spacing between server starts from
21 to 40 seconds and reran the same slot with new storage.
The 16 measured runs include every successful attempt.

Before shipping we tightened the thread-safety bounds of the
generic storage for the waiters. A shared reference can construct
a value that another thread will later destroy. Its marker now
requires the value to support both `Send` and `Sync` for sharing.
The release timings above predate this type-only change. The
[final build](journal-alloc-guards-guardfinal.csv) passed another
72,961 overlapping GET checks, 32 conditional races, four interrupted
uploads and 12 restarts. Of 6,144 ordinary PUTs, 239 returned
507, all on drives limited to two full versions. Eight additional
requests too large for the pack failed without changing its
visible file.

### Short runs with duplicate executables

We repeated the [same four rounds](journal-alloc-slotburst-mixed.csv)
with 36 cycles per drive. A and B still have the same meanings as
above. We used 40 seconds between starts throughout. The
[client and process checks](journal-alloc-slotburst-clients.csv)
cover 1,728,000 requests, 16,000 reopens and 96,000 expected denials.

| Measure | A | B | Paired change | Improved | Same build gap, A / B |
| --- | ---: | ---: | ---: | ---: | ---: |
| Mixed operations/s | 34,473 | 19,643 | −24.44% | 0/4 | 38.92% / 57.52% |
| First 2 s, operations/s | 31,224 | 23,433 | −9.46% | 0/4 | 39.49% / 50.77% |
| p99, ms | 172.05 | 345.22 | +62.63% | 0/4 | 65.34% / 47.70% |
| PUT p99, ms | 290.39 | 386.04 | +44.15% | 0/4 | 49.17% / 59.22% |
| GET p99, ms | 11.33 | 12.47 | +1.11% | 2/4 | 16.95% / 28.00% |
| DELETE p99, ms | 80.50 | 311.46 | +107.63% | 1/4 | 70.00% / 51.89% |
| Peak resident MiB | 358.85 | 362.05 | +0.95% | 2/4 | 9.42% / 4.21% |

The short runs give the opposite result to the 216-cycle runs.
B was slower in all four rounds. Dividing total requests by total
time gives 29,568 operations/s for A and 21,726 for B. DELETE
latency contributed to that difference. Even two copies of A
differed by 39% on throughput at the median. These trials justify
checking the changes independently, especially for short bursts.
They do not identify which change caused the difference.

### Testing the two queue changes independently

To follow up on the short runs, we tested four release builds of
the local journal server. A uses the code in `485ab202` before
the queue changes.
B adds the writer batch limit and cancellation handling. C adds
the reader changes, including reusable slots for waiting readers.
D combines both, including the marker bound in `5c4c2088`.
Each of the eight rounds ran all four builds on fresh drives. Each
build appeared in each position twice. We used the same
client binary, 36 cycles, a minimum spacing of 40 seconds
between starts and no allocation probe.

The [request results](journal-alloc-queuecost-mixed.csv) and
[client checks](journal-alloc-queuecost-clients.csv) cover
3,456,000 operations, 32,000 reopens and 192,000
expected cross-drive denials. The least active client completed
15 operations in the first two seconds of its run.
Rates are HTTP operations/s. Pooled rate divides all operations
by total measured time for a build. Other values are medians
of run summaries.

| Build | Rate | First 2 s | Including client setup | Pooled rate | p99 ms | PUT p99 ms | DELETE p99 ms | Peak RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A (`allcut`) | 36,456 | 36,999 | 28,748 | 30,860 | 80.24 | 89.67 | 73.95 | 330.09 |
| B (`receiptcheck`) | 32,374 | 32,463 | 26,820 | 27,302 | 83.27 | 90.59 | 81.09 | 332.25 |
| C (`safeguard`) | 33,743 | 33,220 | 26,325 | 28,155 | 118.61 | 131.81 | 103.33 | 328.48 |
| D (`shelfguard`) | 35,709 | 36,405 | 27,133 | 32,591 | 82.75 | 96.12 | 73.24 | 335.96 |

The next table gives the median of the percentage changes within
each round. The last two rows first average the two runs with a
change and the two without it, then compare these means within
each round. This gives equal weight to both settings of the other
change. The last columns count rounds with higher throughput
and lower p99.

| Change | Rate | First 2 s | p99 | PUT p99 | GET p99 | DELETE p99 | Peak RSS | Faster | Lower p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A → B | -9.00% | -7.76% | +1.13% | -3.00% | +14.07% | -5.15% | -1.88% | 3/8 | 3/8 |
| C → D | +12.91% | +10.90% | -10.65% | -9.25% | +53.09% | -19.88% | +4.44% | 6/8 | 6/8 |
| A → C | -0.77% | -6.63% | +12.54% | +14.44% | -25.31% | +13.01% | -2.83% | 3/8 | 3/8 |
| B → D | +8.63% | +11.04% | -2.94% | -5.34% | -29.36% | -3.45% | +1.15% | 5/8 | 4/8 |
| A → D | +0.50% | -1.45% | +2.67% | +3.70% | -16.56% | -13.13% | -0.19% | 4/8 | 3/8 |
| Writer change, both reader settings | -0.46% | -1.55% | -1.55% | -1.65% | +30.16% | -15.10% | -0.15% | 4/8 | 5/8 |
| Reader change, both writer settings | +3.54% | +3.99% | +1.86% | -0.07% | -19.59% | -5.23% | +0.35% | 6/8 | 3/8 |

The combined change was faster in four rounds. Its throughput
change ranged from −29.02% to +71.10%. GET p99 improved in
seven rounds with the reader change averaged across both writer
settings. The writer change alone lowered throughput against A
in five rounds, yet improved it against C in six. This experiment
did not reproduce the consistent short-run penalty. It also gives
no clear overall throughput advantage. The reason to keep the
queue changes is bounded work and prompt cancellation.

The [host samples](journal-alloc-queuecost-mixed-host.csv) come
from `vm_stat` and `iostat -I -c 1 disk0` every 500 ms. The launcher
recorded the client start time just before starting each client
process. We added the reported time before measurement, then
excluded 150 ms at both ends of the estimated window. Process
startup and argument parsing introduce some uncertainty in that
alignment. We used differences of cumulative counters between the
first and last retained samples. The memory rates use 16 KiB
pages. These are machine-wide figures, including other activity.

| Group | Rate | p99 ms | Disk transfers/s | Disk MiB/s | Compressed MiB/s | Decompressed MiB/s | 1-min load |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A | 36,456 | 80.24 | 60,392 | 770.4 | 86.5 | 89.0 | 11.88 |
| B | 32,374 | 83.27 | 53,295 | 677.0 | 192.6 | 60.2 | 11.71 |
| C | 33,743 | 118.61 | 55,858 | 728.0 | 116.5 | 44.8 | 13.17 |
| D | 35,709 | 82.75 | 59,104 | 754.9 | 184.7 | 127.9 | 11.27 |
| Slowest quarter | 20,312 | 370.68 | 33,314 | 428.4 | 215.3 | 180.5 | 11.92 |
| Fastest quarter | 38,213 | 73.59 | 64,299 | 819.7 | 124.9 | 89.9 | 10.63 |

Each run contributed at least four samples. Collecting the
209 samples took 3.04% of the sampled time in total. The machine
swapped in 232 pages and swapped out none during those spans.
The workload itself generates disk traffic. Higher disk throughput
during faster runs cannot establish the cause of a stall.

We also looked at [host activity before each run](journal-alloc-queuecost-mixed-pre.csv).
We estimated server start by subtracting the recorded startup
time from the first client launch. We used 307 samples from
three to eight seconds before that estimate. The sampler began
too late for this check on the first run. For the remaining
31 runs, median compression before the eight slowest runs was
63.24 MiB/s. Before the fastest eight it was zero. Disk traffic
was 6.94 and 8.94 MiB/s respectively over the same intervals.
Memory pressure is a plausible source of noise. These counters
do not attribute it to a specific process.

## Allocations during streamed uploads

### Memory held by open uploads

The fixed chunk writer used to allocate a chunk for leftover
bytes at open, including for files written in whole chunks. We
tried delaying that allocation until a partial chunk arrives
(`justcarry`) and transferring the first vector of block extents
to its owner (`justmove`). The first experiment ran the four
combinations in rotating order over eight rounds. See the
[phase counts for 288,000 uploads](journal-alloc-stream-pendingcarry.csv).

A one-byte write followed by 255 more one-byte writes needed
325 allocator calls with both changes (`freshstream`), up from
318 before (`allcut`). The [second experiment](journal-alloc-stream-stepcarry.csv)
covered 72,000 uploads in four rounds. It compared `freshstream`
with `steptail`, which allows a 256-byte minimum **on growth**
after the first fragment. The configured chunk size still caps
this reservation. The shared build had matching median call
counts and growth in both experiments.

These are release builds on a single runtime thread, with
in-memory metadata and blocks. Each sample opened a write on
each of 1,000 independent drives, delivered every piece, paused,
then committed all writes. We verified each file byte for byte.
Input, drive construction and verification fall outside the
counters. Calls include allocations and reallocations through
commit per file. Growth in bytes per file counts new allocations
and only the increase for a resize. Paused MiB measures the
change in live requested bytes across all drives before commit,
including the in-memory blocks. The chunk size was 64 KiB unless
specified. Values are medians of each cohort's figures.

| Input | Calls before | Calls steptail | Growth before | Growth steptail | Paused MiB before | Paused MiB steptail |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Empty | 44 | 43 | 72,079 | 6,543 | 63.15 | 0.65 |
| 1 KiB | 63 | 62 | 75,558 | 10,854 | 63.15 | 1.62 |
| 64 KiB | 64 | 61 | 140,262 | 74,342 | 127.18 | 64.55 |
| 128 KiB | 79 | 76 | 207,781 | 141,861 | 191.04 | 128.54 |
| 128 KiB, 16 KiB chunks | 163 | 160 | 169,951 | 152,799 | 152.46 | 136.83 |
| Six pieces across two boundaries | 100 | 100 | 211,859 | 211,427 | 191.04 | 191.04 |
| 32 × 4 KiB | 111 | 113 | 221,917 | 221,485 | 191.04 | 191.04 |
| 256 × 1 B | 318 | 318 | 191,070 | 125,598 | 63.15 | 0.89 |
| 17 B, 256 KiB chunks | 63 | 62 | 271,159 | 8,855 | 250.65 | 0.68 |

The six pieces were 1, 4,095, 61,440, 65,535, 1 and 7 bytes.
For the 32-frame workload the buffer grew to the full chunk and
cost two more calls. Uploads that stay aligned never needed this
buffer. Before any input, the 1,000 uploads at 64 KiB used
63.15 MiB before and 0.65 MiB with the change. The HTTP path
has separate buffering, admission and transport costs.

### Keeping 1,000 streamed HTTP uploads open

The [HTTP trial](journal-alloc-pause-privatepaced.csv) used
separate journal volumes, credentials and HTTP/1.1 connections.
Each drive held a different seed. A client started a replacement
with an explicit length of one chunk plus 113 bytes. We sampled
all 1,000 requests after 100 Continue, checked that one chunk per
drive reached the pack, then sampled again. Each client still saw
the old bytes and tag. One in four closed early. The others
sent the final 113 bytes and checked the 200 response and new
tag. All clients checked their file, tag and denial on another
drive both before and after a clean server restart.

We set the HTTP request buffer to the chunk size and allowed
1,000 such buffers in the shared budget. The CLI normally
allows 256 connections and budgets four maximum-size buffers.
The comparison uses the same server allocation probe on both
builds, before (`nativepeakzoneidlecut`) and with the filesystem
changes (`nativepeakzoneidlecarry`). These builds use the earlier
queues. The table gives medians across four rounds with alternating
order. Live counts Rust allocations still outstanding across the
server. RSS includes resident memory from other sources.

| Chunk KiB | Phase | Live before, MiB | Live after, MiB | RSS before, MiB | RSS after, MiB |
| ---: | --- | ---: | ---: | ---: | ---: |
| 16 | Before data | 91.96 | 76.34 | 116.59 | 99.96 |
| 16 | One chunk | 124.17 | 108.41 | 155.45 | 136.23 |
| 16 | After readback | 37.67 | 37.67 | 158.30 | 139.45 |
| 64 | Before data | 185.71 | 123.21 | 85.19 | 84.94 |
| 64 | One chunk | 354.11 | 292.06 | 274.95 | 272.89 |
| 64 | After readback | 84.60 | 84.61 | 288.38 | 273.79 |
| 256 | Before data | 560.71 | 310.71 | 86.74 | 85.42 |
| 256 | One chunk | 1,188.86 | 961.51 | 504.45 | 554.26 |
| 256 | After readback | 278.01 | 278.01 | 581.20 | 628.15 |

The 24 runs covered 18,000 commits, 6,000 abandoned uploads,
72,000 read checks, 48,000 expected denials and 24,000 reopens.
At 256 KiB, reserving less saved 250 MiB while waiting for data.
Many reserved pages had yet to be touched, so a reduction of
that size need not show up in the resident set. At one chunk
the 256 KiB build with the change actually had **higher** median
RSS by 49.81 MiB. Both builds had 278.01 MiB live after the
readback. This is a reduction in the bytes requested by active
uploads. There was no consistent RSS improvement.

An earlier attempt lost a connection while sending 256 KiB per
client. We reproduced macOS error 55 (no buffer space) at the
load generator's send call with the server still running.
We repeated every case, keeping all 1,000 connections open
and draining groups of 32 sends with an 8 ms pause between
groups. The final 256 KiB run still hit error 55. Four client
sockets had a send error and the server was alive. We kept the
23 complete runs and reran the failed slot with exactly the
same probe, binary and settings on fresh drives. These
measurements describe memory at specific points in the upload.
Use the separate release trials for throughput.

Pairing runs within each round illustrates the variation. At
one chunk the 256 KiB change saved between 199.14 and 256.33 MiB
of live allocations across all four pairs. RSS fell in two pairs
and rose in two. Its paired median **fell** 7.48 MiB, with changes
from −95.56 to +193.64 MiB. At 16 and 64 KiB both measures fell
in all four pairs. Median RSS fell 19.29 and 2.34 MiB respectively
within rounds. We keep the separate medians above so the effect
of the calculation is visible.

### When to allocate the HTTP write buffer

We repeated the experiment with [streamed
uploads](journal-alloc-prefix-latestream.csv) and [buffered
uploads](journal-alloc-prefix-latebuffer.csv). The first two tables
give live Rust allocations in MiB for the whole server. Every sample
covered 1,000 drives. The request body was 113 bytes longer than a
chunk. For the buffered path we increased the request limit to fit the
body. For the streamed path it remained one chunk. Both paths kept the
full admission charge from the start. These builds used the same
queues as in the previous upload test.

We rotated each build through every position, once per chunk size.
After 100 Continue, the generator paused after sending 1 byte, 4 KiB,
8 KiB and a complete chunk. We limited the client send buffer to 16
KiB and drained the largest sends in groups of eight. The pauses after
sending small prefixes allowed 350 ms for delivery. At one chunk we
also checked every block file. It had to contain the staged chunk on
the streaming path and remain unchanged on the buffered path. Clients
still read the previous content and tag on both paths.

All build names start with `nativepeakzoneidle`. The builds used the
following changes, applied in order.

* `cut` uses the earlier filesystem and HTTP buffers.
* `carry` allocates chunk assembly space on demand.
* `wait` delays the HTTP allocation until the first nonempty data
  frame.
* `prefix` grows the HTTP buffer gradually below 4 KiB.
* `tail` releases a streamed buffer of at least 16 KiB when less than
  one quarter of its capacity remains to be received. It still checks
  the final frame and end of stream.
* `step` grows gradually up to one eighth of the intended allocation,
  clamped to 4–64 KiB. On the buffered path, `tail` would add no
  change, so we omitted it.

#### Live memory during streamed uploads

| Chunk KiB | Phase | cut | carry | wait | prefix | tail | step |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 | Before data | 91.96 | 76.33 | 60.71 | 60.71 | 60.71 | 60.70 |
| 16 | 1 byte | 92.06 | 76.43 | 76.43 | 60.93 | 60.93 | 60.93 |
| 16 | 4 KiB | 92.06 | 76.43 | 76.43 | 76.43 | 76.43 | 64.71 |
| 16 | 8 KiB | 92.06 | 76.43 | 76.43 | 76.43 | 76.43 | 76.43 |
| 16 | One chunk | 124.17 | 108.41 | 108.41 | 108.41 | 92.78 | 92.78 |
| 64 | Before data | 185.70 | 123.20 | 60.71 | 60.70 | 60.71 | 60.71 |
| 64 | 1 byte | 185.80 | 123.30 | 123.31 | 60.92 | 60.93 | 60.93 |
| 64 | 4 KiB | 185.80 | 123.30 | 123.31 | 123.30 | 123.31 | 64.71 |
| 64 | 8 KiB | 185.80 | 123.30 | 123.31 | 123.30 | 123.31 | 68.62 |
| 64 | One chunk | 288.47 | 226.39 | 225.81 | 226.20 | 163.02 | 163.44 |
| 256 | Before data | 560.71 | 310.71 | 60.71 | 60.70 | 60.71 | 60.71 |
| 256 | 1 byte | 560.81 | 310.80 | 310.81 | 60.93 | 60.93 | 60.93 |
| 256 | 4 KiB | 560.81 | 310.80 | 310.81 | 310.80 | 310.81 | 64.71 |
| 256 | 8 KiB | 560.81 | 310.80 | 310.81 | 310.80 | 310.81 | 68.62 |
| 256 | One chunk | 852.24 | 602.73 | 601.13 | 601.39 | 353.28 | 351.58 |

#### Live memory during buffered uploads

| Chunk KiB | Phase | carry | wait | prefix | step |
| ---: | --- | ---: | ---: | ---: | ---: |
| 16 | Before data | 72.90 | 57.17 | 57.17 | 57.18 |
| 16 | 1 byte | 73.00 | 73.01 | 57.39 | 57.40 |
| 16 | 4 KiB | 73.00 | 73.01 | 73.00 | 61.18 |
| 16 | 8 KiB | 73.00 | 73.01 | 73.00 | 73.01 |
| 16 | One chunk | 88.63 | 88.63 | 88.63 | 88.63 |
| 64 | Before data | 119.78 | 57.17 | 57.18 | 57.18 |
| 64 | 1 byte | 119.88 | 119.88 | 57.40 | 57.40 |
| 64 | 4 KiB | 119.88 | 119.88 | 119.88 | 61.18 |
| 64 | 8 KiB | 119.88 | 119.88 | 119.88 | 65.09 |
| 64 | One chunk | 160.47 | 162.23 | 159.01 | 161.57 |
| 256 | Before data | 307.28 | 57.17 | 57.18 | 57.17 |
| 256 | 1 byte | 307.38 | 307.38 | 57.40 | 57.39 |
| 256 | 4 KiB | 307.38 | 307.38 | 307.38 | 61.18 |
| 256 | 8 KiB | 307.38 | 307.38 | 307.38 | 65.08 |
| 256 | One chunk | 348.17 | 348.20 | 347.14 | 353.46 |

#### Resident memory while waiting for more data

This table compares `carry` and `step` in MiB. The paired change uses
the median difference in RSS within each round. The last column counts
rounds where RSS fell. The one-chunk measurement includes the wait for
the last 113 bytes.

| Path | Chunk KiB | Phase | Live before | Live after | RSS before | RSS after | Paired RSS change | Lower RSS |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Stream | 16 | 8 KiB | 76.43 | 76.43 | 100.30 | 104.98 | 4.72 | 1/6 |
| Stream | 16 | One chunk | 108.41 | 92.78 | 132.63 | 137.19 | 4.61 | 1/6 |
| Stream | 16 | After checks | 37.67 | 37.67 | 140.98 | 152.17 | 13.02 | 1/6 |
| Stream | 64 | 8 KiB | 123.30 | 68.62 | 97.45 | 94.17 | -3.66 | 5/6 |
| Stream | 64 | One chunk | 226.39 | 163.44 | 246.64 | 187.17 | -52.07 | 5/6 |
| Stream | 64 | After checks | 84.60 | 84.60 | 249.88 | 195.83 | -52.13 | 5/6 |
| Stream | 256 | 8 KiB | 310.80 | 68.62 | 100.83 | 96.95 | -3.93 | 4/6 |
| Stream | 256 | One chunk | 602.73 | 351.58 | 296.41 | 294.37 | -19.14 | 5/6 |
| Stream | 256 | After checks | 278.02 | 278.02 | 415.17 | 338.59 | -59.80 | 5/6 |
| Buffer | 16 | 8 KiB | 73.00 | 73.01 | 95.20 | 100.45 | 7.76 | 1/4 |
| Buffer | 16 | One chunk | 88.63 | 88.63 | 100.90 | 114.65 | 17.92 | 1/4 |
| Buffer | 16 | After checks | 33.48 | 33.49 | 151.34 | 154.11 | 2.63 | 1/4 |
| Buffer | 64 | 8 KiB | 119.88 | 65.09 | 71.55 | 71.64 | -5.57 | 3/4 |
| Buffer | 64 | One chunk | 160.47 | 161.57 | 114.23 | 133.77 | 44.30 | 2/4 |
| Buffer | 64 | After checks | 68.73 | 68.74 | 182.98 | 176.85 | 7.30 | 2/4 |
| Buffer | 256 | 8 KiB | 307.38 | 65.08 | 78.59 | 86.20 | 7.02 | 1/4 |
| Buffer | 256 | One chunk | 348.17 | 353.46 | 237.09 | 250.45 | 45.32 | 1/4 |
| Buffer | 256 | After checks | 215.27 | 215.27 | 395.80 | 458.09 | 78.29 | 1/4 |

The 156 complete runs verified 117,000 commits, 39,000 interrupted
uploads, 468,000 readbacks, 312,000 cross-drive denials and 156,000
reopens. The harness checked that no prefix became visible and that
the expected content and tag survived restart.

The size counters isolate the change at 64 KiB. On the streaming path,
in all six rounds, each server held 62.50 MiB in allocations of
exactly 64 KiB with `carry` and none with `step` until after the 8 KiB
sample. At one chunk these totals were 125 and 62.50 MiB respectively.
After the checks both held 62.50 MiB in that size. With a buffered
request the HTTP buffer holds the full chunk plus 113 bytes. The two
versions converged on similar live totals as that buffer filled.

At one chunk the smaller streaming allocations came with lower RSS in
five of six pairs at 64 and 256 KiB. At 16 KiB **RSS increased** in
five of six. We saw no consistent RSS improvement for the buffered
upload. These runs shared a host with other work. For example, during
the 64 KiB buffered trials, from seeding until the full chunk, the
host compressed a median of 2,908 and 2,011 MiB with `carry` and
`step`. These counters cover the whole machine. The CSVs include the
cumulative macOS page counts at each sample. Each page was 16 KiB.

#### Ordinary requests with the upload allocation changes

We ran 36 cycles per drive with the same sizes and path rotation
as the throughput comparison. All four builds used the same Rust
allocation counts and macOS heap sampling. Each build appeared once
in every position over four rounds.

Across 16 runs on 1,000 drives, the [run
results](journal-alloc-httptail-mixed.csv) cover 1,728,000 requests,
16,000 reopens and 96,000 cross-drive denials. The 6,230 [live
samples](journal-alloc-httptail-mixed-live.csv) and 646 [native
samples](journal-alloc-httptail-mixed-allocator.csv) cover the timed
window. See the [allocator calls by
size](journal-alloc-httptail-mixed-counts.csv), [allocation totals by
size](journal-alloc-httptail-mixed-sizes.csv), [peak
breakdown](journal-alloc-httptail-mixed-peaks.csv), [timing
intervals](journal-alloc-httptail-mixed-ranges.csv) and [native
summaries](journal-alloc-httptail-mixed-allocator-summary.csv).

| Median | carry | wait | tail | step |
| --- | ---: | ---: | ---: | ---: |
| Allocation calls/op | 80.27 | 80.27 | 80.27 | 80.26 |
| Requested bytes/op | 59,898 | 59,859 | 59,877 | 59,913 |
| Peak live MiB | 259.60 | 259.73 | 257.70 | 264.06 |
| Peak native heap in use MiB | 262.65 | 262.95 | 261.33 | 265.68 |
| Peak native heap reserved MiB | 330.27 | 328.27 | 338.27 | 334.27 |
| Peak RSS MiB at heap samples | 307.06 | 306.92 | 316.68 | 303.88 |
| Peak RSS MiB from client | 310.60 | 308.03 | 318.28 | 305.12 |
| Final live MiB | 220.29 | 220.13 | 220.37 | 220.34 |
| Final RSS MiB | 303.81 | 306.32 | 314.66 | 301.23 |
| Instrumented requests/s | 23,925 | 25,528 | 27,725 | 21,691 |
| Instrumented p99 ms | 175.02 | 136.44 | 121.89 | 163.75 |

The four builds differed by at most 55 requested bytes per
operation at the median. These are ordinary uploads without the
deliberate pauses. The allocation savings for waiting clients did
not carry over to the peak during the mixed run. Timing moved far
more than allocation counts. Compared with `carry` within rounds,
`step` was 12.98% slower at the median while `tail` was 14.95%
faster. The `step` runs ranged from 15,487 to 31,428 requests/s.
We use separate builds without counters to test throughput.

#### A smaller threshold at 16 KiB

We also tested `fine`, which removes the 4 KiB floor from `step`
for requests larger than 4 KiB. Both variants reserve enough for
the full request at or below 4 KiB. At 16 KiB, `fine` grows
gradually up to 2 KiB. At 64 and 256 KiB the two variants
use the same threshold.

Three more rounds each of [streaming](journal-alloc-prefix-tinystream.csv)
and [buffering](journal-alloc-prefix-tinybuffer.csv) kept the
same 16 KiB chunk size. The 18 runs passed 13,500 commits,
4,500 interruptions, 54,000 read checks, 36,000 isolation
checks and 18,000 reopens. The table gives medians in MiB.

| Path | Phase | Live carry | Live step | Live fine | RSS carry | RSS step | RSS fine |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Stream | Before data | 76.33 | 60.70 | 60.70 | 93.34 | 78.63 | 78.83 |
| Stream | 4 KiB | 76.43 | 64.71 | 76.43 | 77.97 | 81.86 | 76.17 |
| Stream | 8 KiB | 76.43 | 76.43 | 76.43 | 70.58 | 95.53 | 76.16 |
| Stream | One chunk | 108.41 | 92.78 | 92.78 | 78.91 | 94.33 | 108.00 |
| Stream | After readback | 37.67 | 37.67 | 37.67 | 110.09 | 125.91 | 138.73 |
| Buffer | Before data | 72.91 | 57.17 | 57.17 | 73.77 | 76.28 | 71.30 |
| Buffer | 4 KiB | 73.00 | 61.18 | 73.00 | 35.63 | 61.80 | 49.22 |
| Buffer | 8 KiB | 73.00 | 73.01 | 73.00 | 40.53 | 79.89 | 64.95 |
| Buffer | One chunk | 88.63 | 88.63 | 88.63 | 20.05 | 35.67 | 39.19 |
| Buffer | After readback | 33.48 | 33.48 | 33.48 | 64.73 | 146.77 | 80.56 |

Moving the threshold saved a growth step when the first
4 KiB arrived in parts. It also brought the full reservation
forward, increasing live memory at that point. It did not
consistently bring down resident use at one chunk. In two
of three pairs in each mode, RSS at that point was higher
with `fine` than with `step`.

#### Longer runs with the varying thresholds

We ran 216 cycles per drive in three rounds, again rotating the
builds through every position.

Across 9 runs on 1,000 drives, the [run
results](journal-alloc-httpprefix-long.csv) cover 5,832,000 requests,
9,000 reopens and 54,000 cross-drive denials. The 19,753 [live
samples](journal-alloc-httpprefix-long-live.csv) and 1,987 [native
samples](journal-alloc-httpprefix-long-allocator.csv) cover the timed
window. See the [allocator calls by
size](journal-alloc-httpprefix-long-counts.csv), [allocation totals by
size](journal-alloc-httpprefix-long-sizes.csv), [peak
breakdown](journal-alloc-httpprefix-long-peaks.csv), [timing
intervals](journal-alloc-httpprefix-long-ranges.csv) and [native
summaries](journal-alloc-httpprefix-long-allocator-summary.csv).

| Median | carry | step | fine |
| --- | ---: | ---: | ---: |
| Allocation calls/op | 84.69 | 84.68 | 84.67 |
| Requested bytes/op | 60,021 | 60,239 | 60,116 |
| Peak live MiB | 258.97 | 285.40 | 273.94 |
| Peak native heap in use MiB | 264.64 | 288.75 | 278.49 |
| Peak native heap reserved MiB | 374.27 | 414.27 | 402.27 |
| Peak RSS MiB at heap samples | 354.92 | 379.47 | 363.39 |
| Peak RSS MiB from client | 355.28 | 380.23 | 364.20 |
| Final live MiB | 220.09 | 220.08 | 220.49 |
| Final RSS MiB | 354.92 | 379.47 | 363.39 |
| Instrumented requests/s | 24,233 | 27,572 | 28,346 |
| Instrumented p99 ms | 130.59 | 206.25 | 219.38 |

For both variants the median increase in requested bytes was
below 0.4% within rounds. The peak RSS from native samples
increased in every pair. The median increase was 6.85% for
`step` and 2.87% for `fine`. The ranking by median throughput
also differed from the ranking by paired gains. Compared with
`carry`, `step` gained 3.38% at the median within rounds and
`fine` lost 4.72%. In these three rounds p99 increased 27.31%
and 3.09% respectively. The short and long trials together
give no evidence of a consistent throughput gain from delaying
these allocations.

#### Testing upload buffer changes without allocation counters

We compared the release code in `92743cc1` (`safestream`), a
byte-for-byte copy (`repeatsafestream`), the fixed prefix and short
final buffer (`bodytail`) and the smaller variable prefix with the
same final buffer change (`bodyfine`). These builds include the
updated writer and reader queues. Unlike the pause experiment, this
test uses the normal shared HTTP budget. The ordinary file sizes all
fit in the request buffer.

In eight rounds each build ran twice in every position. The [run
results](journal-alloc-httpdelta-mixed.csv) and [client
counts](journal-alloc-httpdelta-clients.csv) cover 3,456,000 verified
requests, 32,000 reopens and 192,000 cross-drive denials. Each run
used 1,000 clients on separate drives, 36 cycles, setting C and the
same client executable. Rates count completed HTTP requests per
second. The latency columns show medians of per-run p99s.

| Build | Requests/s | First 2 s | With setup | p99 ms | PUT ms | GET ms | DELETE ms | Peak RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| safestream | 28,968 | 28,229 | 22,445 | 109.25 | 122.58 | 35.23 | 109.57 | 322.62 |
| repeat | 30,951 | 30,324 | 24,645 | 86.09 | 94.86 | 27.25 | 91.34 | 317.44 |
| bodytail | 34,255 | 32,422 | 27,120 | 90.74 | 99.43 | 22.44 | 93.90 | 317.37 |
| bodyfine | 32,815 | 32,117 | 25,480 | 87.92 | 94.55 | 21.57 | 82.51 | 320.99 |

We calculated the midpoint of the two copies separately for each
metric in each round. The table gives the median paired changes.
Counts in parentheses show how often the new build had higher
throughput, lower p99 or lower peak RSS.

| Build | Rate vs first | Rate vs copy | Rate vs midpoint | p99 vs midpoint | Peak RSS vs midpoint |
| --- | ---: | ---: | ---: | ---: | ---: |
| bodytail | +13.69% (5/8) | +2.88% (4/8) | +2.26% (5/8) | -2.87% (4/8) | -2.19% (5/8) |
| bodyfine | +9.43% (5/8) | +9.80% (6/8) | +11.53% (6/8) | -9.93% (7/8) | +0.33% (4/8) |

For the two identical copies, the median absolute change in rate was
24.57% within a round. For p99 it was 34.05%. The [host
counters](journal-alloc-httpdelta-mixed-host.csv) cover the timed
runs. We also recorded [periods before 31
runs](journal-alloc-httpdelta-mixed-pre.csv). In the eight slowest
runs the median compression rate in the preceding window was 39.98
MiB/s. In the eight fastest it was 92.73 MiB/s. These are machine-wide
rates.

We chose `bodyfine` to keep large upload buffers small when the
client has sent only a few bytes. Above 4 KiB, the threshold is
one eighth of the intended allocation up to 64 KiB. At 64 and
256 KiB this is the same policy as `step` in the first pause
experiment. The 16 KiB repeat measured `fine` directly. It
avoids an extra growth step there when the first few frames
add up to 4 KiB. The main benefit is the lower live allocation
while a client waits. In the release trial the paired p99 was
lower in seven of eight rounds, but the differences between
identical copies were larger than the median paired improvements.
We cannot attribute a speedup to this change.

Tests feed empty, fragmented and oversized bodies, including
frames that straddle a write boundary. The regression test
held a request open before sending the last 113 bytes. The
previous buffer still had capacity for 65,536 bytes before
the change and zero after. We keep validating the final
length and checking for late errors even if the declared
body ends on an exact buffer boundary.

## Delivering the refusal to a conditional writer

Two validation runs stopped while Python's HTTP/1.1 client was sending
a conditional 128 KiB PUT. One ran the earlier queue changes and one
also paused writers when the pack ran out of pages. In each, a client
got a TCP reset before it could read the response. Neither run
contributed to the results below. A separate regression test on
`0913e183` reproduced a broken pipe with a single 8 MiB PUT. Its
`If-Match: *` condition could never succeed on the missing file.

The server can decide to reject a write before allocating an upload
buffer. Closing the socket while the peer is still sending risks
losing that decision. For HTTP/1 clients without `Expect`, the server
now uses the same limited discard as for an oversized upload. The test
checks that sending the entire body first works and that a client
waiting for `100 Continue` gets a final 412 without sending the body.
Both leave the file absent.

In [two rounds with the fix](journal-alloc-guards-wireclose.csv),
32 writers competed for the same path in 32 conditional races. Each
race had exactly one winner. The other 992 requests all received 412.
The clients made no retries. We checked four interrupted uploads and
verified the final contents after each of 12 restarts.

The same runs checked 31,248 concurrent GETs against the returned tags
and body digests of the original or a successful replacement. Of 6,144
unconditional PUTs, 5,971 succeeded. All 173 refusals were HTTP 507
when the block pack held only two file versions. Drives with room for
six or 64 versions accepted every ordinary replacement. Eight further
uploads intentionally larger than their packs also returned 507 and
left the last successful bytes intact. These are integrity checks.
They do not measure throughput.

## Reclaiming pages during overlapping reads and writes

To stress the free list, 32 writers replaced the same 128 KiB file
through HTTP. Each replacement used new random data. Four clients
continually fetched that path and checked that the response bytes
matched the version indicated by the ETag. We limited the local
journal pack to a header page and enough space for two, six or 64
file versions. All drives used paired checkpoints, a 64 KiB reuse
threshold and a 12-entry, 768 KiB block cache.

We compared three builds in rotating order over three rounds. Each
combination of build, capacity and storage chunk size saw 512 ordinary
PUTs per round. Only the two-version case returned HTTP 507. The
counts below are for that capacity [with readers](journal-alloc-guards-racerescanreply.csv).
The HTTP read chunk was 64 KiB, so a download spanned two frames.

| Build | 507 at 16 KiB storage chunks | 507 at 64 KiB | Total refused | Rate |
| --- | ---: | ---: | ---: | ---: |
| `refusal` at `972ed0df` | 351 | 14 | 365 / 3,072 | 11.88% |
| `watchreply` pauses new writers when the pack fills | 318 | 15 | 333 / 3,072 | 10.84% |
| `scanreply` retries block preparation after one scan | 26 | 2 | 28 / 3,072 | 0.91% |

Pausing writers helped little. A reader can still be downloading
version A while the current path points to version B. Neither set of
pages can be reused yet. Preparing the replacement again after a scan
gave readers a chance to release pages and cut refusals by 92.3% in
these trials. A reader can keep the preceding version live through
the next scan too. A two-version pack does not guarantee progress.

Two controls changed the read side.

* [Without concurrent readers](journal-alloc-guards-singlerescanreply.csv),
  all three builds accepted all 27,648 ordinary replacements across
  the three capacities.
* [With a 128 KiB HTTP read chunk](journal-alloc-guards-wideread.csv),
  the existing build and the retry build both accepted every ordinary
  replacement across two rounds, 12,288 in total. A complete 128 KiB
  file then fits in one read, the same setting used in the mixed
  1,000-drive benchmark. This changes both the lifetime of the pinned
  version and the timing of the reads. It also allows a larger buffer
  per read.

Across all three tests, 236,964 overlapping GETs matched complete
versions. All 352 conditional races had a single winner and 31
refusals. The 44 interrupted uploads and 88 uploads deliberately too
large for the pack left the last complete version intact. We verified
132 restarts. The clients never retried. These runs count outcomes
under pressure and vary in length and number of reads.

### Cost on 1,000 drives with room to spare

Four rounds rotated each instrumented executable through all four
positions. Each run used 36 cycles on 1,000 private drives, the usual
4/16/128 KiB size mix and 128 KiB HTTP reads. The [16
runs](journal-alloc-pressmove-mixed.csv) verified 1,728,000 ordinary
requests, 16,000 reopens and 96,000 cross-drive denials. See the
[allocation counters](journal-alloc-pressmove-mixed-counts.csv),
[size groups](journal-alloc-pressmove-mixed-sizes.csv) and [live
samples](journal-alloc-pressmove-mixed-live.csv).

| Median | Before 412 fix | 412 fix | Pause writers | Retry after scan |
| --- | ---: | ---: | ---: | ---: |
| Allocation calls/request | 80.30 | 80.28 | 80.26 | 80.26 |
| Requested bytes/request | 59,859 | 59,896 | 59,892 | 60,064 |
| Live MiB before timing | 184.56 | 184.68 | 185.29 | 184.73 |
| Sampled peak live MiB | 255.96 | 255.20 | 257.77 | 259.75 |
| Live MiB after timing | 220.38 | 220.39 | 220.83 | 220.40 |
| Sampled peak RSS MiB | 317.23 | 309.12 | 314.90 | 330.66 |

The columns correspond to `nativebodybefore`, `nativewiredrain`,
`nativeadmitwatch` and `nativereclaimtry`. Compared within rounds
with the 412 fix alone, retrying after a scan cost a median 0.3%
more requested bytes per operation and 0.5% more peak live memory.
Sampled peak RSS rose 5.0%. The queue itself is only allocated on
a capacity failure. The gain was fewer refusals at the limit.
Timing was noisy even for a single binary. For example, the build
with the 412 fix alone ranged from 16,023 to 42,746 requests/s.
These runs do not establish a throughput gain.

## Download buffers at a frame boundary

A GET previously copied each full intermediate frame into a new
allocation, then kept the original read buffer for the last frame.
With a 64 KiB chunk and a 113-byte tail, that last frame held 64 KiB
until close and delivery.

The new path hands a full buffer to HTTP and sizes the next read after
sending. A driver can still return less than requested. In that case
we copy just the returned bytes into the queue and reuse the scratch
buffer, shrinking large buffers when less than a quarter remains.
Tests check the buffer addresses during the handoff, reads starting
at a nonzero offset, one-byte tails, partial reads and the close
barrier before releasing the final frame.

Four rounds alternated two builds in AB, BA, BA, AB order. A was
`nativewiredrain` at `972ed0df` and B was `nativeframeafter` with
only the download change. We used 32 clients, each on its own drive,
eight rotating paths, 64 KiB storage and HTTP chunks, a 64 KiB reuse
threshold, paired checkpoints and the 768 KiB cache. Each cycle had
one PUT, one GET and one DELETE. The 24 completed trials below
verified 245,760 timed requests, 768 reopens and 4,608 denials.
These are medians per trial. RSS was recorded after the timed work.

| File per request | Allocated B/request A → B | Sampled peak live MiB A → B | RSS MiB A → B | GET p99 ms A → B |
| --- | ---: | ---: | ---: | ---: |
| [64 KiB + 113 B](journal-alloc-frames-edge.csv) | 195,081 → 173,211 | 22.68 → 22.65 | 53.59 → 52.89 | 4.04 → 4.54 |
| [128 KiB](journal-alloc-frames-two.csv) | 330,075 → 328,918 | 38.92 → 39.08 | 75.45 → 75.82 | 6.73 → 6.18 |
| [192 KiB + 113 B](journal-alloc-readframes-tailread.csv) | 520,037 → 498,263 | 36.27 → 37.64 | 81.38 → 84.04 | 9.65 → 7.72 |

The two short tails saved about 21.3 KiB per operation averaged over
all three methods, consistent with saving almost a whole 64 KiB
allocation per GET. A file that fills both frames saves a copy but
still requires two full buffers. Neither peak memory nor latency
improved consistently.

The first two rows ran for 128 cycles per drive with a 2 MiB block
pack. The last row used 64 cycles with an 8 MiB pack on **both**
builds. At 2 MiB the first control run completed, then the first
modified run returned 507 on a PUT to drive 31 in cycle 10. That
incomplete pair is excluded from the table. Neither build in this
comparison included the later scan retry from `28772bb6`.

| File | Counters | Allocation sizes | Live samples |
| --- | --- | --- | --- |
| 64 KiB + 113 B | [Counts](journal-alloc-frames-edge-counts.csv) | [Sizes](journal-alloc-frames-edge-sizes.csv) | [Live](journal-alloc-frames-edge-live.csv) |
| 128 KiB | [Counts](journal-alloc-frames-two-counts.csv) | [Sizes](journal-alloc-frames-two-sizes.csv) | [Live](journal-alloc-frames-two-live.csv) |
| 192 KiB + 113 B | [Counts](journal-alloc-readframes-tailread-counts.csv) | [Sizes](journal-alloc-readframes-tailread-sizes.csv) | [Live](journal-alloc-readframes-tailread-live.csv) |

## Journal block references and reuse scans

Every journal reference occupies 121 bytes. Formatting one field at
a time kept growing the string. Both reserving the final length and
encoding directly in a single buffer removed those reallocations.
The direct encoder writes lower-case hexadecimal digits in the same
field order. A test compares the complete reference with the old
format, checks address ordering across uneven lengths and reads the
blocks back.

A second change lets the page scanner share the namespace with the
filesystem. It still obtains the revision under the same lock, checks
selected inode changes and includes unlinked files, open downloads
and streamed writes. It skips pending access times, which cannot
change the set of live blocks. The test holds a prior generation
and a pending time update across the scan.

We isolated both changes on the same instrumented `b02a4b06` base
(`nativevalidator`). Five rounds rotated each variant through all
five positions. Each of the [25 trials](journal-alloc-journalids-mixed.csv)
used 1,000 clients, 36 cycles, eight paths per drive, 128 KiB HTTP
reads and the usual 4/16/128 KiB mix. The trials verified 2,700,000
requests, 25,000 reopens and 150,000 cross-drive denials. We resumed
after a disk space check with the same binary hashes and arguments.
See the [allocation counts](journal-alloc-journalids-mixed-counts.csv),
[size groups](journal-alloc-journalids-mixed-sizes.csv) and
[live samples](journal-alloc-journalids-mixed-live.csv).

| Median | Calls/request | B/request | Sampled peak live MiB | Sampled peak RSS MiB | Requests/s | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Base | 80.27 | 59,940 | 259.34 | 302.33 | 27,389 | 141.53 |
| Share namespace (`nativeviewpin`) | 80.06 | 59,884 | 257.30 | 306.77 | 23,454 | 133.96 |
| Reserve once (`nativeexactid`) | 79.18 | 59,848 | 255.33 | 304.62 | 27,593 | 167.33 |
| Encode directly (`nativehexid`) | 79.19 | 59,856 | 255.88 | 307.52 | 24,515 | 129.57 |
| Share and encode directly (`nativebothid`) | 78.98 | 59,849 | 257.20 | 305.20 | 22,327 | 156.90 |

The combined change reduced allocation calls in all five rounds.
Sharing accounted for about 0.21 fewer calls per request and the
encoder for another 1.08. The median byte saving was modest and the
combined build was slower in four rounds. These instrumented runs
establish a reduction in allocation calls only.

To separate the encoder from request scheduling, a local release
test passed 256 precomputed digests and varying offsets and sizes
through each encoder 1,024 times per trial. Each result passed through
`black_box` and was dropped. The [nine rounds](journal-alloc-encoderns.csv)
rotated which encoder went first. Encoding directly was faster than
the old formatting in all nine rounds and faster than reserving once
in eight. Median ratios within rounds were 4.40× and 2.65×,
respectively. This measures only construction and disposal of the
ID. It excludes hashing, storage and HTTP.

## Pack pressure during large reads and writes

We replayed the failed pair independently. One 196,721-byte file
uses three 16-page blocks plus a single page for its tail. Each page
is 4 KiB. A drive keeps one marker of that size and normally has
seven of its eight work paths occupied. Some cycles PUT before
DELETE, so the drive needs room for **nine** full files and the
header, even with perfect reuse.

First, at the original 512-page limit, both release builds completed
[all five pairs](journal-alloc-shortpages.csv) of 64 cycles with no
client retries. These were `scanreply` at `28772bb6` and
`nextframe`, which adds both changes above. That covered 61,440
requests and 320 reopens. These two executables did not log internal
page misses.

We then added a probe to the journal writer on a failed allocation.
`roomprior` used the download change on `972ed0df` without the
one-scan retry. `roomcheck` used `nextframe` with that retry. They
also differ in scan and ID implementation. Each trial used 32
private drives. Order reversed every round. Counts below are
**whole trials completed**. The load generator stops on unexpected
HTTP status. We claim no verified work from a stopped trial.

| Page cap including header | Cycles/drive | Earlier build | Current candidate | Misses recorded by the server |
| --- | ---: | ---: | ---: | --- |
| [393, eight files](journal-alloc-eightpacks.csv) | 64 | 0/6 | 0/6 | [During setup](journal-alloc-eightpacks-misses.csv) |
| [442, nine files](journal-alloc-ninepacks.csv) | 64 | 0/6 | 0/6 | [At the working set limit](journal-alloc-ninepacks-misses.csv) |
| [491, ten files](journal-alloc-tenpacks.csv) | 64 | 5/6 | 6/6 | [One stopped trial](journal-alloc-tenpacks-misses.csv) |
| [512, short](journal-alloc-fragpages.csv) | 64 | 10/10 | 10/10 | None |
| [512, longer](journal-alloc-fivetwelvepacks.csv) | 384 | 2/4 | 4/4 | [Two stopped trials and a successful retry](journal-alloc-fivetwelvepacks-misses.csv) |

The two longer earlier runs stopped on 507 in cycles 45 and 209.
The journal had no free ranges and only five pages of unused space
at the end when a block needed 16. It had written 49 pages since
the previous scan. The candidate also hit two block allocation
misses on one drive but finished the trial. A writer can reach the
cap before the next scan even without fragmentation. The original failure
had no page trace, so we cannot attribute that specific refusal
to a particular ordering.

At 442 pages, all recorded misses saw a scan result
with 36 known blocks and no free pages. This is a pressure case
where the retry can still fail. A miss describes one attempted
block allocation. Several can belong to one file and the server
may retry preparation once. The `failed_at_cycle` value −1 denotes
a setup refusal.

## A full journal can race a second queued block

A multi-block PUT can have several writes in progress when one
block fails. The filesystem has to report that failure even if
another provider never answers. Dropping the remaining futures
does not cancel journal jobs already accepted by a worker.

At the nine-file limit above, a journal could report a capacity
error from one batch while another batch from the same file was
still writing. The reuse worker correctly declined to scan an
active pack. The one retry could then see the old free list. A
queued block could also start after a scan and take space the
retry needed.

We made the race deterministic by pausing a journal worker between
two submitted batches. The previous implementation reported the
first error before the second batch finished. Now only a capacity
error from a journal with reuse enabled checks for an outstanding
turn. It waits for the current batch and at most one more batch of
queued work, even if writers keep arriving. Waiters on the same
turn share a signal. An append failure takes priority over a space
error. Readers, successful puts and other providers do not join
this wait. This bounds the work ahead of a retry. A disk stall
can still delay it.

### Reproducing the race on private drives

We repeated the 196,721-byte test above with 32 clients. The only
change between the two builds was the wait on a full pack.
`pendingtrace` and `jointrace` counted allocation misses, scans
skipped because the pack was active, and blocks whose caller was
already gone when the worker started processing them. The order
alternated every trial. Incomplete runs stopped on 507. A value
of −1 in the cycle field means the refusal happened during setup.

| Pack pages | Cycles per drive | Trials completed before → after | Scans skipped before → after | Block misses before → after |
| --- | ---: | ---: | ---: | ---: |
| [393](journal-alloc-joineight.csv) | 64 | 0/2 → 0/2 | 8 → 0 | [364 → 344](journal-alloc-joineight-misses.csv) |
| [442](journal-alloc-joinnine.csv) | 64 | 0/8 → 8/8 | 8 → 0 | [1,595 → 21,850](journal-alloc-joinnine-misses.csv) |
| [491](journal-alloc-jointen.csv) | 64 | 6/6 → 6/6 | 0 → 0 | [8 → 0](journal-alloc-jointen-misses.csv) |
| [512](journal-alloc-jointail.csv) | 384 | 4/4 → 4/4 | 0 → 0 | [16 → 14](journal-alloc-jointail-misses.csv) |

At 442 pages every stopped trial recorded one skipped scan. The
old build only reached cycles 1–18 before failing. The new build
ran all 64 cycles each time. It still often had to retry, hence
the many allocation misses. The linked miss tables group identical
block observations within a trial. Miss counts cannot be compared
as rates across trials of different lengths. At 393 pages the
marker and eight paths physically cannot fit.

The probes change the timing. We also tested [ten pairs without
probes](journal-alloc-pushtight.csv) at 442 pages and 64 cycles.
The release build at `cb738d56` (`nextframe`) completed two of ten
trials. The fix (`jointproof`) completed ten of ten, including
61,440 timed requests, 320 reopens and 1,920 cross-drive denials.
The allocation-misses column is unobserved in these release runs.

### Same-file contention

Four rounds of the HTTP replacement test used 32 writers, rotating
both builds through both positions. Each file was 128 KiB, the HTTP
read chunk was 64 KiB, and the cache held up to twelve blocks.
Each drive could hold two, six or 64 complete versions plus a header.

| Two-version pack with four readers | PUTs | 507 before | 507 after |
| --- | ---: | ---: | ---: |
| 16 KiB storage chunks | 2,048 per build | 48 | 2 |
| 64 KiB storage chunks | 2,048 per build | 0 | 0 |
| Both | 4,096 per build | 1.17% | 0.05% |

In the [overlapping test](journal-alloc-guards-drainread.csv),
all 156,853 GETs matched the complete version identified by the ETag.
Neither build refused ordinary PUTs with space for six or 64 versions.
[Without readers](journal-alloc-guards-drainalone.csv) all 24,576
ordinary replacements succeeded. A slow reader can pin another
version even after all submitted writes finish. The change cannot
guarantee space for a replacement while that version is still live.

Across both sets we checked 96 reopens, 32 interrupted bodies,
64 deliberately oversized writes and 256 conditional races. In each
race just one of the 32 writers succeeded. The 7,936 other conditional
requests returned 412. These runs test outcomes under pressure.
The number of overlapping reads changes with scheduling and duration.

### Longer runs and the cost of the first fix

At the nine-file limit, the earlier release stopped on 507 in all
[eight 384-cycle runs](journal-alloc-pushlong.csv). The first fix
completed all eight, then completed another [four 1,024-cycle
runs](journal-alloc-pushdeep.csv) on its own. These 688,128 timed
operations also passed verification after restart. These builds did
not collect page traces.

Most drives should never have to wait for a space error. To check
the common path we ran [four pairs](journal-alloc-drainfull-mixed.csv)
with allocation accounting on 1,000 private drives, 36 cycles of
the ordinary mix and 128 KiB HTTP reads. The 864,000 requests passed,
along with 8,000 reopens and 48,000 denials. The median allocation
count stayed at 78.93 per request, but requested bytes rose from
59,914 to 59,979. See the [counters](journal-alloc-drainfull-mixed-counts.csv),
[size groups](journal-alloc-drainfull-mixed-sizes.csv) and
[live samples](journal-alloc-drainfull-mixed-live.csv).

The [size groups](journal-alloc-drainfull-mixed-sizes.csv) showed
a shift of approximately 0.367 allocations per operation from the
group ending at 255 bytes to the one ending at 511. This matches
the number of block writes in the mix. Nine files out of ten need
one block, one needs two and each cycle contributes three requests.

A release test called `std::mem::size_of_val` on the future behind
`JournalBlocks::put` before polling it. The first fix matched on
the worker reply and waited inside a match arm. Its temporary
result lived across the wait, increasing the future from 160 to
272 bytes on this build. Ending the match before the wait restored
160 bytes. That removes 112 bytes per block write, or about 41
requested bytes per operation for this mix. The other differences
in the aggregate counters include run-to-run variation.

### Moving the wait outside the match

The resulting release (`joinlight`) completed all [ten 384-cycle
trials at 442 pages](journal-alloc-pushscoped.csv) and all 320
reopen checks. That covers 368,640 timed requests and 1,920 cross-drive
denials. The paired build at `cb738d56` stopped on 507 in all ten
trials. The page probe was disabled for both releases.

We then repeated two rounds per build of the same-file test with
32 writers at all three capacities. With [four overlapping
readers](journal-alloc-guards-scopedread.csv), the earlier build
refused 11 of 6,144 ordinary PUTs. All refusals came with room for
two versions and 16 KiB storage chunks. The final build accepted
6,144 of 6,144. We verified 76,219 overlapping downloads.
[Without readers](journal-alloc-guards-scopedalone.csv) the two
builds accepted all 12,288 ordinary replacements. All 48 restart
checks passed. The two rounds cannot establish a zero refusal
rate under sustained pressure.

### Allocation check on 1,000 drives

[Three rounds](journal-alloc-sizedwait-mixed.csv) rotated the
previous release, the first wait implementation and the final build
through all positions. The same 36-cycle mix verified 972,000 timed
requests, 9,000 reopens and 54,000 cross-drive denials. Compare the
[counters](journal-alloc-sizedwait-mixed-counts.csv),
[allocation sizes](journal-alloc-sizedwait-mixed-sizes.csv) and
[live samples](journal-alloc-sizedwait-mixed-live.csv).

| Median per trial | Before | First fix | Final |
| --- | ---: | ---: | ---: |
| Future size, measured separately in bytes | 160 | 272 | 160 |
| Calls/request in group ending at 255 B | 10.3242 | 9.9576 | 10.3242 |
| Calls/request in group ending at 511 B | 5.6993 | 6.0678 | 5.6993 |
| Total calls/request | 78.94 | 78.97 | 78.94 |
| Total requested B/request | 59,976 | 60,003 | 59,913 |
| Sampled peak live MiB | 279.04 | 282.10 | 265.10 |
| Live MiB at finish | 220.40 | 220.16 | 220.33 |
| Sampled peak RSS MiB | 331.33 | 335.55 | 322.25 |
| Requests/s | 24,143 | 26,331 | 21,415 |
| p99 ms | 205.83 | 142.81 | 134.91 |

The columns correspond to `nativeidleput`, `nativejoinput` and
`nativelightput`. Moving the wait restored both size groups to
the original call rates. The final build was faster in two of three
rounds but had a lower overall median rate. The observed reduction
in peak memory also varied. The repeatable gain here was the
removed allocation overhead on an ordinary put, with fewer failures
at the capacity boundary.

## Transferring the prepared block list

For a file replacement, the filesystem used to copy the prepared
extent list twice. It kept one copy for a potential conflict and
installed a second copy in the new inode. It also copied the old
file's metadata and extents when preparing and replacing a file.

We compared six implementations on the same `b02a4b06` base before
applying the changes to the newer journal. The [36 runs](journal-alloc-movelay-mixed.csv)
used six rotations, 36 cycles of the standard 1,000-drive mix,
eight rotating paths and 128 KiB HTTP reads. We verified 3,888,000
timed requests, 36,000 reopens and 216,000 denials. See the
[allocation totals](journal-alloc-movelay-mixed-counts.csv),
[size groups](journal-alloc-movelay-mixed-sizes.csv) and
[live samples](journal-alloc-movelay-mixed-live.csv).

| Variant | Calls/request | B/request | Peak live MiB | Peak RSS MiB | Requests/s | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `nativevalidator`, before | 80.27 | 59,906 | 264.28 | 319.08 | 26,953 | 95.85 |
| `nativemovelayout`, move exclusive extents | 79.57 | 59,883 | 262.51 | 317.78 | 27,517 | 98.88 |
| `nativereplayowned`, also return the layout on conflict | 77.87 | 59,646 | 264.44 | 319.11 | 29,324 | 140.12 |
| `nativepinsource`, also pin the previous inode | 77.87 | 59,445 | 264.41 | 320.17 | 33,337 | 88.38 |
| `nativepinwrite`, also replace the old leaf directly | 77.86 | 59,505 | 265.20 | 326.55 | 36,443 | 95.61 |
| `nativereturnfull`, return the layout with the final batch decision | 77.85 | 59,461 | 258.28 | 314.80 | 28,349 | 94.27 |

All figures are medians. The last design saved 2.42 allocations per
request and reduced allocated bytes in all six comparisons. Rotating
creates rarely replace an existing file, so the last three designs
are close on these measures. Their timing results varied. Returning
the layout only with the final decision avoids keeping a second
copy in the caller even when an optimistic multi-writer batch can
retry. The batch retains its own original across intermediate
compare-and-swap attempts. An exclusive writer moves the extents
on its one publication attempt.

### Replacements with allocation counters

Each [writer trial](journal-alloc-writer-meter-laymove.csv)
ran on one private drive with a 12-entry, 768 KiB block cache and
paired checkpoints. The two builds were `nativevalidator` and
`nativereturnfull`. We measured 106,496 PUTs over 80 trials and
verified 1,320 final files after reopening. The [size groups](journal-alloc-writer-buckets-laymove.csv)
separate allocation and reallocation counts. The larger files
were 128 KiB. All cases requested page reuse after 64 KiB apart
from the 32-block case, which used 2 MiB.

| Writers and path layout | Chunk | Pairs | Median calls/PUT | Median allocated B/PUT | Median p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| One | 16 KiB | 4 | 313.23 → 267.89 | 723,768 → 722,503 | 1.25 → 1.26 |
| 32 separate paths | 16 KiB | 6 | 275.45 → 230.70 | 772,798 → 764,114 | 17.07 → 18.00 |
| 32 on one path | 16 KiB | 6 | 309.95 → 265.60 | 743,621 → 731,281 | 22.89 → 23.67 |
| One | 64 KiB | 4 | 162.32 → 141.33 | 704,995 → 700,394 | 1.09 → 1.06 |
| 32 separate paths | 64 KiB | 6 | 143.91 → 122.51 | 746,657 → 744,160 | 13.99 → 13.08 |
| 32 on one path | 64 KiB | 6 | 160.22 → 139.02 | 712,221 → 712,935 | 16.89 → 18.10 |
| 32 separate paths, 4 KiB files | 64 KiB | 4 | 120.39 → 103.87 | 45,796 → 42,906 | 11.51 → 12.52 |
| 32 separate paths, 32 blocks each | 4 KiB | 4 | 794.40 → 658.58 | 882,999 → 871,380 | 25.10 → 26.95 |

Every pair reduced allocation calls. Bytes per PUT rose slightly
on one shared-path workload, and p99 rose on most instrumented
workloads. We checked the release builds separately.

### Mixed requests with counters disabled

We built `movedreply` by adding the last layout change set to
`a1e51e86` (`joinlight`). Four [rotations of four builds](journal-alloc-frameandlayout-mixed.csv)
covered 1,728,000 requests, 16,000 successful reopens and 96,000
cross-drive denials. Two slots used the **same** `28772bb6`
server binary under different names. Each build ran in all four
positions. This comparison includes the download, block ID, scan
and full-pack changes since that release. The next writer comparison
isolates the layout implementation.

| Server | Median requests/s | First two seconds | Including setup | p99 ms | GET p99 ms | Sampled peak RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `scanreply` | 28,196 | 27,419 | 21,807 | 102.55 | 39.72 | 318.94 |
| `repeatscanreply`, same binary | 27,213 | 26,431 | 21,049 | 111.49 | 34.50 | 322.90 |
| `nextframe`, `cb738d56` | 26,291 | 25,761 | 20,046 | 114.88 | 34.04 | 313.20 |
| `movedreply` | 27,959 | 27,358 | 21,430 | 98.73 | 41.09 | 308.06 |

See [client progress](journal-alloc-frameandlayout-clients.csv),
[host samples before each run](journal-alloc-frameandlayout-mixed-pre.csv)
and [host activity during each run](journal-alloc-frameandlayout-mixed-host.csv).
The three rate columns use requests per second. Compared with the
mean of the two identical controls in each round, peak RSS fell
in all four rounds by a median 4.54%. The candidate beat that rate
in one of four rounds, with a median difference of −3.68%.
GET p99 usually rose. Each series has four observations. Variance
between the identical controls precludes a strong speed conclusion.

### Replacing 128 KiB files without allocation counters

The [first 40 runs](journal-alloc-writers-layoutmovedreply.csv)
compared `joinlight` and `movedreply` in alternating order.
All four single-path, writer-only pairs at 16 KiB chunks got
slower. The medians went from 2,091 to 1,918 PUTs/s. We therefore
ran [48 more 16 KiB cases](journal-alloc-writers-secondlayout.csv)
including separate files, and retained the first results. The
second group alone went from 2,823 to 3,237 PUTs/s on that path.
All runs used 32 writers. Four readers, where present, read the
same file. Checks covered 360,448 PUTs, 252,878 overlapping
GETs and 832 final files after reopening.

| Chunk and paths | Pairs | Median PUTs/s | Median paired change | Faster pairs | Median p99 ms | Median paired p99 change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB, one | 12 | 2,158 → 2,410 | −1.68% | 5 | 28.52 → 28.54 | +4.25% |
| 16 KiB, one with readers | 12 | 1,460 → 1,485 | +4.09% | 7 | 40.35 → 39.29 | −1.10% |
| 16 KiB, separate | 8 | 3,460 → 3,330 | −4.19% | 3 | 24.09 → 24.01 | −6.50% |
| 64 KiB, one | 4 | 1,780 → 1,957 | +10.83% | 4 | 49.84 → 36.22 | −10.23% |
| 64 KiB, one with readers | 4 | 1,819 → 2,060 | +4.55% | 4 | 50.64 → 30.74 | −25.89% |
| 64 KiB, separate | 4 | 5,099 → 5,559 | +12.82% | 3 | 21.27 → 13.82 | −29.18% |

The rates and latencies are medians by build. The percentages use
the median of within-pair changes. These measures can differ when
both builds run faster or slower together. With overlapping GETs,
the median paired read rate changed by −0.62% at 16 KiB and +2.45%
at 64 KiB. We kept the layout change for the consistent reduction
in allocation calls. The release results depend on the storage
chunk size, scheduling and reader load.

### Disk limits, concurrent readers and guarded writes

Both release builds accepted every ordinary PUT from 32 writers
[without readers](journal-alloc-guards-transferalone.csv), 12,288
in all. With [four readers](journal-alloc-guards-transferread.csv),
`joinlight` accepted 6,143 of 6,144 and `movedreply` accepted
6,140 of 6,144. All five 507 responses were on 16 KiB chunks
with room for only two versions. None occurred with six or 64
versions. The readers verified 53,770 GETs. This test keeps
the default 64 KiB HTTP read buffer, so each 128 KiB download
can keep a previous version live while a writer replaces it.

The two sets also covered 128 conditional races with a single
winner each, 3,968 rejected contenders, 16 interrupted uploads,
32 intentionally oversized writes that received 507 and 48
successful restart checks. With 32 private drives and [442 pages
per drive](journal-alloc-shiftlong.csv), all eight 256-cycle
trials passed. We verified 196,608 mixed requests, 256 reopens
and 1,536 denials across these separate-drive runs.

## Sharing immutable blocks between HTTP, the journal and the cache

We started with `8bbdae77`. When a small whole-file PUT already
owns an exact-size buffer, the filesystem can pass it on to the
journal and cache. A borrowed PUT can also share a copy between
the queue and the cache. Pending copies must fit both the cache
byte and entry budgets. A full budget keeps the ordinary path.
The journal still admits work by pages and answers after sync.
The cache still checks delete generations before insertion.

On GET, a short, dense file can use up to eight complete resident
blocks. An immutable owner keeps each frame valid through writes
to the socket, even after eviction or unlink. Misses, holes, partial
blocks and expired read leases take the regular read path. The
index stores the hot entry directly in eviction order and avoids
copying each candidate ID during a collision.

The [mixed runs](journal-alloc-combinedio-mixed.csv) covered
3,888,000 timed requests, 36,000 drive reopens and 216,000 denied
requests. Six rotations placed each build in each position once.
Each trial ran 36 cycles per drive on 1,000 separate drives with
eight rotating paths, 64 KiB storage chunks, 128 KiB HTTP reads,
paired checkpoints, reuse after 64 KiB and 12 cache entries
(768 KiB) per drive. We measured [allocation totals](journal-alloc-combinedio-mixed-counts.csv),
[size classes](journal-alloc-combinedio-mixed-sizes.csv) and
[live bytes](journal-alloc-combinedio-mixed-live.csv). The table
gives medians with counters enabled.

| Variant | Calls/request | B/request | Peak live MiB | Peak RSS MiB | Requests/s | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `nativemovedreply`, before | 76.52 | 59,564 | 259.71 | 317.40 | 30,245 | 107.99 |
| `nativeoutonly`, share resident GETs | 75.96 | 57,105 | 264.72 | 320.04 | 31,795 | 102.31 |
| `nativeputshare`, share queued blocks with the cache | 76.16 | 53,121 | 256.58 | 303.21 | 24,275 | 154.84 |
| `nativeinonly`, also transfer single-block PUTs | 74.80 | 50,984 | 260.82 | 317.70 | 29,205 | 113.51 |
| `nativeinout`, both GET and PUT changes | 74.28 | 48,546 | 257.71 | 311.34 | 30,283 | 92.38 |
| `nativeinoutmap`, both plus the cache index | 73.77 | 48,350 | 254.25 | 309.73 | 32,126 | 99.03 |

The last build reduced allocation calls and bytes in every round,
saving 2.75 calls and 11,213 bytes per request at the medians.
Allocation volume fell 18.8%. Sampled peak RSS fell 2.4%, with
five of six pairs using less. A byte allocated and released many
times counts each time in volume. Peak memory counts only what
coexists at a sample. The queue-only change cost throughput in
all six comparisons. In the complete change, three of six rounds
improved throughput and the median paired change was −1.4%.

### Repeated PUTs on one drive

The [writer profiles](journal-alloc-writer-meter-cachewrites.csv)
compare the first and last builds in alternating order. Across 80
trials we measured 106,496 PUTs and verified 1,320 files after
restart. All use the same block cache. Files are 128 KiB unless
specified. The 32-block case requests reuse at 2 MiB. Others request
it at 64 KiB. See the [allocation size groups](journal-alloc-writer-buckets-cachewrites.csv).

| Writers and paths | Chunk | Pairs | Calls/PUT | Allocated B/PUT | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| One | 16 KiB | 4 | 243.00 → 230.36 | 681,045 → 550,852 | 0.87 → 0.85 |
| One | 64 KiB | 4 | 135.54 → 135.98 | 661,639 → 524,561 | 0.55 → 0.85 |
| 32 separate | 16 KiB | 6 | 208.55 → 208.48 | 704,269 → 676,806 | 18.59 → 16.01 |
| 32 separate | 64 KiB | 6 | 117.03 → 118.69 | 697,156 → 646,374 | 8.63 → 10.88 |
| 32 shared | 16 KiB | 6 | 239.76 → 227.37 | 707,674 → 572,365 | 16.64 → 15.66 |
| 32 shared | 64 KiB | 6 | 132.89 → 132.82 | 689,560 → 563,395 | 12.61 → 16.30 |
| 32 separate, 4 KiB files | 64 KiB | 4 | 102.18 → 94.92 | 45,313 → 36,374 | 7.69 → 7.60 |
| 32 separate, 32 blocks | 4 KiB | 4 | 531.45 → 529.47 | 791,047 → 795,017 | 47.92 → 29.56 |

Allocated bytes fell in 37 of 40 pairs. At 64 KiB per chunk, 32
writers on separate paths saved about 50 KiB per PUT, but made
more allocation calls and had higher p99 latency. With 32 blocks
per file the cache cannot hold a full file. Allocated bytes rose
in three of four pairs. We measured the release builds separately.

### Release timings with two copies of each server

The [16 mixed runs](journal-alloc-shareboth-mixed.csv) repeated
the same 36-cycle workload in four rotations. Each executable
appeared twice per round, with matching SHA-256s. Across the
set we verified 1,728,000 requests, 16,000 reopens and 96,000
denials. The [client results](journal-alloc-shareboth-clients.csv)
include rates per client. For each label we show medians over
its four positions. The first two rate columns are requests/s
in the first two seconds and over setup plus timed service.

| Variant | First two seconds | Including setup | Peak RSS MiB | Requests/s | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| `movedreply`, before | 35,416 | 27,633 | 316.66 | 35,843 | 96.91 |
| `repeatlayout`, same as before | 24,518 | 21,128 | 312.32 | 28,471 | 112.72 |
| `inoutmap`, shared buffers | 25,124 | 19,071 | 319.09 | 24,521 | 143.19 |
| `repeatshare`, same shared build | 33,764 | 24,273 | 306.65 | 34,748 | 84.87 |

Pooling the eight measurements per binary gave median rates of
31,903 and 28,836 requests/s and p99 of 100.22 and 105.92 ms.
Comparing the mean of each binary's two rates per round gave
a median paired change of −7.93%, spanning −25.02% to +35.21%.
Two rounds improved. The typical absolute change between two
runs of the *same* binary was 17.51% before and 44.16% after.
We cannot establish a throughput improvement from this test.

The [host samples](journal-alloc-shareboth-mixed-host.csv)
cover all 16 runs. Of the 15 with [preceding samples](journal-alloc-shareboth-mixed-pre.csv),
the eight lowest rates followed a median one-minute load of
19.7 and the eight highest followed 11.1. The middle run belongs
to both groups. We kept all the results.

### Readers and writers under a capacity limit

All 12,288 ordinary 128 KiB replacements [without readers](journal-alloc-guards-ownershipalone.csv)
succeeded. With [four readers and a 64 KiB read buffer](journal-alloc-guards-ownershipread.csv),
the original build returned two 507 responses and the new build
returned one across 6,144 attempts each. All three occurred at
16 KiB chunks with only two versions' worth of space, where an
open reader can pin the previous version. Both builds accepted
every PUT with room for six or 64 versions. The readers verified
113,548 GETs against the version tags.

With [128 KiB HTTP reads](journal-alloc-guards-ownershipwhole.csv)
a whole file can fit in one snapshot. Both builds passed all
12,288 ordinary replacements and 61,711 overlapping GETs. This
run checked correctness. The readers stop with the writers,
so the GET counts alone cannot establish a change in read rate.

Across all three tests we checked 192 conditional races with a
single winner in each, 5,952 rejected contenders, 24 interrupted
uploads, 48 deliberate oversized writes and 72 successful reopens.
On 32 separate drives we also repeated the nine-file limit of 442
pages per drive. All [five 64-cycle pairs](journal-alloc-tightio.csv)
and [four 256-cycle pairs](journal-alloc-cachelong.csv) passed,
covering 258,048 timed requests, 576 reopens and 3,456 denials.

### Replacement latency with 32 writers

In the [initial pairs](journal-alloc-writers-ownedinoutmap.csv)
at 16 KiB per chunk, PUT rate with four readers fell in all four
pairs and p99 increased. We ran [eight more pairs](journal-alloc-writers-secondowner.csv)
per 16 KiB case. Seven of the additional eight shared-file pairs
with readers improved in rate. The table includes both sets. We
verified 360,448 PUTs, 276,675 overlapping GETs and 832 reopened
files across 88 trials. Each writer used a persistent connection
and issued one 128 KiB PUT at a time.

| Chunk and paths | Pairs | Median PUTs/s | Median paired change | Faster pairs | Median p99 ms | Median paired p99 change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB, one | 12 | 2,541 → 2,832 | +0.40% | 6 | 38.01 → 24.16 | −18.61% |
| 16 KiB, one with readers | 12 | 2,206 → 2,253 | +1.21% | 7 | 29.87 → 24.23 | +2.33% |
| 16 KiB, separate | 8 | 3,379 → 3,643 | +3.18% | 4 | 28.55 → 22.85 | −15.18% |
| 64 KiB, one | 4 | 3,865 → 3,886 | +2.87% | 3 | 15.20 → 17.38 | −6.11% |
| 64 KiB, one with readers | 4 | 3,152 → 3,350 | +4.28% | 4 | 20.74 → 14.89 | −17.02% |
| 64 KiB, separate | 4 | 7,467 → 8,155 | +9.48% | 3 | 11.69 → 7.27 | −19.02% |

At 16 KiB the paired p99 change with readers was still positive,
even though the median p99 by build fell. These summaries can
differ because each pair experienced different load. The median
paired change in GET rate was −0.50% at 16 KiB and +0.86% at 64
KiB. We kept the shared owners for their consistent reduction
in bytes allocated per mixed request.

## Submitting a replacement's blocks together

At `c4f34564` the filesystem could start eight 16 KiB puts for a
128 KiB file. The journal worker could already be syncing the first
few blocks before the caller submitted the others. We tested
submitting all of them in one turn. Each drive and the worker pool
must first have room for all the pages, including any rounding per
block. The worker retains these permits even if the caller leaves.
It replies once after sync, with all block IDs in order or an error.
The publication step still requires the full response.

The filesystem tries this for a dense replacement with 2–64 fixed
chunks including any short tail, up to 8 MiB. Sparse files, partial
edits, unsupported stores and larger writes keep their existing
paths. Under contention the caller can overlap up to 256 KiB of
hashing with a previous sync. The block cache can share the queued
buffers if it has budget for the whole group.

### Where latency changed

We instrumented `inoutmap` and `busycohort` as `cachediag` and
`cohortdiag`. The [88 runs](journal-alloc-queue-writers-barrier.csv)
recorded [worker events](journal-alloc-queue-writers-barrier-events.csv)
and [server timings](journal-alloc-queue-writers-barrier-phases.csv)
for 344,064 PUTs. Checks covered 123,632 concurrent reads and 944
files after restarting. All four pairs per row kept the 12-entry
cache, paired checkpoints and reuse after 64 KiB. The following
medians use 128 KiB files and 16 KiB blocks. Times are means over
requests within each trial, then medians over trials, in ms.
Each PUT still wrote eight blocks.

| Writers and paths | Block syncs/PUT | Path wait ms | Block stage ms | Publish stage ms |
| --- | ---: | ---: | ---: | ---: |
| 1 | 1.903 → 1.000 | 0.001 → 0.001 | 0.336 → 0.299 | 0.149 → 0.133 |
| 8 separate | 0.492 → 0.444 | <0.001 → 0.001 | 1.099 → 0.932 | 0.274 → 0.318 |
| 32 separate | 0.179 → 0.158 | <0.001 → <0.001 | 2.653 → 1.814 | 0.329 → 0.311 |
| 32 on one path | 2.000 → 1.000 | 8.423 → 8.521 | 0.195 → 0.195 | 0.065 → 0.067 |
| 32 on one path with four readers | 1.993 → 1.000 | 12.774 → 11.539 | 0.262 → 0.226 | 0.098 → 0.093 |

Independent writers can share a sync, so each can average less
than one. At 32 writers on separate paths the mean block stage
fell 0.839 ms. The slowest 1% still showed long stalls. Their
mean block stage rose from 8.328 to 13.567 ms. At eight writers,
instrumented p99 rose from 7.21 to 13.21 ms. At 64 KiB chunks
and 32 independent writers, block syncs per PUT actually rose
from 0.226 to 0.284, though the block stage fell from 1.651 to
1.220 ms.

On a shared path a later PUT waits while the current one
checks conditions, publishes and looks up its ETag. At 32 writers
the path wait alone took 8.521 of 8.841 ms without readers and
11.539 of 12.254 ms with readers. Combining block writes leaves
that serialization in place.

### Release writers and allocation costs

We measured [40 alternating trials](journal-alloc-writers-samebusycohort.csv)
and [48 more at 16 KiB](journal-alloc-writers-secondsync.csv) with
the diagnostics disabled. The two builds completed 360,448 PUTs
and 266,646 overlapping GETs. We checked 832 final files after
restart. There were 32 persistent writers. Shared-path cases with
readers used four more connections. Percentages compare the two
servers within each pair before taking the median.

| Chunk and paths | Pairs | Median PUTs/s | Median paired change | Faster pairs | Median p99 ms | Median paired p99 change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB, one | 12 | 3,636 → 3,753 | +4.14% | 9 | 13.63 → 12.75 | −8.09% |
| 16 KiB, one with readers | 12 | 2,294 → 2,441 | +5.17% | 9 | 22.05 → 18.59 | −11.42% |
| 16 KiB, separate | 8 | 5,276 → 7,005 | +38.72% | 8 | 13.64 → 9.88 | −28.00% |
| 64 KiB, one | 4 | 3,252 → 4,071 | +25.83% | 4 | 20.30 → 12.77 | −36.21% |
| 64 KiB, one with readers | 4 | 3,040 → 3,183 | +2.32% | 4 | 19.38 → 20.34 | +2.04% |
| 64 KiB, separate | 4 | 6,445 → 6,867 | +2.62% | 3 | 13.26 → 10.43 | −4.80% |

Throughput improved in all eight 16 KiB separate-path pairs. With
readers, median paired GET throughput rose 3.90% at 16 KiB and
fell 2.90% at 64 KiB. The largest paired p99 reduction on one
path at 64 KiB had only four pairs. That case went the other
way with diagnostics enabled, from 12.01 to 22.62 ms.

The [allocator trials](journal-alloc-writer-meter-sharedsync.csv)
and [size groups](journal-alloc-writer-buckets-sharedsync.csv) use
`nativeinoutmap` and `nativebusycohort`. We verified 106,496 PUTs
and 1,320 files across 80 trials. As in the previous writer
comparison, the 32-block case requested reuse at 2 MiB. Files
were 128 KiB unless specified.

| Writers and paths | Chunk | Pairs | Calls/PUT | Allocated B/PUT | Peak live MiB | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| One | 16 KiB | 4 | 230.61 → 195.02 | 532,481 → 516,807 | 0.69 → 0.71 | 0.50 → 0.47 |
| One | 64 KiB | 4 | 136.38 → 127.08 | 523,561 → 517,670 | 1.40 → 1.25 | 0.45 → 0.46 |
| 32 separate | 16 KiB | 6 | 208.44 → 166.83 | 672,395 → 691,267 | 15.13 → 15.69 | 11.88 → 8.44 |
| 32 separate | 64 KiB | 6 | 118.57 → 112.01 | 644,341 → 639,102 | 16.58 → 14.26 | 8.92 → 7.55 |
| 32 shared | 16 KiB | 6 | 227.41 → 191.79 | 567,974 → 557,943 | 13.88 → 13.84 | 8.64 → 8.39 |
| 32 shared | 64 KiB | 6 | 134.16 → 123.94 | 548,042 → 545,728 | 14.21 → 13.99 | 8.14 → 8.45 |
| 32 separate, 4 KiB files | 64 KiB | 4 | 95.21 → 95.32 | 36,451 → 36,352 | 1.32 → 1.31 | 6.72 → 6.63 |
| 32 separate, 32 blocks | 4 KiB | 4 | 528.29 → 343.24 | 783,021 → 710,960 | 16.34 → 15.34 | 18.04 → 20.82 |

All 36 multi-block pairs reduced allocation calls. Allocated
bytes rose in five of six 16 KiB separate-path pairs. Large
allocations accounted for most of that increase. The median
per PUT in that size group went from 639,793 to 666,114 bytes.
The single-block control used almost the same number of calls.
At 32 blocks per PUT, allocation calls fell 35% but median p99
rose by 2.78 ms.

### Failure checks for grouped PUTs

When a group could store only a prefix, the journal returned
a space error. A regression test reads the prior block, runs a
reuse scan and verifies a subsequent write. Other tests cover
cancellation during sync, incomplete provider responses, pages
for empty or misaligned buffers and cache budget exhaustion.

With 32 writers and [no readers](journal-alloc-guards-togetheralone.csv)
both builds accepted every ordinary replacement, 18,432 in all.
With [four readers](journal-alloc-guards-togetherread.csv) the two
servers accepted 9,209 and 9,213 of 9,216 attempts respectively.
All ten 507 responses occurred with 16 KiB chunks and room for
only two versions. Every one of 130,833 overlapping GETs matched
the returned version. The two tests included 192 single-winner
conditional races, 5,952 refused contenders, 24 interrupted bodies,
48 intentional space errors and 72 verified restarts.

In [six pairs at 442 pages per drive](journal-alloc-blockbarrier.csv)
both servers passed all 256 cycles on each of 32 private drives.
We checked 294,912 mixed operations, 384 reopens and 2,304 denials.

## ETags and how long headers keep a socket buffer live

The filesystem already owns a 32-character tag. Leaving two bytes
for the quotes lets the HTTP server reuse the string. A comparison
can borrow an existing validator and a single conditional header.
Multiple field lines still form a single list. A regression test
checks a driver tag containing a comma, which the server accepted
but previously split in the middle when matching a precondition.
The parser now separates list members at commas outside quotes.

The header experiment releases the URI and, for an ordinary read
or delete, the headers after authentication and routing. A second
variant does this on PUT with a declared size of at most 16 KiB
too, preserving the length and the refusal behavior for
`Expect: 100-continue`. Conditional and range requests keep their
header values. The goal is to let the socket reuse its allocation
sooner, before publication or a slow storage operation.

Each of the [25 runs](journal-alloc-cutpairs-mixed.csv) used the
same 36 cycles per client with 1,000 drives and eight rotating
paths. All five builds ran once in each position. Across these
runs we verified 2,700,000 requests, 25,000 reopens and 150,000
denials. See the [counters](journal-alloc-cutpairs-mixed-counts.csv),
[size groups](journal-alloc-cutpairs-mixed-sizes.csv) and
[live samples](journal-alloc-cutpairs-mixed-live.csv).

| Variant | Calls/request | B/request | Peak live MiB | Peak RSS MiB | Requests/s | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `nativeinoutmap`, before grouped PUTs | 73.76 | 48,313 | 257.05 | 313.64 | 22,934 | 245.01 |
| `nativebusycohort`, grouped PUTs | 73.50 | 48,235 | 252.72 | 307.94 | 22,463 | 155.67 |
| `nativecohorttags`, reuse ETags | 70.84 | 48,217 | 258.31 | 311.92 | 26,656 | 125.83 |
| `nativecohortreads`, also release GET and DELETE headers | 70.83 | 48,216 | 251.98 | 303.31 | 28,163 | 121.55 |
| `nativecohorttrim`, also release small PUT headers | 70.77 | 48,190 | 245.00 | 284.00 | 22,371 | 156.81 |

The ETag change alone saved 2.66 calls per request at the medians.
Releasing headers changed very little in cumulative bytes. Compared
with grouped PUTs alone, both header variants reduced sampled peak
RSS in all five rounds. The small-PUT variant had lower peak live
bytes in four rounds. At the end of the timed window it held 218.64
MiB, close to the 218.07 MiB of the grouped build.

### The same mix without allocation counters

[Eight rounds](journal-alloc-headroom-mixed.csv) placed each server
twice in each position. The runs checked 3,456,000 requests, 32,000
reopens and 192,000 denials. The [client rows](journal-alloc-headroom-clients.csv)
show the spread across drives. Rates below are requests per second.

| Variant | First two seconds | Including setup | Peak RSS MiB | Requests/s | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| `busycohort`, grouped PUTs | 27,224 | 23,718 | 305.12 | 28,841 | 110.83 |
| `cohorttags`, reuse ETags | 26,004 | 24,291 | 312.16 | 30,244 | 106.31 |
| `cohortreads`, also release GET and DELETE headers | 26,086 | 23,652 | 305.99 | 28,519 | 113.93 |
| `cohorttrim`, also release small PUT headers | 32,855 | 24,547 | 302.41 | 34,598 | 82.89 |

The small-PUT variant led the grouped build on throughput in five
rounds and on p99 in six. Median paired changes were +14.33% on
throughput (range −4.09% to +48.19%), −20.50% on p99 and −1.88% on
sampled peak RSS. Including setup left just +0.69% at the median of
the paired changes with four wins. Differences of column medians
and medians of paired differences need not agree.

The [host samples](journal-alloc-headroom-mixed-host.csv) and
[31 preceding windows](journal-alloc-headroom-mixed-pre.csv)
show compression and swapping. The first run has no preceding
window. The eight slowest and eight fastest runs with a preceding
window had respective median rates of 25,348 and 36,375 requests/s
across variants. Treat this as a noisy timing check. The clear
allocation result is fewer calls to construct validators.

### Where the server still allocates

We ran three rotations with a separate macOS build that sampled
up to 36 return addresses after an allocation. The [nine trials](journal-alloc-currentcost-mixed.csv)
counted 71,633,617 calls over 972,000 requests. The [stack groups](journal-alloc-currentcost-mixed-stacks.csv)
cover 211,399 samples with no lost records. The sampling probability
was 1/512 below 1 KiB, 1/128 from 1 KiB, 1/32 from 8 KiB and 1/8
from 64 KiB. We multiplied each sample by the inverse probability
and divided group totals by requests across all three runs of a
build. Optimizations can inline a callee into its parent. Use these
group estimates to locate large costs. For totals use the
[allocation counts](journal-alloc-currentcost-mixed-counts.csv),
[size classes](journal-alloc-currentcost-mixed-sizes.csv) and
[live samples](journal-alloc-currentcost-mixed-live.csv).

| Build | Median calls/request | Median B/request | HTTP receive B/request | Block writes B/request | File snapshot B/request | Pack reads B/request |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `nativetracesources`, 8bbdae77 | 76.53 | 59,559 | 18,287 | 13,266 | 6,391 | 4,456 |
| `nativetraceowners`, c4f34564 | 73.79 | 48,328 | 18,202 | 4,648 | 4,234 | 4,411 |
| `nativetracetagged`, grouped PUTs and ETag changes | 70.76 | 48,280 | 18,268 | 4,694 | 4,234 | 4,463 |

HTTP receive covers `BytesMut::reserve_inner` with Hyper reading
from the socket. Block writes combine the individual journal and
cache PUTs with the shared, queued and grouped block calls. The
biggest byte reduction came from sharing immutable block data.
In the last build, HTTP receives accounted for about 38% of all
requested bytes. In contrast, `NodeMap::get_mut` accounted for
about 9.11 calls per request and just 656 bytes. This distinction
matters when deciding between reducing allocation count and
reducing memory traffic. Neither measures resident memory.

### Validators under contention

The [instrumented writer runs](journal-alloc-writer-meter-tagwrites.csv)
compare `nativebusycohort` and `nativecohorttrim` on the same drive.
The files were 128 KiB except where marked. Each pair alternated
which build ran first. We counted 106,496 PUTs and checked 1,320
files after restart. The [size breakdown](journal-alloc-writer-buckets-tagwrites.csv)
keeps the allocation, zeroed allocation and resize counts separate.

| Writers and paths | Chunk | Pairs | Calls/PUT | Allocated B/PUT | Peak live MiB | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| One | 16 KiB | 4 | 194.87 → 190.93 | 550,519 → 544,264 | 0.80 → 0.84 | 0.95 → 1.06 |
| One | 64 KiB | 4 | 126.96 → 123.03 | 519,503 → 514,401 | 1.37 → 1.08 | 0.67 → 0.64 |
| 32 separate | 16 KiB | 6 | 168.65 → 164.90 | 700,530 → 696,440 | 16.10 → 16.79 | 18.45 → 14.31 |
| 32 separate | 64 KiB | 6 | 111.81 → 107.65 | 636,985 → 635,846 | 12.98 → 12.71 | 6.77 → 7.98 |
| 32 shared | 16 KiB | 6 | 191.66 → 187.67 | 563,697 → 561,938 | 14.31 → 13.82 | 15.95 → 15.02 |
| 32 shared | 64 KiB | 6 | 123.76 → 119.46 | 550,672 → 557,221 | 14.81 → 15.38 | 13.77 → 11.26 |
| 32 separate, 4 KiB files | 64 KiB | 4 | 94.71 → 90.75 | 36,215 → 36,292 | 1.34 → 1.18 | 7.15 → 6.87 |
| 32 separate, 32 blocks | 4 KiB | 4 | 343.13 → 339.61 | 712,905 → 715,305 | 15.97 → 16.85 | 21.55 → 18.96 |

All eight cases saved 3.5 to 4.3 calls at the medians. The
reduction on large PUTs comes from the validator path. Those PUTs
still keep the body headers. Requested bytes and peak live bytes
did not consistently go down.

Both servers accepted all 12,288 replacements
[without readers](journal-alloc-guards-taggedalone.csv). With
[four readers](journal-alloc-guards-taggedread.csv), the grouped
build completed 6,141 of 6,144 attempts and the header build
completed all 6,144. The three 507 responses were at 64 KiB
chunks with room for just two versions. We verified 125,904
overlapping GETs. Across the two runs, 128 races with matching
validators each had one winner and 31 refusals. Checks also
covered 16 interrupted uploads, 32 deliberate out-of-space
responses and 48 reopens.

### Rechecking the release server with 32 writers

[The first 40 runs](journal-alloc-writers-taggedcohorttrim.csv)
suggested a p99 regression at 64 KiB when all writers replaced
one file. We ran [104 additional trials](journal-alloc-writers-retestheaders.csv)
with the same binaries before deciding on the change. These
measurements exclude the allocation counters. Every PUT replaced
128 KiB. Four readers shared the file in the cases marked with
readers. In all we checked 589,824 PUTs, 388,902 overlapping
GETs and 1,384 files after restart.

| Chunk and paths | Pairs | Median PUTs/s | Median paired change | Faster pairs | Median p99 ms | Median paired p99 change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB, one | 12 | 3,620 → 3,713 | +2.29% | 7 | 16.33 → 16.86 | −11.18% |
| 16 KiB, one with readers | 12 | 2,355 → 2,371 | +1.85% | 7 | 25.84 → 25.92 | −3.11% |
| 16 KiB, separate | 8 | 6,366 → 6,275 | −1.11% | 4 | 14.89 → 12.38 | −7.14% |
| 64 KiB, one | 16 | 3,349 → 3,461 | +2.17% | 9 | 20.32 → 23.62 | +2.56% |
| 64 KiB, one with readers | 12 | 2,929 → 3,146 | +1.26% | 7 | 23.16 → 17.87 | −11.82% |
| 64 KiB, separate | 12 | 7,791 → 7,914 | +3.47% | 7 | 9.73 → 10.05 | +1.74% |

For one file without readers at 64 KiB, the first four pairs had
median p99s of 10.10 and 14.21 ms. The next twelve had 28.54 and
28.20 ms. Across all sixteen, paired p99 rose by 2.56% with lower
latency in seven pairs. With readers at 64 KiB, paired PUT p99
improved 11.82% while GET throughput fell 1.22%. Separate files
at 16 KiB had a small throughput loss. The results support fewer
allocation calls, with no consistent change in replacement latency.

## Opening a file while a deletion commits

In a deterministic test on `eec436e2`, we paused metadata publication
after an unlink had decided which open handles to keep. A new open
succeeded against the still-visible file. After the delete returned,
that handle reported a link count of one. When the batch also replaced
the file just before deleting it, a read on that handle returned the
old three bytes instead of the eight bytes that the writer committed.

An exclusive mount now keeps each removed inode's final immutable
version until it installs the namespace. Under the same lock as the
swap it checks for open handles. A file opened in the gap gets the
last version with zero links. A handle that closed in the gap leaves
no retained copy. The change covers guarded unlinks, rename over
another file and writeback. Delegated and concurrent mounts keep
their existing rules for shared state and tombstones.

### Measuring the cost of removing a name

In a [local filesystem comparison](journal-alloc-deletes.csv) we used
in-memory metadata and blocks, one test thread and a system allocator
counter. No network request or durable flush is included. Each file
was read before unlink. The counter covers one warmed operation.
We disabled it for seven timed batches and used their median, then
took the median across twelve processes per build. Three builds
occupied each position four times. The table compares `cohorttrim`,
`latevec` (keep removed leaves in a vector) and `latefirst` (keep
the first leaf inline). Wins compare the third build to the first.
Times varied substantially between processes.

| Atime | Operation | KiB / blocks | Calls per operation | Requested bytes | Median µs | Faster rounds |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| NoAtime | Unlink, closed | 4 / 1 | 33 → 28 → 27 | 4,944 → 4,319 → 4,271 | 11.65 → 16.84 → 3.89 | 9/12 |
| NoAtime | Unlink, closed | 8,192 / 2,048 | 2,080 → 28 → 27 | 277,195 → 4,319 → 4,271 | 199.67 → 66.38 → 52.02 | 9/12 |
| NoAtime | Unlink, open | 4 / 1 | 41 → 34 → 33 | 7,045 → 5,620 → 5,572 | 9.20 → 17.32 → 3.99 | 8/12 |
| NoAtime | Unlink, open | 8,192 / 2,048 | 4,135 → 2,081 → 2,080 | 551,547 → 277,871 → 277,823 | 224.09 → 151.31 → 129.47 | 9/12 |
| Strict | Unlink, closed | 4 / 1 | 34 → 35 → 34 | 5,008 → 5,112 → 5,064 | 33.28 → 45.35 → 24.81 | 9/12 |
| Strict | Unlink, closed | 8,192 / 2,048 | 2,081 → 2,082 → 2,081 | 277,259 → 277,363 → 277,315 | 171.80 → 193.03 → 181.43 | 4/12 |
| Strict | Unlink, open | 4 / 1 | 42 → 41 → 40 | 7,109 → 6,413 → 6,365 | 31.01 → 47.84 → 24.86 | 10/12 |
| Strict | Unlink, open | 8,192 / 2,048 | 4,136 → 4,135 → 4,134 | 551,611 → 550,915 → 550,867 | 218.98 → 234.74 → 233.36 | 4/12 |

Keeping the first leaf inline saved one additional call. On a closed
file with 2,048 blocks, disabling atime updates exposed a reduction
from 2,080 calls to 27. Strict access times still cost 2,081 calls.
The snapshot applied the prior read's timestamp before removing the
file, copying all the block IDs for an inode about to disappear.

### Merging the pending access times after the batch

An additional regression test raised the last access time on an
open file after the delete had prepared its changes. The first fix
returned the previous time. The server now merges access times into
the surviving files after applying the replacements and unlinks.
At publication it transfers any pending access time for a removed
inode to its open handles before freeing the slot. The ordinary
snapshot path still applies the times up front.

We repeated [the comparison](journal-alloc-deltime.csv) with
`cohorttrim`, `lastlist` and `lasttimes`. The second and third
builds include the timestamp change with a vector and with inline
storage for the first leaf respectively. Counts for replacement are
after a read. Timing for replacement uses repeated writes without
an intervening read. All delete measurements follow a read.

| Atime | Operation | KiB / blocks | Calls per operation | Requested bytes | Median µs | Faster rounds |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Strict | Unlink, closed | 4 / 1 | 34 → 29 → 28 | 5,008 → 4,407 → 4,359 | 24.11 → 23.57 → 23.37 | 11/12 |
| Strict | Unlink, closed | 8,192 / 2,048 | 2,081 → 29 → 28 | 277,259 → 4,407 → 4,359 | 158.21 → 62.42 → 65.02 | 12/12 |
| Strict | Unlink, open | 4 / 1 | 42 → 35 → 34 | 7,109 → 5,708 → 5,660 | 24.38 → 23.86 → 23.69 | 11/12 |
| Strict | Unlink, open | 8,192 / 2,048 | 4,136 → 2,082 → 2,081 | 551,611 → 277,959 → 277,911 | 194.79 → 143.32 → 140.44 | 12/12 |
| Strict | Replace | 4 / 1 | 58 → 52 → 52 | 7,733 → 7,100 → 7,084 | 12.18 → 12.29 → 12.10 | 8/12 |
| Strict | Replace | 8,192 / 2,048 | 16,440 → 14,387 → 14,387 | 1,350,613 → 1,077,729 → 1,077,713 | 17,598.17 → 17,506.89 → 17,448.20 | 9/12 |

With strict access times, removing the last link to a closed
8 MiB file went from 277,259 to 4,359 requested bytes. All twelve
rounds were faster. The median time fell by 59%. When the file
was open, keeping its layout still required copying all 2,048
block IDs. Replacing it after a read saved 2,053 calls, with
little change in the time to replace it again.

### Keeping an open version without duplicating its blocks

A live handle and a second handle used for a download stayed open
across the unlink. The second handle pinned a version *after* the
unlink. We checked 4 KiB reads at varying offsets, then truncated
through the live handle and verified that the download still returned
the original bytes. The last close released the retained inode.

The [12 rounds](journal-alloc-livehandles.csv) compare `cohorttrim`,
`lasttimes` and `keepedits`. The last build shares the immutable
leaf between handles and keeps the changed link count and timestamps
separately. A write installs a new version. Each process counted one
call of each operation. Each read timing is the median of seven groups
of 16 to 512 checked reads with allocation tracking disabled. The table
shows medians across rounds and counts wins against the first build.
The two unlink and pin counts have no separate timings. The 4 KiB
and 8 MiB cases have one and 2,048 blocks respectively.

| Atime | Operation | File KiB | Calls per operation | Requested bytes | Median µs | Faster rounds |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Strict | Unlink | 4 | 42 → 34 → 29 | 7,116 → 5,667 → 4,538 | — | — |
| Strict | Read | 4 | 9 → 9 → 4 | 2,121 → 2,121 → 1,600 | 0.85 → 0.85 → 0.76 | 12/12 |
| Strict | Pin version | 4 | 18 → 18 → 12 | 2,337 → 2,337 → 1,624 | — | — |
| Strict | Read pinned version | 4 | 4 → 4 → 4 | 1,600 → 1,600 → 1,600 | 0.73 → 0.72 → 0.72 | 10/12 |
| Strict | Unlink | 8,192 | 4,136 → 2,081 → 29 | 551,618 → 277,918 → 4,538 | — | — |
| Strict | Read | 8,192 | 2,056 → 2,056 → 4 | 274,372 → 274,372 → 1,600 | 52.59 → 52.61 → 1.14 | 12/12 |
| Strict | Pin version | 8,192 | 2,065 → 2,065 → 12 | 274,588 → 274,588 → 1,624 | — | — |
| Strict | Read pinned version | 8,192 | 4 → 4 → 4 | 1,600 → 1,600 → 1,600 | 10.95 → 10.93 → 0.84 | 12/12 |

At 8 MiB the live read went from 274,372 requested bytes to 1,600.
The count for reading an already pinned version was unchanged.
These are local memory-store operations. The server comparison
below includes the costs of storage and HTTP.

### Keeping other names on a delegated drive

We reproduced a separate failure on `eec436e2` using a file-backed
SQLite drive checked out at its root. With two hard links to a file
and no open handles, removing one link proposed a namespace without
the inode. The remaining name was invalid. Validation refused the
operation with `EACCES` and kept the old namespace intact.

All three ownership modes now stop after updating the parent and
the link count when another name survives. A test removes one link,
then renames a different file over a second link. It checks the
inode, link count and contents through the remaining name, plus the
new contents at the replaced path. The rules for keeping shared
zero-link files still apply on the last unlink.

### Allocation counts across 1,000 drives

[Six rounds](journal-alloc-swapcost-mixed.csv) put each server in
each position twice. All used the same 36-cycle HTTP mix and
per-drive cache. We verified 1,944,000 requests, 18,000 reopens and
108,000 expected denials. The [Rust counters](journal-alloc-swapcost-mixed-counts.csv)
recorded 134,958,136 allocation calls. The
[size breakdown](journal-alloc-swapcost-mixed-sizes.csv) measures
requests to the allocator. The [live samples](journal-alloc-swapcost-mixed-live.csv)
track memory still allocated. RSS was sampled independently.

| Variant | Calls/request | B/request | Peak live MiB | Peak RSS MiB | Requests/s | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `nativecohorttrim`, before | 70.78 | 48,302 | 246.79 | 304.21 | 32,987 | 97.73 |
| `nativelasttimes`, retain at publication | 68.74 | 48,062 | 246.19 | 307.87 | 30,622 | 91.17 |
| `nativenamedlinks`, also share open versions | 68.75 | 48,035 | 246.56 | 306.25 | 34,062 | 92.97 |

Compared with `eec436e2`, the last build saved 1,321,252 calls
across its 648,000 requests. Median paired savings were 2.87%
in calls and 0.53% in requested bytes. Both improved in all six
pairs. Peak RSS was higher in four pairs and rose 2.49% at the
median of paired changes. The open-file microbenchmarks above
exercise a different case from deleting small files after their
reads finish.

We paused between trials to free temporary build space after
trials 7 and 16. No partial trial was counted or repeated. Each
resume verified the binary hashes, commands and previous results.
Timings with the counters enabled include
measurement overhead.

### Release timing on the same drives

[Eight pairs](journal-alloc-swapcheck-mixed.csv) without allocation
counters alternated the order, four starts per binary. We verified
1,728,000 operations, 16,000 reopens and 96,000 expected denials. The
[client distribution](journal-alloc-swapcheck-clients.csv) includes
the first two seconds while all clients were active. Values below
are medians of runs on each build.

| Variant | First two seconds | Including setup | Peak RSS MiB | Requests/s | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| `cohorttrim`, before | 29,764 | 24,575 | 302.65 | 30,296 | 82.17 |
| `namedlinks`, after | 34,118 | 28,683 | 308.02 | 35,695 | 80.97 |

The median of the eight paired changes was +18.09% in requests/s
(six wins), +18.06% in the first two seconds (five) and +14.38%
including setup (six). Overall p99 fell in six pairs, with a median
change of −9.39%. Median DELETE p99 went from 81.34 to 66.64 ms.
Peak RSS rose in six pairs, with a median change of +2.01%.

Treat the magnitude cautiously. The first two runs on the prior
build were unusually slow at 21,695 and 15,913 requests/s against
34,754 and 36,939. Paired throughput changes ranged from −13.54%
to +132.13%. We retained all runs and included machine-wide load,
disk and memory activity [during each run](journal-alloc-swapcheck-mixed-host.csv)
and [before the last 15](journal-alloc-swapcheck-mixed-pre.csv).
Those samples cover unrelated processes too. This comparison is
against `eec436e2`. The original server comparison uses separate
runs.

### Replacing the same file with 32 writers

Both builds accepted all 12,288 replacements
[without readers](journal-alloc-guards-heldalone.csv). With
[four readers](journal-alloc-guards-heldread.csv), `eec436e2`
completed 6,143 of 6,144 writes. It returned one 507 at 16 KiB
chunks with space for just two versions. The new build completed
all 6,144. That single difference does not establish a change in
out-of-space behavior. We verified 145,128 overlapping GETs.
Across both sets, 128 conditional races with the same validator
had one winner each and 31 refusals. Checks also covered 16
interrupted uploads, 32 deliberate out-of-space responses and
48 reopens.

[Forty release runs](journal-alloc-writers-livenamedlinks.csv)
used the same 128 KiB replacements and four readers where marked.
The first four pairs for one file at 16 KiB showed a 5.98%
drop in PUT throughput and a 24.36% rise in p99 within pairs.
We kept those results and ran [104 more trials](journal-alloc-writers-retained.csv)
with both binaries, including separate files at 16 KiB. The table
pools the two sets.

| Chunk and paths | Pairs | Median PUTs/s | Median paired change | Faster pairs | Median p99 ms | Median paired p99 change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB, one | 12 | 3,710 → 3,432 | −5.30% | 3 | 19.44 → 20.40 | +15.25% |
| 16 KiB, one with readers | 12 | 1,977 → 1,922 | −0.82% | 4 | 31.23 → 35.75 | +3.19% |
| 16 KiB, separate | 8 | 6,665 → 6,281 | +3.02% | 5 | 16.83 → 15.98 | −28.35% |
| 64 KiB, one | 16 | 4,240 → 4,433 | +1.16% | 11 | 16.45 → 14.98 | −20.48% |
| 64 KiB, one with readers | 12 | 3,393 → 3,386 | −1.22% | 5 | 19.23 → 19.52 | −2.01% |
| 64 KiB, separate | 12 | 9,000 → 9,284 | +3.37% | 9 | 9.95 → 6.75 | −31.83% |

The 144 runs checked 589,824 PUTs and 381,619 overlapping
GETs. All 1,384 files checked after restart matched. At 16 KiB
on one file, PUT throughput was lower in nine of twelve pairs.
The median paired p99 increase was 15.25%. At 64 KiB, the same
test put the new build ahead on throughput in eleven of sixteen
pairs. With readers, GET throughput fell by 0.47% and 1.91% at
16 and 64 KiB respectively. For separate files at 16 KiB, the
median of paired rate changes was positive even though the
median of the raw rates fell. We keep the change for correct
handle contents and lower allocation costs. Shared-file PUT
performance still depends on chunk size and contention.

## Sharing file layouts during reads and handle writes

### How a separately refreshed inode affects a lookup

An inode refresh can supply a version newer than the rest of the
namespace. The old code copied that version's block IDs each time
it created a view. The new code overlays the immutable entry by
reference only while the inode still exists in the namespace. It
checks the inode number returned by the provider. The ordinary
concurrent read still holds the namespace across block I/O and
checks for changes on both sides of the read.

[The memory-store experiment](journal-alloc-overlays.csv) isolates
that local cost. It compares `ab582960` (`namedlinks`) with just
the overlay change (`overlayleaves`). In the selected case we
injected a saved version over a different file layout under the
same inode. We checked which file size appeared in the read view
and mutation snapshot. After removing the overlay, the live file
had the other contents and the pinned handle still returned the
original last 4 KiB. The plain control had no separate version.

Each process counted one allocation sample per operation, then
timed seven groups of 32 to 1,024 snapshots without counters.
The version pin was counted only. In each of 12 pairs the two
builds ran in separate processes, with each starting six pairs.
The table reports medians. The data include 128 and 512 KiB
files in addition to the sizes shown.

| View | Operation | File KiB | Calls per operation | Requested bytes | Median µs | Faster rounds |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Plain | Read view | 4 | 0 → 0 | 0 → 0 | 0.01 → 0.02 | 2/12 |
| Plain | Mutation snapshot | 4 | 3 → 3 | 388 → 388 | 0.13 → 0.13 | 7/12 |
| Plain | Pin version | 4 | 12 → 12 | 1,618 → 1,618 | — | — |
| Plain | Read view | 8,192 | 0 → 0 | 0 → 0 | 0.02 → 0.02 | 2/12 |
| Plain | Mutation snapshot | 8,192 | 3 → 3 | 388 → 388 | 0.12 → 0.12 | 5/12 |
| Plain | Pin version | 8,192 | 12 → 12 | 1,618 → 1,618 | — | — |
| Selected | Read view | 4 | 17 → 6 | 1,846 → 596 | 0.53 → 0.19 | 12/12 |
| Selected | Mutation snapshot | 4 | 17 → 6 | 1,782 → 500 | 0.54 → 0.20 | 12/12 |
| Selected | Pin version | 4 | 18 → 12 | 2,347 → 1,618 | — | — |
| Selected | Read view | 8,192 | 2,064 → 6 | 274,097 → 596 | 54.64 → 0.18 | 12/12 |
| Selected | Mutation snapshot | 8,192 | 2,064 → 6 | 274,033 → 500 | 55.65 → 0.19 | 12/12 |
| Selected | Pin version | 8,192 | 2,065 → 12 | 274,598 → 1,618 | — | — |

At 8 MiB with 2,048 blocks the selected read view went from
274,097 requested bytes to 596. The plain read view allocated
nothing on either build. This measures local handling of an
already loaded version and excludes provider round trips.

### Replacing part of a file through an open handle

To prepare a positioned write, `writerefs` pins the original inode
instead of copying its layout. When the write commits, it checks
that the contents and size still match. It combines the new layout
with current permissions, link count and access time. A write
that lost a content race starts again with the newer bytes.
A complete overwrite can keep the prepared list of blocks.
Truncation checks all extent ranges for overflow but copies only
extents before the new end of the file.

Tests pause block writes while another operation changes metadata,
replaces the contents through a hard link, or unlinks and recreates
the path. They verify both write-through and writeback. A separate
test shrinks and extends a sparse file and checks the old pinned
version after another open truncates the live file.

[The handle measurements](journal-alloc-updatehandles.csv) used
strict access times on the memory store. A second handle held the
initial version throughout. Half the cases dropped the file's last
name before any measurements. We restored the file before each
type of update, checked the last 4 KiB, then counted one call.
The timed runs disabled counters. Each reported time is the median
of 12 process medians per build. Each process timed seven groups
of one to 128 updates, with resets for truncation outside the
timed interval. `namedlinks` and `writerefs` started six pairs each.
We verified the live and pinned reads, link counts and cleanup.

| File | Operation | File KiB | Calls per operation | Requested bytes | Median µs | Faster rounds |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Named | Write last 4 KiB | 4 | 52 → 41 | 12,645 → 11,195 | 10.29 → 10.05 | 9/12 |
| Named | Replace all | 4 | 46 → 35 | 7,216 → 5,766 | 10.54 → 10.10 | 10/12 |
| Named | Truncate to 1 B | 4 | 36 → 25 | 5,446 → 4,100 | 1.58 → 1.33 | 11/12 |
| Named | Truncate to 0 B | 4 | 36 → 23 | 5,446 → 3,967 | 1.58 → 1.29 | 11/12 |
| Named | Write last 4 KiB | 8,192 | 6,192 → 2,088 | 828,374 → 282,518 | 175.71 → 61.90 | 12/12 |
| Named | Replace all | 8,192 | 18,475 → 14,370 | 1,720,603 → 1,076,395 | 17,962.31 → 17,909.90 | 6/12 |
| Named | Truncate to 1 B | 8,192 | 6,177 → 25 | 920,455 → 4,100 | 189.40 → 33.42 | 12/12 |
| Named | Truncate to 0 B | 8,192 | 6,177 → 23 | 920,455 → 3,967 | 192.85 → 33.17 | 12/12 |
| Unlinked | Write last 4 KiB | 4 | 32 → 26 | 10,625 → 9,696 | 9.60 → 9.18 | 11/12 |
| Unlinked | Replace all | 4 | 26 → 20 | 5,196 → 4,267 | 9.57 → 9.22 | 9/12 |
| Unlinked | Truncate to 1 B | 4 | 18 → 12 | 3,798 → 2,973 | 0.83 → 0.67 | 11/12 |
| Unlinked | Truncate to 0 B | 4 | 18 → 10 | 3,798 → 2,840 | 0.88 → 0.62 | 11/12 |
| Unlinked | Write last 4 KiB | 8,192 | 4,125 → 2,073 | 554,103 → 281,019 | 121.50 → 60.32 | 11/12 |
| Unlinked | Replace all | 8,192 | 16,408 → 14,355 | 1,446,332 → 1,074,896 | 18,117.31 → 18,183.73 | 7/12 |
| Unlinked | Truncate to 1 B | 8,192 | 4,112 → 12 | 646,556 → 2,973 | 141.96 → 34.83 | 12/12 |
| Unlinked | Truncate to 0 B | 8,192 | 4,112 → 10 | 646,556 → 2,840 | 138.42 → 34.52 | 12/12 |

For an 8 MiB named file, changing the last block still copied the
2,047 untouched block IDs into the new layout. Avoiding the other
two copies saved 4,104 calls and 545,856 requested bytes. Truncating
to zero used the same 23 calls at all four file sizes. A complete
8 MiB write also requested fewer bytes, with little effect on its
roughly 18 ms latency. These are costs per handle operation. The
buffered HTTP PUT benchmark exercises a separate whole-file path.

### Concurrent replacement with the handle changes

[Forty release trials](journal-alloc-writers-activewriterefs.csv)
used 32 writers, 128 KiB PUTs and, where indicated, four readers.
We compared `namedlinks` with `writerefs` in alternating order,
with 163,840 PUTs, 118,891 verified GETs and 288 checks after
restart. Each row gives both build medians and the median of
within-pair percentage changes.

| Chunk and paths | Pairs | Median PUTs/s | Median paired change | Faster pairs | Median p99 ms | Median paired p99 change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB, one | 4 | 4,082 → 4,130 | +0.26% | 2 | 17.15 → 16.77 | −2.25% |
| 16 KiB, one with readers | 4 | 2,410 → 2,588 | +2.43% | 3 | 26.32 → 22.28 | −6.39% |
| 64 KiB, one | 4 | 4,282 → 4,439 | +1.58% | 2 | 17.84 → 18.25 | +2.33% |
| 64 KiB, one with readers | 4 | 3,645 → 3,588 | −1.61% | 0 | 16.04 → 17.73 | +7.46% |
| 64 KiB, separate | 4 | 8,870 → 8,873 | +4.59% | 3 | 10.67 → 10.70 | −26.40% |

With 64 KiB chunks and four readers all four pairs lost write
throughput. The corresponding GET rate changed by a median
+0.10% and GET p99 by −0.92%. With 16 KiB chunks those changes
were +0.13% and −0.57%. The results give little evidence that
the savings for positioned writes also speed up concurrent
HTTP replacements.

### Mixed traffic after the handle changes

The same two release builds served 1,000 private drives, one
client per drive. Each trial used 36 cycles on eight paths
and 108,000 requests split evenly across PUT, GET and DELETE.
The second series reversed the starting order of the first.
All 3,456,000 requests, 32,000 drive reopen checks and 192,000
access denials passed. The first series paused after five pairs
at the free space guard. We cleared the temporary compiler cache
and finished the three remaining pairs with the same executables.
The files preserve every trial, including the slowest.

- `filepins` [requests](journal-alloc-filepins-mixed.csv), [client checks](journal-alloc-filepins-clients.csv), [pre-run samples](journal-alloc-filepins-mixed-pre.csv), [host samples](journal-alloc-filepins-mixed-host.csv)
- `refcheck` [requests](journal-alloc-refcheck-mixed.csv), [client checks](journal-alloc-refcheck-clients.csv), [pre-run samples](journal-alloc-refcheck-mixed-pre.csv), [host samples](journal-alloc-refcheck-mixed-host.csv)

| Series | Measurement | namedlinks | writerefs | Median paired change | Improved pairs |
| --- | --- | ---: | ---: | ---: | ---: |
| filepins | Requests/s | 31,144 | 29,483 | −13.94% | 3/8 |
| filepins | p99 ms | 90.89 | 101.97 | +23.45% | 2/8 |
| filepins | Peak RSS MiB | 302.37 | 308.71 | +2.32% | 3/8 |
| refcheck | Requests/s | 28,121 | 26,802 | −2.53% | 4/8 |
| refcheck | p99 ms | 111.85 | 117.71 | −0.92% | 4/8 |
| refcheck | Peak RSS MiB | 301.03 | 295.46 | −1.48% | 6/8 |
| Combined | Requests/s | 30,219 | 27,293 | −10.21% | 7/16 |
| Combined | First 2 s | 26,624 | 25,499 | +1.40% | 9/16 |
| Combined | Including setup | 23,757 | 21,788 | −6.91% | 7/16 |
| Combined | p99 ms | 102.52 | 112.20 | +9.80% | 6/16 |
| Combined | PUT p99 ms | 113.47 | 133.66 | +16.57% | 6/16 |
| Combined | GET p99 ms | 26.55 | 32.92 | +18.78% | 6/16 |
| Combined | DELETE p99 ms | 103.15 | 112.84 | +8.51% | 7/16 |
| Combined | Peak RSS MiB | 301.09 | 305.55 | −0.62% | 9/16 |

The paired changes compare the two builds within each round.
Their medians can differ from the ratio of the column medians.
The second series was closer, with four throughput wins each.
Across the 16 pairs, the change ranged from −39.53% to +30.08%.
The median was −0.07% when `namedlinks` ran first and −12.32%
when `writerefs` ran first. The opposite signs of the full-run
and first-two-second results also warrant caution. We count the
full-run decrease as a regression in this comparison and keep
`namedlinks` as a control for the next change.

## Letting writers prepare replacements of the same file together

A buffered PUT used to hold the HTTP path lock while it prepared
blocks, waited for the data and metadata barriers and looked up the
ETag. A lookup after unlocking could give the caller the tag for
a later PUT. The `tagbatch` experiment returns a tag for the
prepared layout only if its publication succeeded. If replay
changes the layout, the returned tag uses the committed blocks.
An exclusive owner can order two complete replacements of the
same inode without replaying the second one. It checks the path
and chunker and keeps the latest attributes.

This experiment admitted four unconditional buffered replacements
of a path on an uncapped local journal. A conditional write or
delete took all four permits, checked the condition again after
the preceding writes and held the permits through publication.
Only drivers that provide the exact committed tag and opt in to
overlapping writes can use the parallel path. A configured pack
limit, even a very large one, keeps the writes serialized. Other
drivers and staged uploads also keep exclusive access to the path
during HTTP publication. The HTTP gate still covers a single
drive ID and path within this server. Two aliases for one inode
can have different gates.

### First comparison with 32 writers

[The 40 release runs](journal-alloc-writers-paralleltagbatch.csv)
compare `writerefs` with `tagbatch`. Both use the same paired
journal, reuse from 64 KiB, a cache of 12 entries up to 768 KiB,
128 KiB random bodies and 4,096 PUTs per run. The reader cases
add four GET clients on the same file. There were 163,840 PUTs,
76,223 verified overlapping GETs and 288 files checked again after
restart. Each pair used the same payloads, alternating the order
of the two servers between trials.

| Chunk and paths | Pairs | Median PUTs/s | Median paired change | Faster pairs | Median p99 ms | Median paired p99 change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB, one | 4 | 3,940 → 6,204 | +51.39% | 4 | 16.62 → 10.08 | −30.25% |
| 16 KiB, one with readers | 4 | 2,447 → 4,667 | +87.44% | 4 | 21.51 → 13.50 | −37.25% |
| 64 KiB, one | 4 | 4,757 → 8,317 | +73.70% | 4 | 9.03 → 5.69 | −36.57% |
| 64 KiB, one with readers | 4 | 3,469 → 7,371 | +103.62% | 4 | 15.14 → 8.36 | −43.10% |
| 64 KiB, separate | 4 | 9,023 → 9,059 | +2.49% | 3 | 6.83 → 6.69 | −0.62% |

| Chunk and paths | Median pack KiB | Median GETs/s | GET p99 ms | Median PUTs + GETs/s | Median paired total change | More total requests/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB, one | 260 → 644 | — | — | — | — | — |
| 16 KiB, one with readers | 388 → 900 | 5,330 → 3,364 | 1.52 → 2.75 | 7,783 → 7,940 | +2.44% | 4/4 |
| 64 KiB, one | 260 → 644 | — | — | — | — | — |
| 64 KiB, one with readers | 388 → 772 | 5,117 → 2,037 | 1.69 → 4.83 | 8,586 → 9,342 | +7.08% | 4/4 |
| 64 KiB, separate | 7,748 → 7,748 | — | — | — | — | — |

All 16 same-file pairs gained PUT throughput, yet the four readers
lost throughput in every pair. With 64 KiB chunks the median
paired change for GETs was −61.02% and GET p99 increased 181.56%.
The median paired gain in combined throughput was only 7.08%.
Holding multiple pending replacements also increased the high
water mark of the reusable block file. The pack sizes here include
the header and space available for later reuse.

### Verifying the version in every reply

[The uncapped integrity runs](journal-alloc-receipts-clienttags.csv)
compared both servers twice at each chunk size, with reuse from
64 KiB and in append-only mode. Four readers overlapped 32 writers.
All 8,192 unconditional replacements succeeded. Every one of
89,072 observed reads matched the bytes of a published version
with the same ETag.

For the append-only pack we reconstructed each block ID using its
volume, offset, length and SHA-256 digest. From these IDs and the
file layout we independently computed all 4,168 ETags covering
20,840 blocks. This checked even versions overwritten before the
first GET could see them. The count includes each initial file
and the successful conditional replacements. With reuse enabled,
an overwritten block may no longer be in the pack, so the audit
there used live reads and restart checks.

In each of 128 groups, 32 writers raced either to replace a
matching ETag or create a missing file. One request succeeded
per group and 3,968 lost with HTTP 412. We closed a half-written
upload in each run and verified the final version and ETag again
after all 16 restarts.

[Limited packs with writers only](journal-alloc-guards-parallelalone.csv)
and [with four readers](journal-alloc-guards-parallelread.csv) held
two, six or 64 payloads. Without readers all 12,288 replacements
succeeded. With readers, five of 12,288 returned HTTP 507, all
with `tagbatch`, 16 KiB chunks and space for two payloads.
A reader can pin an old version while the current version takes
the remaining space. All 145,215 reads returned complete accepted
versions. All 32 deliberately oversized uploads failed as expected.
Each of the 48 volumes reopened with the last successful contents.

### What 32 writers waited for

The [instrumented runs](journal-alloc-queue-writers-servedinitial.csv)
include [per-request phases](journal-alloc-queue-writers-servedinitial-phases.csv)
and [storage events](journal-alloc-queue-writers-servedinitial-events.csv).
`servedbefore` and `servedtags` add the same clocks to `writerefs`
and `tagbatch`. The table shows the median of four trial means in
milliseconds. The server clock runs from entering the file write
handler to preparing its reply. The path interval starts after
the body is available and ends just before publication admission.
It includes the wait to enter the path gate. The individual
medians need not sum to the median total.

| Chunk and paths | Gate before | Gate after | Handler before | Handler after |
| --- | ---: | ---: | ---: | ---: |
| 16 KiB, one | 13.739 | 6.370 | 14.244 | 7.460 |
| 16 KiB, one with four readers | 14.600 | 5.103 | 15.428 | 6.541 |
| 16 KiB, separate | 0.001 | 0.001 | 4.162 | 4.906 |
| 64 KiB, one | 18.356 | 6.301 | 19.046 | 7.411 |
| 64 KiB, one with four readers | 13.042 | 4.317 | 13.792 | 5.942 |
| 64 KiB, separate | 0.001 | 0.001 | 3.914 | 3.883 |

With a single target the wait to enter the path gate dominated.
Overlapping four replacements shortened that wait, though the
block work itself took longer. On separate paths with 64 KiB
chunks the new build spent 1.26 ms entering the writer side of
page reuse and 1.50 ms preparing and storing blocks. The gate
was a negligible cost there. All 98,304 PUTs completed without
a conflict replay. We checked 43,353 GETs during writes and
544 files after restart.

A GET that streamed two 64 KiB chunks took 39 → 56 µs on the
server through closing the read handle. With 16 KiB storage
chunks it took 258 → 361 µs, largely in the two read calls.
These means omit socket completion, client scheduling and
validation. The Python client's GET p99 on 64 KiB chunks was
3.17 → 6.97 ms. The two clocks cover different work. The trace
can also include reads completed by the server before the cutoff
whose clients finished afterwards.

### Trying a larger cache shortcut

`pairreads` allowed up to two response chunks of already resident
data in a snapshot. The [second trace](journal-alloc-queue-writers-servedpair.csv),
[phases](journal-alloc-queue-writers-servedpair-phases.csv) and
[events](journal-alloc-queue-writers-servedpair-events.csv) compare
`servedtags` with this change (`servedreads`). In the four trials with
64 KiB storage chunks, 98.67% of completed server reads on the new
build used snapshots. Preparing a snapshot took 8 µs at the median
of trial means. GET p99 still went from 8.66 to 8.88 ms. With
16 KiB chunks only 13.69% used snapshots. This series covered
98,304 PUTs, 23,212 verified concurrent GETs and 544 reopen checks.

In [40 uninstrumented trials](journal-alloc-writers-hotpairreads.csv)
with 64 KiB chunks and four readers, median GET throughput was
1,750 → 1,749/s. The median paired change in combined throughput
was −2.04% and PUT p99 rose 13.37%. With 16 KiB chunks and four
readers combined throughput gained 0.69%. There were 163,840 PUTs,
35,779 verified GETs and 288 reopen checks across all cases.
We kept the one-chunk limit.

### Checking the result with a Rust client

The relative throughput of PUT and GET depends on the client.
We reran the comparison with four Tokio worker threads and
one persistent HTTP/1 connection per worker issuing requests.
A worker had only one request outstanding. Each PUT sent a
different precomputed 128 KiB payload, with the same sequence
within each pair. The client timed each request through receiving
and checking its response. It checked every GET against the exact
body and then matched its ETag to the corresponding PUT, including
GETs that finished after the last PUT. Only GETs completed by the
last PUT contribute to throughput. We also checked the last
version and tag before and after restart. There were no retries.

The first [72 trials](journal-alloc-hot-nativerace.csv)
([host counters](journal-alloc-hot-nativerace-host.csv)) used
2,048 timed PUTs per trial. The [24 lower-rate trials](journal-alloc-hot-levelrate.csv)
([host counters](journal-alloc-hot-levelrate-host.csv)) used
1,536 each. The two sets check 184,320 PUTs, 754,743 overlapping
GETs and 96 restarts. Setup including initial PUT and warm reads
was outside the timer. A target rate paces the next PUT per
worker. A delayed worker can fall behind, and latency starts when
it issues each request. There is no synthetic latency sample
for a missed slot.

All rows use 32 writers replacing one file on one paired journal.
Arrows compare the medians for `writerefs` and `tagbatch`.
Percentages are medians of changes within each pair. Parentheses
count pairs with lower PUT p99 or higher combined throughput.

| Chunks, readers, offered PUTs/s | Median PUTs/s | PUT p99 ms | Median paired p99 change (lower) | Median GETs/s | GET p99 ms | Combined/s | Median paired total change (faster) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB, 0, unlimited | 1,937 → 3,991 | 28.83 → 11.98 | −59.91% (5/6) | — | — | 1,937 → 3,991 | +115.60% (5/6) |
| 16 KiB, 4, unlimited | 1,249 → 3,284 | 49.81 → 17.25 | −65.09% (6/6) | 4,459 → 4,007 | 3.07 → 2.82 | 5,805 → 7,254 | +30.00% (6/6) |
| 16 KiB, 4, 2,000 | 1,326 → 1,998 | 48.71 → 6.68 | −88.52% (6/6) | 4,635 → 4,750 | 2.99 → 2.48 | 5,962 → 6,748 | +14.56% (5/6) |
| 64 KiB, 0, unlimited | 2,610 → 5,796 | 21.98 → 8.91 | −57.72% (5/6) | — | — | 2,610 → 5,796 | +122.83% (6/6) |
| 64 KiB, 4, unlimited | 1,584 → 5,128 | 97.42 → 9.41 | −91.72% (6/6) | 8,557 → 8,217 | 1.78 → 1.61 | 10,357 → 13,360 | +43.10% (5/6) |
| 64 KiB, 4, 2,000 | 1,677 → 1,996 | 35.50 → 3.64 | −91.39% (6/6) | 7,838 → 8,031 | 1.65 → 1.57 | 9,715 → 10,029 | +2.24% (4/6) |
| 16 KiB, 4, 768 | 768 → 768 | 20.29 → 3.88 | −44.32% (4/6) | 7,034 → 6,756 | 2.10 → 1.88 | 7,802 → 7,523 | −0.04% (3/6) |
| 64 KiB, 4, 768 | 759 → 766 | 61.07 → 11.07 | −27.52% (4/6) | 8,524 → 8,980 | 2.25 → 1.92 | 9,246 → 9,740 | +1.21% (3/6) |

The earlier build fell short of 2,000 PUTs/s in the median run
at both chunk sizes. The 768/s trials were closer to equal load.
At 64 KiB, GETs/s changed by +0.86% in the median pair and the
pack grew by 37.21%. Without pacing, GETs/s varied by workload.
At 16 KiB with readers they fell 7.20% in the median pair, with
one of six gains. At 64 KiB they rose 5.70% in the median pair,
with four gains, though the median rate was lower. The pack grew
by 98.97% in the latter case. These are tradeoffs on one hot
file. They do not establish a change to mixed throughput on
separate drives.

The free space check stopped the first series after 7, 30 and
46 trials and the second after 12. Completed trials were checked
and kept on each resume, including a write p99 of 837 ms on
`writerefs`. Host samples cover 65 of 72 and 24 of 24 trials.
The half-second host counters span the whole server run including
startup and restart. A blank delta means fewer than two samples.
They include other machine activity.

### Comparing four builds on 1,000 drives

We compared both changes separately and together against
`ab582960` (`namedlinks`). A round used all four builds, and
every build ran twice in each position across eight rounds.
Each client had its own drive and a persistent connection. The
36 cycles per client used eight rotating paths, one write, one
read and one delete per cycle. The file size mix was 70% at
4 KiB, 20% at 16 KiB and 10% at 128 KiB.

All builds used 64 KiB chunks, 128 KiB HTTP reads, 12 cache entries
up to 768 KiB, paired checkpoints and reuse after 64 KiB.
The 2 MiB limit on each block file kept same-path replacements
serialized. Each client issued one request at a time. This
comparison therefore checks the common request path, including
the tag returned at publication, without overlapping writes
on the same path.

The [32 release trials](journal-alloc-jointtags-mixed.csv) and
[per-client checks](journal-alloc-jointtags-clients.csv) cover
3,456,000 timed operations, 32,000 reopens and 192,000 expected
denials. The [pre-run](journal-alloc-jointtags-mixed-pre.csv) and
[timed host samples](journal-alloc-jointtags-mixed-host.csv) include
other programs' activity. Rates are HTTP operations per second.
Each cell gives the median across eight trials for that build.

| Variant | First two seconds | Including setup | Peak RSS MiB | Requests/s | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| `namedlinks`, pushed server | 20,734 | 16,768 | 300.52 | 23,073 | 149.60 |
| `writerefs`, handle changes | 21,270 | 17,299 | 302.92 | 22,457 | 169.08 |
| `tagfresh`, PUT changes | 24,691 | 21,159 | 298.45 | 26,590 | 135.56 |
| `tagbatch`, both | 23,505 | 18,723 | 297.87 | 25,043 | 143.23 |

Each cell below gives the median percentage change within a round
and, in parentheses, how often the second build improved. A lower
p99 or smaller peak RSS counts as an improvement.

| Change | Requests/s | p99 | GET p99 | Peak RSS |
| --- | ---: | ---: | ---: | ---: |
| `namedlinks` → `writerefs` | −0.44% (4/8) | +10.78% (4/8) | −12.29% (6/8) | +0.20% (3/8) |
| `namedlinks` → `tagfresh` | +14.40% (7/8) | −9.23% (5/8) | +3.41% (4/8) | −1.82% (6/8) |
| `namedlinks` → `tagbatch` | +10.10% (7/8) | −8.67% (5/8) | −9.17% (6/8) | −1.00% (6/8) |
| `writerefs` → `tagbatch` | +7.05% (6/8) | −21.54% (5/8) | +6.18% (2/8) | −2.78% (5/8) |
| `tagfresh` → `tagbatch` | +2.46% (6/8) | +11.46% (3/8) | −19.70% (6/8) | −0.21% (4/8) |

The PUT changes improved the rate against `namedlinks` in seven of
eight rounds with either version of the file handles. Comparing
`tagbatch` with `namedlinks`, the median paired changes were
−7.17% for PUT p99, −9.17% for GET p99 and −7.55% for DELETE p99.
The rate gain was 21.15% when `namedlinks` ran earlier and 7.52%
in the reverse order. The individual changes ranged from −0.61%
to +41.83%. These figures are specific to this run on a shared
host. The 25× comparison uses the original server in separate
trials.

`tagfresh` had the highest median rate. In the direct comparison
`tagbatch` won six of eight rounds for both throughput and GET
p99, though its overall p99 was higher in five. The median paired
change in throughput was +2.46%. The handle changes by themselves
again gave no clear gain in this workload. Their strongest benefit
was the reduction in copies when updating large files through
open handles.

### Comparing only the PUT changes with the pushed server

The [first 40 trials](journal-alloc-writers-batchbasetagfresh.csv)
and [32 more on separate paths](journal-alloc-writers-separatetagfresh.csv)
compare `namedlinks` with `tagfresh` using the Python client.
Both builds used 32 writers and identical journal settings as
in the first comparison above. We checked 294,912 PUTs, 72,545
concurrent GETs and 1,312 files after restart.

| Chunk and paths | Pairs | Median PUTs/s | Median paired change | Faster pairs | Median p99 ms | Median paired p99 change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB, one | 4 | 2,275 → 4,269 | +90.43% | 4 | 23.78 → 12.74 | −43.61% |
| 16 KiB, one with readers | 4 | 1,491 → 3,277 | +107.29% | 4 | 39.23 → 18.11 | −52.81% |
| 16 KiB, separate | 8 | 5,548 → 5,465 | −0.74% | 4 | 13.25 → 14.66 | +5.00% |
| 64 KiB, one | 4 | 2,461 → 5,094 | +112.09% | 4 | 20.05 → 9.71 | −51.58% |
| 64 KiB, one with readers | 4 | 2,299 → 4,572 | +101.73% | 4 | 23.47 → 13.17 | −43.72% |
| 64 KiB, separate | 12 | 5,765 → 5,431 | −5.83% | 2 | 15.61 → 29.79 | +78.10% |

| Chunk and paths | Median pack KiB | Median GETs/s | GET p99 ms | Median PUTs + GETs/s | Median paired total change | More total requests/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB, one | 260 → 900 | — | — | — | — | — |
| 16 KiB, one with readers | 516 → 1,028 | 2,870 → 2,273 | 4.71 → 5.10 | 4,361 → 5,550 | +21.28% | 4/4 |
| 16 KiB, separate | 8,196 → 8,196 | — | — | — | — | — |
| 64 KiB, one | 324 → 644 | — | — | — | — | — |
| 64 KiB, one with readers | 516 → 772 | 3,166 → 1,836 | 4.86 → 7.46 | 5,427 → 6,418 | +15.27% | 4/4 |
| 64 KiB, separate | 8,196 → 8,196 | — | — | — | — | — |

The first four pairs with separate files and 64 KiB chunks all
lost throughput. The median change was −18.79%. In the additional
eight it was −3.88%, with only two gains. The pooled p99 increase
on separate files warrants caution. For a shared file, both GET
rates fell even though the total request rate rose in all eight
pairs with readers.

The [Rust client](journal-alloc-hot-batchbasenative.csv) ran
[72 more trials](journal-alloc-hot-batchbasenative-host.csv) on
one file with 2,048 PUTs per trial. We checked 147,456 writes,
374,808 overlapping reads and 72 reopens. The table includes
the median paired change and the number of improved pairs.

| Chunks, readers, offered PUTs/s | Median PUTs/s | PUT p99 ms | Median paired p99 change (lower) | Median GETs/s | GET p99 ms | Combined/s | Median paired total change (faster) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB, 0, unlimited | 2,276 → 4,652 | 19.96 → 8.92 | −55.13% (6/6) | — | — | 2,276 → 4,652 | +97.91% (6/6) |
| 16 KiB, 4, unlimited | 1,430 → 3,316 | 33.31 → 14.27 | −57.08% (6/6) | 5,482 → 4,366 | 1.88 → 2.17 | 6,912 → 7,729 | +15.83% (6/6) |
| 16 KiB, 4, 2,000 | 1,370 → 1,998 | 41.61 → 2.85 | −91.11% (6/6) | 5,182 → 5,473 | 2.13 → 1.91 | 6,552 → 7,471 | +9.28% (5/6) |
| 64 KiB, 0, unlimited | 2,488 → 5,536 | 19.20 → 8.95 | −51.78% (6/6) | — | — | 2,488 → 5,536 | +115.43% (6/6) |
| 64 KiB, 4, unlimited | 1,838 → 5,061 | 41.35 → 10.27 | −70.80% (6/6) | 9,851 → 9,764 | 1.70 → 1.41 | 11,686 → 14,627 | +26.36% (6/6) |
| 64 KiB, 4, 2,000 | 1,854 → 1,998 | 26.40 → 3.14 | −89.01% (5/6) | 10,657 → 10,676 | 1.13 → 1.15 | 12,595 → 12,672 | +0.67% (3/6) |

With unlimited writes and four readers, PUT p99 improved in
every pair with this client. At 64 KiB the GET rate stayed
close to the control. At 16 KiB it fell and GET p99 increased.
A faster issuing client changes the ratio of reads to writes.
These two tests cannot be combined into one estimate.

### Comparing the combined changes with the pushed server

The [104 Python trials](journal-alloc-writers-batchbasetagbatch.csv)
compare `ab582960` (`namedlinks`) with `tagbatch`. Each trial
used 32 writers for a total of 4,096 PUTs, each carrying
128 KiB. Where present, four readers shared the file.
We verified 425,984 PUTs, 142,541 GETs and 1,096 files after
restarting the server.

| Chunk and paths | Pairs | Median PUTs/s | Median paired change | Faster pairs | Median p99 ms | Median paired p99 change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB, one | 8 | 2,007 → 4,100 | +101.17% | 8 | 27.61 → 12.29 | −54.17% |
| 16 KiB, one with readers | 8 | 1,588 → 3,246 | +107.94% | 8 | 35.91 → 17.64 | −48.91% |
| 16 KiB, separate | 8 | 5,191 → 5,191 | −1.71% | 4 | 16.28 → 16.35 | −0.51% |
| 64 KiB, one | 12 | 2,212 → 4,509 | +106.45% | 12 | 30.01 → 13.49 | −56.55% |
| 64 KiB, one with readers | 8 | 2,266 → 4,559 | +99.92% | 8 | 24.67 → 12.66 | −43.11% |
| 64 KiB, separate | 8 | 6,285 → 5,740 | +2.31% | 4 | 13.98 → 15.27 | −2.67% |

| Chunk and paths | Median pack KiB | Median GETs/s | GET p99 ms | Median PUTs + GETs/s | Median paired total change | More total requests/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB, one | 324 → 644 | — | — | — | — | — |
| 16 KiB, one with readers | 516 → 1,092 | 2,910 → 2,253 | 5.35 → 5.59 | 4,504 → 5,478 | +24.16% | 8/8 |
| 16 KiB, separate | 8,196 → 8,196 | — | — | — | — | — |
| 64 KiB, one | 388 → 644 | — | — | — | — | — |
| 64 KiB, one with readers | 388 → 1,028 | 2,999 → 2,083 | 6.55 → 6.63 | 5,258 → 6,674 | +27.43% | 8/8 |
| 64 KiB, separate | 8,196 → 8,196 | — | — | — | — | — |

On one path, throughput increased in all 36 pairs. With four
readers, the median paired reduction in GETs/s was 22% at
16 KiB and 31% at 64 KiB. Total requests/s went up in all
16 pairs with readers. Multiple versions in flight can make the
block file larger even with reuse enabled.

On separate paths, the builds split the wins evenly at both chunk
sizes. With 64 KiB chunks, comparing the two medians of PUTs/s gives
a drop of 8.7%, while taking the median of the changes inside each
pair gives a gain of 2.3%. Individual p99s ranged from 9.82 to
56.54 ms. These trials give no clear speedup on separate files.

The [72 Rust client trials](journal-alloc-hot-basebothnative.csv)
with [host samples](journal-alloc-hot-basebothnative-host.csv)
verified 147,456 PUTs, 298,158 overlapping GETs and 72 files on
restart. Each trial used 32 writers on one path. The PUT limit
is the combined offered rate. Latency starts when a worker issues
a PUT, so it excludes any delay in reaching the scheduled time.

| Chunks, readers, offered PUTs/s | Median PUTs/s | PUT p99 ms | Median paired p99 change (lower) | Median GETs/s | GET p99 ms | Combined/s | Median paired total change (faster) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB, 0, unlimited | 2,096 → 4,661 | 24.11 → 9.44 | −59.04% (6/6) | — | — | 2,096 → 4,661 | +119.61% (6/6) |
| 16 KiB, 4, unlimited | 1,344 → 3,391 | 41.07 → 14.08 | −59.37% (6/6) | 4,414 → 4,051 | 2.58 → 2.37 | 5,755 → 7,524 | +29.92% (6/6) |
| 16 KiB, 4, 2,000 | 1,384 → 1,998 | 38.13 → 3.80 | −88.19% (6/6) | 4,363 → 4,358 | 2.48 → 2.33 | 5,680 → 6,356 | +7.01% (5/6) |
| 64 KiB, 0, unlimited | 2,279 → 5,259 | 22.91 → 9.38 | −52.34% (6/6) | — | — | 2,279 → 5,259 | +126.87% (6/6) |
| 64 KiB, 4, unlimited | 1,829 → 4,590 | 49.25 → 12.33 | −71.26% (6/6) | 7,731 → 6,931 | 1.77 → 1.78 | 9,598 → 11,615 | +22.33% (6/6) |
| 64 KiB, 4, 2,000 | 1,820 → 1,997 | 30.63 → 5.01 | −85.76% (6/6) | 7,930 → 7,951 | 1.58 → 1.54 | 9,579 → 9,948 | +2.88% (6/6) |

PUT p99 fell in all 36 pairs. With 64 KiB chunks and unlimited
writes, the higher PUT rate came with about 10% fewer GETs per
second. With an offered 2,000 PUTs/s the combined build kept up
with that rate and the GET rate remained close to the control.

We tested the combined build further for the savings on large
files and the results across 1,000 drives. Its lowest mixed rate
was 19,831 requests/s compared with 17,448 for the PUT changes
alone. The higher overall p99 in five of eight direct comparisons
with the PUT changes alone is a tradeoff. The uncapped journal
has an additional tradeoff between shared-file write latency,
reader throughput and space for concurrent versions.

### A second check on separate files

The Rust client also ran with a separate path per writer on one
journal. Each writer issued one request at a time on a persistent
connection. Each PUT carried a different 128 KiB payload with a
unique version number. When present, four readers continuously
checked the first four paths. Each GET had to match a version on
that path and the corresponding PUT's tag. We checked every final
version before shutdown, then regenerated its bytes in Python and
verified both content and tag in a fresh process. The connection
warmups and restart checks are outside the timed window.

The [first 64 trials](journal-alloc-hot-pathsbase.csv) alternated
`namedlinks` and `tagbatch` for eight rounds and checked 262,144
PUTs, 181,902 overlapping GETs and 2,048 files after restart.
The [host sampler](journal-alloc-hot-pathsbase-host.csv) recorded
at least one observation in 63 of the 64 trials.

| Chunks, readers, offered PUTs/s | Median PUTs/s | PUT p99 ms | Median paired p99 change (lower) | Median GETs/s | GET p99 ms | Combined/s | Median paired total change (faster) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB, 0, unlimited | 8,420 → 7,111 | 7.70 → 13.34 | +64.56% (2/8) | — | — | 8,420 → 7,111 | −14.43% (1/8) |
| 16 KiB, 4, unlimited | 6,498 → 5,699 | 11.97 → 17.89 | +45.01% (2/8) | 5,733 → 5,983 | 1.53 → 1.56 | 12,251 → 11,434 | −2.88% (4/8) |
| 64 KiB, 0, unlimited | 9,904 → 9,822 | 8.11 → 11.31 | −7.73% (6/8) | — | — | 9,904 → 9,822 | −0.74% (3/8) |
| 64 KiB, 4, unlimited | 7,431 → 7,261 | 14.80 → 13.35 | +12.72% (3/8) | 12,702 → 12,722 | 1.16 → 1.35 | 20,117 → 19,075 | −5.68% (3/8) |

The [next 128 trials](journal-alloc-hot-pathparts.csv) rotated
all four builds from the 1,000-drive comparison through each
position twice. These trials checked 524,288 PUTs, 303,697 GETs
and 4,096 files after restart. [Host samples](journal-alloc-hot-pathparts-host.csv)
cover all runs. Below are the same two builds within those rounds.

| Chunks, readers, offered PUTs/s | Median PUTs/s | PUT p99 ms | Median paired p99 change (lower) | Median GETs/s | GET p99 ms | Combined/s | Median paired total change (faster) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB, 0, unlimited | 8,589 → 8,092 | 8.70 → 9.27 | +16.37% (3/8) | — | — | 8,589 → 8,092 | −5.72% (3/8) |
| 16 KiB, 4, unlimited | 6,764 → 6,835 | 12.34 → 11.79 | +2.64% (3/8) | 5,660 → 5,769 | 1.48 → 1.54 | 12,432 → 12,564 | +0.92% (6/8) |
| 64 KiB, 0, unlimited | 11,395 → 11,065 | 5.98 → 6.08 | −1.49% (5/8) | — | — | 11,395 → 11,065 | +0.30% (4/8) |
| 64 KiB, 4, unlimited | 8,680 → 8,576 | 8.50 → 8.54 | −7.13% (5/8) | 11,649 → 11,764 | 1.12 → 1.20 | 20,612 → 20,097 | −1.39% (4/8) |

The separate-file case with 16 KiB chunks and no readers
regressed in both comparisons. Against `namedlinks`, the median
paired change in PUTs/s was −14.43% and then −5.72%. In the
four-build series the corresponding changes were +3.25% for the
handle change alone and +2.46% for the PUT change alone. The
regression in the combination warrants checking with a faster
client even though we saw no clear change using Python.
With 64 KiB chunks and no readers, the median paired change in
PUTs/s was within 1% of zero in both comparisons.

## Allocation costs when a file changes its parent directory

Directory entries contain owned names. When another version of
the namespace still refers to a directory, changing even one
entry can copy the whole list. We tested using an older copy of
the same directory to supply the vector and string buffers.
The experiment (`dirreuse`) required exclusive ownership of the
spare copy and replaced every name, inode number and attribute
from the current version. A map and its clones could retain
one directory with at least four entries. The limit of 64 KiB
counts the capacity of the entry vector and all its names.
The queue, inode record and allocator overhead are additional.

[12 paired runs](journal-alloc-directories.csv) compared
`tagbatch` with `dirreuse` in isolated, single-threaded release
tests. The pair operation created one empty file by name in a
cloned namespace and unlinked it in the next clone. Other files
had 13-byte names. These operations include the namespace changes
and disposal of the previous map. They exclude the provider's
publication, HTTP, content and disk I/O.

We warmed up with five operations, counted allocator calls and
bytes for one operation, then timed seven groups without counters.
The table shows medians across the 12 processes per build, using
the middle of each process's seven group averages for time. An
operation in this table includes both the create and the unlink.

| Other entries | Calls/pair | Bytes requested/pair | Time µs/pair | Faster trials |
| ---: | ---: | ---: | ---: | ---: |
| 0 | 28 → 28 | 2,601 → 2,601 | 1.50 → 1.54 | 3/12 |
| 1 | 31 → 31 | 2,723 → 2,723 | 1.49 → 1.53 | 2/12 |
| 8 | 45 → 24 | 4,185 → 2,505 | 1.96 → 1.46 | 12/12 |
| 32 | 93 → 24 | 9,417 → 4,041 | 2.97 → 1.75 | 12/12 |
| 128 | 293 → 32 | 24,521 → 4,361 | 7.67 → 3.33 | 12/12 |
| 512 | 1,061 → 32 | 83,849 → 4,553 | 25.88 → 8.50 | 12/12 |
| 1,024 | 2,085 → 32 | 162,953 → 4,809 | 50.14 → 15.28 | 12/12 |
| 2,048 | 4,133 → 4,133 | 321,161 → 321,161 | 97.13 → 97.06 | 8/12 |
| 8,192 | 16,429 → 16,429 | 1,268,649 → 1,268,649 | 381.17 → 380.81 | 6/12 |

For a metadata edit alone in a directory with 512 entries, the
call count fell from 521 to 7. Time fell from 11.96 to 3.46 µs.
When a reader held the previous version open for every edit, both
builds used 521 calls and time rose from 11.86 to 12.12 µs.
The retained version was unchanged. Directories with 2,048 and
8,192 entries exceeded the limit and saved no allocations. This
test cannot tell how much memory 1,000 drives retain at idle.

### Checking edits without a second owner

A [second run](journal-alloc-dirbuffer.csv) used all six orders
of three builds twice. We added an edit to a directory with no
other owner. All three versions performed that edit without
allocating. At 512 entries, though, `dirreuse` spent 259 ns on an
edit that took 13 ns originally. It counted the capacity of every
name even when there was no need for a copy.

The `dirlean` experiment skips that walk if the current directory
is unshared. It uses the reference count only to decide whether
to try the spare. Reuse still requires exclusive access to the
spare, and the node being edited still goes through `Arc::make_mut`.
Median timings for a directory with 512 entries follow. The last
column counts calls for the entire operation.

| Operation | Original ns | First attempt ns | Skip the walk ns | Original → skip the walk, allocator calls |
| --- | ---: | ---: | ---: | ---: |
| Edit in place | 13 | 259 | 13 | 0 → 0 |
| Edit in a new snapshot | 12,495 | 3,607 | 3,576 | 521 → 7 |
| Edit with a reader holding the prior snapshot | 12,390 | 12,666 | 12,632 | 521 → 521 |
| Create and unlink in successive snapshots | 27,216 | 8,896 | 8,830 | 1,061 → 32 |

Here the original is `tagbatch`. The in-place cost at 1,024
entries was 13, 508 and 13 ns respectively. Holding the old
snapshot prevents reuse. Even the revised path then has some
overhead, about 2% at 512 entries.

### A retained directory per drive

The `tagbatch` server used normal copy-on-write directories.
`dirlean` permitted one former directory allocation per
map lineage, with at least four entries and no more than
64 KiB of vector and name capacity. Only a uniquely owned
retired directory for the same inode can supply the buffers.
The current version supplies all the metadata and names.

The [8 instrumented runs](journal-alloc-idlebranch-mixed.csv) cover 864,000 requests,
8,000 reopens and 48,000 cross-drive denials. Each
run used 36 cycles with the same 1,000 independent clients
and eight rotating paths per drive. The [server counters](journal-alloc-idlebranch-mixed-counts.csv),
[size classes](journal-alloc-idlebranch-mixed-sizes.csv) and [live samples](journal-alloc-idlebranch-mixed-live.csv)
count 56,328,642 allocation and reallocation calls.
These are medians by build. Timings include instrumentation.

| Variant | Calls/request | B/request | Peak live MiB | Peak RSS MiB | Requests/s | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `nativepeakzoneidletagbatch` | 68.48 | 48,006 | 250.94 | 298.30 | 34,862 | 78.20 |
| `nativepeakzoneidledirlean` | 61.91 | 47,629 | 253.14 | 303.79 | 34,766 | 81.67 |

Median changes within rounds follow, with the count of rounds
where the value fell in parentheses.

| Build vs nativepeakzoneidletagbatch | Calls | Requested B | Peak live | Peak RSS |
| --- | ---: | ---: | ---: | ---: |
| `nativepeakzoneidledirlean` | -9.57% (4/4) | -0.82% (4/4) | +1.22% (1/4) | +1.59% (1/4) |

Each server stayed open through four additional reconnects
per drive. The [time series](journal-alloc-idlebranch-mixed-phases.csv) and
[reconnect totals](journal-alloc-idlebranch-mixed-idle.csv) include
32,000 checks and 96,000 denials in these extra rounds. We
recorded [idle sizes](journal-alloc-idlebranch-mixed-idle-sizes.csv),
[live breakdowns](journal-alloc-idlebranch-mixed-peaks.csv),
[sampling intervals](journal-alloc-idlebranch-mixed-ranges.csv),
[allocator samples](journal-alloc-idlebranch-mixed-allocator.csv)
and [allocator totals](journal-alloc-idlebranch-mixed-allocator-summary.csv).

| Phase | Live MiB | Allocator in use MiB | Resident MiB |
| --- | ---: | ---: | ---: |
| Before requests | 16.75 → 16.76 | 17.94 → 17.97 | 38.62 → 39.07 |
| Sampled maximum | 244.05 → 248.30 | 250.89 → 255.30 | 300.45 → 304.57 |
| Clients disconnected | 180.61 → 181.82 | 183.17 → 184.48 | 300.06 → 305.21 |
| After 5 s | 180.61 → 181.82 | 183.17 → 184.48 | 299.22 → 299.86 |
| Fourth reconnect | 186.88 → 187.79 | 189.57 → 190.50 | 304.46 → 308.30 |
| After another 15 s | 181.49 → 182.70 | 184.05 → 185.36 | 103.62 → 253.85 |

Live memory rose by 1.21 MiB across 1,000 drives after
disconnection and after four reconnects. The last observation
had 36 threads and 3,011 file descriptors in both builds by
the median. Sampled maxima in this second table use the
less frequent native allocator observations. The largest
live total in the first table includes intermediate Rust
samples. The second table also measures resident memory
directly within the process.

Final RSS ranged from 92 to 296 MiB before, and from 146 to
304 MiB with the spare. The operating system can remove pages
from the resident set while those allocations remain live.
With the variation and only four pairs, these samples do not
isolate the cause of the idle RSS difference. The extra
retention is measurable in both live and allocator bytes.
We also saw higher peak RSS in three pairs.

## Checking journal block IDs

The journal checks each extent before publishing new metadata.
It also validates live block addresses before reusing pages. A
128 KiB file uses eight IDs at a 16 KiB chunk size and two IDs
at 64 KiB. The reference format is unchanged in these trials.

The [release timing test](journal-alloc-decoderns.csv) ran 16
rounds with each implementation in each position four times.
Each sample checked the addresses of 256 generated references
512 times. The test passed the IDs and results through
`black_box` and excluded all storage I/O. All four paths agreed
on the addresses. They also agreed when we replaced each character
of one reference with other ASCII characters and three non-ASCII
characters, comparing both rejection and the decoded fields.

| Check | Median ns/ID |
| --- | ---: |
| `tagbatch`, parse the volume, address and length | 108.09 |
| `validid`, check all hex digits in one pass | 49.31 |
| `volumeid`, also compare the 33-byte canonical prefix | 22.83 |
| `fastid`, also decode the validated offset and length directly | 15.16 |

The direct decoder was faster than the original in all 16 rounds.
This measures address parsing only. Reads must still verify the
checksum. The pack end, alignment, size, volume and lower-case
format checks still apply.

### Block ID costs during separate writes

These runs used the separate-file Rust client above. We rotated
the order of the servers, holding the payload sequence, request
count and number of writers fixed within each round. Each rate
and latency column shows a median of trials. Each change column
shows the median of the percentage changes within rounds, with
the number that improved. These two summaries can point in
different directions.

The [eight rounds](journal-alloc-hot-iatimes.csv) checked 524,288
PUTs, 287,316 GETs and 4,096 files after restart. Across 128
trials the [median one-minute load averages](journal-alloc-hot-iatimes-host.csv)
ranged from 6.08 to 14.96 with a median of 8.39.

| Chunks, readers | Build | Median PUTs/s | Paired change (faster) | PUT p99 ms | Paired change (lower) | GETs/s | GET p99 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB, 0 | `namedlinks` | 5,851 | — | 22.14 | — | — | — |
| 16 KiB, 0 | `tagbatch` | 5,815 | +6.07% (5/8) | 17.57 | +19.72% (3/8) | — | — |
| 16 KiB, 0 | `volumeid` | 6,339 | +0.12% (4/8) | 15.38 | −21.54% (6/8) | — | — |
| 16 KiB, 0 | `fastid` | 6,105 | −0.16% (4/8) | 28.23 | +11.81% (4/8) | — | — |
| 16 KiB, 4 | `namedlinks` | 4,330 | — | 27.89 | — | 2,638 | 4.66 |
| 16 KiB, 4 | `tagbatch` | 4,878 | +7.36% (5/8) | 24.79 | −2.43% (4/8) | 2,802 | 3.64 |
| 16 KiB, 4 | `volumeid` | 4,479 | +3.80% (5/8) | 27.58 | −2.56% (4/8) | 2,788 | 4.59 |
| 16 KiB, 4 | `fastid` | 4,722 | +11.49% (5/8) | 24.04 | −24.11% (5/8) | 3,164 | 4.10 |
| 64 KiB, 0 | `namedlinks` | 7,027 | — | 13.82 | — | — | — |
| 64 KiB, 0 | `tagbatch` | 6,579 | −2.34% (3/8) | 12.65 | +15.93% (3/8) | — | — |
| 64 KiB, 0 | `volumeid` | 7,522 | +2.32% (5/8) | 12.43 | +15.24% (3/8) | — | — |
| 64 KiB, 0 | `fastid` | 7,938 | +3.72% (5/8) | 13.59 | +3.32% (4/8) | — | — |
| 64 KiB, 4 | `namedlinks` | 5,703 | — | 21.10 | — | 10,327 | 1.89 |
| 64 KiB, 4 | `tagbatch` | 6,080 | +10.31% (5/8) | 17.59 | −15.01% (5/8) | 9,604 | 1.99 |
| 64 KiB, 4 | `volumeid` | 6,978 | +33.35% (6/8) | 14.19 | −47.37% (6/8) | 10,797 | 1.66 |
| 64 KiB, 4 | `fastid` | 6,736 | +25.27% (7/8) | 14.08 | −2.37% (5/8) | 11,175 | 1.52 |

A [12-round repeat](journal-alloc-hot-idrepeat.csv) kept both
prefix checks and the published server. It verified 589,824
PUTs, 281,319 GETs and 4,608 files after restart. The host was
busier. The [load samples](journal-alloc-hot-idrepeat-host.csv)
gave trial medians between 15.68 and 23.19 and a median of
17.82 for the 144 trials.

| Chunks, readers | Build | Median PUTs/s | Paired change (faster) | PUT p99 ms | Paired change (lower) | GETs/s | GET p99 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB, 0 | `namedlinks` | 5,468 | — | 19.43 | — | — | — |
| 16 KiB, 0 | `volumeid` | 5,661 | +8.08% (9/12) | 17.25 | −12.21% (8/12) | — | — |
| 16 KiB, 0 | `fastid` | 5,777 | +3.47% (7/12) | 14.38 | −26.98% (10/12) | — | — |
| 16 KiB, 4 | `namedlinks` | 4,194 | — | 35.78 | — | 2,787 | 5.24 |
| 16 KiB, 4 | `volumeid` | 4,705 | +11.46% (9/12) | 35.38 | −19.59% (8/12) | 2,925 | 3.88 |
| 16 KiB, 4 | `fastid` | 4,459 | +11.80% (9/12) | 31.05 | −6.72% (7/12) | 2,684 | 5.42 |
| 64 KiB, 0 | `namedlinks` | 7,251 | — | 12.74 | — | — | — |
| 64 KiB, 0 | `volumeid` | 6,651 | −9.36% (4/12) | 14.90 | +23.45% (3/12) | — | — |
| 64 KiB, 0 | `fastid` | 7,224 | −2.83% (5/12) | 15.24 | +21.38% (4/12) | — | — |
| 64 KiB, 4 | `namedlinks` | 5,095 | — | 27.96 | — | 6,204 | 3.26 |
| 64 KiB, 4 | `volumeid` | 5,515 | +16.59% (7/12) | 21.07 | −21.42% (7/12) | 6,225 | 2.89 |
| 64 KiB, 4 | `fastid` | 5,178 | +9.53% (7/12) | 27.45 | +1.31% (5/12) | 6,501 | 2.84 |

With four readers, both candidates tended to complete more
writes in both comparisons. Without readers, the 16 KiB result
for `volumeid` went from +0.12% to +8.08%. The 64 KiB result
went from +2.32% to −9.36% and p99 worsened in both comparisons.
The direct decoder was faster in isolation, but neither decoder
won consistently against the other on HTTP operations. The
difference in load between comparisons also limits what we can
conclude about the effect on tail latency.

### Repeating the mixed workload with both ID checks

The [32 release trials](journal-alloc-addressmix-mixed.csv)
used 1,000 clients with separate drives. Each round ran all four
servers once, with each in every position twice across eight
rounds. The [client results](journal-alloc-addressmix-clients.csv)
cover 3,456,000 timed operations,
32,000 drive reopens and 192,000
cross-drive denials. Every client completed at least 15 requests
in the first two seconds. The earliest client finished at
2.75 s. The highest sampled counts were 4,010 file descriptors
and 35 threads.

The first table gives the median across runs except for the last
column. The setup column includes the time to prepare the client
files. Each p99 is the median of the corresponding per-run p99s.

| Build | Requests/s | First 2 s | With setup | p99 ms | PUT / GET / DELETE p99 ms | Peak RSS MiB | Min replies per client, first 2 s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `namedlinks` | 28,704 | 28,200 | 23,032 | 110.28 | 127.76 / 35.75 / 112.47 | 299.23 | 25 |
| `tagbatch` | 24,919 | 24,751 | 20,490 | 139.23 | 155.48 / 45.24 / 140.12 | 293.88 | 17 |
| `volumeid` | 19,512 | 18,684 | 16,053 | 156.57 | 176.96 / 49.75 / 144.78 | 299.45 | 15 |
| `fastid` | 26,459 | 27,324 | 21,611 | 137.81 | 149.72 / 36.48 / 137.03 | 295.15 | 24 |

These changes are paired against `namedlinks`. Positive
rates and negative costs are improvements. The counts give
the number of rounds that improved.

| Candidate | Requests/s | First 2 s | With setup | p99 | PUT p99 | GET p99 | DELETE p99 | Peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `tagbatch` | −4.50% (3/8) | −4.88% (3/8) | −5.63% (2/8) | +2.34% (4/8) | +1.66% (3/8) | −4.26% (4/8) | +3.50% (4/8) | −0.06% (4/8) |
| `volumeid` | −8.29% (1/8) | −13.87% (3/8) | −8.62% (2/8) | +9.18% (4/8) | +12.01% (3/8) | +6.71% (4/8) | +5.84% (4/8) | −0.91% (6/8) |
| `fastid` | −0.64% (4/8) | −1.39% (3/8) | −2.66% (3/8) | +4.10% (4/8) | +2.98% (4/8) | −0.25% (4/8) | +9.49% (4/8) | −2.33% (6/8) |

The [host samples](journal-alloc-addressmix-mixed-host.csv)
recorded one-minute load averages from 6.51 to 33.83. The
[pre-run samples](journal-alloc-addressmix-mixed-pre.csv)
cover 31 trials. The first trial started before a full pre-run
window. For the eight slowest trials with a window, the median
rate was 15,695/s. The host was compressing 1,250 MiB/s of
memory before those trials. The eight fastest ran at a median
32,573/s after 80 MiB/s of compression. These are whole-machine
counters, including other processes. They cannot tell us how
much of a difference to attribute to the server.

We kept all trials. Against the same `namedlinks` binary,
`tagbatch` went from +10.10% in the earlier eight pairs to
−4.50% in these eight. Across all 16 pairs the median change
was +6.26%, with ten throughput wins, a 0.55% reduction in
paired p99 and a 1.00% reduction in sampled peak RSS. Both
studies set the 2 MiB pack limit, so they exercised the new
write response without overlapping same-path publications.

### Repeating the address comparison in six orders

We repeated the comparison with the same `namedlinks`,
`volumeid` and `fastid` executables. Each of the six orders ran
once. The [18 trials](journal-alloc-addressagain-mixed.csv)
and [client checks](journal-alloc-addressagain-clients.csv) cover
1,944,000 requests, 18,000 drive reopens and 108,000 denials.
The earliest finish was at 2.83 s. The [pre-run samples](journal-alloc-addressagain-mixed-pre.csv)
showed a median of 82 MiB/s of memory compression, down from 490
in the previous comparison. The [load during the test](journal-alloc-addressagain-mixed-host.csv)
still varied from 7.40 to 20.81. Both tables use the same units
and calculations as the preceding comparison.

| Build | Requests/s | First 2 s | With setup | p99 ms | PUT / GET / DELETE p99 ms | Peak RSS MiB | Min replies per client, first 2 s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `namedlinks` | 23,667 | 24,325 | 19,066 | 131.37 | 140.73 / 50.37 / 133.76 | 302.95 | 33 |
| `fastid` | 27,837 | 27,829 | 22,481 | 112.46 | 125.72 / 38.60 / 112.07 | 302.62 | 28 |
| `volumeid` | 27,347 | 26,866 | 22,169 | 111.77 | 123.88 / 42.35 / 112.42 | 300.68 | 31 |

| Candidate | Requests/s | First 2 s | With setup | p99 | PUT p99 | GET p99 | DELETE p99 | Peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `fastid` | +5.57% (4/6) | +2.19% (4/6) | +4.78% (5/6) | −10.55% (4/6) | −8.41% (4/6) | −8.76% (3/6) | −11.69% (4/6) | −0.94% (4/6) |
| `volumeid` | +1.66% (4/6) | −2.55% (2/6) | +2.18% (4/6) | −2.70% (4/6) | +0.43% (3/6) | −0.08% (3/6) | −2.08% (3/6) | −0.63% (3/6) |

Across all 14 pairs against `namedlinks`, `fastid` gained 0.80%
on throughput and 0.66% during the first two seconds. It won eight
of the 14 pairs on throughput. Paired p99 fell 5.39% and peak RSS
fell 1.64%. The throughput change ranged from −53.04% to +27.34%.
Its median was +1.34% when the published server ran first and
−1.53% in the reverse order. The data provide little evidence of
a substantial gain from these changes on a thousand private drives.

We selected `fastid` for further checks. Its paired throughput
beat `volumeid` in nine of 14 comparisons by a median of 1.60%
over all pairs. Its p99 was 3.45% higher by the same calculation.
Both candidates check the complete reference before decoding.
In `fastid`, a decimal digit carries its value in the bottom four
bits. Lower-case hexadecimal letters carry 1–6 in those bits and
have bit 6 set, so adding nine gives 10–15. This calculation is
valid only after rejecting all noncanonical bytes.

### Checking the selected build with 32 writers

The server and Rust load client in `fastproof` matched the `fastid`
executables byte for byte after a comment and a test expression
changed. The server SHA-256 was
`01546e02a488e229fc9c139f1b82063852ab5f9e2a2d98ee5d7f73fc2acc79b8`.
We compared it with `namedlinks` at `ab582960`. Each of the
[72 trials](journal-alloc-hot-addressnative.csv) replaced **one**
128 KiB file on an uncapped journal 2,048 times. We used paired
checkpoints and enabled reuse from 64 KiB. Where specified,
2,000 PUTs/s was the aggregate offered rate. Four concurrent
readers, when present, ran without pacing. All 147,456 PUTs,
360,580 GETs and 72 reopens passed the content checks.
[Host samples](journal-alloc-hot-addressnative-host.csv) put
the one-minute load between 16.48 and 23.94 across trials.

| Chunks, readers, offered PUTs/s | Median PUTs/s | PUT p99 ms | Median paired p99 change (lower) | Median GETs/s | GET p99 ms | Combined/s | Median paired total change (faster) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB, 0, unlimited | 2,033 → 4,485 | 25.98 → 9.44 | −67.12% (6/6) | — | — | 2,033 → 4,485 | +111.35% (6/6) |
| 16 KiB, 4, unlimited | 1,416 → 3,518 | 35.98 → 16.11 | −52.14% (6/6) | 5,120 → 4,685 | 2.19 → 2.32 | 6,521 → 8,203 | +21.52% (5/6) |
| 16 KiB, 4, 2,000 | 1,371 → 1,997 | 43.15 → 6.02 | −86.51% (5/6) | 4,800 → 4,716 | 2.54 → 2.55 | 6,126 → 6,713 | +6.46% (5/6) |
| 64 KiB, 0, unlimited | 2,404 → 5,744 | 23.96 → 9.77 | −59.49% (6/6) | — | — | 2,404 → 5,744 | +128.68% (6/6) |
| 64 KiB, 4, unlimited | 1,538 → 4,812 | 75.70 → 12.36 | −79.70% (6/6) | 8,102 → 8,306 | 1.65 → 1.74 | 9,955 → 12,764 | +33.21% (6/6) |
| 64 KiB, 4, 2,000 | 1,835 → 1,997 | 28.54 → 6.34 | −77.08% (6/6) | 8,040 → 8,773 | 1.62 → 1.53 | 9,897 → 10,769 | +7.91% (6/6) |

The selected build served more PUTs/s in all 36 pairs and
reduced PUT p99 in 35. Readers saw a tradeoff. With four
readers and unlimited writers, paired GET throughput fell 7.04%
with 16 KiB chunks and rose 2.70% with 64 KiB chunks. The
corresponding paired PUT gains were 132.29% and 211.45%.
Allowing more in-flight versions used more disk. With 64 KiB
chunks and no readers, the median final pack grew from 388 KiB
to 644 KiB. With four readers and unlimited writers it grew
from 388 KiB to 772 KiB.

The [version checks](journal-alloc-receipts-addresstags.csv)
repeated the append and reuse tests on both servers. All 8,192
unconditional PUTs succeeded. Each of 49,150 GETs matched an
accepted version. We reconstructed the ETags of 4,168 versions
from 20,840 blocks on the append-only packs. All 128 groups of
32 conditional requests had one winner and 31 HTTP 412 replies.
After interrupting an upload in each trial we reopened all 16
volumes and verified the last successful version. A separate
run of the HTTP regression test on `fastproof` also passed
with 1,060 accepted PUTs and 6,792 concurrent GETs.

[Writers alone](journal-alloc-guards-addressalone.csv) and
[writers with four readers](journal-alloc-guards-addressread.csv)
also exercised limits of two, six and 64 payloads per pack.
All 12,288 replacements without readers succeeded. With readers,
five of 12,288 returned HTTP 507, two on `namedlinks` and three
on `fastproof`. All five involved 16 KiB chunks and a limit of
two payloads. This leaves no space for the next replacement if
a reader still pins the prior version. All 88,167 GETs matched
accepted versions. All 32 deliberately oversized uploads returned
507 and all 48 drives reopened with the correct contents.

## Allocation cost of journal page reuse

A scan needs all the block IDs that must survive reuse. The
original built an owned, ordered set for every scan and replaced
the previous set. The `retireroots` experiment borrowed the IDs
from an immutable namespace, added pins from unlinked files,
uploads and downloads and sorted and deduplicated the references.
It only removed obsolete entries from the journal's existing set.
The journal still checked the lease, revision, durable coverage,
membership, address and overlap before exposing any free pages.

The [12 paired rounds](journal-alloc-borrowroots.csv) ran in
separate release test processes. Each file held distinct 4 KiB
blocks at offsets visited in a permuted order. We prewrote the file
and published its namespace before the measurements. Each scan
checked every durable ID and rebuilt the free space index. The
first case kept one extra page pinned. Both tests prepared the pin
in a separate set. The original then added it to its owned set.
The second case let that page go.
After the timed scans we checked a new block could use the released
page without changing a live block.

Values are medians of 12 runs, first `tagbatch`, then
`retireroots`. Five warmups preceded one counted scan and seven
groups timed with counting off. We used each process's median
group time per scan. Calls include reallocations. Bytes are the
sum of requested sizes. These are repeated scans of a stable file
and exclude initial writes, fsync, setup and HTTP.

| File blocks | Extra pins | Calls/scan | Bytes requested/scan | µs/scan | Faster rounds |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0 | 3 → 2 | 593 → 224 | 0.30 → 0.26 | 12/12 |
| 8 | 0 | 10 → 2 | 1,440 → 256 | 1.74 → 1.44 | 12/12 |
| 64 | 0 | 74 → 2 | 10,552 → 704 | 15.79 → 13.56 | 12/12 |
| 256 | 0 | 294 → 2 | 42,008 → 2,240 | 77.76 → 62.91 | 12/12 |
| 1,024 | 0 | 1,146 → 2 | 159,512 → 8,384 | 392.42 → 291.36 | 11/12 |
| 4,096 | 0 | 4,592 → 2 | 639,784 → 32,960 | 2,042.18 → 1,549.41 | 12/12 |
| 4,096 | 1 | 4,593 → 3 | 639,993 → 33,177 | 1,893.03 → 1,567.72 | 12/12 |

A separate recovery test used a pack limited to 32 data pages.
It kept alternating pages pinned, filled the gaps and rejected
retired IDs. It also checked that a stale lease, a stale revision
and an incomplete view freed no space, and that the durable file
survived release and reopen. A fragmented pack and a large number
of pins can still require more allocations than the table shows.

### Checking the same durable nodes, a separate copy and holes

The next variant used the journal's immutable node map. Any leaf
shared with the caller is already in the scan. The durable
coverage check searches the sorted references for every extent
in each remaining durable file. That includes a file that the
caller omitted. After establishing that the live IDs are a subset
of the valid ones, equal counts suffice to skip the second walk
of the valid set. The code still checks every live block address.

Each of [eight rounds](journal-alloc-gaps.csv) compared `tagbatch`,
`retireroots`, `sharedroots` with these two changes and `volumescan`
with the volume prefix check from `volumeid`. We rotated the order
so each build occupied each position twice. Every process used
a single file with 8, 64, 512 and 4,096 extents of 4 KiB each.
The shuffled file mapped extent `i` to block `(79 * i) % count`.
For gaps we doubled that index, leaving every other page free.
The decoded copy round-tripped the shuffled namespace through
JSON outside the timed region. It had no shared nodes.

We scanned each layout with one additional pin, then with none.
After five warmups we counted allocations for one scan, then
timed seven samples of 4 to 512 scans each with counting disabled.
The table shows medians across processes. Calls and bytes compare
the first and last builds. After each layout we wrote a three-byte
block and checked that it reused the expected offset, that the
old ID failed and that the new bytes and sampled live blocks
were intact. These checks ran outside the timed region.

| Layout | Blocks | Calls | Requested bytes | Original µs | Borrow µs | Shared µs | Prefix µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| In order | 8 | 10 → 2 | 1,440 → 256 | 1.59 | 1.36 | 1.12 | 0.40 |
| Shuffled | 64 | 74 → 2 | 10,552 → 704 | 14.55 | 13.50 | 9.52 | 3.90 |
| Gaps | 512 | 658 → 85 | 97,168 → 21,280 | 190.89 | 159.12 | 104.88 | 58.37 |
| In order | 4,096 | 4,778 → 2 | 695,704 → 32,960 | 1,487.77 | 1,113.63 | 524.93 | 164.39 |
| Shuffled | 4,096 | 4,592 → 2 | 639,784 → 32,960 | 1,797.23 | 1,449.67 | 707.19 | 347.90 |
| Shuffled + pin | 4,096 | 4,592 → 3 | 639,713 → 33,177 | 1,764.85 | 1,490.52 | 707.75 | 348.61 |
| Gaps | 4,096 | 5,272 → 682 | 779,560 → 172,736 | 2,025.68 | 1,702.12 | 957.58 | 603.17 |
| Gaps + pin | 4,096 | 5,273 → 684 | 779,681 → 173,145 | 2,007.01 | 1,733.28 | 959.36 | 603.21 |
| Decoded copy | 4,096 | 4,592 → 2 | 639,784 → 32,960 | 1,794.17 | 1,501.92 | 1,455.03 | 1,114.61 |

The shared-node check and shorter valid-set walk together
improved on borrowing alone in 255 of 256 pairs. The last
build beat the original in all 256. Holes still require a free
list, and an independently decoded namespace still requires a
full durable coverage check. Each timed scan here saw an
unchanged namespace.

### Scanning after every publication

We compared the two address checks and the two ways to
collect live blocks in [eight balanced rounds](journal-alloc-scanupdates.csv).
The first two columns of timings are `tagbatch` and
`fastproof` at `1c910a7f`. The last two are `sharedroots`
and `fastscan`. Their page scans borrow the namespace and
check durable coverage through the immutable node map.
`fastproof` and `fastscan` use the prefix and digit checks
from `fastid`. The allocation columns compare these two builds.

Each process kept 8, 64, 512 or 4,096 pages of 4 KiB in one
file or in as many separate files. We replaced one page at a
time or eight together. Both workloads visited pages in steps
of 79, wrapping at the end. The eight-page workload pinned the
first replaced block for one additional generation. We wrote
new blocks and committed a new revision before **each** scan.
Of the 23 updates per layout, three warmed the scanner, five
measured allocations and 15 measured time. These timings include
building the set of live blocks. They exclude writes, commits,
verification and waiting for the scan to start.

| Layout | Blocks | Calls | Requested bytes | Original µs | Prefix µs | Shared µs | Both µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| One file, change 1 | 8 | 10 → 2 | 1,440 → 256 | 2.29 | 1.46 | 1.81 | 0.96 |
| One file, change 8 | 8 | 11 → 4 | 1,561 → 665 | 2.69 | 1.65 | 2.42 | 1.90 |
| Many files, change 1 | 8 | 10 → 3 | 1,440 → 288 | 2.23 | 1.48 | 1.75 | 1.00 |
| Many files, change 8 | 8 | 11 → 6 | 1,561 → 817 | 2.63 | 1.65 | 2.58 | 1.52 |
| Many files, change 8 | 64 | 77 → 10 | 10,705 → 2,625 | 20.63 | 14.02 | 12.25 | 5.71 |
| Many files, change 8 | 512 | 593 → 13 | 84,817 → 16,961 | 185.00 | 133.85 | 89.50 | 39.98 |
| One file, change 1 | 4,096 | 4,776 → 2 | 695,144 → 32,960 | 1,498.60 | 1,089.19 | 690.79 | 318.67 |
| One file, change 8 | 4,096 | 4,766 → 4 | 691,993 → 33,369 | 1,486.58 | 1,077.04 | 714.67 | 326.21 |
| Many files, change 1 | 4,096 | 4,778 → 13 | 695,208 → 65,728 | 1,529.63 | 1,139.04 | 711.98 | 323.15 |
| Many files, change 8 | 4,096 | 4,768 → 16 | 692,057 → 131,665 | 1,524.56 | 1,129.17 | 729.17 | 338.04 |

Against `fastproof`, `fastscan` was faster in 117 of 128 pairs.
For 4,096 files and eight replacements its paired median time
fell 70.09%. With just one file and eight pages, replacing them
all took 10.52% longer per scan. For 4,096 files plus a pin,
the temporary vector grew again to fit one extra reference.

Across 11,776 updates we tried to republish each retired block
before reusing its page. All 52,736 attempts failed with the
retired-block error. A first test had incorrectly assumed a raw
read must fail immediately on retirement. A scan marks space
reusable without erasing it. Until the page is overwritten,
the old bytes can still match the digest. We checked that a
read using the old ID failed after a different payload replaced
those bytes. We also checked every pinned block at the scan
that protected it, each new first block and all 599,040 remaining
live blocks across the fixtures.

### From a scan to a complete HTTP request

We ran `fastproof` and `fastscan` in both orders four times
each. These drives have small directories. They exercise the
ordinary case where large-file savings matter less.

The [16 release trials](journal-alloc-scanpaths-mixed.csv) and
[client checks](journal-alloc-scanpaths-clients.csv) covered 1,728,000 requests,
16,000 drive reopens and 96,000 cross-drive denials.
Each of 1,000 clients issued 36 cycles on its own drive with
eight rotating paths and the 70/20/10 mix of 4, 16 and 128 KiB
payloads. The slowest client completed at least 38 requests
in the first two seconds. The one-minute [host load](journal-alloc-scanpaths-mixed-host.csv)
ranged from 5.31 to 16.31. We also recorded
[pre-run counters](journal-alloc-scanpaths-mixed-pre.csv) for 15 trials.

Rows in the first table are medians. The second reports
median paired changes from `fastproof`. Counts in parentheses
show faster rates, lower p99 or lower sampled peak RSS.

| Build | Requests/s | First 2 s | With setup | p99 ms | PUT / GET / DELETE p99 ms | Peak RSS MiB | Min replies per client, first 2 s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `fastproof` | 36,565 | 37,031 | 29,331 | 65.74 | 69.91 / 16.43 / 64.79 | 303.70 | 51 |
| `fastscan` | 34,133 | 33,705 | 27,780 | 81.35 | 88.91 / 24.84 / 78.68 | 300.21 | 38 |

| Candidate | Requests/s | First 2 s | With setup | p99 | PUT p99 | GET p99 | DELETE p99 | Peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `fastscan` | −10.28% (2/8) | −10.33% (1/8) | −7.89% (2/8) | +19.58% (2/8) | +20.42% (2/8) | +52.67% (1/8) | +26.03% (2/8) | −1.26% (5/8) |

The sampler started late on the first run of `fastproof`. Only
one sample fell inside its timed interval. We omitted that
interval from the host deltas and kept all 16 sets of request,
memory and restart results. On the other 15 runs the three
slowest saw a median 641 MiB/s of memory compression across
the machine and the three fastest saw 93 MiB/s. Activity on
the host can affect individual trials.

The median paired throughput change was −14.23% when
`fastproof` ran first and −8.47% in the reverse order.
Although the scanner scaled better to thousands of extents,
these mixed results do not support switching to `fastscan`
for small drives.

### Sizing the list of references

We repeated the publication test in [eight rounds with four
allocation strategies](journal-alloc-scansizes.csv). Each strategy
used the same borrowed IDs, sorted order and checks as `fastscan`.

- `fastscan` let a vector grow while collecting references.
- `countscan` counted references before reserving space.
- `hintscan` reserved one slot per node, capped at 8,192,
  plus one per extra pin. It could still grow beyond that.
- `localscan` used the exact count and kept up to 16 references
  inline, avoiding a heap allocation for short lists.

The table compares calls and requested bytes for the first
and last builds. The four timing columns use the same units
and sampling as the preceding publication test.

| Layout | Blocks | Calls | Requested bytes | Grow µs | Count µs | Hint µs | Inline µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| One file, change 1 | 8 | 2 → 1 | 256 → 192 | 0.92 | 1.10 | 1.06 | 0.88 |
| One file, change 8 | 8 | 4 → 3 | 665 → 593 | 1.63 | 1.67 | 1.75 | 1.65 |
| Many files, change 1 | 8 | 3 → 1 | 288 → 192 | 1.00 | 0.83 | 0.85 | 0.83 |
| Many files, change 8 | 8 | 6 → 3 | 817 → 593 | 1.63 | 1.50 | 1.50 | 1.56 |
| Many files, change 8 | 64 | 10 → 6 | 2,625 → 1,145 | 6.15 | 5.83 | 5.79 | 5.98 |
| Many files, change 8 | 512 | 13 → 6 | 16,961 → 4,729 | 42.13 | 40.81 | 40.25 | 41.81 |
| One file, change 1 | 4,096 | 2 → 2 | 32,960 → 32,960 | 315.33 | 307.81 | 308.44 | 313.46 |
| One file, change 8 | 4,096 | 4 → 4 | 33,369 → 33,369 | 330.58 | 323.87 | 322.67 | 328.54 |
| Many files, change 1 | 4,096 | 13 → 4 | 65,728 → 33,024 | 327.29 | 334.02 | 324.75 | 337.04 |
| Many files, change 8 | 4,096 | 16 → 6 | 131,665 → 33,433 | 343.79 | 347.46 | 338.54 | 346.52 |

With 4,096 separate files and a pin, `localscan` cut requested
bytes by 75%. Counting needs another walk over file layouts.
In this case scan time stayed close to the original, within 1%
on the paired median. With eight separate files and a single
changed block, the inline version used just one allocation and
took 20.11% less time per scan. Across sizes it was faster
than `fastscan` in 75 of 128 pairs. The count and hint versions
were faster in 90 and 92 pairs respectively, but both added
over 15% to the median paired time for an eight-block file
with one changed block.

## Passing the path from HTTP routing to publication

Each new path in the HTTP write table used to own a second copy
of both strings. In `pathowners`, the drive configuration,
registry and write targets share one immutable ID. A PUT checks
conditions before reading the body. It transfers the parsed
path to the table once the body is ready. Once it holds the
exclusive permit, a conditional PUT checks again. In the test,
another writer creates the file during a paused upload with
`If-None-Match: *`. The resumed request receives 412 and the
winning version remains readable. DELETE transfers the path
straight to its target.

We compared [12 pairs of release processes](journal-alloc-pathgates.csv)
in balanced order against `tagbatch`. Both sides start with a
copy of the name, as supplied by the router. Each operation
starts after 16 warmups. One operation ran with an allocation
counter and seven samples of 8,192 operations ran with counting
disabled. The table uses medians of the per-process medians.
A fresh target includes hashing, taking and dropping the
publication permit and releasing the target. An overlapping
request finds the existing target while a reference is held.
These timings exclude requests, storage and waiting for permits.

| Path bytes | Drive ID bytes | Fresh calls | Fresh requested bytes | Fresh ns | Overlap ns | Clone drive config ns |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 7 | 4 | 5 → 3 | 194 → 175 | 202 → 148 | 70 → 69 | 28 → 13 |
| 36 | 36 | 5 → 3 | 284 → 204 | 212 → 164 | 88 → 86 | 30 → 13 |
| 129 | 64 | 5 → 3 | 498 → 297 | 244 → 197 | 128 → 127 | 26 → 13 |
| 1,024 | 64 | 5 → 3 | 2,288 → 1,192 | 620 → 538 | 488 → 489 | 24 → 13 |

At each size the candidate was faster in all 12 pairs for a
fresh target. Both servers allocated only the path itself in
the overlap test. Cloning the drive configuration went from
one allocation for the ID to none. A single-drive registry
lookup needed no allocation on either build.

### Allocations while parsing HTTP paths

The HTTP router and the optional access log decode path segments.
The original allocated space for six segments, including the four
in `/v1/drives/files/fs`, even for a health check. We compared
four builds. `fastowners` is the preceding ownership experiment
with the block ID check from `fastproof`. `shorturi` stores the
first six segments inline. `quickuri` borrows segments without
a percent sign directly. The URI is already a Rust string and
only escaping can introduce a new byte sequence. Both paths
apply the same component checks. `directuri` combines the two.

The [12 rounds](journal-alloc-uriparse.csv) rotated each build
through each position three times in isolated release processes.
We ran the same 16 warmups, one counted call and seven timing
samples as for the path table. Samples had 8,192 calls for paths
up to 100 bytes, otherwise 2,048. Times are medians of the
medians in nanoseconds, excluding socket and storage work.
Calls and bytes compare the first and last builds. The access
log rows measure route description independently of parsing.

| Route | Calls | Requested bytes | Original ns | Inline ns | Plain ns | Both ns |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Readiness | 1 → 0 | 144 → 0 | 55 | 32 | 48 | 26 |
| One name | 2 → 1 | 151 → 7 | 178 | 158 | 147 | 130 |
| Two names | 2 → 1 | 156 → 12 | 192 | 178 | 160 | 143 |
| Four names | 3 → 2 | 445 → 205 | 266 | 237 | 224 | 188 |
| 41 names | 5 → 5 | 2,327 → 3,047 | 1,386 | 1,440 | 1,118 | 1,136 |
| 1,024-byte name | 2 → 1 | 1,169 → 1,025 | 864 | 843 | 410 | 394 |
| Escaped drive and name | 7 → 6 | 177 → 33 | 276 | 261 | 265 | 246 |
| Two escaped names | 4 → 3 | 171 → 27 | 254 | 238 | 233 | 215 |
| File metadata | 3 → 2 | 156 → 12 | 197 | 180 | 164 | 146 |
| Create directory | 2 → 1 | 149 → 5 | 164 | 151 | 134 | 119 |
| Unknown operation | 2 → 1 | 168 → 24 | 157 | 143 | 128 | 111 |
| Invalid UTF-8 | 4 → 3 | 471 → 231 | 262 | 232 | 224 | 192 |
| Access log, one name | 1 → 0 | 144 → 0 | 147 | 129 | 117 | 99 |
| Access log, 41 names | 4 → 4 | 2,160 → 2,880 | 1,195 | 1,246 | 926 | 949 |

The combination was faster in all 288 matched comparisons.
For a single ordinary file name the only remaining allocation
was the seven-byte path. At 41 names the inline vector spilled
and its growth requested 720 bytes more than the original.
Additional tests covered escaped and invalid components at
depths from zero to 64, in both routing and log descriptions.

### Sizing long paths after the inline slots fill

[The follow-up](journal-alloc-uridepth.csv) compares four
ways of handling more than six decoded URL components. Grow
is the combination above. Spill counts the remaining separators
only upon reaching the seventh component. Count scans every
URL up front. Move combines Spill with transferring decoded
routing fields instead of cloning them. Cells show median
nanoseconds across twelve matched runs. Calls and requested
bytes compare Grow with Move.

| Route | Calls | Requested bytes | Grow ns | Spill ns | Count ns | Move ns |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| One name | 1 → 1 | 7 → 7 | 131 | 135 | 146 | 133 |
| 1,024-byte name | 1 → 1 | 1,025 → 1,025 | 396 | 395 | 553 | 393 |
| Escaped drive and name | 6 → 5 | 33 → 28 | 247 | 245 | 250 | 223 |
| 41 names | 5 → 2 | 3,047 → 1,247 | 1,140 | 990 | 966 | 978 |
| Two escaped names | 3 → 3 | 27 → 27 | 214 | 218 | 223 | 213 |
| Four names | 2 → 2 | 205 → 205 | 188 | 196 | 192 | 197 |
| Access log, 41 names | 4 → 1 | 2,880 → 1,080 | 943 | 801 | 770 | 791 |

At 41 names, the last version requested 1,080 bytes less
than the original heap vector, with three fewer calls. Always
counting hurt long single-component names. Ordinary short paths
did not reliably improve over Grow, but still avoided allocating
the temporary vector. The escaped drive no longer needed a
second copy of its five decoded bytes.

## Where the extra memory goes during overlapping writes

[The 80 writer runs](journal-alloc-writer-meter-taggedwrites.csv)
compare the instrumentation builds of the open-handle fix
(`ab582960`) and the PUT receipt and concurrent replacement
change (`1c910a7f` before the journal address parser change).
These runs used a 768 KiB, 12-entry cache with 64 KiB reuse.
Each request replaced 128 KiB unless specified. The server
counters ran between the client start and finish barriers.
All 106,496 PUTs succeeded. The final 1,320 files across
these runs also matched after reopening.

| Writers and paths | Chunk | Pairs | Calls/PUT | Allocated B/PUT | Peak live MiB | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| One | 16 KiB | 4 | 190.94 → 188.97 | 548,139 → 547,504 | 0.84 → 0.91 | 0.79 → 0.68 |
| One | 64 KiB | 4 | 122.92 → 120.77 | 534,032 → 532,243 | 1.40 → 1.31 | 0.70 → 0.61 |
| 32 separate | 16 KiB | 6 | 164.48 → 162.84 | 695,099 → 694,590 | 14.19 → 13.94 | 10.61 → 8.57 |
| 32 separate | 64 KiB | 6 | 107.62 → 105.74 | 648,683 → 644,251 | 14.63 → 15.99 | 9.59 → 8.50 |
| 32 shared | 16 KiB | 6 | 187.51 → 172.42 | 564,717 → 663,277 | 14.57 → 14.50 | 11.69 → 8.84 |
| 32 shared | 64 KiB | 6 | 119.62 → 103.75 | 549,527 → 551,529 | 14.38 → 14.52 | 10.49 → 5.98 |
| 32 separate, 4 KiB files | 64 KiB | 4 | 91.12 → 89.25 | 36,373 → 36,469 | 1.18 → 1.18 | 6.62 → 6.54 |
| 32 separate, 32 blocks | 4 KiB | 4 | 340.10 → 338.50 | 717,098 → 716,624 | 14.68 → 11.04 | 15.26 → 11.81 |

These are medians by build. Requested bytes include every
allocation and reallocation, including storage freed before
the next request. Peak live bytes are the largest *sampled*
balance of requested and released bytes for the server in
each run. There were only three to five samples per run.
Brief spikes could be missed. Use the uninstrumented runs
for timing comparisons.

[The size counters](journal-alloc-writer-meter-taggedwrites-sizes.csv)
explain why fewer calls did not always mean fewer bytes.
With 32 writers replacing the same file in 16 KiB blocks,
the median count of exactly 16 KiB requests rose from 8.00
to 13.99 per PUT. That accounts for 98,176 of the 98,560
additional requested bytes per PUT, comparing medians.
Eight blocks fit in the 12-entry sharing allowance once,
while two 64 KiB blocks fit six times. A replacement that
could not reserve all eight slots submitted borrowed chunks.
The journal copied those into its queue, then the cache copied
them again after the write completed. The four overlapping
replacements could therefore need three additional sets of
copies. No cache slots were held while waiting for another set.

### Independent drives with the same changes

`nativenamedlinks` starts at the open-handle fix.
`nativewriterefs` adds shared layouts for handle writes.
`nativetagfresh` instead adds the PUT receipt and allows
concurrent preparation of replacements on uncapped journals.
`nativetagbatch` includes both changes. All four use the
earlier journal address decoder.

The [32 instrumented runs](journal-alloc-tagcounts-mixed.csv) cover 3,456,000 requests,
32,000 reopens and 192,000 cross-drive denials. Each
run used 36 cycles with the same 1,000 independent clients
and eight rotating paths per drive. The [server counters](journal-alloc-tagcounts-mixed-counts.csv),
[size classes](journal-alloc-tagcounts-mixed-sizes.csv) and [live samples](journal-alloc-tagcounts-mixed-live.csv)
count 237,147,400 allocation and reallocation calls.
These are medians by build. Timings include instrumentation.

| Variant | Calls/request | B/request | Peak live MiB | Peak RSS MiB | Requests/s | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `nativenamedlinks` | 68.79 | 48,000 | 248.84 | 309.19 | 35,128 | 74.68 |
| `nativewriterefs` | 68.79 | 47,987 | 247.60 | 299.47 | 34,569 | 79.85 |
| `nativetagfresh` | 68.47 | 48,015 | 246.24 | 297.84 | 35,436 | 76.45 |
| `nativetagbatch` | 68.43 | 48,048 | 249.85 | 299.12 | 34,205 | 86.24 |

Median changes within rounds follow, with the count of rounds
where the value fell in parentheses.

| Build vs nativenamedlinks | Calls | Requested B | Peak live | Peak RSS |
| --- | ---: | ---: | ---: | ---: |
| `nativewriterefs` | -0.01% (4/8) | -0.04% (6/8) | -0.48% (5/8) | -1.91% (7/8) |
| `nativetagfresh` | -0.49% (8/8) | +0.01% (4/8) | -1.26% (5/8) | -3.20% (7/8) |
| `nativetagbatch` | -0.49% (8/8) | +0.13% (3/8) | -0.93% (4/8) | -3.30% (6/8) |

The combined build saved 0.36 calls per request by the
difference of medians. It had slightly higher byte traffic
and a lower resident peak in six of eight rounds. With one
client per drive, writes never competed to reserve space
for the same file's chunks. The extra copies in the 32-writer
case therefore do not explain memory use across drives.
The uninstrumented runs above give a separate timing comparison.

### Let the journal borrow one exact upload

[The second set of 80 trials](journal-alloc-writer-meter-rangeview.csv)
compares `1c910a7f` with the upload shared across all its
block writes. The cache still obtains one exact allocation
per admitted block after acknowledgement. The journal can
hold references to ranges of the full upload until the group
finishes. Each group must cover the entire allocation. Its
permits charge the sum of the page-rounded sizes of the parts
even if the caller is cancelled. A large vector with unused
capacity takes the existing copy path.

| Writers and paths | Chunk | Pairs | Calls/PUT | Allocated B/PUT | Peak live MiB | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| One | 16 KiB | 4 | 188.83 → 185.81 | 553,412 → 538,874 | 0.78 → 0.78 | 1.26 → 1.22 |
| One | 64 KiB | 4 | 121.05 → 117.92 | 530,239 → 538,853 | 1.15 → 1.34 | 0.82 → 1.05 |
| 32 separate | 16 KiB | 6 | 164.76 → 153.99 | 707,577 → 590,626 | 16.71 → 15.17 | 11.48 → 13.26 |
| 32 separate | 64 KiB | 6 | 106.02 → 102.70 | 639,987 → 566,650 | 13.53 → 13.69 | 9.96 → 9.39 |
| 32 shared | 16 KiB | 6 | 171.07 → 161.94 | 686,863 → 578,900 | 17.38 → 17.53 | 16.30 → 20.73 |
| 32 shared | 64 KiB | 6 | 104.09 → 101.33 | 551,727 → 554,410 | 14.29 → 14.27 | 6.47 → 5.78 |
| 32 separate, 4 KiB files | 64 KiB | 4 | 89.11 → 88.84 | 36,292 → 36,268 | 1.17 → 1.18 | 8.93 → 7.47 |
| 32 separate, 32 blocks | 4 KiB | 4 | 344.91 → 312.50 | 725,248 → 598,688 | 16.42 → 13.08 | 19.37 → 14.26 |

The [size counters](journal-alloc-writer-meter-rangeview-sizes.csv)
show a drop from 14.00 to 8.00 requests of exactly 16 KiB per
PUT on the shared path. For 32 paths the corresponding count
fell from 15.54 to 8.06. Across all sizes, total requested
bytes per PUT fell by 14.82% and 16.57% respectively in the
median pair. At 64 KiB the 32-path workload saved 11.86%,
while the shared path requested 0.70% more. For the 32-block
case, requests of exactly 4 KiB fell from 64.13 to 32.11.

All 106,496 PUTs succeeded and 1,320 final files were verified
after reopening. In the instrumented 16 KiB trials, PUT p99
increased for both 32-writer cases. The timing rows include the
cost of the observer on all server threads. They do not justify
claiming a speed improvement.

### Timing the upload ranges without an allocator observer

The [first client](journal-alloc-writers-viewchunkview.csv) used
32 writers and 4,096 PUTs in each of 40 trials. Each reader case
added four clients downloading the same file. We verified 163,840
PUTs, 28,531 concurrent GETs and 288 final files on restart.
The first and second numbers in each comparison are `fastproof`
at `1c910a7f` and `chunkview` using ranges of the upload.

| Chunk and paths | Pairs | Median PUTs/s | Median paired change | Faster pairs | Median p99 ms | Median paired p99 change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB, one | 4 | 6,881 → 6,979 | +1.92% | 4 | 5.24 → 5.15 | −2.29% |
| 16 KiB, one with readers | 4 | 5,268 → 5,357 | +1.69% | 4 | 7.86 → 7.74 | −1.40% |
| 64 KiB, one | 4 | 8,532 → 8,477 | −0.29% | 1 | 4.28 → 4.36 | +0.35% |
| 64 KiB, one with readers | 4 | 7,499 → 7,337 | −1.53% | 1 | 7.59 → 7.54 | +1.07% |
| 64 KiB, separate | 4 | 9,326 → 9,425 | +1.06% | 4 | 6.46 → 6.23 | −3.42% |

| Chunk and paths | Median pack KiB | Median GETs/s | GET p99 ms | Median PUTs + GETs/s | Median paired total change | More total requests/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB, one | 644 → 644 | — | — | — | — | — |
| 16 KiB, one with readers | 900 → 900 | 3,232 → 3,222 | 2.64 → 2.65 | 8,486 → 8,579 | +1.10% | 4/4 |
| 64 KiB, one | 644 → 644 | — | — | — | — | — |
| 64 KiB, one with readers | 772 → 772 | 1,898 → 1,947 | 4.97 → 4.84 | 9,374 → 9,280 | −0.43% | 0/4 |
| 64 KiB, separate | 7,748 → 7,876 | — | — | — | — | — |

The [Rust client](journal-alloc-hot-viewnative.csv) ran 72 more
trials on one path, with 2,048 PUTs of 128 KiB per trial. Each
case had six matched pairs. All 147,456 PUTs, 555,884 GETs
and 72 reopens passed. The [host samples](journal-alloc-hot-viewnative-host.csv)
gave a one-minute load average between 5.05 and 5.96. Both
clients used the 12-entry cache and reuse from 64 KiB. A rate
of 2,000 means all writers together offered 2,000 PUTs/s.

| Chunks, readers, offered PUTs/s | Median PUTs/s | PUT p99 ms | Median paired p99 change (lower) | Median GETs/s | GET p99 ms | Combined/s | Median paired total change (faster) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB, 0, unlimited | 7,200 → 7,284 | 5.31 → 5.08 | −5.31% (4/6) | — | — | 7,200 → 7,284 | +0.96% (3/6) |
| 16 KiB, 4, unlimited | 4,880 → 4,992 | 8.31 → 7.21 | −13.05% (5/6) | 8,872 → 8,732 | 0.67 → 0.67 | 13,764 → 13,707 | +0.18% (3/6) |
| 16 KiB, 4, 2,000 | 1,999 → 1,999 | 0.74 → 0.75 | +0.91% (3/6) | 13,564 → 13,394 | 0.53 → 0.54 | 15,563 → 15,393 | −0.67% (2/6) |
| 64 KiB, 0, unlimited | 8,933 → 8,410 | 4.28 → 4.52 | +4.91% (2/6) | — | — | 8,933 → 8,410 | −5.33% (0/6) |
| 64 KiB, 4, unlimited | 6,535 → 6,454 | 5.61 → 5.72 | +1.79% (2/6) | 18,843 → 18,786 | 0.34 → 0.35 | 25,390 → 25,274 | −0.61% (0/6) |
| 64 KiB, 4, 2,000 | 1,985 → 1,995 | 4.87 → 6.92 | +59.10% (2/6) | 22,309 → 22,479 | 0.33 → 0.33 | 24,308 → 24,475 | +2.57% (4/6) |

With 16 KiB chunks the observed slowdown under allocation
counting did not repeat. Median paired PUT p99 fell 5.31%
without readers and 13.05% with unpaced readers and writers.
At 64 KiB, write-only throughput fell in all six Rust pairs
with a median change of −5.33%. A two-block replacement
usually has room to prepare both cache buffers before the
barrier. These results prompted a test of sharing the upload
only when no cache reservation is available.

### Checking the stored versions and the disk limit

The [ETag comparison](journal-alloc-receipts-viewreceipttags.csv)
used `namedlinks` at `ab582960` as the earlier server. All
8,192 ordinary PUTs and 99,402 concurrent GETs were verified.
We reconstructed the validators of 4,168 versions from 20,840
blocks in append-only packs. Each of 128 groups of 32 conditional
writes had one winner and 31 HTTP 412 responses. We interrupted
an incomplete upload in each trial and checked all 16 volumes
after restart.

With limits of two, six or 64 payloads, all 12,288 ordinary
[writes without readers](journal-alloc-guards-viewreceiptalone.csv)
succeeded. With [four readers](journal-alloc-guards-viewreceiptread.csv),
12,287 of 12,288 succeeded. One `chunkview` PUT using 16 KiB
chunks on a two-payload pack received HTTP 507. Two slots
cannot fit a new version if both the current and preceding
versions are live. All 148,218 GETs matched accepted data.
The 32 deliberately oversized writes returned 507 and all
48 volumes reopened with the expected contents.

## Testing the fallback when a driver cannot share a cache fill

The existing server can already send complete immutable cached
blocks. On a miss, it normally reads into a separate response
buffer. The `partread` experiment added a request for shared versions
of newly fetched blocks. It pins the file
version while loading and rechecks the lease after the last
read. A shortened block still uses the range path.

These first builds exercised a fallback. The SDK wrapper around
the block store had no implementation of the new operation.
It returned `None` on a miss. This measures the added call and
a second lookup, leaving the original data copy in place.
These trials used 12 entries and 768 KiB per drive, 64 KiB blocks and a
128 KiB HTTP read limit.

The [16 instrumented runs](journal-alloc-coldcounts-mixed.csv) cover 1,728,000 requests,
16,000 reopens and 96,000 cross-drive denials. Each
run used 36 cycles with the same 1,000 independent clients
and eight rotating paths per drive. The [server counters](journal-alloc-coldcounts-mixed-counts.csv),
[size classes](journal-alloc-coldcounts-mixed-sizes.csv) and [live samples](journal-alloc-coldcounts-mixed-live.csv)
count 118,419,789 allocation and reallocation calls.
These are medians by build. Timings include instrumentation.

| Variant | Calls/request | B/request | Peak live MiB | Peak RSS MiB | Requests/s | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `nativetagbatch` | 68.48 | 48,007 | 245.88 | 301.55 | 36,237 | 69.79 |
| `nativepartread` | 68.59 | 48,060 | 248.36 | 302.16 | 36,828 | 73.90 |

Median changes within rounds follow, with the count of rounds
where the value fell in parentheses.

| Build vs nativetagbatch | Calls | Requested B | Peak live | Peak RSS |
| --- | ---: | ---: | ---: | ---: |
| `nativepartread` | +0.17% (0/8) | +0.03% (4/8) | +1.43% (3/8) | +0.01% (4/8) |

The extra request to the driver cost 0.11 more calls per
operation by the difference of medians. It did not reduce
allocated bytes consistently. An eight-path client typically
asks for a file written four cycles earlier, so a miss is
not guaranteed.

### Release cost of the unused read attempt

The [16 release trials](journal-alloc-coldgets-mixed.csv) and
[client checks](journal-alloc-coldgets-clients.csv) covered 1,728,000 requests,
16,000 drive reopens and 96,000 cross-drive denials.
Each of 1,000 clients issued 36 cycles on its own drive with
eight rotating paths and the 70/20/10 mix of 4, 16 and 128 KiB
payloads. The slowest client completed at least 58 requests
in the first two seconds. The one-minute [host load](journal-alloc-coldgets-mixed-host.csv)
ranged from 3.48 to 8.02. We also recorded
[pre-run counters](journal-alloc-coldgets-mixed-pre.csv) for 15 trials.

Rows in the first table are medians. The second reports
median paired changes from `tagbatch`. Counts in parentheses
show faster rates, lower p99 or lower sampled peak RSS.

| Build | Requests/s | First 2 s | With setup | p99 ms | PUT / GET / DELETE p99 ms | Peak RSS MiB | Min replies per client, first 2 s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `tagbatch` | 36,680 | 36,426 | 29,518 | 64.69 | 71.13 / 17.56 / 62.06 | 299.51 | 62 |
| `partread` | 35,132 | 35,122 | 28,492 | 72.18 | 78.96 / 23.08 / 74.15 | 301.10 | 58 |

| Candidate | Requests/s | First 2 s | With setup | p99 | PUT p99 | GET p99 | DELETE p99 | Peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `partread` | −4.40% (2/8) | −3.48% (2/8) | −3.96% (2/8) | +7.41% (1/8) | +6.85% (2/8) | +6.64% (2/8) | +10.10% (1/8) | +0.13% (3/8) |

The fallback was slower in six rounds and had a higher p99
in seven. It also ran during different levels of host activity.
Median paired throughput fell by 4.40% and p99 rose by 7.41%.
These results prompted separate checks for forwarding through
the SDK and skipping the attempt on an unsupported backend.
They do not measure the cost of delivering shared bytes after
a miss.

## Trading read latency for more concurrent replacements

These servers differ only in the number of buffered unconditional
replacements that can prepare one path at once. They use
`1c910a7f` with the original cache fill path, an uncapped journal,
paired checkpoints and reuse at 64 KiB. Every PUT still had to
publish its own version and return its own ETag. A conditional
writer still drained the whole semaphore before its final check.
Each build occupied each position twice per workload. We repeated
the trials with and without readers, and with readers and an
aggregate target of 2,000 PUTs/s.

The [300 release trials](journal-alloc-hot-pacing.csv) used the
same Rust client, 32 writers and 128 KiB per PUT. In 10 rounds
per case, we checked 614,400 PUTs, 2,252,745 GETs and
300 restarts. The [host samples](journal-alloc-hot-pacing-host.csv)
showed a one-minute load average ranging from 6.52 to 14.85.
Rows show medians. Open means that writers sent a new
request as soon as the previous one completed. Combined
throughput is the median of the within-run sums.

| Chunks | Readers | Offered PUTs/s | Slots | PUT/s | PUT p99 ms | GET/s | GET p99 ms | Combined/s |
| ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 16 KiB | 0 | Open | 1 | 3,869 | 9.21 | — | — | 3,869 |
| 16 KiB | 0 | Open | 2 | 5,255 | 7.10 | — | — | 5,255 |
| 16 KiB | 0 | Open | 4 | 6,668 | 5.61 | — | — | 6,668 |
| 16 KiB | 0 | Open | 8 | 8,292 | 4.88 | — | — | 8,292 |
| 16 KiB | 0 | Open | 16 | 10,384 | 4.59 | — | — | 10,384 |
| 16 KiB | 4 | Open | 1 | 2,290 | 16.16 | 9,829 | 0.78 | 12,136 |
| 16 KiB | 4 | Open | 2 | 3,258 | 11.05 | 9,343 | 0.84 | 12,559 |
| 16 KiB | 4 | Open | 4 | 4,440 | 8.56 | 8,026 | 0.94 | 12,466 |
| 16 KiB | 4 | Open | 8 | 6,184 | 6.27 | 7,826 | 1.07 | 14,075 |
| 16 KiB | 4 | Open | 16 | 8,020 | 5.78 | 7,654 | 1.40 | 15,618 |
| 16 KiB | 4 | 2,000 | 1 | 1,998 | 3.96 | 10,352 | 0.82 | 12,324 |
| 16 KiB | 4 | 2,000 | 2 | 1,999 | 1.11 | 11,589 | 0.75 | 13,587 |
| 16 KiB | 4 | 2,000 | 4 | 1,999 | 1.07 | 11,494 | 0.75 | 13,493 |
| 16 KiB | 4 | 2,000 | 8 | 1,998 | 1.04 | 11,686 | 0.73 | 13,681 |
| 16 KiB | 4 | 2,000 | 16 | 1,998 | 1.29 | 11,673 | 0.78 | 13,672 |
| 64 KiB | 0 | Open | 1 | 4,369 | 8.55 | — | — | 4,369 |
| 64 KiB | 0 | Open | 2 | 5,937 | 6.03 | — | — | 5,937 |
| 64 KiB | 0 | Open | 4 | 8,183 | 4.65 | — | — | 8,183 |
| 64 KiB | 0 | Open | 8 | 10,194 | 4.04 | — | — | 10,194 |
| 64 KiB | 0 | Open | 16 | 12,158 | 4.19 | — | — | 12,158 |
| 64 KiB | 4 | Open | 1 | 2,514 | 49.76 | 18,959 | 0.58 | 21,473 |
| 64 KiB | 4 | Open | 2 | 3,627 | 16.04 | 18,605 | 0.43 | 22,216 |
| 64 KiB | 4 | Open | 4 | 5,731 | 6.58 | 17,362 | 0.47 | 23,106 |
| 64 KiB | 4 | Open | 8 | 7,566 | 5.25 | 14,117 | 0.72 | 21,722 |
| 64 KiB | 4 | Open | 16 | 9,820 | 4.94 | 11,935 | 0.97 | 21,671 |
| 64 KiB | 4 | 2,000 | 1 | 1,858 | 54.69 | 20,117 | 0.52 | 21,985 |
| 64 KiB | 4 | 2,000 | 2 | 1,972 | 11.71 | 20,837 | 0.46 | 22,819 |
| 64 KiB | 4 | 2,000 | 4 | 1,996 | 3.21 | 20,986 | 0.42 | 22,983 |
| 64 KiB | 4 | 2,000 | 8 | 1,997 | 2.94 | 20,122 | 0.51 | 22,093 |
| 64 KiB | 4 | 2,000 | 16 | 1,998 | 4.56 | 20,877 | 0.44 | 22,875 |

Moving from four slots to sixteen raised unpaced write throughput
in all ten pairs without readers. The paired median gains were
55.07% at 16 KiB and 47.84% at 64 KiB. PUT p99 fell by 19.96%
and 9.23% respectively. Eight slots gave the lowest median PUT
p99 in the 64 KiB write-only case.

With four readers and unpaced writers at 64 KiB, sixteen slots
cut GET throughput in all ten pairs. In the median pair, GET
throughput fell 31.02%, GET p99 rose 106.73%, and aggregate
throughput fell 6.30%. With 16 KiB chunks, combined throughput
rose 26.03% but GET p99 still increased 40.86%. At 2,000 offered
PUTs/s with 64 KiB chunks, throughput was already close to target
with four slots. This argues against a blanket increase.

### Accounting for reads on the same drive

We repeated the one-file test with three policies. The four-slot
control is `fastproof`. A fixed sixteen slots is `gatesixteen`.
The `pulse` build starts with sixteen permits and charges four
permits for a large upload. A GET on the same drive also makes
the next sixteen small submissions cost four permits each,
keeping more capacity for reads. The hint is independent of the
semaphore's exclusive publication rule. The three corresponding
builds using ranges of an upload are `chunkview`, `wideview`
and `pulseview`. A small upload here is at most 128 KiB.

The [216 release trials](journal-alloc-hot-adaptive.csv) used the
same Rust client, 32 writers and 128 KiB per PUT. In 6 rounds
per case, we checked 442,368 PUTs, 1,584,103 GETs and
216 restarts. The [host samples](journal-alloc-hot-adaptive-host.csv)
showed a one-minute load average ranging from 5.70 to 7.54.
Rows show medians. Open means that writers sent a new
request as soon as the previous one completed. Combined
throughput is the median of the within-run sums.

| Chunks | Readers | Offered PUTs/s | Build | PUT/s | PUT p99 ms | GET/s | GET p99 ms | Combined/s |
| ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 16 KiB | 0 | Open | fastproof | 7,079 | 5.45 | — | — | 7,079 |
| 16 KiB | 0 | Open | chunkview | 7,178 | 5.18 | — | — | 7,178 |
| 16 KiB | 0 | Open | gatesixteen | 10,427 | 4.91 | — | — | 10,427 |
| 16 KiB | 0 | Open | wideview | 10,448 | 5.13 | — | — | 10,448 |
| 16 KiB | 0 | Open | pulse | 10,075 | 5.73 | — | — | 10,075 |
| 16 KiB | 0 | Open | pulseview | 10,442 | 6.15 | — | — | 10,442 |
| 16 KiB | 4 | Open | fastproof | 4,767 | 7.41 | 8,892 | 0.67 | 13,745 |
| 16 KiB | 4 | Open | chunkview | 4,791 | 7.59 | 8,758 | 0.70 | 13,610 |
| 16 KiB | 4 | Open | gatesixteen | 7,994 | 5.92 | 9,270 | 1.00 | 17,332 |
| 16 KiB | 4 | Open | wideview | 8,065 | 6.00 | 9,296 | 0.99 | 17,420 |
| 16 KiB | 4 | Open | pulse | 4,778 | 7.42 | 8,843 | 0.68 | 13,674 |
| 16 KiB | 4 | Open | pulseview | 4,853 | 7.89 | 8,791 | 0.67 | 13,695 |
| 64 KiB | 0 | Open | fastproof | 8,913 | 4.22 | — | — | 8,913 |
| 64 KiB | 0 | Open | chunkview | 8,892 | 4.38 | — | — | 8,892 |
| 64 KiB | 0 | Open | gatesixteen | 13,060 | 4.24 | — | — | 13,060 |
| 64 KiB | 0 | Open | wideview | 13,360 | 4.18 | — | — | 13,360 |
| 64 KiB | 0 | Open | pulse | 13,284 | 3.93 | — | — | 13,284 |
| 64 KiB | 0 | Open | pulseview | 13,377 | 3.93 | — | — | 13,377 |
| 64 KiB | 4 | Open | fastproof | 6,608 | 5.58 | 18,779 | 0.35 | 25,288 |
| 64 KiB | 4 | Open | chunkview | 6,510 | 5.93 | 18,794 | 0.35 | 25,330 |
| 64 KiB | 4 | Open | gatesixteen | 10,817 | 4.58 | 12,740 | 0.78 | 23,661 |
| 64 KiB | 4 | Open | wideview | 11,001 | 4.75 | 12,923 | 0.72 | 23,927 |
| 64 KiB | 4 | Open | pulse | 6,529 | 5.74 | 18,834 | 0.36 | 25,301 |
| 64 KiB | 4 | Open | pulseview | 6,437 | 5.76 | 18,765 | 0.35 | 25,275 |

The table shows the unpaced cases. The CSV also includes
the trials at 2,000 offered PUTs/s with four readers.

Against the four-slot control, `pulse` raised 64 KiB write-only
throughput in all six rounds, with paired medians of +49.03%
for rate and −7.50% for PUT p99. With four readers the median
paired changes in GET throughput and GET p99 were −0.32%
and −0.70%. At 16 KiB with writers alone the gain was 45.33%
but PUT p99 rose 5.49%. Sharing the full upload under that
policy also raised PUT p99 in four of six write-only trials at
16 KiB. At 64 KiB with four readers and a target of 2,000
PUTs/s, median PUT p99 reached 10.82 ms for `pulseview`
and 3.95 ms for the control.

### Preparing cache blocks before the worker barrier

The `flexview` build keeps the four-slot limit and uses a
cache allocation for each chunk when it can reserve the entire
group. Otherwise the worker holds ranges of the upload and
the cache copies the blocks on acknowledgement. `flexpulse`
combines this strategy with the read-sensitive sixteen-slot
limit above. We repeated four controls to check both factors.
All used the same server settings as the preceding trials.

The [216 release trials](journal-alloc-hot-dual.csv) used the
same Rust client, 32 writers and 128 KiB per PUT. In 6 rounds
per case, we checked 442,368 PUTs, 1,669,987 GETs and
216 restarts. The [host samples](journal-alloc-hot-dual-host.csv)
showed a one-minute load average ranging from 4.33 to 6.46.
Rows show medians. Open means that writers sent a new
request as soon as the previous one completed. Combined
throughput is the median of the within-run sums.

| Chunks | Readers | Offered PUTs/s | Build | PUT/s | PUT p99 ms | GET/s | GET p99 ms | Combined/s |
| ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 16 KiB | 0 | Open | fastproof | 6,940 | 5.38 | — | — | 6,940 |
| 16 KiB | 0 | Open | chunkview | 6,859 | 5.31 | — | — | 6,859 |
| 16 KiB | 0 | Open | flexview | 6,991 | 5.49 | — | — | 6,991 |
| 16 KiB | 0 | Open | pulse | 10,157 | 5.47 | — | — | 10,157 |
| 16 KiB | 0 | Open | pulseview | 10,504 | 5.71 | — | — | 10,504 |
| 16 KiB | 0 | Open | flexpulse | 10,430 | 6.41 | — | — | 10,430 |
| 16 KiB | 4 | Open | fastproof | 4,693 | 7.63 | 8,912 | 0.68 | 13,583 |
| 16 KiB | 4 | Open | chunkview | 4,727 | 7.70 | 8,745 | 0.70 | 13,482 |
| 16 KiB | 4 | Open | flexview | 4,735 | 7.48 | 8,955 | 0.66 | 13,675 |
| 16 KiB | 4 | Open | pulse | 4,648 | 7.89 | 8,934 | 0.67 | 13,631 |
| 16 KiB | 4 | Open | pulseview | 4,678 | 7.59 | 8,875 | 0.67 | 13,511 |
| 16 KiB | 4 | Open | flexpulse | 4,729 | 7.68 | 8,976 | 0.67 | 13,652 |
| 64 KiB | 0 | Open | fastproof | 8,928 | 4.24 | — | — | 8,928 |
| 64 KiB | 0 | Open | chunkview | 8,739 | 4.26 | — | — | 8,739 |
| 64 KiB | 0 | Open | flexview | 8,916 | 4.17 | — | — | 8,916 |
| 64 KiB | 0 | Open | pulse | 13,264 | 4.04 | — | — | 13,264 |
| 64 KiB | 0 | Open | pulseview | 13,540 | 3.97 | — | — | 13,540 |
| 64 KiB | 0 | Open | flexpulse | 13,422 | 3.88 | — | — | 13,422 |
| 64 KiB | 4 | Open | fastproof | 6,501 | 5.79 | 18,745 | 0.35 | 25,283 |
| 64 KiB | 4 | Open | chunkview | 6,566 | 5.50 | 18,809 | 0.34 | 25,349 |
| 64 KiB | 4 | Open | flexview | 6,553 | 5.78 | 18,603 | 0.35 | 25,219 |
| 64 KiB | 4 | Open | pulse | 6,466 | 5.87 | 18,793 | 0.35 | 25,270 |
| 64 KiB | 4 | Open | pulseview | 6,472 | 5.73 | 18,829 | 0.34 | 25,255 |
| 64 KiB | 4 | Open | flexpulse | 6,574 | 5.63 | 18,801 | 0.35 | 25,354 |

The table shows unpaced writers. At 64 KiB without readers,
`flexview` was within 0.30% of the control by the paired median.
Adding the read-sensitive limit raised write-only throughput
50.73% with 8.16% lower PUT p99. With readers, the corresponding
rate changes were +1.29% for writes and +0.59% for reads. At
16 KiB without readers the rate rose 46.62%, while p99 was
18.85% higher. We also recorded the cases with 2,000 offered
PUTs/s. For 64 KiB, PUT p99 varied substantially between series.
It reached 17.92 ms for `fastproof` in this run and was 3.95 ms
in the preceding one. The outcome for paced p99 needs more
evidence.

### Reserving cache space before submission

When every part fits the cache budget, the journal and the
cache can share the final block allocations. Under pressure the
worker borrows ranges of the upload and the cache makes separate
admission decisions after acknowledgement. Each comparison used
a fresh `1c910a7f` control.

[Four outstanding replacements](journal-alloc-writer-meter-windowcache.csv)
and [request sizes](journal-alloc-writer-meter-windowcache-sizes.csv)
for `flexview` gave the following medians.

| Writers and paths | Chunk | Pairs | Calls/PUT | Allocated B/PUT | Peak live MiB | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| One | 16 KiB | 4 | 189.02 → 187.05 | 519,727 → 511,993 | 0.78 → 0.62 | 0.47 → 0.49 |
| One | 64 KiB | 4 | 121.10 → 119.14 | 493,362 → 497,524 | 1.08 → 1.21 | 0.45 → 0.51 |
| 32 separate | 16 KiB | 6 | 162.98 → 153.07 | 697,634 → 574,301 | 15.59 → 15.34 | 10.96 → 12.57 |
| 32 separate | 64 KiB | 6 | 105.89 → 104.11 | 635,572 → 564,213 | 13.77 → 11.67 | 6.22 → 6.11 |
| 32 shared | 16 KiB | 6 | 172.05 → 163.81 | 656,019 → 560,478 | 14.07 → 13.78 | 5.45 → 5.45 |
| 32 shared | 64 KiB | 6 | 104.04 → 102.03 | 549,591 → 552,628 | 14.58 → 15.08 | 4.34 → 4.71 |
| 32 separate, 4 KiB files | 64 KiB | 4 | 88.94 → 88.93 | 36,338 → 36,375 | 1.17 → 1.16 | 6.32 → 6.55 |
| 32 separate, 32 blocks | 4 KiB | 4 | 338.51 → 306.08 | 709,511 → 579,214 | 14.36 → 12.73 | 15.71 → 17.39 |

[Up to sixteen with the read hint](journal-alloc-writer-meter-readhint.csv)
and [request sizes](journal-alloc-writer-meter-readhint-sizes.csv)
for `flexpulse` show the additional effect of the wider groups.

| Writers and paths | Chunk | Pairs | Calls/PUT | Allocated B/PUT | Peak live MiB | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| One | 16 KiB | 4 | 188.98 → 187.03 | 533,775 → 531,377 | 0.62 → 0.75 | 0.52 → 0.58 |
| One | 64 KiB | 4 | 121.09 → 119.02 | 495,880 → 496,867 | 1.26 → 1.18 | 0.48 → 0.48 |
| 32 separate | 16 KiB | 6 | 162.82 → 152.70 | 698,817 → 571,521 | 15.55 → 14.03 | 11.14 → 8.95 |
| 32 separate | 64 KiB | 6 | 106.30 → 103.78 | 636,115 → 566,954 | 13.39 → 12.30 | 7.97 → 6.25 |
| 32 shared | 16 KiB | 6 | 172.05 → 135.61 | 661,151 → 563,423 | 14.15 → 11.77 | 5.51 → 6.53 |
| 32 shared | 64 KiB | 6 | 103.98 → 98.04 | 548,299 → 551,682 | 14.39 → 8.27 | 4.71 → 6.72 |
| 32 separate, 4 KiB files | 64 KiB | 4 | 89.77 → 89.75 | 36,639 → 36,530 | 1.19 → 1.17 | 6.43 → 6.60 |
| 32 separate, 32 blocks | 4 KiB | 4 | 341.06 → 309.03 | 715,294 → 579,455 | 13.42 → 11.96 | 15.63 → 15.42 |

Both strategies reduced requests of exactly 16 KiB from 13.99 to
8.00 per PUT on the shared path. With the read hint, total
allocation and reallocation calls fell from 172.05 to 135.61
and requested bytes fell 15.14% in the median pair. At 64 KiB
the shared case requested 0.50% more bytes. Separate paths
saved 18.17% and 11.05% respectively. The 4 KiB files fit in
one block and showed little change.

All 212,992 PUTs in the 160 trials succeeded and 2,640 final
files were checked after reopening. Peak live bytes are the
largest sample of outstanding Rust allocations. At 100 ms
intervals these short runs often yielded only two to five
samples. They can miss spikes and do not measure process RSS.
Use the uninstrumented trials for timing.

## Returning cache fills through the SDK

The earlier `partread` trial missed the new method in the SDK's
block store wrapper. The corrected `fastcold` version forwards
misses to the cache unless diagnostics or telemetry need to
observe ordinary reads. A test checks pointer identity after a
miss and verifies that clearing the cache leaves the response
intact. It passed with SDK observability both enabled and disabled.
The control is `1c910a7f`. Both builds include the same allocation
observer.

### Twelve entries and 768 KiB per drive

The [4 instrumented runs](journal-alloc-fullcachecount-mixed.csv) cover 432,000 requests,
4,000 reopens and 24,000 cross-drive denials. Each
run used 36 cycles with the same 1,000 independent clients
and eight rotating paths per drive. The [server counters](journal-alloc-fullcachecount-mixed-counts.csv),
[size classes](journal-alloc-fullcachecount-mixed-sizes.csv) and [live samples](journal-alloc-fullcachecount-mixed-live.csv)
count 29,577,449 allocation and reallocation calls.
These are medians by build. Timings include instrumentation.

| Variant | Calls/request | B/request | Peak live MiB | Peak RSS MiB | Requests/s | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `nativefastproof` | 68.46 | 48,028 | 241.24 | 299.81 | 36,697 | 66.93 |
| `nativefastcold` | 68.47 | 43,816 | 248.41 | 302.32 | 37,495 | 71.80 |

Median changes within rounds follow, with the count of rounds
where the value fell in parentheses.

| Build vs nativefastproof | Calls | Requested B | Peak live | Peak RSS |
| --- | ---: | ---: | ---: | ---: |
| `nativefastcold` | +0.01% (0/2) | -8.77% (2/2) | +2.97% (0/2) | +0.82% (1/2) |

After each client run we waited for a new cumulative cache report
from **every** drive before shutdown. No drive had logged a report
during the timed work. These counters include setup and the final
reads on fresh connections. They exclude the separate reopen after
the server restarts. The allocation counters cover the measured
request window.

All four reports across the fleet gave exactly 48,066 hits, 9,134
misses, 9,134 completed backing reads, 598,605,824 backing bytes,
46,634 evictions and no read failures per run. The largest cache
held 12 entries and 786,432 bytes. The fleet held 152,371,200
bytes after each run. Each drive uses one payload size throughout
the trial. A drive with 128 KiB files needs two 64 KiB blocks per
file, so its seven live files do not all fit.

The 8.77% reduction in requested bytes came with slightly more
allocation calls, 2.97% higher sampled live peaks and mixed RSS
results. GET p99 fell in both pairs. Overall p99 moved in opposite
directions. Two pairs are too few to establish a timing trend.

### Two entries and 128 KiB per drive

The [12 instrumented runs](journal-alloc-smallcachecount-mixed.csv) cover 1,296,000 requests,
12,000 reopens and 72,000 cross-drive denials. Each
run used 36 cycles with the same 1,000 independent clients
and eight rotating paths per drive. The [server counters](journal-alloc-smallcachecount-mixed-counts.csv),
[size classes](journal-alloc-smallcachecount-mixed-sizes.csv) and [live samples](journal-alloc-smallcachecount-mixed-live.csv)
count 93,493,940 allocation and reallocation calls.
These are medians by build. Timings include instrumentation.

| Variant | Calls/request | B/request | Peak live MiB | Peak RSS MiB | Requests/s | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `nativefastproof` | 71.99 | 52,556 | 121.27 | 169.80 | 35,701 | 74.93 |
| `nativefastcold` | 72.29 | 46,100 | 120.74 | 168.10 | 35,640 | 75.67 |

Median changes within rounds follow, with the count of rounds
where the value fell in parentheses.

| Build vs nativefastproof | Calls | Requested B | Peak live | Peak RSS |
| --- | ---: | ---: | ---: | ---: |
| `nativefastcold` | +0.42% (0/6) | -12.26% (6/6) | +0.16% (3/6) | -0.92% (4/6) |

Across all 12 runs, **every** lookup missed. Each run had
57,200 successful backing reads for 1,001,062,400 bytes, zero
failed reads, 104,700 evictions and 2,000 entries left in the
cache, using 25,395,200 bytes across the fleet. No earlier
cache reports were emitted. The per-drive bounds held even for
the largest payloads.

The median pair requested 12.3% fewer bytes with 0.42% more
allocation calls. Live peaks fell in three pairs and rose in
three. The profiles account for the same number of cache
operations. Sharing the bytes on a miss saves a copy even
when there are no subsequent hits.

### Release measurements without the allocation observer

[Six more pairs](journal-alloc-smallcachetime-mixed.csv) used the
same two-entry cache. We verified 1,296,000 requests, reopened
12,000 drives and observed 72,000 expected cross-drive denials.
There were 57,200 completed backing reads, no hits and no failed
reads in every trial. The setup column includes the client's
preparation time. The [host table](journal-alloc-smallcachetime-mixed-host.csv)
also gives the rate including both server startup and client
preparation.

| Variant | First two seconds | Including setup | Peak RSS MiB | Requests/s | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| `fastproof`, control | 33,821 | 27,398 | 171.20 | 33,824 | 92.98 |
| `fastcold`, shared fill | 33,156 | 26,816 | 174.28 | 32,779 | 90.81 |

The median within-pair change was −0.41% in throughput and
−1.78% in overall p99. The first control trial was unusually
slow at 13,228 requests/s, 629.24 ms PUT p99 and 13.74 ms GET
p99. The table includes it. Looking just at rounds two through
six, the median changes were −1.50% in throughput and about
−0.5% in p99. The machine-wide samples cover the last five
pairs including setup and restart. They cannot explain the
first pair. The change reduces copying on misses. These trials
show no consistent speed benefit.

## Choosing the limit for a busy path

The control (`fastproof`, commit `1c910a7f`) allowed four
simultaneous buffered replacements. The three candidates combine
the cache reservation above with limits of eight (`flexmid`),
twelve (`flexgroup`) and sixteen (`flexpulse`). Large writes
take one quarter of the permits. After a GET the next eight,
twelve or sixteen small submissions on that drive also take a
quarter each. The limit applies to one path. The read hint
applies to the whole drive on this listener.

The [216 release trials](journal-alloc-hot-weights.csv) used the
same Rust client, 32 writers and 128 KiB per PUT. In 6 rounds
per case, we checked 442,368 PUTs, 1,652,886 GETs and
216 restarts. The [host samples](journal-alloc-hot-weights-host.csv)
showed a one-minute load average ranging from 4.00 to 6.20.
Rows show medians. Open means that writers sent a new
request as soon as the previous one completed. Combined
throughput is the median of the within-run sums.

| Chunks | Readers | Offered PUTs/s | Build | PUT/s | PUT p99 ms | GET/s | GET p99 ms | Combined/s |
| ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 16 KiB | 0 | Open | fastproof | 7,252 | 5.14 | — | — | 7,252 |
| 16 KiB | 0 | Open | flexmid | 9,220 | 4.34 | — | — | 9,220 |
| 16 KiB | 0 | Open | flexgroup | 10,285 | 4.22 | — | — | 10,285 |
| 16 KiB | 0 | Open | flexpulse | 11,051 | 4.47 | — | — | 11,051 |
| 16 KiB | 4 | Open | fastproof | 4,898 | 7.40 | 8,860 | 0.69 | 13,764 |
| 16 KiB | 4 | Open | flexmid | 4,880 | 7.42 | 8,970 | 0.65 | 13,860 |
| 16 KiB | 4 | Open | flexgroup | 4,957 | 7.19 | 8,916 | 0.66 | 13,865 |
| 16 KiB | 4 | Open | flexpulse | 4,966 | 7.20 | 8,940 | 0.66 | 13,921 |
| 64 KiB | 0 | Open | fastproof | 8,821 | 4.25 | — | — | 8,821 |
| 64 KiB | 0 | Open | flexmid | 11,032 | 4.23 | — | — | 11,032 |
| 64 KiB | 0 | Open | flexgroup | 12,329 | 4.40 | — | — | 12,329 |
| 64 KiB | 0 | Open | flexpulse | 13,203 | 3.76 | — | — | 13,203 |
| 64 KiB | 4 | Open | fastproof | 6,432 | 5.79 | 18,617 | 0.35 | 25,113 |
| 64 KiB | 4 | Open | flexmid | 6,462 | 5.63 | 18,847 | 0.35 | 25,367 |
| 64 KiB | 4 | Open | flexgroup | 6,468 | 5.63 | 18,832 | 0.35 | 25,319 |
| 64 KiB | 4 | Open | flexpulse | 6,286 | 5.74 | 18,847 | 0.35 | 25,284 |

The CSV also includes two controls without the shared upload
ranges, `fourgroup` with twelve permits and `pulse` with sixteen.
In the sixteen-permit trial with ranges, the median pair wrote
52.82% more files per second at 16 KiB and 50.18% more at 64 KiB
without concurrent readers. With readers at 64 KiB, PUTs fell
2.50%, GETs rose 1.30% and the combined rate rose 0.16%. At
16 KiB the combined rate rose 0.71%. Each write-only case used
a median of 644 → 2,180 KiB for the pack after shutdown.

The 16 KiB write-only PUT p99 fell 14.69% here, after rising
18.85% in the preceding series. For paced writers at 2,000 PUTs/s
and 64 KiB chunks, the sixteen-permit candidate won three of six
pairs on PUT p99. Medians were 3.66 → 3.48 ms while the median of
within-pair changes was +23.33%. Neither result establishes a
consistent reduction in tail latency.

### Repeating the intermediate limits

The [216 release trials](journal-alloc-hot-bounds.csv) used the
same Rust client, 32 writers and 128 KiB per PUT. In 6 rounds
per case, we checked 442,368 PUTs, 1,663,439 GETs and
216 restarts. The [host samples](journal-alloc-hot-bounds-host.csv)
showed a one-minute load average ranging from 4.99 to 6.23.

This repeat included four, eight and twelve permits with the
cache change and the same limits without it. The table below
combines paired observations from this repeat, the preceding
comparison and the [earlier cache comparison](journal-alloc-hot-dual.csv).
Each candidate appeared in two of the three series. Each row
uses twelve pairs against the four-permit control. First come
the changes for unpaced writers with no readers and the median
final pack size. The last three columns show rate changes with
four readers.

| Chunk | Limit | PUT/s | PUT p99 | Lower p99 | Pack KiB | PUT/s with readers | GET/s | Total/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB | 8 | +27.10% | -12.68% | 12/12 | 1,156 | +0.35% | +1.15% | +0.84% |
| 16 KiB | 12 | +42.09% | -14.71% | 10/12 | 1,668 | +0.91% | +0.92% | +1.13% |
| 16 KiB | 16 | +51.48% | -1.21% | 6/12 | 2,180 | +0.98% | +0.60% | +0.71% |
| 64 KiB | 8 | +25.32% | -0.95% | 6/12 | 1,156 | -1.19% | +1.30% | +0.51% |
| 64 KiB | 12 | +38.40% | -1.34% | 8/12 | 1,668 | -0.50% | +0.35% | +0.05% |
| 64 KiB | 16 | +50.53% | -10.13% | 11/12 | 2,180 | +0.03% | +0.92% | +0.07% |

Sixteen offered the highest throughput without readers. The
extra space for the larger group was visible after the writes
finished. At 16 KiB, p99 fell in only half the comparisons with
sixteen permits. At 64 KiB, the changes in combined rate with
readers were all within 1%.

### Checking the first writes after a read

Each client verifies the initial payload with a GET. That marks
the drive as recently read, even in a write-only trial. To
separate this effect from sustained latency we ran
[128 more trials](journal-alloc-hot-starttail.csv) with the same
32 writers, eight rotations through four builds and 4,096 timed
PUTs per run. Half the runs inserted 32 serial replacements of
the initial file between the last setup GET and the timed start.
We kept the payload seeds paired. After the run we grouped the
PUTs by start time. The last three columns are medians of
per-run segment p99 latencies in milliseconds. There was no
pause between segments.

| Chunk | Prior PUTs | Build | PUTs/s | Overall p99 ms | First 256 | Middle 3,584 | Last 256 |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 16 KiB | 0 | `fastproof` | 6,901 | 5.99 | 6.42 | 6.01 | 4.98 |
| 16 KiB | 0 | `flexpulse` | 10,345 | 5.76 | 6.09 | 5.16 | 3.95 |
| 16 KiB | 0 | `flexgroup` | 9,909 | 5.82 | 6.07 | 4.69 | 3.94 |
| 16 KiB | 0 | `flexmid` | 8,883 | 5.80 | 6.53 | 5.07 | 4.22 |
| 16 KiB | 32 | `fastproof` | 6,879 | 7.01 | 6.50 | 5.61 | 5.02 |
| 16 KiB | 32 | `flexpulse` | 10,783 | 5.07 | 5.29 | 5.07 | 4.19 |
| 16 KiB | 32 | `flexgroup` | 10,080 | 5.06 | 5.39 | 4.73 | 3.95 |
| 16 KiB | 32 | `flexmid` | 8,985 | 5.62 | 5.80 | 5.40 | 4.30 |
| 64 KiB | 0 | `fastproof` | 8,676 | 5.14 | 5.97 | 4.80 | 4.25 |
| 64 KiB | 0 | `flexpulse` | 12,871 | 4.48 | 5.40 | 3.63 | 3.49 |
| 64 KiB | 0 | `flexgroup` | 12,203 | 4.54 | 6.09 | 4.13 | 3.14 |
| 64 KiB | 0 | `flexmid` | 10,831 | 4.67 | 5.31 | 4.38 | 3.50 |
| 64 KiB | 32 | `fastproof` | 8,472 | 4.64 | 5.33 | 4.60 | 4.12 |
| 64 KiB | 32 | `flexpulse` | 12,824 | 4.24 | 4.68 | 3.97 | 3.47 |
| 64 KiB | 32 | `flexgroup` | 11,825 | 4.33 | 4.89 | 3.66 | 3.41 |
| 64 KiB | 32 | `flexmid` | 10,981 | 4.44 | 5.35 | 3.74 | 3.47 |

The sixteen-permit build completed more writes per second
than the control in all 32 pairs. With 16 KiB chunks and no
extra PUTs, its first 256 calls were slower than its middle
segment. The extra replacements reduced its initial p99 in
eight of eight rounds, by 16.82% in the median pair. They
also exercise the storage and cache, so this comparison cannot
attribute the whole difference to the read hint. Against the
control with no extra PUTs the middle segment's p99 fell by
15.13% at 16 KiB and 26.28% at 64 KiB. The earlier 16 KiB
increase did not persist in the longer tests.

The [system readings](journal-alloc-hot-starttail-host.csv) cover
all 128 runs, including untimed work. All 524,288 timed
replacements and 2,048 extra replacements were acknowledged.
The client checked the final body and ETag and we verified
the last version after each restart.

## Allocation costs with sixteen small writes per path

For the next experiments we selected sixteen permits on uncapped
write-through journals and kept the read hint. This candidate
(`drivepeak`) adds one change to `flexpulse`. When a group
exceeds the entire cache,
it skips copying the initial blocks displaced by later inserts of
the same group. It considers both the entry and byte limits.
A short final block can fit even when a full block cannot.
Acknowledged files still include every block.

The [80 trials](journal-alloc-writer-meter-chosenloads.csv)
compare `fastproof` at `1c910a7f` and `drivepeak`. They cover
106,496 PUTs with 1,320 final files checked after reopening.
The cache holds 12 entries and 768 KiB. Payloads are 128 KiB
except for the 4 KiB file case.

| Writers and paths | Chunk | Pairs | Calls/PUT | Allocated B/PUT | Peak live MiB | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| One | 16 KiB | 4 | 189.00 → 187.04 | 516,639 → 498,497 | 0.88 → 0.62 | 0.52 → 0.47 |
| One | 64 KiB | 4 | 121.09 → 119.08 | 496,056 → 492,302 | 1.18 → 1.34 | 0.46 → 0.48 |
| 32 separate | 16 KiB | 6 | 164.27 → 152.59 | 691,204 → 556,740 | 13.77 → 13.22 | 13.66 → 12.66 |
| 32 separate | 64 KiB | 6 | 105.37 → 102.30 | 642,538 → 562,965 | 14.08 → 13.29 | 11.87 → 11.21 |
| 32 shared | 16 KiB | 6 | 172.33 → 136.40 | 661,927 → 564,112 | 14.18 → 10.78 | 7.98 → 6.51 |
| 32 shared | 64 KiB | 6 | 104.00 → 97.42 | 549,024 → 552,913 | 14.86 → 8.72 | 5.31 → 6.83 |
| 32 separate, 4 KiB files | 64 KiB | 4 | 83.57 → 87.41 | 35,409 → 36,049 | 1.21 → 1.21 | 8.79 → 7.83 |
| 32 separate, 32 blocks | 4 KiB | 4 | 341.97 → 235.65 | 712,392 → 485,834 | 14.33 → 9.22 | 13.53 → 9.53 |

For the 32-block case, [allocations of exactly 4 KiB](journal-alloc-writer-meter-chosenloads-sizes.csv)
fell from 64.14 to 12.09 per write. Total allocation calls fell
30.90% and requested bytes fell 31.74% in the median pair. On
32 separate paths requested bytes fell 19.35% with 16 KiB chunks
and 12.53% with 64 KiB chunks. The shared path with 64 KiB
chunks requested 0.77% more and made 6.17% fewer calls. With
small single-block files, calls rose in all four pairs and
requested bytes rose 0.54% in the median pair.

The sampled live peaks can miss changes between observations.
The p99 values above include the allocator observer. The shared
64 KiB case in particular needs the separate release comparison.

### Checking replacement latency in the selected build

The [Python client](journal-alloc-writers-chosendrivepeak.csv) compared `fastproof` and
`drivepeak` in 40 runs. It checked 163,840 PUTs, 28,243
concurrent GETs and 288 files on restart. Each run had 32
writers, with four readers where indicated.

| Chunk and paths | Pairs | Median PUTs/s | Median paired change | Faster pairs | Median p99 ms | Median paired p99 change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB, one | 4 | 6,895 → 9,591 | +40.82% | 4 | 5.38 → 6.51 | +18.97% |
| 16 KiB, one with readers | 4 | 5,263 → 5,314 | +1.82% | 4 | 8.51 → 8.41 | −3.19% |
| 64 KiB, one | 4 | 8,502 → 9,897 | +16.23% | 4 | 4.38 → 6.68 | +51.74% |
| 64 KiB, one with readers | 4 | 7,547 → 7,301 | −2.31% | 0 | 7.38 → 7.50 | +0.58% |
| 64 KiB, separate | 4 | 6,641 → 7,399 | +7.57% | 4 | 12.28 → 11.11 | −12.14% |

| Chunk and paths | Median pack KiB | Median GETs/s | GET p99 ms | Median PUTs + GETs/s | Median paired total change | More total requests/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB, one | 644 → 2,180 | — | — | — | — | — |
| 16 KiB, one with readers | 900 → 1,604 | 3,191 → 3,159 | 2.63 → 2.70 | 8,494 → 8,522 | +1.00% | 3/4 |
| 64 KiB, one | 644 → 2,180 | — | — | — | — | — |
| 64 KiB, one with readers | 772 → 1,092 | 1,846 → 1,975 | 5.12 → 4.83 | 9,383 → 9,360 | −0.34% | 1/4 |
| 64 KiB, separate | 8,196 → 8,196 | — | — | — | — | — |

The [72 release trials](journal-alloc-hot-chosennative.csv) used the
same Rust client, 32 writers and 128 KiB per PUT. In 6 rounds
per case, we checked 147,456 PUTs, 528,704 GETs and
72 restarts. The [host samples](journal-alloc-hot-chosennative-host.csv)
showed a one-minute load average ranging from 2.88 to 4.65.
The Rust client used one persistent HTTP/1.1 connection per writer
and reader. The reader counts include completions by the last
write. The last column compares the sum of GET and PUT rates.

| Chunks, readers, offered PUTs/s | Median PUTs/s | PUT p99 ms | Median paired p99 change (lower) | Median GETs/s | GET p99 ms | Combined/s | Median paired total change (faster) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB, 0, unlimited | 7,168 → 11,021 | 5.24 → 4.41 | −15.31% (6/6) | — | — | 7,168 → 11,021 | +53.93% (6/6) |
| 16 KiB, 4, unlimited | 4,790 → 4,901 | 7.58 → 7.26 | −0.76% (4/6) | 8,807 → 8,965 | 0.74 → 0.66 | 13,543 → 13,905 | +1.75% (4/6) |
| 16 KiB, 4, 2,000 | 1,998 → 1,999 | 3.18 → 0.83 | −49.51% (4/6) | 12,582 → 13,363 | 0.66 → 0.56 | 14,581 → 15,362 | +2.20% (4/6) |
| 64 KiB, 0, unlimited | 8,686 → 12,796 | 4.37 → 4.13 | −5.16% (4/6) | — | — | 8,686 → 12,796 | +49.86% (6/6) |
| 64 KiB, 4, unlimited | 6,459 → 6,271 | 5.82 → 6.14 | +3.22% (0/6) | 18,900 → 18,568 | 0.35 → 0.38 | 25,429 → 24,804 | −1.12% (0/6) |
| 64 KiB, 4, 2,000 | 1,967 → 1,978 | 35.50 → 26.70 | +2.64% (3/6) | 19,703 → 20,768 | 0.61 → 0.45 | 21,599 → 22,746 | +0.47% (3/6) |

Both clients completed more replacements per second on the single
file without readers. Their tail latency moved in opposite directions.
At 64 KiB per chunk, Python's 32 threads saw a higher p99 in four of
four pairs, while the Rust client recorded a lower p99 in four of six.
With four unpaced readers, the 64 KiB Rust case lost throughput in
all six pairs. Four readers kept the lower write concurrency active
for much of this interval. The higher admission limit can also grow
the reusable block pack by 1.5 MiB in this test.

### Checking writes against concurrent readers and capacity limits

Across [16 validator trials](journal-alloc-receipts-hotlimitstags.csv)
on the control and selected builds we verified 8,192 ordinary PUTs
and 96,542 GETs. The append-only runs let us reconstruct 4,168
tags from 20,840 blocks. In each of 128 groups of conditional
writes, one request succeeded and 31 received HTTP 412. We
interrupted an incomplete upload in each trial and verified all
16 volumes after reopening.

With a limit of two, six or 64 payloads in the block pack, all
12,288 ordinary [writes without readers](journal-alloc-guards-hotlimitsalone.csv)
succeeded. With [four readers](journal-alloc-guards-hotlimitsread.csv),
12,284 of 12,288 succeeded. In the two-payload tests with 16 KiB
chunks, three writes on the control and one on the selected build
received HTTP 507. There is no room for a replacement when
both the current version and a previous version are still live.
All 148,054 GETs matched accepted data. The 32 deliberately
oversized uploads received HTTP 507 and the contents of all 48
capped volumes matched on reopen.

### Varying payload size on the same path

The Rust client ran six pairs per case against `fastproof` and
`drivepeak`. All 32 writers replaced one file at full rate.
The paired total rate compares the sum of GET and PUT rates.

The [96 trials](journal-alloc-hot-hotpathsmall.csv) covered 196,608 PUTs,
350,898 concurrent GETs and 96 restarts. We kept
[host samples](journal-alloc-hot-hotpathsmall-host.csv) for these runs.

| Chunk KiB | PUT KiB | Readers | PUT/s | PUT p99 ms | GET/s | GET p99 ms | Paired total rate |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 128 | 0 | 8,755 → 13,215 | 4.35 → 4.26 | — | — | +47.83% |
| 64 | 128 | 4 | 6,092 → 6,058 | 7.76 → 11.57 | 18,637 → 18,679 | 0.36 → 0.36 | +0.20% |
| 64 | 16 | 0 | 15,223 → 28,475 | 2.39 → 1.87 | — | — | +89.40% |
| 64 | 16 | 4 | 11,080 → 11,274 | 3.32 → 3.24 | 41,016 → 43,546 | 0.35 → 0.16 | +4.09% |
| 64 | 4 | 0 | 17,142 → 32,151 | 2.29 → 1.59 | — | — | +87.72% |
| 64 | 4 | 4 | 12,848 → 12,917 | 2.85 → 2.92 | 43,688 → 44,707 | 0.28 → 0.23 | +1.43% |
| 64 | 64 | 0 | 11,533 → 19,976 | 3.21 → 2.96 | — | — | +73.08% |
| 64 | 64 | 4 | 8,467 → 8,824 | 4.73 → 4.24 | 32,355 → 32,606 | 0.24 → 0.21 | +1.17% |

Without readers, 4 and 16 KiB replacements nearly doubled in rate
and their p99 went down. The four-reader cases gained much less.
The 128 KiB case with four readers had a 60.12% higher PUT p99
in the median pair. The control ranged from 5.57 to 11.40 ms
and the candidate from 5.86 to 12.81 ms. The similar rate of
completed requests hides this variation.

### Running as many readers as writers

We repeated the 128 KiB comparison with up to 32 readers
and 32 writers sharing a single path. This time both builds
used six rounds with 16 and 64 KiB storage chunks.

The [96 trials](journal-alloc-hot-hotpathwide.csv) covered 196,608 PUTs,
682,973 concurrent GETs and 96 restarts. We kept
[host samples](journal-alloc-hot-hotpathwide-host.csv) for these runs.

| Chunk KiB | PUT KiB | Readers | PUT/s | PUT p99 ms | GET/s | GET p99 ms | Paired total rate |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 | 128 | 0 | 6,648 → 9,974 | 6.07 → 5.01 | — | — | +51.58% |
| 16 | 128 | 32 | 2,673 → 2,401 | 21.01 → 40.39 | 21,695 → 20,947 | 2.92 → 3.80 | −7.44% |
| 16 | 128 | 4 | 4,038 → 4,717 | 11.89 → 7.57 | 7,818 → 8,443 | 1.26 → 0.85 | +5.54% |
| 16 | 128 | 8 | 3,423 → 3,601 | 12.48 → 13.67 | 11,837 → 11,877 | 1.61 → 1.39 | +0.17% |
| 64 | 128 | 0 | 8,140 → 12,511 | 5.07 → 4.24 | — | — | +53.67% |
| 64 | 128 | 32 | 3,361 → 4,740 | 41.30 → 10.02 | 22,376 → 25,501 | 6.17 → 1.99 | +22.34% |
| 64 | 128 | 4 | 6,001 → 5,831 | 6.89 → 7.35 | 17,472 → 17,606 | 0.44 → 0.45 | +1.87% |
| 64 | 128 | 8 | 5,056 → 4,844 | 8.78 → 10.16 | 22,889 → 22,115 | 0.66 → 0.72 | −4.51% |

At 32 readers the median changes conceal large swings on both
builds. At 16 KiB, individual PUT p99s ranged from 13.11 to
105.42 ms for the control and 16.81 to 87.46 ms for the candidate.
At 64 KiB the ranges were 11.35–110.49 and 7.41–21.67 ms.
This sample does not establish a consistent benefit at that load.

### Checking the limit on 1,000 separate drives

This workload caps each pack at 2 MiB. A capped journal admits
one publication per path, so the larger allowance for overlapping
replacements did not apply. We compared `fastproof`, `flexview`
(shared uploads when the cache cannot reserve space) and `drivepeak`
(the same change plus the cache size check and read hint). We
ran each possible build order once. All three used the local
journal. This comparison does not measure the gain over SQLite.

The [18 release trials](journal-alloc-weightedmix-mixed.csv) and
[client checks](journal-alloc-weightedmix-clients.csv) covered 1,944,000 requests,
18,000 drive reopens and 108,000 cross-drive denials.
Each of 1,000 clients issued 36 cycles on its own drive with
eight rotating paths and the 70/20/10 mix of 4, 16 and 128 KiB
payloads. The slowest client completed at least 19 requests
in the first two seconds. The one-minute [host load](journal-alloc-weightedmix-mixed-host.csv)
ranged from 2.62 to 10.22. We also recorded
[pre-run counters](journal-alloc-weightedmix-mixed-pre.csv) for 17 trials.

Rows in the first table are medians. The second reports
median paired changes from `fastproof`. Counts in parentheses
show faster rates, lower p99 or lower sampled peak RSS.

| Build | Requests/s | First 2 s | With setup | p99 ms | PUT / GET / DELETE p99 ms | Peak RSS MiB | Min replies per client, first 2 s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `fastproof` | 32,094 | 30,443 | 23,691 | 114.84 | 124.50 / 17.58 / 74.98 | 320.12 | 28 |
| `flexview` | 31,761 | 28,546 | 24,392 | 186.63 | 292.24 / 17.39 / 78.00 | 324.02 | 19 |
| `drivepeak` | 26,609 | 22,567 | 21,649 | 299.27 | 413.78 / 15.26 / 205.64 | 324.98 | 21 |

| Candidate | Requests/s | First 2 s | With setup | p99 | PUT p99 | GET p99 | DELETE p99 | Peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `flexview` | +5.69% (3/6) | −16.02% (2/6) | +10.92% (3/6) | +56.17% (2/6) | +82.42% (2/6) | +9.72% (3/6) | +0.78% (3/6) | +1.62% (2/6) |
| `drivepeak` | −14.64% (2/6) | −8.76% (3/6) | −13.71% (2/6) | +203.96% (2/6) | +269.17% (2/6) | −30.08% (4/6) | +108.66% (3/6) | +2.29% (2/6) |

The complete candidate was slower than the control in four of
six pairs. The median paired change was −14.64% in throughput
and +203.96% in p99, mostly on PUT and DELETE. Across all builds
the four slowest trials with a pre-run sample had a median
16,563 requests/s. The four fastest reached 36,671. Before the
respective trials the host compressed memory at 24.75 and 21.33
MiB/s. These counters do not explain the long write stalls.

### Where the 32 writers spent their time after the limit change

The [88 timed runs](journal-alloc-queue-writers-pathscale.csv) used
Python threads. Both servers had the same additional clocks. The
[3,288 stage summaries](journal-alloc-queue-writers-pathscale-phases.csv) and
[1,320 worker counters](journal-alloc-queue-writers-pathscale-events.csv) cover
344,064 PUTs, 34,187 verified concurrent GETs and 944 final
files read after reopening. Each PUT appears once in the server
trace. The tests recorded 65,540 completed reclamation scans and
3 scans still running at the cutoff. No write needed a replay.

The table compares the builds with four permits (limitsbefore)
and sixteen (limitsafter).
Each stage shows the median of four trial means in milliseconds.
The p99 column gives the median of the four trial p99s. Syncs count
block synchronizations per PUT, including shared barriers. Files
were 128 KiB.

| Writers | Chunks | Path wait | Reuse | Blocks | Publish | Handler | Handler p99 | Syncs/PUT |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 16 KiB | 0.00 → 0.00 | 0.00 → 0.00 | 0.19 → 0.23 | 0.07 → 0.08 | 0.31 → 0.37 | 0.68 → 0.73 | 1.000 → 1.000 |
| 8 separate | 16 KiB | 0.00 → 0.00 | 0.40 → 0.28 | 0.68 → 0.63 | 0.33 → 0.22 | 1.66 → 1.43 | 7.25 → 5.55 | 0.460 → 0.467 |
| 32 separate | 16 KiB | 0.00 → 0.00 | 1.22 → 1.62 | 1.64 → 1.64 | 0.37 → 0.53 | 3.75 → 4.57 | 13.12 → 13.30 | 0.149 → 0.158 |
| 32 shared | 16 KiB | 4.38 → 0.25 | 0.11 → 0.40 | 0.41 → 0.96 | 0.12 → 0.19 | 5.12 → 2.50 | 8.61 → 6.49 | 0.499 → 0.217 |
| 32 shared + 4 readers | 16 KiB | 5.18 → 5.07 | 0.23 → 0.22 | 0.53 → 0.51 | 0.17 → 0.16 | 6.70 → 6.56 | 15.35 → 12.10 | 0.498 → 0.498 |
| 1 | 64 KiB | 0.00 → 0.00 | 0.00 → 0.00 | 0.16 → 0.16 | 0.07 → 0.07 | 0.29 → 0.29 | 0.44 → 0.44 | 1.000 → 1.000 |
| 8 separate | 64 KiB | 0.00 → 0.00 | 0.23 → 0.20 | 0.42 → 0.40 | 0.19 → 0.16 | 1.01 → 0.92 | 3.03 → 1.86 | 0.511 → 0.512 |
| 32 separate | 64 KiB | 0.00 → 0.00 | 0.74 → 0.89 | 1.12 → 1.17 | 0.30 → 0.41 | 2.87 → 3.20 | 8.00 → 10.84 | 0.204 → 0.206 |
| 32 shared | 64 KiB | 3.73 → 0.02 | 0.08 → 0.26 | 0.35 → 0.53 | 0.12 → 0.17 | 4.41 → 2.07 | 7.05 → 5.49 | 0.498 → 0.358 |
| 32 shared + 4 readers | 64 KiB | 3.92 → 4.13 | 0.16 → 0.17 | 0.52 → 0.52 | 0.29 → 0.29 | 5.79 → 6.00 | 14.02 → 12.78 | 0.519 → 0.523 |

The handler clock runs from entry to preparing the reply. The
client includes sending, waiting for the response, reading it and
checking the JSON. The last six columns describe the slowest 1%
of requests in each server trace. These are means over the same
requests within each trace. Other handler work is omitted. The
server and client percentiles can describe different requests.

| Writers | Chunk | PUTs/s | Python p99 ms | Handler p99 ms | Slowest 1% in handler, ms | Of which receiving | Waiting for path | Waiting for reuse | Blocks | Publishing |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 16 KiB | 2,171 → 1,914 | 1.00 → 1.03 | 0.68 → 0.73 | 1.04 → 0.92 | 0.10 → 0.06 | 0.00 → 0.00 | 0.00 → 0.00 | 0.65 → 0.60 | 0.19 → 0.22 |
| 8 separate | 16 KiB | 4,150 → 4,696 | 7.78 → 5.98 | 7.25 → 5.55 | 14.86 → 12.29 | 0.17 → 0.18 | 0.00 → 0.00 | 3.64 → 1.90 | 2.67 → 2.05 | 3.76 → 1.79 |
| 32 separate | 16 KiB | 6,782 → 5,789 | 14.84 → 14.24 | 13.12 → 13.30 | 15.92 → 19.22 | 0.88 → 0.82 | 0.00 → 0.00 | 6.14 → 5.75 | 7.79 → 10.56 | 0.44 → 1.14 |
| 32 shared | 16 KiB | 6,038 → 8,855 | 8.81 → 7.80 | 8.61 → 6.49 | 9.41 → 7.62 | 0.17 → 0.93 | 8.08 → 2.38 | 0.24 → 1.09 | 0.68 → 3.01 | 0.15 → 0.24 |
| 32 shared + 4 readers | 16 KiB | 4,196 → 4,320 | 15.94 → 12.66 | 15.35 → 12.10 | 19.21 → 13.06 | 0.59 → 0.74 | 16.19 → 10.82 | 0.64 → 0.45 | 1.29 → 0.74 | 0.24 → 0.20 |
| 1 | 64 KiB | 2,309 → 2,282 | 0.67 → 0.67 | 0.44 → 0.44 | 0.49 → 0.50 | 0.08 → 0.08 | 0.00 → 0.00 | 0.00 → 0.00 | 0.27 → 0.28 | 0.12 → 0.13 |
| 8 separate | 64 KiB | 6,282 → 6,769 | 3.62 → 2.31 | 3.03 → 1.86 | 3.56 → 2.23 | 0.24 → 0.31 | 0.00 → 0.00 | 1.11 → 0.66 | 1.19 → 1.03 | 0.45 → 0.26 |
| 32 separate | 64 KiB | 7,879 → 7,232 | 9.56 → 12.07 | 8.00 → 10.84 | 8.80 → 15.29 | 1.24 → 1.12 | 0.00 → 0.00 | 3.47 → 4.38 | 3.65 → 7.91 | 0.94 → 2.11 |
| 32 shared | 64 KiB | 6,929 → 8,701 | 7.33 → 7.91 | 7.05 → 5.49 | 7.41 → 6.31 | 0.22 → 4.24 | 6.27 → 0.28 | 0.19 → 0.49 | 0.58 → 1.06 | 0.15 → 0.22 |
| 32 shared + 4 readers | 64 KiB | 3,944 → 3,856 | 18.77 → 17.02 | 14.02 → 12.78 | 17.18 → 13.98 | 3.33 → 4.84 | 12.06 → 7.95 | 0.28 → 0.25 | 0.99 → 0.80 | 0.52 → 0.38 |
| 32 separate, 4 KiB | 64 KiB | 6,139 → 5,678 | 42.46 → 18.16 | 38.94 → 14.29 | 56.90 → 42.82 | 1.94 → 2.27 | 0.00 → 0.00 | 13.10 → 2.98 | 14.92 → 0.66 | 4.35 → 2.84 |

For one file with 64 KiB chunks and no readers, the slowest
1% of handlers spent 6.27 → 0.28 ms waiting for the path but
0.22 → 4.24 ms receiving the request. Block syncs per PUT fell
from 0.498 to 0.358 and metadata syncs from 0.600 to 0.395.
Handler p99 fell, while the Python threads saw higher p99.

On 32 separate paths at the same chunk size, neither build
spent measurable time queuing for another writer on that path.
The slowest 1% spent 3.47 → 4.38 ms waiting to enter the reuse
gate and 3.65 → 7.91 ms preparing blocks. The number of block
syncs per PUT barely changed. The longest metadata sync went
from 6.39 to 22.99 ms. The additional 4 KiB file trials had
block syncs as long as 68.49 and 109.95 ms.

### Separating the Python client from the write queue

In [48 paired-order trials](journal-alloc-clientgroups-respread.csv), we used the same Python
HTTP client, version bytes and warmup in a process with 32 threads
and in 32 processes with one writer each. Both modes held 32
persistent connections to one file. We started timing after each
writer had generated its own payloads and completed a warmup PUT.
Each writer sent 128 more 128 KiB PUTs. Each trial checked that the
final bytes and ETag matched one writer’s last response and survived
restart. This covered 196,608 timed PUTs.

Rows compare medians for `fastproof` → `drivepeak`. The last column
divides the sum of the individual writers’ thread CPU times by wall
time. It excludes process startup and payload generation.

| Python workers | Chunk | PUTs/s | PUT p50 ms | PUT p99 ms | Paired p99 change (lower) | Client CPU cores |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| threads | 16 KiB | 4,487 → 6,657 | 7.32 → 4.00 | 13.43 → 11.46 | −5.26% (3/6) | 0.80 → 1.53 |
| processes | 16 KiB | 4,505 → 6,883 | 5.97 → 4.00 | 26.21 → 13.66 | −10.57% (3/6) | 1.10 → 1.77 |
| threads | 64 KiB | 5,316 → 7,004 | 6.36 → 4.12 | 12.12 → 11.06 | +27.85% (3/6) | 1.00 → 1.61 |
| processes | 64 KiB | 3,532 → 6,304 | 8.20 → 4.42 | 18.07 → 13.46 | +0.67% (3/6) | 1.12 → 1.94 |

Both types of client completed more PUTs/s and saw lower median
latency in every pair. Each combination of chunk size and client
saw lower p99 in three of six pairs. At 64 KiB with threads, p99
fell in the first three pairs but rose in the last three, when
both builds ran faster. For example, control throughput ranged
from 3,249 to 3,399/s in the first three pairs and from 7,232 to
7,488/s in the last three. The latest worker started as much as
34.74 ms after the shared start time in the separate-process test.
Process scheduling and load varied enough that this test cannot
attribute the extra p99 time to Python's interpreter lock.

### Python writer threads at each limit

We ran four more pairs per limit against the same control using
[8 permits](journal-alloc-writers-limitrunflexmid.csv),
[12 permits](journal-alloc-writers-limitrunflexgroup.csv) and
[16 permits](journal-alloc-writers-limitrundrivepeak.csv). The table also
includes the initial four pairs at 16 permits from the same
executables. This added 120 trials, 491,520 PUTs, 93,739
concurrent GETs and 864 file checks after reopening. Only the
16-permit build skips copies of the uncacheable prefix. These
128 KiB payloads fit in the 12-entry, 768 KiB cache.

| Limit | Chunk and paths | Pairs | Median PUTs/s | Median paired change | Faster pairs | Median p99 ms | Median paired p99 change |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 16 KiB, one | 4 | 5,380 → 7,393 | +32.75% | 4 | 11.51 → 7.84 | −24.55% |
| 8 | 16 KiB, one with readers | 4 | 4,504 → 4,560 | −0.29% | 1 | 14.84 → 11.58 | −8.88% |
| 8 | 64 KiB, one | 4 | 7,313 → 8,530 | +17.15% | 4 | 6.51 → 7.38 | +13.36% |
| 8 | 64 KiB, one with readers | 4 | 6,559 → 6,478 | −0.73% | 2 | 8.69 → 9.09 | +1.66% |
| 8 | 64 KiB, separate | 4 | 6,937 → 7,226 | +5.60% | 3 | 11.86 → 12.07 | −8.80% |
| 12 | 16 KiB, one | 4 | 5,446 → 7,936 | +49.02% | 3 | 9.41 → 8.01 | −22.76% |
| 12 | 16 KiB, one with readers | 4 | 4,256 → 4,133 | −2.00% | 1 | 14.89 → 20.55 | +48.33% |
| 12 | 64 KiB, one | 4 | 6,860 → 7,990 | +18.04% | 4 | 6.96 → 8.69 | +16.70% |
| 12 | 64 KiB, one with readers | 4 | 5,231 → 5,729 | +9.95% | 4 | 15.44 → 10.34 | −26.64% |
| 12 | 64 KiB, separate | 4 | 5,541 → 5,880 | −0.29% | 2 | 15.28 → 14.68 | +17.47% |
| 16 | 16 KiB, one | 8 | 5,345 → 8,592 | +40.56% | 8 | 8.51 → 8.05 | +18.97% |
| 16 | 16 KiB, one with readers | 8 | 4,575 → 4,824 | +1.82% | 6 | 13.06 → 10.52 | −3.19% |
| 16 | 64 KiB, one | 8 | 7,666 → 9,032 | +18.91% | 8 | 6.12 → 7.44 | +21.88% |
| 16 | 64 KiB, one with readers | 8 | 6,336 → 6,526 | +1.74% | 4 | 10.06 → 9.38 | −4.64% |
| 16 | 64 KiB, separate | 8 | 6,390 → 6,403 | +3.60% | 5 | 12.69 → 12.98 | +1.78% |

At 64 KiB without readers the limit of eight still raised
Python p99 in three of four pairs. Twelve raised it in all four.
Sixteen gained throughput in all eight pairs at each chunk size.
Its median paired p99 rose 18.97% at 16 KiB and 21.88% at 64 KiB.
With four readers the same statistic fell 3.19% and 4.64%. The
unpaced Rust tests and the lower server queue times support
using sixteen for throughput. A caller requiring lower end-to-end
p99 in every case should test its own mix.

### Queue times with 1,000 separate drives

We repeated the capped test with [worker timers](#where-the-32-writers-wait)
on the control (`waitstart`) and the new build (`waitpeak`).
The [eight runs](journal-alloc-syncweights-mixed.csv) covered
864,000 operations with 8,000 successful reopens and 48,000
cross-drive denials. The slowest client in the
[connection results](journal-alloc-syncweights-clients.csv) completed
at least six operations in the first two seconds. We checked
[per-second operation counts](journal-alloc-syncweights-mixed-seconds.csv)
and [worker totals](journal-alloc-syncweights-mixed-journal.csv)
against each run.

The table gives medians of four run means. Wait measures time
from dispatch until service begins. Service includes sync. Queue
share is the median across runs of wait divided by wait plus
service, computed before rounding. These times exclude work
before dispatch. A request can visit more than one queue.

| Worker | Build | Wait ms | Service ms | Sync ms per call | Queue share |
| --- | --- | ---: | ---: | ---: | ---: |
| Blocks | Control | 22.599 | 0.350 | 0.173 | 92.83% |
| Blocks | New | 9.609 | 0.337 | 0.140 | 93.93% |
| Metadata | Control | 22.616 | 0.249 | 0.085 | 98.87% |
| Metadata | New | 25.191 | 0.227 | 0.087 | 99.18% |

[Host counters](journal-alloc-syncweights-mixed-host.csv) show
74,812 pages swapped out during the first control run. Only
two runs had syncs of at least 100 ms. The longest took 275 ms
in round two on the new build and 1,323 ms in round three on
the control. The measured rates (14,258 and 17,728 requests/s)
and p99 (299 and 301 ms) varied too much to choose a pool size.
Short service times can still cause long waits when hundreds of
drives submit work at once.

### Repeating the comparison on 1,000 separate drives

We reran just the two release builds. The client and both server
executables had the same digests as in the first comparison.

The [16 release trials](journal-alloc-weightedrepeat-mixed.csv) and
[client checks](journal-alloc-weightedrepeat-clients.csv) covered 1,728,000 requests,
16,000 drive reopens and 96,000 cross-drive denials.
Each of 1,000 clients issued 36 cycles on its own drive with
eight rotating paths and the 70/20/10 mix of 4, 16 and 128 KiB
payloads. The slowest client completed at least 18 requests
in the first two seconds. The one-minute [host load](journal-alloc-weightedrepeat-mixed-host.csv)
ranged from 9.29 to 21.86. We also recorded
[pre-run counters](journal-alloc-weightedrepeat-mixed-pre.csv) for 15 trials.

Rows in the first table are medians. The second reports
median paired changes from `fastproof`. Counts in parentheses
show faster rates, lower p99 or lower sampled peak RSS.

| Build | Requests/s | First 2 s | With setup | p99 ms | PUT / GET / DELETE p99 ms | Peak RSS MiB | Min replies per client, first 2 s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `fastproof` | 20,378 | 21,687 | 15,972 | 165.39 | 187.84 / 37.43 / 168.33 | 303.82 | 28 |
| `drivepeak` | 22,241 | 22,254 | 17,640 | 195.00 | 213.94 / 42.05 / 197.02 | 297.49 | 18 |

| Candidate | Requests/s | First 2 s | With setup | p99 | PUT p99 | GET p99 | DELETE p99 | Peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `drivepeak` | −9.83% (3/8) | +7.08% (5/8) | −7.23% (3/8) | +24.39% (3/8) | +26.74% (2/8) | +23.45% (2/8) | +22.53% (3/8) | −1.70% (6/8) |

Including the [first six rounds](#checking-the-limit-on-1000-separate-drives)
gives 14 direct comparisons covering 3,024,000 operations,
28,000 reopens and 168,000 expected denials. This table
counts only the two matched builds in each round.

| Series | Measurement | fastproof | drivepeak | Median paired change | Improved pairs |
| --- | --- | ---: | ---: | ---: | ---: |
| weightedmix | Requests/s | 32,094 | 26,609 | −14.64% | 2/6 |
| weightedmix | p99 ms | 114.84 | 299.27 | +203.96% | 2/6 |
| weightedmix | Peak RSS MiB | 320.12 | 324.98 | +2.29% | 2/6 |
| weightedrepeat | Requests/s | 20,378 | 22,241 | −9.83% | 3/8 |
| weightedrepeat | p99 ms | 165.39 | 195.00 | +24.39% | 3/8 |
| weightedrepeat | Peak RSS MiB | 303.82 | 297.49 | −1.70% | 6/8 |
| Combined | Requests/s | 21,317 | 25,391 | −10.66% | 5/14 |
| Combined | First 2 s | 22,494 | 22,567 | +7.08% | 8/14 |
| Combined | Including setup | 16,844 | 20,743 | −7.23% | 5/14 |
| Combined | p99 ms | 152.38 | 227.20 | +37.55% | 5/14 |
| Combined | PUT p99 ms | 170.52 | 327.63 | +34.51% | 4/14 |
| Combined | GET p99 ms | 19.99 | 18.81 | +12.13% | 6/14 |
| Combined | DELETE p99 ms | 156.50 | 201.96 | +22.53% | 6/14 |
| Combined | Peak RSS MiB | 317.60 | 319.67 | −0.84% | 8/14 |

The median of the paired rate changes was −10.66%. The new
build lost nine pairs, even though the median of its absolute
rates was higher. One pair improved by 119.94% and another lost
44.72%. Both execution orders had a negative paired median.
The median paired p99 rose 37.55%. Do not use the ratio of
these two rate medians as evidence of a gain.

In the first two seconds, the new build gained 7.08% in the
median pair. After two seconds the remaining operations divided
by remaining time fell 14.39%. This happened before the last
few connections drained. The time between the median and the
last client finishing was at most 194.66 ms, or 4.62% of the
measured interval, across the 28 runs. The change in the median
client's finish time was +12.51%, close to the +11.96% in
whole-run time.

### Comparing two builds during the same disk activity

To reduce the difference in host conditions between runs, we
started two release servers on the same disk. Each served
500 private drives with ten runtime workers, 32 simultaneous
setup requests and its own storage workers. Both clients waited
for both servers to be ready before starting setup. Each client
ran 36 cycles on the same mix of sizes and paths as before.
The drivers waited at another barrier after the client processes
finished. That kept cold restarts out of both timed intervals.

The [Same control twice](journal-alloc-cohort-matching.csv) trials assigned the same `fastproof`
binary to A and B. In the [Control and change](journal-alloc-cohort-dispatch.csv) trials,
A was `fastproof` and B was `drivepeak`. We reversed the
assignment to the two launch positions in half of each series.
The earlier test used one server with all 1,000 clients. This
diagnostic changes the number of worker pools and connections per
server. Keep its per-server rates separate from that comparison.

The tables use 1,296,000 operations with 12,000 reopens
and 72,000 denials. We estimated the timed intervals from
the client launch timestamp, reported preparation time and
timed duration. This excludes the time to launch the process
from the estimate of when setup began. Starts differed by up
to 300.7 ms. At least 91.2% of each measured interval
overlapped the other run. Every client received a reply in the first
second. RSS was sampled after the client finished.

| Servers | Metric | A | B | Median paired change | Lower or faster pairs |
| --- | --- | ---: | ---: | ---: | ---: |
| Same control twice | Requests/s | 16,758 | 16,216 | +1.42% | 3/4 |
| Same control twice | First second | 17,801 | 17,321 | +0.09% | 2/4 |
| Same control twice | p50 ms | 26.05 | 28.59 | +4.23% | 1/4 |
| Same control twice | p99 ms | 104.85 | 105.50 | +1.22% | 2/4 |
| Same control twice | PUT p99 ms | 117.58 | 153.44 | +4.96% | 2/4 |
| Same control twice | GET p99 ms | 38.31 | 36.53 | −12.74% | 3/4 |
| Same control twice | DELETE p99 ms | 100.97 | 96.14 | +4.68% | 1/4 |
| Same control twice | RSS MiB | 165.05 | 162.08 | −0.23% | 2/4 |
| Control and change | Requests/s | 16,960 | 16,675 | +0.60% | 6/8 |
| Control and change | First second | 16,827 | 16,564 | +2.56% | 6/8 |
| Control and change | p50 ms | 25.43 | 26.04 | −2.38% | 5/8 |
| Control and change | p99 ms | 99.78 | 98.46 | −3.41% | 6/8 |
| Control and change | PUT p99 ms | 110.61 | 115.87 | −1.54% | 4/8 |
| Control and change | GET p99 ms | 38.29 | 39.09 | +9.47% | 1/8 |
| Control and change | DELETE p99 ms | 93.55 | 96.80 | −0.14% | 4/8 |
| Control and change | RSS MiB | 164.48 | 164.16 | +0.19% | 4/8 |

When both processes ran the same binary, paired throughput
changes ranged from −8.83% to +3.86%. With different binaries
they ranged from −2.32% to +3.00%. The paired median gain of 0.60%
and p99 reduction of 3.41% were within the variation seen with
identical code. GET p99 rose in seven of eight pairs, by 9.47%
in the median pair. The two processes can also affect each
other's queue times. The much larger losses in the sequential
tests were absent here. This check alone cannot say why.

### Longer runs after the replacement limit change

We increased the run length from 36 to 216 cycles per client on
one server. The original comparison with SQLite used the same
two lengths. These four pairs use the journal on both sides
and the same two release binaries as the shorter paired runs.
Each build went first twice.

The [8 release trials](journal-alloc-weightedlong-long.csv) covered
5,184,000 operations, 8,000 reopens and 48,000 cross-drive denials.
[Client progress](journal-alloc-weightedlong-clients.csv) shows that
each client received at least 181 replies in the first 12 seconds.
The first client finished after 18.89 seconds or more. The
one-minute [host load](journal-alloc-weightedlong-long-host.csv)
ranged from 19.72 to 32.44. The tables report medians and
median paired changes. Parentheses count improvements.

| Build | Requests/s | First 12 s | With setup | p99 ms | PUT / GET / DELETE p99 ms | Peak RSS MiB | Min replies per client, first 12 s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `fastproof` | 26,711 | 25,346 | 25,810 | 260.42 | 321.42 / 16.42 / 229.86 | 334.02 | 232 |
| `drivepeak` | 24,875 | 24,428 | 24,110 | 275.77 | 360.04 / 14.56 / 251.55 | 332.36 | 181 |

| Candidate | Requests/s | First 12 s | With setup | p99 | PUT p99 | GET p99 | DELETE p99 | Peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `drivepeak` | −6.60% (1/4) | −5.69% (2/4) | −6.38% (1/4) | +10.99% (1/4) | +18.40% (0/4) | −13.58% (2/4) | +14.99% (0/4) | +1.30% (2/4) |

The change lost throughput in three of four pairs and increased
PUT and DELETE p99 in all four. GET p99 was lower in two pairs.
The extra same-path concurrency is unavailable with this pack
limit. The two builds still differ in how they prepare grouped
uploads, represent queued writes and record GET activity.

We kept the previous server at this checkpoint. The gains for
32 writers on one file do not resolve the lower rates on 1,000
independent drives. The side-by-side check suggests host
variation warrants further testing, but its two-server setup
cannot replace either of the single-server comparisons.

## When an old reader holds the last free pages

A pack with room for two complete versions can still reject a
replacement. One version is current and a download can still be
reading the other. The next PUT needs free pages before publishing
its version. If its only retry follows a scan that still sees the
older download, the server can legitimately return HTTP 507.

We tested the experimental 16-permit server above (`drivepeak`),
a single yield to the runtime (`pinyield`) and a wait for a
download to close, limited to 1 ms (`pingrace`). The 260 KiB
pack holds its 4 KiB header and two 128 KiB files. The limit
makes the server serialize publication on the shared path in
all three builds. All used the same 64 KiB reuse threshold and a
12-entry, 768 KiB RAM cache.

Each trial used 32 Python writer threads, one persistent
connection per thread and 1,024 PUTs with distinct bodies. The
readers ran from the same barrier until the writers finished.
Each GET's bytes had to match the ETag of the original file or
a successful PUT. We also checked that the final ETag and bytes
belonged to a writer's last success, survived a 384 KiB rejected
PUT and matched after restart. A conditional DELETE then had to
succeed. We checked the pack size and paired the payload seeds.
The tables count responses across trials and give medians for
rates and p99. PUT p99 includes requests that returned 507.

The [4-reader test](journal-alloc-pressure-closewatch.csv) covered 36,864 ordinary PUTs,
100,178 verified GETs and 36 reopens. The 36 extra oversized
requests returned 507 and left the last accepted version intact.

| Chunk | Build | Accepted PUTs | HTTP 507 | Trials with any refusal | Accepted PUTs/s | PUT p99 ms | GET p99 ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB | drivepeak | 5,997 | 147 | 6/6 | 1,752 | 24.17 | 1.33 |
| 16 KiB | pinyield | 6,026 | 118 | 6/6 | 1,702 | 28.03 | 1.36 |
| 16 KiB | pingrace | 6,144 | 0 | 0/6 | 1,529 | 29.51 | 1.41 |
| 64 KiB | drivepeak | 6,142 | 2 | 1/6 | 2,960 | 14.76 | 1.80 |
| 64 KiB | pinyield | 6,141 | 3 | 2/6 | 2,956 | 16.17 | 1.73 |
| 64 KiB | pingrace | 6,144 | 0 | 0/6 | 3,070 | 15.72 | 1.83 |

The [8-reader test](journal-alloc-pressure-closebusy.csv) covered 36,864 ordinary PUTs,
100,712 verified GETs and 36 reopens. The 36 extra oversized
requests returned 507 and left the last accepted version intact.

| Chunk | Build | Accepted PUTs | HTTP 507 | Trials with any refusal | Accepted PUTs/s | PUT p99 ms | GET p99 ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB | drivepeak | 6,025 | 119 | 6/6 | 1,851 | 25.24 | 2.77 |
| 16 KiB | pinyield | 6,046 | 98 | 6/6 | 1,817 | 24.49 | 2.59 |
| 16 KiB | pingrace | 6,144 | 0 | 0/6 | 1,784 | 27.15 | 2.60 |
| 64 KiB | drivepeak | 6,143 | 1 | 1/6 | 3,169 | 14.70 | 3.21 |
| 64 KiB | pinyield | 6,142 | 2 | 2/6 | 3,197 | 13.80 | 3.17 |
| 64 KiB | pingrace | 6,144 | 0 | 0/6 | 3,176 | 14.55 | 3.22 |

Across the two tests the unchanged scan rejected 269 of 24,576
ordinary PUTs. Yielding once reduced that count to 221. The
1 ms grace period saw no such failures. The longer wait has a
cost, most visible with 16 KiB chunks and four readers. The
median accepted write rate fell from 1,752 to 1,529 per second
and PUT p99 rose from 24.17 to 29.51 ms.

### Shorter waits with the original four-permit limit

We repeated the test with `1c910a7f` (`fastproof`). The other
three builds change only the chunked filesystem. Before the
one scan requested by a writer that ran out of space, the
worker checks up to 32 pinned downloads for an older version.
If it finds one, it listens for a close and checks again.
A single deadline limits the wait even as other readers come
and go. A scan still protects **every** pinned block, including
those outside this sample and any in use after the deadline.

The three deadlines were 250 µs (`shortgrace`), 500 µs
(`halfgrace`) and 1 ms (`fullgrace`). These are timer settings.
Actual time includes runtime scheduling. There were eight rounds
at each chunk size. Every build ran twice in each position.

The [4-reader test](journal-alloc-pressure-smallgrace.csv) covered 65,536 ordinary PUTs,
181,511 verified GETs and 64 reopens. The 64 extra oversized
requests returned 507 and left the last accepted version intact.

| Chunk | Build | Accepted PUTs | HTTP 507 | Trials with any refusal | Accepted PUTs/s | PUT p99 ms | GET p99 ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB | fastproof | 8,013 | 179 | 8/8 | 1,731 | 26.23 | 1.25 |
| 16 KiB | shortgrace | 8,192 | 0 | 0/8 | 1,688 | 25.32 | 1.22 |
| 16 KiB | halfgrace | 8,192 | 0 | 0/8 | 1,683 | 25.44 | 1.25 |
| 16 KiB | fullgrace | 8,192 | 0 | 0/8 | 1,704 | 25.79 | 1.20 |
| 64 KiB | fastproof | 8,190 | 2 | 1/8 | 3,186 | 13.84 | 1.65 |
| 64 KiB | shortgrace | 8,192 | 0 | 0/8 | 3,224 | 13.67 | 1.58 |
| 64 KiB | halfgrace | 8,192 | 0 | 0/8 | 3,160 | 13.74 | 1.59 |
| 64 KiB | fullgrace | 8,192 | 0 | 0/8 | 3,208 | 13.68 | 1.57 |

The [8-reader test](journal-alloc-pressure-busygrace.csv) covered 65,536 ordinary PUTs,
186,935 verified GETs and 64 reopens. The 64 extra oversized
requests returned 507 and left the last accepted version intact.

| Chunk | Build | Accepted PUTs | HTTP 507 | Trials with any refusal | Accepted PUTs/s | PUT p99 ms | GET p99 ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB | fastproof | 8,029 | 163 | 8/8 | 1,791 | 27.27 | 2.80 |
| 16 KiB | shortgrace | 8,191 | 1 | 1/8 | 1,755 | 26.51 | 2.65 |
| 16 KiB | halfgrace | 8,191 | 1 | 1/8 | 1,773 | 26.27 | 2.64 |
| 16 KiB | fullgrace | 8,192 | 0 | 0/8 | 1,716 | 29.14 | 2.77 |
| 64 KiB | fastproof | 8,190 | 2 | 2/8 | 3,061 | 15.28 | 3.52 |
| 64 KiB | shortgrace | 8,192 | 0 | 0/8 | 3,062 | 15.19 | 3.40 |
| 64 KiB | halfgrace | 8,192 | 0 | 0/8 | 3,227 | 14.41 | 3.23 |
| 64 KiB | fullgrace | 8,192 | 0 | 0/8 | 3,084 | 15.60 | 3.14 |

The [32-reader test](journal-alloc-pressure-crowdgrace.csv) covered 65,536 ordinary PUTs,
185,734 verified GETs and 64 reopens. The 64 extra oversized
requests returned 507 and left the last accepted version intact.

| Chunk | Build | Accepted PUTs | HTTP 507 | Trials with any refusal | Accepted PUTs/s | PUT p99 ms | GET p99 ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB | fastproof | 8,011 | 181 | 8/8 | 1,869 | 25.79 | 11.78 |
| 16 KiB | shortgrace | 8,191 | 1 | 1/8 | 1,782 | 27.68 | 11.58 |
| 16 KiB | halfgrace | 8,192 | 0 | 0/8 | 1,731 | 28.54 | 11.50 |
| 16 KiB | fullgrace | 8,192 | 0 | 0/8 | 1,803 | 27.94 | 10.93 |
| 64 KiB | fastproof | 8,190 | 2 | 2/8 | 3,094 | 18.55 | 13.18 |
| 64 KiB | shortgrace | 8,192 | 0 | 0/8 | 3,088 | 18.35 | 12.98 |
| 64 KiB | halfgrace | 8,192 | 0 | 0/8 | 3,070 | 18.12 | 12.89 |
| 64 KiB | fullgrace | 8,192 | 0 | 0/8 | 2,986 | 19.14 | 13.33 |

Across the three reader counts, `fastproof` returned HTTP 507 for
529 of 49,152 ordinary writes. The three waits reduced that count
to 2, 1 and 0 respectively. All 192 deliberate oversized writes
returned 507. We saw no wrong versions in 554,180 concurrent GETs.

We chose 1 ms for the next tests. It had the fewest refusals in
this set. With 32 readers, 16 KiB chunks and a 1 ms timer, PUT p99
went from 25.79 to 27.94 ms. The median rate of accepted writes fell
from 1,869 to 1,803 per second. At 64 KiB the rate fell from 3,094
to 2,986 and p99 rose from 18.55 to 19.14 ms. This is a trade-off
between finishing a replacement and returning an error quickly.

### Reading the same replacements without the RAM cache

We also disabled the block cache so the reader had to go
through the block store for every chunk. The OS could still
cache data. All other drive limits, body and ETag checks,
restart checks and rejection tests were unchanged.

The [4-reader test](journal-alloc-pressure-coldfew.csv) covered 16,384 ordinary PUTs,
49,077 verified GETs and 16 reopens. The 16 extra oversized
requests returned 507 and left the last accepted version intact.

| Chunk | Build | Accepted PUTs | HTTP 507 | Trials with any refusal | Accepted PUTs/s | PUT p99 ms | GET p99 ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB | fastproof | 3,926 | 170 | 4/4 | 1,507 | 26.85 | 1.34 |
| 16 KiB | fullgrace | 4,096 | 0 | 0/4 | 1,398 | 31.94 | 1.34 |
| 64 KiB | fastproof | 3,987 | 109 | 4/4 | 2,492 | 17.72 | 1.41 |
| 64 KiB | fullgrace | 4,096 | 0 | 0/4 | 2,452 | 17.98 | 1.54 |

The [32-reader test](journal-alloc-pressure-coldmany.csv) covered 16,384 ordinary PUTs,
54,530 verified GETs and 16 reopens. The 16 extra oversized
requests returned 507 and left the last accepted version intact.

| Chunk | Build | Accepted PUTs | HTTP 507 | Trials with any refusal | Accepted PUTs/s | PUT p99 ms | GET p99 ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB | fastproof | 3,933 | 163 | 4/4 | 1,521 | 33.58 | 13.37 |
| 16 KiB | fullgrace | 4,096 | 0 | 0/4 | 1,357 | 34.52 | 12.28 |
| 64 KiB | fastproof | 3,981 | 115 | 4/4 | 2,360 | 23.22 | 13.78 |
| 64 KiB | fullgrace | 4,096 | 0 | 0/4 | 2,305 | 23.06 | 12.78 |

Without the cache, `fastproof` refused 557 of 16,384 ordinary
writes. With the 1 ms timer, all 16,384 succeeded. With four
readers and 16 KiB chunks, PUT p99 went from 26.85 to 31.94 ms.
At 64 KiB and 32 readers it went from 23.22 to 23.06 ms.

Across these tests and the matching cached rows above, the control
returned 1,086 errors in 65,536 ordinary PUTs. The changed build
returned none. Every deliberately oversized request still failed.
A remote download can easily outlast the timer. These counts
describe this loopback test and do not guarantee success on a
full drive.

In a separate [integrity check](journal-alloc-grace-extra.csv), each of the
32 writers generated its next 128 KiB payload after getting its
previous reply. We tested four, eight and 32 readers with the
cache, plus four and 32 without it. The 1 ms build accepted
10,239 of 10,240 ordinary replacements.
One returned 507 at 16 KiB with 32 readers and no block cache.
All 468,092 concurrent GETs returned a matching ETag and digest.
All ten oversized writes failed, and all ten volumes reopened
with the last successful version. These reader counts and bodies
differ from the timed trials, so we report the results separately.

The same check on four larger volumes covered 1,024 concurrent
PUTs and 12,312 GETs. Each of eight races per volume had one
winner out of 32 conditional writers while another upload held
back its last bytes. On append-only volumes the test reconstructed
all acknowledged tags from the journal blocks after shutdown.

### Checking the grace period across 1,000 separate drives

The 2 MiB cap here leaves room for more than two versions of a
128 KiB file. Each client had its own drive. This checks the
ordinary request path with pressure relief enabled. A writer
does not start the timer unless it first fails to allocate space
and the worker sees an older download. Both executables used
the same server settings and the same local journal format.

The [16 release trials](journal-alloc-fullretry-mixed.csv) and
[client checks](journal-alloc-fullretry-clients.csv) covered 1,728,000 requests,
16,000 drive reopens and 96,000 cross-drive denials.
Each of 1,000 clients issued 36 cycles on its own drive with
eight rotating paths and the 70/20/10 mix of 4, 16 and 128 KiB
payloads. The slowest client completed at least 14 requests
in the first two seconds. The one-minute [host load](journal-alloc-fullretry-mixed-host.csv)
ranged from 9.45 to 21.51. We also recorded
[pre-run counters](journal-alloc-fullretry-mixed-pre.csv) for 15 trials.

Rows in the first table are medians. The second reports
median paired changes from `fastproof`. Counts in parentheses
show faster rates, lower p99 or lower sampled peak RSS.

| Build | Requests/s | First 2 s | With setup | p99 ms | PUT / GET / DELETE p99 ms | Peak RSS MiB | Min replies per client, first 2 s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `fastproof` | 19,112 | 18,750 | 15,522 | 179.14 | 206.82 / 73.42 / 190.12 | 284.02 | 20 |
| `fullgrace` | 21,540 | 21,091 | 17,465 | 143.70 | 157.04 / 52.05 / 146.32 | 285.53 | 14 |

| Candidate | Requests/s | First 2 s | With setup | p99 | PUT p99 | GET p99 | DELETE p99 | Peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `fullgrace` | +0.16% (4/8) | +4.07% (5/8) | +1.89% (5/8) | −7.12% (6/8) | −12.67% (5/8) | −8.47% (5/8) | −12.85% (6/8) | +0.47% (4/8) |

The paired rate change was +0.16%. Each build won four pairs.
Individual changes ranged from −39.59% to +48.61%. The p99
fell in six pairs, with a median change of −7.12%. The changed
server also had the slowest individual run, at 13,136 requests/s.

The four slowest runs had median host load of 20.91 during the
test, versus 11.87 for the four fastest. This does not establish
what slowed them down. We kept the 1 ms timer because it reduced
refusals on a nearly full drive. This comparison does not establish
a throughput gain on separate drives.

## Memory in the journal write queue

The blocking worker takes the entire waiting list for one turn.
The next turn starts with an empty list. A drive with one active
client often queues just one submission at a time. The default
vector then allocates room for four entries on every turn.

We paused one worker, polled each submission to pending, and
inspected [the actual list and its capacity](journal-alloc-pack-slot-cost.csv).
Each PUT owned one 4 KiB page and consumed one permit in both the
local and shared budgets. We checked that the counts matched queue
length, released the worker, verified every block, checked both
budgets and repeated on the same drive. All capacities and element
sizes matched in both turns.

The table gives bytes in the writer object (including the queue),
bytes for one entry, and heap capacity in bytes at three queue
lengths. The last column sums the sizes requested on all changes
in capacity through 32 submissions. These counts exclude data,
reply channels, allocator size rounding and any reuse in place.
The writer size excludes the reference count and allocation
headers.

| Version | Writer B | Entry B | Heap at 1 | Heap at 2 | Heap at 32 | Total requested through 32 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `fastproof` | 88 | 128 | 512 | 512 | 4,096 | 7,680 |
| `drivepeak` | 88 | 136 | 544 | 544 | 4,352 | 8,160 |
| `compactparts` | 88 | 128 | 512 | 512 | 4,096 | 7,680 |
| `singleline` | 88 | 128 | 128 | 512 | 4,096 | 7,808 |
| `oneput` | 208 | 128 | 0 | 256 | 4,096 | 7,936 |

The [16-permit experiment](#choosing-the-limit-for-a-busy-path)
added a byte range to the shared payload. Its two machine-sized
offsets grew each entry by eight bytes on this host. Two 32-bit
offsets in `compactparts` restored the original size. The maximum
number of chunks and maximum chunk length bound both offsets.

On top of `compactparts`, `singleline` reserves exactly one entry
for the first submission on a quiet drive. An overlapping second
submission grows that allocation. The other candidate, `oneput`,
holds the first submission inside the writer. It grows the writer
by 120 bytes even on idle drives, about 117 KiB for 1,000 drives.
It also needs one extra allocation or resize when the queue grows
to 32.

### Storing the result in place of the queued data

We returned to the four-permit build with the bounded wait for
downloads, `8c494ffa` (`fullgrace`). The journal used to keep space
for a pending block's payload, optional digest and final ID
simultaneously. The worker needs the payload for the write and
checksum and the ID after that. In `statehold` it replaces the
pending data with the ID and the page charge, or a marker that
the block did not fit. It keeps the page permits until the sync
barrier finishes and still withholds the whole reply on error.

We used the [same two turns with 32 writes](journal-alloc-pack-state-cost.csv)
to test all six combinations. Block B counts one block record in
the submission. A group can have several. The `single` and `one`
variants reserve one slot. The `inline` and `slot` variants put
one slot inside the writer. `directslot` and `directone` retain
the published block representation.

| Variant | Block B | Entry B | Writer B | Heap at 1 | Heap at 2 | Heap at 32 | Allocations through 32 | Requested B through 32 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `fullgrace` | 88 | 128 | 88 | 512 | 512 | 4,096 | 4 | 7,680 |
| `statehold` | 64 | 104 | 88 | 416 | 416 | 3,328 | 4 | 6,240 |
| `statesingle` | 64 | 104 | 88 | 104 | 416 | 3,328 | 5 | 6,344 |
| `stateinline` | 64 | 104 | 184 | 0 | 208 | 3,328 | 5 | 6,448 |
| `directslot` | 88 | 128 | 208 | 0 | 256 | 4,096 | 5 | 7,936 |
| `directone` | 88 | 128 | 88 | 128 | 512 | 4,096 | 5 | 7,808 |

Changing the block representation alone saved 24 bytes per
block record and 24 bytes in the single-block queue entry.
It reduced the space for 32 entries by 768 bytes. With an
inline entry, a writer grew by 96 bytes per drive, about 94 KiB
across 1,000 drives. This charge applies even while idle.

A separate test held back a reply for an already written group
containing 4,097 bytes and an empty block. The worker released its
reference to the data but kept all three permits in both budgets.
The test read back both blocks and checked that the next one-byte
write triggered the 16 KiB reuse threshold.

## Traversing inodes and checking links

A drive can stay small while the inode numbers keep increasing.
On the original iterator, crossing a level in the inode tree
could allocate even if there were no more siblings to visit.
The namespace validator also built trees for directory entry
names, reference counts and counts of child directories.

In `walkprim`, the iterator skips exhausted parents and stores
one unfinished parent inline. More ancestors go into a vector.
In `walkfull`, all possible ancestors fit inside the iterator.
`footnames` compares each name with earlier entries when there
are at most 12. `foottree` also puts the first 12 reference counts
and the first directory count inline. `footflat` uses the name
change and counts links directly for a root with at most 12
entries, at most 13 total nodes and no other directory. The
last condition includes directories with no incoming links.
Larger namespaces still use the general link checker.

`walktree` combines `walkprim` with `foottree`. `walkflat` and
`stackflat` combine `footflat` with `walkprim` and `walkfull`,
respectively. `fullgrace` is the control.

In each build we compared the complete validation result,
including errors, to the unchanged validator on 50,737 inputs.
All matched. These included the 512 possible directed graphs
on three directories and 0 to 34 files at seven inode offsets.
We varied link counts, hard links, missing entries, duplicate
and invalid names, node types and allocator state. The core
test suites reported 821 passes across the nine builds, counting
repeated tests once per build. Clippy passed on the eight
candidates.

Each of [nine timing rounds](journal-alloc-validation.csv)
ran all nine test executables in a different order. Each
measured 14 layouts twice, once for iteration and once for
validation. The counter recorded allocations and resizes in a
separate loop. We warmed up each operation and used the middle
of five timings per round. The table gives medians across rounds
and the median percentage change against the control within
a round. These tests exclude HTTP, persistence and request queues.

| Files | First inode | Measurement | Build | Iterator B | Calls | Requested B | Time ns | Paired time | Faster pairs |
| ---: | ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 64 | validate | `fullgrace` | 48 | 7 | 640 | 921.7 | — | — |
| 8 | 64 | validate | `walkprim` | 64 | 3 | 576 | 1,014.36 | −7.15% | 7/9 |
| 8 | 64 | validate | `walkfull` | 192 | 3 | 576 | 670.31 | −15.67% | 8/9 |
| 8 | 64 | validate | `footnames` | 48 | 6 | 448 | 958.27 | −12.28% | 5/9 |
| 8 | 64 | validate | `foottree` | 48 | 4 | 64 | 811.13 | −27.07% | 7/9 |
| 8 | 64 | validate | `footflat` | 48 | 3 | 48 | 774.32 | −21.16% | 6/9 |
| 8 | 64 | validate | `walktree` | 64 | 0 | 0 | 520.41 | −27.94% | 9/9 |
| 8 | 64 | validate | `walkflat` | 64 | 0 | 0 | 488.9 | −45.67% | 9/9 |
| 8 | 64 | validate | `stackflat` | 192 | 0 | 0 | 423.65 | −53.71% | 9/9 |

`walkflat` took less time in 223 of 252 comparisons across all
layouts and operations. Its iterator grew by 16 bytes, compared
with 144 for `stackflat`. A 16-file validation was slower in five
of nine rounds. At 64 files the difference was small. Both cases
exceed the limit on direct link counting.

| Files | First inode | Measurement | Build | Iterator B | Calls | Requested B | Time ns | Paired time | Faster pairs |
| ---: | ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 64 | iter | `fullgrace` | 48 | 1 | 16 | 58.64 | — | — |
| 8 | 64 | iter | `walkflat` | 64 | 0 | 0 | 19.37 | −67.14% | 9/9 |
| 1 | 2 | validate | `fullgrace` | 48 | 3 | 576 | 150.51 | — | — |
| 1 | 2 | validate | `walkflat` | 64 | 0 | 0 | 63.25 | −57.30% | 9/9 |
| 7 | 2 | validate | `fullgrace` | 48 | 3 | 576 | 715.67 | — | — |
| 7 | 2 | validate | `walkflat` | 64 | 0 | 0 | 329.22 | −53.73% | 9/9 |
| 8 | 4,096 | validate | `fullgrace` | 48 | 7 | 704 | 1,111.49 | — | — |
| 8 | 4,096 | validate | `walkflat` | 64 | 0 | 0 | 591.25 | −47.25% | 8/9 |
| 12 | 65 | validate | `fullgrace` | 48 | 11 | 1,600 | 1,324.64 | — | — |
| 12 | 65 | validate | `walkflat` | 64 | 0 | 0 | 668.34 | −38.86% | 9/9 |
| 13 | 65 | validate | `fullgrace` | 48 | 11 | 1,600 | 1,315.32 | — | — |
| 13 | 65 | validate | `walkflat` | 64 | 7 | 1,536 | 1,217.26 | −2.01% | 5/9 |
| 16 | 4,096 | validate | `fullgrace` | 48 | 11 | 1,664 | 1,511.58 | — | — |
| 16 | 4,096 | validate | `walkflat` | 64 | 7 | 1,536 | 1,517.58 | +9.33% | 4/9 |
| 64 | 4,096 | validate | `fullgrace` | 48 | 25 | 4,352 | 7,951.88 | — | — |
| 64 | 4,096 | validate | `walkflat` | 64 | 21 | 4,224 | 7,891.3 | −0.07% | 5/9 |
| 2,048 | 4,096 | validate | `fullgrace` | 48 | 685 | 140,096 | 387,900.86 | — | — |
| 2,048 | 4,096 | validate | `walkflat` | 64 | 681 | 139,968 | 284,308.9 | −23.05% | 6/9 |

## Writing journal edits and checking open files

Before a publication the provider checks both files in the
volume. `filepin` keeps the device and inode numbers already read
when opening each file with that file descriptor. A checkpoint
installs a new descriptor and its own identity together. Each
check still looks up the configured directory, device and inode
at the live path, link count, owner, permissions and file length.
Only the repeated lookup on the already open descriptor goes away.

For a journal delta, `editseries` writes the sorted inode changes
straight into the bounded JSON frame. The old code first built a
vector containing every changed inode and a second lookup of its
new value. The array in the journal stays the same. The encoder
can stop walking changes when it reaches the slot limit.
`shortlog` includes both changes.

In [eight rotated rounds](journal-alloc-logcost.csv) we measured
the two checks on a temporary volume and encoded updates in memory.
Each row reports the median of the middle of five measurements per
round after warm-up. The last two columns compare `shortlog` with
`fullgrace` within rounds. Durations exclude the actual file write
and sync. The four test builds passed 190 ordinary journal tests
counting repeats, including changed permissions, truncation, a
same-size replacement and recovery after a short write. All three
new builds passed Clippy.

| Operation | Files | Edits | `fullgrace` ns | `editseries` ns | `filepin` ns | `shortlog` ns | Paired change | Faster pairs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Block check | — | — | 5,496.12 | 5,460.55 | 5,047.10 | 5,050.74 | −8.21% | 8/8 |
| Both checks | — | — | 10,918.42 | 11,012.02 | 10,167.35 | 10,152.74 | −7.37% | 8/8 |
| Log | 8 | 1 | 2,763.33 | 2,742.53 | 2,767.80 | 2,759.21 | −0.12% | 6/8 |
| Slot | 8 | 1 | 2,770.57 | 2,743.59 | 2,761.74 | 2,758.07 | −0.26% | 6/8 |
| Log | 64 | 64 | 46,972.05 | 46,410.77 | 47,020.83 | 46,904.51 | −0.09% | 6/8 |
| Slot | 64 | 64 | 4,902.83 | 4,095.71 | 4,906.55 | 4,192.47 | −14.63% | 8/8 |
| Log | 1,024 | 1,024 | 721,455.75 | 708,385.44 | 720,158.88 | 717,171.88 | −1.20% | 8/8 |
| Slot | 1,024 | 1,024 | 14,993.33 | 4,092.93 | 14,975.10 | 4,173.34 | −72.27% | 8/8 |

The single edit in an eight-file volume fit in the slot.
The 64- and 1,024-edit examples exceeded one page. Those slot
times cover only the detection of insufficient space. The ordinary
log rows include encoding the complete update. Recovery still
deserializes the array of edits. We compared the serialized bytes
with the old array format, including additions, changes, deletions
and gaps in the inode numbers.

## Combining the queue, namespace and journal changes

We ran six orders with an allocation observer, using a fresh
drive for each client. The prefix `native` identifies these
instrumented builds. The control `fullgrace` uses the HTTP and
storage code from `8c494ffa`.

- `statehold` replaces the block bytes and digest with the
  result after the write. The byte and queue limits still apply
  until the sync finishes.
- `stateinline` adds space for one submission inside the writer.
- `shortlog` serializes edits directly and remembers each open
  file's device and inode until that descriptor is replaced.
- `walkflat` keeps the first pending branch of the inode iterator
  inline and scans short directories directly. It counts links
  from the root only after ruling out every other directory.
- `trimwrites` combines `stateinline`, `shortlog` and `walkflat`.

The [36 instrumented runs](journal-alloc-compactdrivescounts-mixed.csv) cover 3,888,000 requests,
36,000 reopens and 216,000 cross-drive denials. Each
run used 36 cycles with the same 1,000 independent clients
and eight rotating paths per drive. The [server counters](journal-alloc-compactdrivescounts-mixed-counts.csv),
[size classes](journal-alloc-compactdrivescounts-mixed-sizes.csv) and [live samples](journal-alloc-compactdrivescounts-mixed-live.csv)
count 262,304,794 allocation and reallocation calls.
These are medians by build. Timings include instrumentation.

| Variant | Calls/request | B/request | Peak live MiB | Peak RSS MiB | Requests/s | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `nativefullgrace` | 68.40 | 48,022 | 252.57 | 309.63 | 28,986 | 89.31 |
| `nativestatehold` | 68.40 | 47,951 | 245.31 | 298.93 | 29,484 | 99.28 |
| `nativestateinline` | 68.07 | 47,829 | 248.82 | 309.34 | 30,697 | 92.48 |
| `nativeshortlog` | 67.91 | 47,952 | 253.12 | 297.71 | 28,393 | 99.88 |
| `nativewalkflat` | 66.43 | 47,613 | 254.50 | 304.45 | 29,957 | 105.04 |
| `nativetrimwrites` | 65.58 | 47,398 | 256.13 | 303.68 | 28,227 | 107.76 |

Median changes within rounds follow, with the count of rounds
where the value fell in parentheses.

| Build vs nativefullgrace | Calls | Requested B | Peak live | Peak RSS |
| --- | ---: | ---: | ---: | ---: |
| `nativestatehold` | 0.00% (3/6) | -0.23% (5/6) | -2.79% (6/6) | -2.38% (5/6) |
| `nativestateinline` | -0.49% (6/6) | -0.46% (6/6) | -2.63% (5/6) | +1.70% (1/6) |
| `nativeshortlog` | -0.71% (6/6) | -0.14% (4/6) | -1.51% (4/6) | -2.79% (5/6) |
| `nativewalkflat` | -2.88% (6/6) | -0.79% (6/6) | -0.26% (3/6) | -1.52% (4/6) |
| `nativetrimwrites` | -4.12% (6/6) | -1.37% (6/6) | -1.17% (4/6) | -1.77% (3/6) |

The combined changes cut both calls and requested bytes in
all six pairs. Allocations of 129 to 256 bytes accounted for
about two of the 2.82 calls saved per request. Requests above
32 KiB still accounted for about 27,000 bytes per operation.
In the size CSV a zero upper bound represents the unbounded
bucket, which is included in the last row below.

Peak live memory fell in four pairs. Comparing the two unpaired
medians gives the opposite result, a 3.56 MiB increase. Only
the smaller block record by itself lowered the sampled live peak
in every pair. The combined build had higher median p99 with
the observer running. We measure release latency separately.

The next table groups allocations by requested size. It compares
the control with the combined build. Each cell reports two
medians. Initial and final live bytes use the endpoints of the
measurement interval. Adding these rows need not reproduce the
median of a complete run.

| Requested B | Calls/op | B/op | Initial live MiB | Final live MiB |
| --- | ---: | ---: | ---: | ---: |
| 1–16 | 25.706 → 25.705 | 214.5 → 214.5 | 0.328 → 0.328 | 0.328 → 0.328 |
| 17–128 | 22.508 → 22.088 | 1,382 → 1,359 | 7.795 → 7.696 | 9.758 → 9.659 |
| 129–256 | 10.515 → 8.448 | 1,870.1 → 1,474.7 | 3.152 → 3.367 | 3.426 → 3.649 |
| 257–512 | 4.698 → 4.365 | 1,736 → 1,565.4 | 7.463 → 7.487 | 9.242 → 9.284 |
| 513–4,095 | 3.585 → 3.585 | 5,685.4 → 5,685 | 8.466 → 8.466 | 8.939 → 8.939 |
| 4,096–8,192 | 0.937 → 0.937 | 6,721.9 → 6,721.6 | 51.729 → 51.741 | 57.745 → 57.725 |
| 8,193–32,768 | 0.166 → 0.166 | 3,436.7 → 3,436.2 | 28.229 → 28.229 | 41.761 → 41.761 |
| 32,769–65,536 | 0.178 → 0.178 | 11,384.8 → 11,392 | 75.033 → 75.033 | 76.939 → 76.971 |
| Over 65,536 | 0.112 → 0.112 | 15,591 → 15,546.6 | 1.64 → 1.64 | 10.453 → 10.453 |

### Extending the allocation comparison to 216 cycles

The [8 instrumented runs](journal-alloc-treelive-long.csv) cover 5,184,000 requests,
8,000 reopens and 48,000 cross-drive denials. Each
run used 216 cycles with the same 1,000 independent clients
and eight rotating paths per drive. The [server counters](journal-alloc-treelive-long-counts.csv),
[size classes](journal-alloc-treelive-long-sizes.csv) and [live samples](journal-alloc-treelive-long-live.csv)
count 364,214,965 allocation and reallocation calls.
These are medians by build. Timings include instrumentation.

| Variant | Calls/request | B/request | Peak live MiB | Peak RSS MiB | Requests/s | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `nativefullgrace` | 72.79 | 48,242 | 249.14 | 306.96 | 29,082 | 109.75 |
| `nativetrimwrites` | 67.72 | 47,695 | 253.00 | 353.46 | 28,120 | 128.50 |

Median changes within rounds follow, with the count of rounds
where the value fell in parentheses.

| Build vs nativefullgrace | Calls | Requested B | Peak live | Peak RSS |
| --- | ---: | ---: | ---: | ---: |
| `nativetrimwrites` | -6.97% (4/4) | -1.20% (4/4) | +2.60% (1/4) | +10.22% (0/4) |

The longer workload increased the gap in calls per request
from 2.82 to 5.07. Requests for at most 16 bytes fell from
27.94 to 25.71 calls per operation. The change in allocation
count held across all four pairs.

Sampled peak RSS rose in all four pairs, by 6.64% to 24.53%.
End-of-test live allocations in the two processes were similar,
218.42 and 218.35 MiB at the median. The observer counts
requested bytes on the Rust heap. It cannot tell us which pages
the allocator or OS retains. This experiment establishes a
reduction in calls, with no demonstrated reduction in process
memory.

### Measuring the same changes without the allocator observer

Each build occupied each position once. All six used paired
checkpoints, a 2 MiB pack limit, a 64 KiB reuse interval,
64 KiB chunks and a 12-entry cache limited to 768 KiB. Only
the server binary changed. These comparisons use the current
journal as the control. The 25× target uses the original
SQLite defaults.

The [36 release trials](journal-alloc-compactdrives-mixed.csv) and
[client checks](journal-alloc-compactdrives-clients.csv) covered 3,888,000 requests,
36,000 drive reopens and 216,000 cross-drive denials.
Each of 1,000 clients issued 36 cycles on its own drive with
eight rotating paths and the 70/20/10 mix of 4, 16 and 128 KiB
payloads. The slowest client completed at least 22 requests
in the first two seconds. The one-minute [host load](journal-alloc-compactdrives-mixed-host.csv)
ranged from 5.88 to 22.28. We also recorded
[pre-run counters](journal-alloc-compactdrives-mixed-pre.csv) for 35 trials.

Rows in the first table are medians. The second reports
median paired changes from `fullgrace`. Counts in parentheses
show faster rates, lower p99 or lower sampled peak RSS.

| Build | Requests/s | First 2 s | With setup | p99 ms | PUT / GET / DELETE p99 ms | Peak RSS MiB | Min replies per client, first 2 s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `fullgrace` | 30,227 | 29,542 | 23,844 | 90.00 | 98.89 / 22.01 / 89.08 | 303.18 | 43 |
| `statehold` | 26,290 | 26,979 | 21,147 | 116.47 | 147.39 / 29.08 / 116.84 | 301.88 | 33 |
| `stateinline` | 27,451 | 28,426 | 22,321 | 98.89 | 108.61 / 34.92 / 94.55 | 309.58 | 27 |
| `shortlog` | 24,997 | 25,485 | 20,818 | 114.73 | 126.09 / 36.16 / 112.19 | 301.65 | 22 |
| `walkflat` | 25,935 | 27,334 | 21,193 | 117.98 | 134.75 / 35.88 / 117.30 | 303.34 | 27 |
| `trimwrites` | 27,279 | 26,592 | 22,672 | 105.45 | 113.22 / 32.90 / 101.78 | 307.86 | 26 |

| Candidate | Requests/s | First 2 s | With setup | p99 | PUT p99 | GET p99 | DELETE p99 | Peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `statehold` | −13.21% (3/6) | −7.03% (3/6) | −16.20% (2/6) | +43.73% (3/6) | +57.82% (2/6) | +21.28% (3/6) | +45.75% (3/6) | +0.27% (3/6) |
| `stateinline` | −9.04% (1/6) | −4.99% (1/6) | −5.77% (1/6) | +12.90% (2/6) | +12.47% (2/6) | +72.68% (2/6) | +6.72% (2/6) | +1.58% (1/6) |
| `shortlog` | −16.80% (0/6) | −16.66% (2/6) | −15.55% (0/6) | +26.03% (1/6) | +30.68% (1/6) | +90.72% (1/6) | +27.88% (1/6) | −0.29% (3/6) |
| `walkflat` | −15.15% (1/6) | −13.08% (2/6) | −15.72% (1/6) | +15.65% (2/6) | +21.75% (1/6) | +37.12% (1/6) | +8.77% (1/6) | −0.25% (3/6) |
| `trimwrites` | −10.15% (2/6) | −9.99% (2/6) | −11.29% (2/6) | +7.83% (3/6) | +11.07% (3/6) | +15.66% (2/6) | −3.70% (3/6) | +2.84% (2/6) |

Every candidate had a lower median rate than the control.
The reduced block record, `statehold`, led in three pairs.
Those were exactly the rounds where it ran before the control.
In that order its rate rose by 9.33% to 17.19%. In the other
order it fell by 35.75% to 39.29%. With this much variation
the smaller queue alone is insufficient evidence for a speedup.

The quicker isolated checks in `shortlog` did not transfer to
the mixed requests. Its rate fell in all six rounds. The combined
build `trimwrites` had a higher sampled peak RSS in four rounds.
Its slowest trial reached 421 ms p99.

### Longer release runs with the smaller queue

The [18 release trials](journal-alloc-retainqueue-long.csv) cover
11,664,000 requests, 18,000 drive reopens and 108,000 cross-drive denials.
We used the same mix with 216 cycles per drive. Each build
occupied each position twice. The [client records](journal-alloc-retainqueue-clients.csv)
show at least 206 replies to each of the 1,000 clients in the first
12 seconds. The earliest finish was 18.31 seconds. The one-minute
[host load](journal-alloc-retainqueue-long-host.csv) ranged from 16.73 to 27.57.

The tables show medians and median paired changes from `fullgrace`.
Parentheses count rounds with higher throughput, lower p99 or
lower peak RSS.

| Build | Requests/s | First 12 s | With setup | p99 ms | PUT / GET / DELETE p99 ms | Peak RSS MiB | Min replies per client, first 12 s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `fullgrace` | 23,346 | 23,300 | 22,382 | 133.75 | 157.54 / 46.11 / 136.12 | 305.86 | 208 |
| `statehold` | 28,037 | 27,696 | 26,991 | 119.83 | 132.14 / 27.72 / 123.02 | 303.11 | 206 |
| `trimwrites` | 27,962 | 25,381 | 26,914 | 118.94 | 147.06 / 30.99 / 136.59 | 304.52 | 220 |

| Candidate | Requests/s | First 12 s | With setup | p99 | PUT p99 | GET p99 | DELETE p99 | Peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `statehold` | +2.79% (4/6) | +2.12% (3/6) | +3.04% (4/6) | −5.61% (4/6) | −5.88% (4/6) | −5.94% (3/6) | −5.04% (4/6) | −0.10% (3/6) |
| `trimwrites` | +7.97% (4/6) | +2.22% (4/6) | +7.92% (4/6) | −2.42% (3/6) | −2.80% (3/6) | +1.61% (3/6) | +2.61% (3/6) | +0.91% (3/6) |

The same three server binaries ran at both lengths. In the
longer test `statehold` led in two of the three rounds in each
order relative to `fullgrace`. Its median paired gain of 2.79%
was much smaller than the 20.1% obtained by comparing the two
build medians. Matching runs by round keeps a slow control
together with its own comparison.

Dividing all completed requests by all timed seconds per build
also gives different results at the two lengths.

| Cycles per drive | `fullgrace` | `statehold` | `trimwrites` |
| --- | ---: | ---: | ---: |
| 36 | 30,561/s | 25,181/s | 26,164/s |
| 216 | 24,138/s | 26,668/s | 26,752/s |

Over all twelve pairs `statehold` was faster in seven, with
changes from −39.29% to +47.62%. It used less peak RSS in six.
The combined changes in `trimwrites` won six pairs on rate and
five on peak RSS. The reduced queue size is repeatable. The
1,000-drive tests do not establish a consistent gain in
throughput or process memory.

### Where the bytes go with 32 concurrent writers

Each series compared one build with `fullgrace` on a single drive,
using the same control binary. Across 240 runs we verified
319,488 PUTs and 3,960 final files after reopening. We
counted 47,141,716 Rust allocation and reallocation calls.

- [`statehold`](journal-alloc-writer-meter-queuestatehold.csv) and [its size counts](journal-alloc-writer-meter-queuestatehold-sizes.csv)
- [`stateinline`](journal-alloc-writer-meter-queuestateinline.csv) and [its size counts](journal-alloc-writer-meter-queuestateinline-sizes.csv)
- [`trimwrites`](journal-alloc-writer-meter-queuetrimwrites.csv) and [its size counts](journal-alloc-writer-meter-queuetrimwrites-sizes.csv)

The cache held 12 entries and 768 KiB. The 32-block case used a
2 MiB reuse interval. All other cases used 64 KiB.
The first table shows medians for `fullgrace` → `statehold`.
The p99 timings include the cost of counting allocations.
Samples can miss short peaks in live memory.

| Writers and paths | Chunk | Pairs | Calls/PUT | Allocated B/PUT | Peak live MiB | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| One | 16 KiB | 4 | 187.86 → 188.10 | 560,712 → 560,367 | 0.97 → 0.91 | 1.66 → 1.19 |
| One | 64 KiB | 4 | 118.08 → 118.87 | 589,269 → 569,456 | 1.72 → 1.53 | 3.80 → 2.41 |
| 32 separate | 16 KiB | 6 | 171.40 → 170.45 | 762,384 → 770,349 | 21.24 → 19.63 | 18.12 → 19.51 |
| 32 separate | 64 KiB | 6 | 105.27 → 104.58 | 687,872 → 689,566 | 20.16 → 20.58 | 18.77 → 17.74 |
| 32 shared | 16 KiB | 6 | 169.46 → 169.34 | 704,925 → 709,632 | 18.98 → 19.59 | 19.79 → 18.70 |
| 32 shared | 64 KiB | 6 | 101.13 → 100.86 | 608,253 → 608,491 | 20.46 → 20.89 | 20.64 → 19.77 |
| 32 separate, 4 KiB files | 64 KiB | 4 | 86.35 → 85.78 | 34,028 → 33,114 | 1.19 → 1.28 | 13.31 → 14.27 |
| 32 separate, 32 blocks | 4 KiB | 4 | 354.51 → 352.84 | 782,351 → 760,333 | 17.57 → 17.91 | 20.18 → 21.98 |

The following tables show median paired changes. Parentheses
count pairs where the value fell. Each case used 128 KiB files
except Small, which used 4 KiB files. One used one writer.
Shared used 32 writers on one path. The remaining cases used
32 writers with one path each.

**Calls per PUT**

| Writers, chunk KiB | `statehold` | `stateinline` | `trimwrites` |
| --- | ---: | ---: | ---: |
| One, 16 | +0.03% (2/4) | −0.35% (4/4) | −1.05% (4/4) |
| One, 64 | +0.67% (0/4) | −1.28% (4/4) | −1.70% (4/4) |
| Separate, 16 | −1.06% (3/6) | −1.78% (5/6) | −0.22% (4/6) |
| Separate, 64 | −0.37% (3/6) | +0.15% (3/6) | −1.16% (5/6) |
| Shared, 16 | −0.17% (4/6) | +0.36% (2/6) | −0.74% (5/6) |
| Shared, 64 | −0.51% (4/6) | −1.26% (5/6) | −0.72% (5/6) |
| Small, 64 | −0.66% (3/4) | +1.89% (1/4) | −0.27% (3/4) |
| 32 blocks, 4 | −0.31% (2/4) | −0.24% (3/4) | −0.28% (3/4) |

**Requested bytes per PUT**

| Writers, chunk KiB | `statehold` | `stateinline` | `trimwrites` |
| --- | ---: | ---: | ---: |
| One, 16 | +0.16% (2/4) | −0.75% (3/4) | +1.41% (1/4) |
| One, 64 | −2.57% (4/4) | +2.92% (1/4) | +0.72% (1/4) |
| Separate, 16 | +0.60% (3/6) | +0.94% (1/6) | −0.32% (4/6) |
| Separate, 64 | +0.39% (2/6) | −1.79% (6/6) | −0.02% (3/6) |
| Shared, 16 | +0.67% (2/6) | −0.65% (3/6) | +0.75% (2/6) |
| Shared, 64 | −0.02% (3/6) | +1.24% (2/6) | +0.93% (2/6) |
| Small, 64 | −1.29% (4/4) | +3.16% (0/4) | −0.77% (3/4) |
| 32 blocks, 4 | −0.60% (2/4) | +0.75% (2/4) | −0.34% (2/4) |

**Sampled peak live bytes**

| Writers, chunk KiB | `statehold` | `stateinline` | `trimwrites` |
| --- | ---: | ---: | ---: |
| One, 16 | −6.16% (4/4) | +11.84% (1/4) | +2.93% (2/4) |
| One, 64 | −7.54% (3/4) | +6.17% (2/4) | +3.93% (0/4) |
| Separate, 16 | −6.42% (4/6) | −1.07% (3/6) | −5.47% (5/6) |
| Separate, 64 | −2.80% (3/6) | +6.54% (2/6) | −1.01% (3/6) |
| Shared, 16 | +3.91% (2/6) | −2.38% (5/6) | +1.85% (2/6) |
| Shared, 64 | +3.92% (2/6) | +6.55% (1/6) | −1.77% (4/6) |
| Small, 64 | +4.75% (0/4) | +0.68% (0/4) | +2.24% (2/4) |
| 32 blocks, 4 | −3.39% (2/4) | −6.96% (3/4) | −13.63% (3/4) |

With one writer, the smaller block record reduced peak live bytes
in seven of eight pairs. With 32 writers on one path, peak live
bytes rose in eight of twelve. Holding a submission inline also
raised the live peak in five of six pairs on that path using
64 KiB chunks.

We pooled the `fullgrace` control runs from the three
series to see how much of each PUT went to two allocation sizes.
Each column shows the median across runs. The share is a median
of percentages computed separately for each run. Every allocation
in the two named buckets requested exactly that many bytes.

| Writers, chunk KiB | Control runs | Total B/PUT | From 128 KiB | From 256 KiB | Share from both |
| --- | ---: | ---: | ---: | ---: | ---: |
| One, 16 | 12 | 572,964 | 299,648 | 87,040 | 69.39% |
| One, 64 | 12 | 569,979 | 281,984 | 122,624 | 72.20% |
| Separate, 16 | 18 | 763,158 | 195,072 | 283,904 | 61.90% |
| Separate, 64 | 18 | 692,416 | 193,216 | 279,168 | 68.31% |
| Shared, 16 | 18 | 704,087 | 220,992 | 223,488 | 63.09% |
| Shared, 64 | 18 | 601,061 | 222,656 | 225,408 | 74.85% |
| 32 blocks, 4 | 12 | 803,083 | 213,056 | 254,464 | 57.89% |
| Small, 64 | 12 | 33,607 | 0 | 0 | 0.00% |

On the shared path with 64 KiB chunks, three quarters of the
requested bytes came from allocations of 128 or 256 KiB. The
queue changes could save hundreds of bytes per write. These
two larger size classes accounted for hundreds of thousands.
The size counters alone cannot identify the caller.

### Checking the queue in release builds with 32 writers

The [40 Python client trials](journal-alloc-writers-afterstatehold.csv)
compared `fullgrace` → `statehold`. Each of the 32 writers replaced
128 KiB at a time on a reusable journal without a block file
limit. We checked 163,840 PUTs, 39,944 concurrent GETs and
288 final files on restart. Four readers shared one file in
the runs with readers.

| Chunk and paths | Pairs | Median PUTs/s | Median paired change | Faster pairs | Median p99 ms | Median paired p99 change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB, one | 4 | 3,595 → 3,405 | −4.89% | 0 | 19.70 → 24.26 | +20.77% |
| 16 KiB, one with readers | 4 | 2,556 → 2,817 | +6.27% | 2 | 41.20 → 28.56 | −26.52% |
| 64 KiB, one | 4 | 3,959 → 3,933 | +0.10% | 2 | 20.02 → 20.27 | −3.09% |
| 64 KiB, one with readers | 4 | 4,002 → 3,822 | −4.13% | 1 | 18.16 → 21.77 | +19.67% |
| 64 KiB, separate | 4 | 5,642 → 5,286 | −6.10% | 1 | 17.20 → 17.04 | −4.01% |

We repeated the shared-file test with the
[Rust client](journal-alloc-hot-holdqueue.csv) for 96 trials. We
checked 196,608 PUTs, 345,741 GETs and 96 reopens. The one-minute
[host load](journal-alloc-hot-holdqueue-host.csv) ranged from
24.07 to 29.65. Each pair used the same payload seed. Unlimited
writers sent another PUT after each reply. The paced rows
shared a limit of 2,000 PUTs/s across all writers. Medians of
within-run sums give the combined rate.

| Chunks, readers, offered PUTs/s | Median PUTs/s | PUT p99 ms | Median paired p99 change (lower) | Median GETs/s | GET p99 ms | Combined/s | Median paired total change (faster) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 KiB, 0, unlimited | 3,763 → 3,419 | 18.91 → 24.29 | +37.83% (1/8) | — | — | 3,763 → 3,419 | −8.28% (0/8) |
| 16 KiB, 4, unlimited | 2,293 → 2,482 | 40.51 → 27.99 | −48.22% (7/8) | 3,441 → 3,380 | 5.66 → 5.01 | 5,714 → 5,866 | −0.37% (4/8) |
| 16 KiB, 4, 2,000 | 1,969 → 1,993 | 52.37 → 28.07 | −33.94% (6/8) | 3,197 → 3,636 | 6.15 → 4.08 | 5,163 → 5,629 | +7.69% (6/8) |
| 64 KiB, 0, unlimited | 4,363 → 4,286 | 17.84 → 19.12 | +28.05% (2/8) | — | — | 4,363 → 4,286 | −0.70% (4/8) |
| 64 KiB, 4, unlimited | 3,316 → 3,235 | 30.79 → 25.13 | −25.25% (4/8) | 7,584 → 7,439 | 2.92 → 2.58 | 11,169 → 11,264 | +4.55% (5/8) |
| 64 KiB, 4, 2,000 | 1,994 → 1,903 | 34.14 → 47.31 | −15.60% (5/8) | 7,614 → 7,689 | 2.50 → 2.79 | 9,585 → 9,665 | −2.65% (3/8) |

With 16 KiB chunks and no readers, `statehold` lost all twelve
pairs across the two clients. In the Rust runs, PUT p99 rose
in seven of eight pairs. Adding four readers lowered the median
paired PUT p99 by 48.22% at full rate, but the combined rate was
lower by 0.37%. At 64 KiB, adding readers had different effects
on the two clients. The measurements do not identify which part
of the queue change caused the slower writes.

We kept the current representation. Shorter block records saved
space in the pending queue, but the reduction was small compared
with the largest allocations. The longer mixed test did not
resolve the regression under 32 writers.

## Where the large allocations come from

We repeated the single-drive test with a diagnostic build of
`fullgrace` and a second build, `sockbase`, that limited each
HTTP/1 socket read to 32,767 bytes. Both used the same upload,
header and memory limits. Each had a 768 KiB cache with room
for 12 blocks. The [80 trials](journal-alloc-writer-meter-framebytes.csv)
covered 106,496 PUTs and 1,320 files verified on reopen.

The allocator counted 16,032,502 Rust allocation and
reallocation calls. For five exact sizes it recorded the call
stack of every such request during measurement. The
[call site counts](journal-alloc-writer-meter-framebytes-stacks.csv) agree with the
[size counters](journal-alloc-writer-meter-framebytes-sizes.csv) in every trial.
There were 947,793 stacks and no dropped samples. We counted
a Hyper read only when both the buffer reservation and Hyper's
socket read appeared on the stack. Unresolved sites stay in
the overall totals.

| Allocation | Control, all sites | Control, Hyper reads | Limited, all sites | Limited, Hyper reads |
| ---: | ---: | ---: | ---: | ---: |
| 16 KiB | 293,170 | 143 | 293,074 | 222 |
| 32 KiB | 867 | 27 | 89,748 | 88,919 |
| 64 KiB | 55,136 | 1,400 | 53,708 | 0 |
| 128 KiB | 78,672 | 33,453 | 45,227 | 0 |
| 256 KiB | 38,147 | 38,108 | 44 | 0 |

Of the 38,147 requests for exactly 256 KiB in the control,
38,108 came from Hyper reads. The corresponding count fell
to zero with the read limit. Across all five sizes, requests
from this path dropped from 13.48 to 2.72 GiB.

Each column below reports medians, with the control first.
Percentage changes are medians of changes within pairs. All
files were 128 KiB except Small, which used 4 KiB. One had a
single writer. Shared put all 32 writers on one path. Other
rows used 32 writers on separate paths.

| Paths, chunk KiB | Pairs | Hyper read B/PUT in these sizes | All requested B/PUT | Change in all bytes | Calls/PUT | Peak Rust live MiB | Paired peak change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| One, 16 | 4 | 287,248 → 65,424 | 584,401 → 359,666 | −38.45% | 186.68 → 192.90 | 1.03 → 0.72 | −29.34% |
| One, 64 | 4 | 289,440 → 65,424 | 574,692 → 347,995 | −39.45% | 118.58 → 124.97 | 1.65 → 1.28 | −22.54% |
| Separate, 16 | 6 | 332,872 → 64,600 | 754,453 → 480,405 | −36.40% | 172.75 → 182.81 | 20.37 → 7.62 | −62.55% |
| Separate, 64 | 6 | 339,984 → 64,532 | 695,464 → 412,285 | −40.04% | 104.64 → 111.97 | 18.81 → 7.51 | −59.13% |
| Shared, 16 | 6 | 321,856 → 65,536 | 711,342 → 454,405 | −36.12% | 169.73 → 177.27 | 19.05 → 7.47 | −61.06% |
| Shared, 64 | 6 | 312,016 → 65,464 | 593,971 → 346,098 | −41.72% | 101.04 → 107.89 | 17.82 → 7.61 | −57.91% |
| 32 blocks, 4 | 4 | 287,720 → 63,152 | 772,841 → 528,184 | −31.40% | 349.11 → 355.97 | 19.74 → 11.62 | −44.57% |
| Small, 64 | 4 | 0 → 0 | 33,787 → 33,516 | −0.40% | 86.32 → 85.97 | 1.22 → 1.23 | −1.26% |

For 128 KiB files the limited build requested fewer bytes and
had a lower sampled live peak in all 36 pairs. It made fewer
allocation calls in only one. Replacing a large read with several
smaller reads increased the call count by 6.89% in the median
pair for 32 writers sharing one path with 64 KiB chunks.

These counters measure allocation traffic and the sampled live
Rust heap. They exclude memory the allocator held for reuse and
kernel socket buffers. Walking the call stack changes request
timings. We evaluated release latency separately.

## Sharing syncs across drives

We tested a change to the file layout separately from the HTTP
server. It trades independent files for fewer calls to fsync.
On macOS, grouping up to 64 ready writes let one fsync cover a
median of 63 metadata updates in the two-worker experiment. The
updates took longer to finish. Counting sync calls alone would
have overstated the benefit.

In these local simulations each of 1,000 tasks owned a separate
region for data and another for metadata. The control used two
private files per task. Shared layouts used one file per worker
in each selected pool. Ten Tokio workers ran the clients. Four
workers read. The number in the table applies to each of two
additional pools, one writing data and one writing metadata.
A shared file had one writer. It took up to the group limit from
the ready queue without waiting for more jobs, wrote each one
at its own offset and called fsync before acknowledging any of
them. The limit for a private file was always one.

Each task ran this sequence, waiting for each step to finish.

1. Write to the next of eight slots, in pieces of at most 64 KiB.
   Of every ten tasks, seven wrote 4 KiB, two wrote 16 KiB and
   one wrote 128 KiB.
2. Write a metadata record. Every fourth record occupied 8 KiB.
   The others occupied 4 KiB. The offsets followed the eight
   positions of the paired journal.
3. Read and compare the data from four cycles earlier, using
   the first generation for the first four cycles.
4. Write the next metadata record.

Each record included a SHA-256 digest and deterministic bytes
specific to the task and generation. After closing the workers
we reopened all files and verified the latest contents of every
data and metadata slot. Across 68 runs we checked
2,832,000 reads during the timed cycles and 1,088,000
slots on reopen. This experiment had no HTTP handling, access
control, namespace operations or crash recovery. Its unit is a
complete synthetic cycle per second. It cannot establish the
speedup against the original server.

The tables show medians, including the median of each run's p99.
Change is the median percentage difference within a round from
the first row. Faster counts the rounds with a higher rate.
`onepage` and `halfsync` used shared files with one fsync per job.
`metaonly` and `packonly` shared just the metadata and data
files respectively. `usual` and `private` used private files.
The remaining layouts shared both.

### Starting with empty files

The [first 16 runs](journal-alloc-stripeprobe.csv) took 24
cycles per task, once in each order. These include growing
the files. The two-worker result also changed the number of
workers relative to the four-worker control.

| Layout | Workers per pool | Max group | Data jobs/sync | Metadata jobs/sync | Cycles/s | Change | Faster | Data + edit p99 ms | Read p99 ms | Second edit p99 ms | Cycle p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `private` | 4 | 1 | 1.00 | 1.00 | 3,955 | — | — | 628.00 | 0.62 | 622.22 | 979.22 |
| `onepage` | 4 | 1 | 1.00 | 1.00 | 7,202 | +79.39% | 2/2 | 382.24 | 1.86 | 353.81 | 474.18 |
| `metaonly` | 4 | 64 | 1.00 | 32.15 | 4,582 | +15.61% | 2/2 | 595.57 | 4.33 | 541.94 | 784.89 |
| `packonly` | 4 | 64 | 1.93 | 1.00 | 4,219 | +5.87% | 1/2 | 491.66 | 8.19 | 485.15 | 729.34 |
| `grouped` | 4 | 64 | 17.29 | 47.11 | 5,668 | +45.79% | 1/2 | 437.40 | 8.61 | 411.75 | 601.66 |
| `half` | 2 | 64 | 15.78 | 52.46 | 8,355 | +115.96% | 2/2 | 328.95 | 5.30 | 308.44 | 501.86 |
| `spread` | 8 | 64 | 18.36 | 36.81 | 5,468 | +38.82% | 2/2 | 347.20 | 13.48 | 312.81 | 505.96 |
| `single` | 1 | 64 | 15.07 | 56.35 | 4,246 | +8.47% | 1/2 | 1015.16 | 4.71 | 878.24 | 1284.36 |

### Reusing the same positions

In the [next 36 runs](journal-alloc-hotstripe.csv) we filled
all slots with different bytes and synced each file before
starting the timer. Every layout ran once in each position over
six rounds of 36 cycles. Comparing two workers in both cases
changes the interpretation of the first experiment.

| Layout | Workers per pool | Max group | Data jobs/sync | Metadata jobs/sync | Cycles/s | Change | Faster | Data + edit p99 ms | Read p99 ms | Second edit p99 ms | Cycle p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `usual` | 2 | 1 | 1.00 | 1.00 | 7,604 | — | — | 292.20 | 0.77 | 297.85 | 463.01 |
| `halfsync` | 2 | 1 | 1.00 | 1.00 | 8,182 | +5.27% | 4/6 | 352.14 | 0.88 | 331.88 | 577.92 |
| `half` | 2 | 64 | 14.47 | 63.16 | 6,301 | -15.99% | 2/6 | 575.69 | 2.66 | 474.19 | 819.71 |
| `private` | 4 | 1 | 1.00 | 1.00 | 5,372 | -26.02% | 1/6 | 449.05 | 0.96 | 404.25 | 605.91 |
| `onepage` | 4 | 1 | 1.00 | 1.00 | 6,542 | -13.68% | 2/6 | 548.60 | 1.20 | 517.41 | 753.04 |
| `grouped` | 4 | 64 | 16.64 | 61.54 | 6,401 | -13.70% | 2/6 | 347.41 | 4.08 | 317.70 | 512.48 |

With two workers the shared layout without grouping was 5.27%
faster in the median pair, with changes from −10.52% to +31.00%.
Its median cycle p99 rose from 463 to 578 ms. Grouping dropped
the rate by 15.99% and pushed the median p99 to 820 ms. Summed
across the two metadata workers, median time spent in fsync rose
from 6.63 to 10.61 seconds even as calls fell from 72,000 to
1,140. Those sums include time spent concurrently.

We repeated the two-worker comparison with [72 cycles in
each of four rounds](journal-alloc-warmendure.csv), including
a smaller limit of eight jobs.

| Layout | Workers per pool | Max group | Data jobs/sync | Metadata jobs/sync | Cycles/s | Change | Faster | Data + edit p99 ms | Read p99 ms | Second edit p99 ms | Cycle p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `usual` | 2 | 1 | 1.00 | 1.00 | 6,719 | — | — | 455.07 | 0.46 | 440.62 | 604.89 |
| `halfsync` | 2 | 1 | 1.00 | 1.00 | 7,863 | +5.06% | 4/4 | 356.16 | 0.37 | 350.14 | 529.17 |
| `half` | 2 | 64 | 14.44 | 63.17 | 5,250 | -27.99% | 0/4 | 564.35 | 0.85 | 525.44 | 735.71 |
| `halfsmall` | 2 | 8 | 3.10 | 8.00 | 4,951 | -24.29% | 1/4 | 473.74 | 0.40 | 476.98 | 809.71 |

The layout that kept a separate sync per job won all four
pairs, by 5.06% at the median. The 64-job limit lost all
four. The eight-job limit lost three. These results do not
justify moving private drives into shared files. That would
also require a design for independent movement, recovery
and isolation of failures across drives. We kept the current
layout. Worker counts can be varied independently.

## Memory with all 1,000 drives active

The [large allocations](#where-the-large-allocations-come-from)
suggested a change to the HTTP/1 receive path. Hyper grows the
next buffer reservation when a socket read fills the current
target. We limited each read to one byte below a power of two.
Large headers can arrive over more than one read. The request
and upload budgets, timeout policy and HTTP/2 handling stayed
the same.

All six builds used the paired journal with a 2 MiB block
limit, 64 KiB storage chunks, a 64 KiB reuse threshold and a
maximum of 12 cached blocks or 768 KiB per drive. The GET
buffer was 128 KiB. Every client issued 216 cycles, each with
a PUT, GET and DELETE on its own drive.

- `fullgrace` is the control with the retry for pinned readers.
- `statehold` and `trimwrites` repeat two of the
  [queue experiments](#combining-the-queue-namespace-and-journal-changes).
- `sockbase` and `sockwide` keep the control's storage code
  and limit each HTTP/1 read to 32,767 or 65,535 bytes.
- `sockboth` uses the 32,767-byte limit and allows headers of
  larger unconditional PUTs to be released earlier.

We repeated the [allocator sampling](#buffer-allocation-and-resident-memory)
with [36 runs](journal-alloc-heaptrim-long.csv). Each of 1,000 clients owned
one drive. We verified 23,328,000 operations, 36,000 drive
reopens and 216,000 cross-drive denials. Each build ran in
each position once. The names below omit the `nativepeakzone`
prefix in the data. All timings include instrumentation.

The [allocation counters](journal-alloc-heaptrim-long-counts.csv) and
[size distribution](journal-alloc-heaptrim-long-sizes.csv) cover 1,680,395,557 calls. We
recorded 68,310 live samples. The [per-second summaries](journal-alloc-heaptrim-long-live-seconds.csv)
keep the first, last, lowest and highest live byte counts in
each second and the time of each peak. The call and byte
totals cover the interval since the previous group's last
sample. For every run, the sums and peak live bytes match
the original samples. This reduces the table to 803 rows.
We also recorded [totals by size](journal-alloc-heaptrim-long-peaks.csv)
and [live memory ranges](journal-alloc-heaptrim-long-ranges.csv).
Collecting [6,878 heap samples](journal-alloc-heaptrim-long-allocator.csv)
took 478 µs at p50 and 862 µs at p95. We matched the
[allocator summaries](journal-alloc-heaptrim-long-allocator-summary.csv) to the trial
number, run order and build before comparing medians.

| Median | `fullgrace` | `statehold` | `trimwrites` | `sockbase` | `sockwide` | `sockboth` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Allocation calls/op | 72.83 | 72.84 | 67.76 | 73.04 | 72.90 | 72.86 |
| Requested bytes/op | 48,260 | 48,215 | 47,640 | 42,168 | 45,070 | 39,271 |
| Peak Rust live MiB at 10 ms | 251.00 | 252.50 | 254.49 | 234.02 | 241.05 | 234.64 |
| Peak Rust live MiB at heap samples | 246.94 | 249.17 | 253.68 | 231.72 | 238.35 | 233.08 |
| Peak allocator in use MiB | 253.74 | 255.88 | 260.41 | 238.34 | 244.86 | 240.60 |
| Peak allocator reserved MiB | 342.27 | 396.27 | 366.27 | 364.27 | 342.27 | 348.27 |
| Peak resident MiB at heap samples | 303.39 | 349.55 | 328.20 | 321.30 | 307.03 | 310.20 |
| Peak resident MiB from client sampler | 303.08 | 350.63 | 331.06 | 322.52 | 304.63 | 309.80 |
| Rust live MiB at resident peak | 226.37 | 218.47 | 222.42 | 212.05 | 222.52 | 215.62 |
| Allocator in use MiB at resident peak | 232.58 | 224.29 | 228.46 | 217.74 | 228.70 | 222.10 |
| Final Rust live MiB | 218.07 | 218.38 | 218.42 | 210.56 | 213.59 | 212.87 |
| Final allocator in use MiB | 223.88 | 224.19 | 224.23 | 216.25 | 219.28 | 219.34 |
| Final resident MiB | 300.02 | 349.55 | 313.47 | 318.82 | 302.64 | 308.60 |
| Instrumented operations/s | 31,795 | 31,135 | 31,628 | 28,916 | 27,758 | 27,249 |
| Instrumented p99 ms | 108.71 | 113.43 | 116.02 | 110.04 | 121.28 | 115.48 |

Median paired changes follow. Parentheses count rounds in which
the value fell.

| Change from `fullgrace` | Calls | Bytes | Peak Rust live | Peak allocator in use | Peak RSS | End RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `statehold` | 0.00% (3/6) | −0.09% (6/6) | −0.23% (3/6) | −0.34% (4/6) | +3.42% (3/6) | +6.06% (2/6) |
| `trimwrites` | −6.94% (6/6) | −1.23% (6/6) | +0.04% (3/6) | +1.25% (3/6) | +3.80% (2/6) | −2.91% (4/6) |
| `sockbase` | +0.28% (0/6) | −12.62% (6/6) | −6.22% (6/6) | −5.76% (5/6) | +0.99% (3/6) | +0.93% (3/6) |
| `sockwide` | +0.05% (0/6) | −6.61% (6/6) | −2.96% (6/6) | −3.02% (5/6) | −3.30% (3/6) | −5.24% (4/6) |
| `sockboth` | +0.04% (0/6) | −18.63% (6/6) | −6.28% (6/6) | −5.57% (6/6) | −4.96% (4/6) | −3.17% (4/6) |

The 32,767-byte limit reduced both requested bytes and peak live
Rust bytes in every matched round. The allocator reserved more
memory at the median peak, 364.27 MiB against 342.27 MiB. The
process reached a lower peak RSS in only three pairs. The
difference matters when sizing a host for 1,000 connections.

The 65,535-byte limit lost all six throughput comparisons. With
the smaller limit and earlier header release, requested bytes
fell 18.63%, but throughput fell 7.87% and p99 rose 10.12% in
the median pair. Keeping the original header lifetime with that
smaller limit put paired throughput within 0.42% of the control.
The difference between the two throughput medians in the table
is larger because each median can come from different rounds.
All of these rates include the allocation and heap samplers.

We also checked the 34 size ranges in each run against the
corresponding call and byte counts at both endpoints and over
the interval. All 1,224 rows satisfied those bounds. Reading
independent atomic counters can still split a call from its
bytes during active writes, so individual live samples are
estimates. The measurements of peak memory can occur at
different times.

### Rechecking HTTP/1 uploads in release builds

For the [eight end-to-end checks](journal-alloc-httpframecheck.csv)
we used the control and the three socket variants above. In
the data, `checkwire` marks builds with an extra test. It
pipelines a GET behind a PUT with 72 KiB of header values,
checks both request IDs and compares all bytes. The HTTP
suite passed 264 tests for the control and 266 for each of the
variants, including reads that returned Pending. The transport
code of each candidate matched its tested source byte for byte.

Each server used a fresh journal with a 4 MiB upload limit.
We repeated the checks with 64 KiB and 1 MiB thresholds for
streaming to storage. Each run used 23 lengths from empty
to 4 MiB, including one byte either side of 8, 16, 32, 64,
128 and 1,024 KiB. Every length was tested with both
Content-Length and chunked transfer. Some requests had
twelve 24 KiB header values. We issued each GET immediately
after its PUT on the same connection.

All 368 responses to PUT and all 368 responses to GET had
the expected IDs and status 200. In 112 of these exchanges
the client waited for 100 Continue before sending the body.
After each of 128 interrupted uploads we checked that the
previous 4 MiB file was unchanged. All 16 oversized requests
returned HTTP 413. We verified all 368 files again from the
running servers and after restarting each one.

### Replacing files from 32 Python clients

The Python client ran 120 trials with 32 writers and 128 KiB
PUTs. For each comparison we alternated the order of the
servers and used identical payloads within each pair. Each
trial made 4,096 PUTs. Each pair used a
new drive for each build. In total we checked 491,520 PUTs,
102,547 GETs and 864 final files on reopen. The three
comparisons repeated the same control binary at different
times, so its medians can differ.

The table uses the names from the memory tests, omitting
the `checkwire` prefix in the files. The data for
[sockbase](journal-alloc-writers-httpframecheckwiresockbase.csv),
[sockwide](journal-alloc-writers-httpframecheckwiresockwide.csv) and
[sockboth](journal-alloc-writers-httpframecheckwiresockboth.csv)
include both positions in each pair. We show medians for
each build and the median change within matched pairs.
For the reader cases, all clients used the same path.

| Candidate | Chunk KiB | Paths | Median PUT/s | Throughput change | Faster | PUT p99 ms | p99 change | Lower | GET/s change | GET p99 change |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `sockbase` | 16 | One | 4,427 → 4,982 | +3.40% | 4/4 | 11.68 → 9.90 | −14.44% | 3/4 | — | — |
| `sockbase` | 16 | One + 4 readers | 3,352 → 3,589 | +4.68% | 4/4 | 15.72 → 13.41 | −18.22% | 3/4 | +2.54% | −0.68% |
| `sockbase` | 64 | One | 5,232 → 5,581 | +9.01% | 3/4 | 9.16 → 7.70 | −12.29% | 4/4 | — | — |
| `sockbase` | 64 | One + 4 readers | 4,613 → 4,664 | +3.07% | 3/4 | 14.34 → 12.79 | −14.65% | 3/4 | −0.46% | +5.86% |
| `sockbase` | 64 | Separate | 6,543 → 6,254 | −2.59% | 1/4 | 12.81 → 13.98 | +9.23% | 1/4 | — | — |
| `sockwide` | 16 | One | 4,100 → 4,333 | +3.02% | 3/4 | 12.46 → 12.32 | −8.08% | 2/4 | — | — |
| `sockwide` | 16 | One + 4 readers | 3,479 → 3,462 | +0.36% | 2/4 | 15.39 → 13.44 | −10.89% | 3/4 | −2.04% | +11.03% |
| `sockwide` | 64 | One | 5,332 → 5,921 | +1.67% | 2/4 | 10.06 → 8.80 | −8.88% | 3/4 | — | — |
| `sockwide` | 64 | One + 4 readers | 5,791 → 6,347 | +5.97% | 4/4 | 13.10 → 10.13 | −18.75% | 4/4 | +10.43% | −14.20% |
| `sockwide` | 64 | Separate | 7,015 → 7,637 | +8.36% | 2/4 | 10.76 → 10.95 | +4.27% | 2/4 | — | — |
| `sockboth` | 16 | One | 4,156 → 4,355 | +2.33% | 2/4 | 15.12 → 12.92 | −0.95% | 2/4 | — | — |
| `sockboth` | 16 | One + 4 readers | 3,409 → 3,456 | +3.36% | 3/4 | 17.16 → 21.04 | +12.61% | 1/4 | −2.41% | +5.34% |
| `sockboth` | 64 | One | 5,268 → 5,363 | +3.85% | 3/4 | 11.13 → 9.58 | −18.96% | 3/4 | — | — |
| `sockboth` | 64 | One + 4 readers | 4,732 → 4,997 | +11.66% | 4/4 | 13.03 → 10.10 | −23.33% | 3/4 | +0.90% | −4.77% |
| `sockboth` | 64 | Separate | 6,361 → 6,802 | +1.72% | 2/4 | 13.46 → 13.48 | +1.30% | 2/4 | — | — |

The smaller read window by itself improved the rate in all
eight comparisons on one file with 16 KiB chunks, counting
four with and four without readers. With 64 KiB chunks and
separate files, that same build lost three of four pairs and
the median paired PUT p99 rose 9.23%. Four readers sharing
one file also changed the result. With 64 KiB chunks, the
larger read window increased GET throughput by 10.43% and
reduced GET p99 by 14.20% in the median pair.

### Shared-file replacements from the Rust client

All builds used the same uncapped journal configuration with
paired checkpoints, a 64 KiB reuse threshold and a 12-entry
cache of up to 768 KiB. Each run used 2,048 replacements of
one file. We checked the payload seed, client digest and
settings within each round, and checked the server digests
against the Python runs. Each build appeared in each position
twice. The paced cases target 2,000 PUTs/s across 32 writers.

The [192 release trials](journal-alloc-hot-httpframehot.csv) used the
same Rust client, 32 writers and 128 KiB per PUT. In 8 rounds
per case, we checked 393,216 PUTs, 1,015,157 GETs and
192 files on reopen. The [host samples](journal-alloc-hot-httpframehot-host.csv)
showed a one-minute load average ranging from 8.67 to 13.83.
Rows show medians. Open means that writers sent a new
request as soon as the previous one completed. Combined
throughput is the median of the within-run sums.

| Chunks | Readers | Offered PUTs/s | Build | PUT/s | PUT p99 ms | GET/s | GET p99 ms | Combined/s |
| ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 16 KiB | 0 | Open | fullgrace | 5,418 | 8.89 | — | — | 5,418 |
| 16 KiB | 0 | Open | sockbase | 5,832 | 7.75 | — | — | 5,832 |
| 16 KiB | 0 | Open | sockwide | 5,570 | 8.27 | — | — | 5,570 |
| 16 KiB | 0 | Open | sockboth | 5,787 | 9.47 | — | — | 5,787 |
| 16 KiB | 4 | Open | fullgrace | 3,933 | 11.61 | 6,002 | 1.55 | 9,934 |
| 16 KiB | 4 | Open | sockbase | 4,312 | 11.20 | 6,643 | 1.38 | 10,782 |
| 16 KiB | 4 | Open | sockwide | 3,909 | 12.13 | 6,060 | 1.66 | 9,934 |
| 16 KiB | 4 | Open | sockboth | 3,954 | 14.08 | 6,090 | 1.56 | 9,922 |
| 16 KiB | 4 | 2,000 | fullgrace | 1,999 | 3.47 | 5,393 | 2.01 | 7,391 |
| 16 KiB | 4 | 2,000 | sockbase | 1,997 | 3.62 | 5,346 | 2.16 | 7,342 |
| 16 KiB | 4 | 2,000 | sockwide | 1,999 | 3.30 | 5,438 | 2.03 | 7,436 |
| 16 KiB | 4 | 2,000 | sockboth | 1,998 | 3.95 | 5,349 | 1.83 | 7,346 |
| 64 KiB | 0 | Open | fullgrace | 6,360 | 7.02 | — | — | 6,360 |
| 64 KiB | 0 | Open | sockbase | 6,142 | 6.38 | — | — | 6,142 |
| 64 KiB | 0 | Open | sockwide | 6,728 | 6.15 | — | — | 6,728 |
| 64 KiB | 0 | Open | sockboth | 6,154 | 7.41 | — | — | 6,154 |
| 64 KiB | 4 | Open | fullgrace | 5,252 | 10.93 | 12,691 | 1.14 | 17,848 |
| 64 KiB | 4 | Open | sockbase | 5,458 | 8.93 | 14,644 | 0.63 | 20,280 |
| 64 KiB | 4 | Open | sockwide | 5,443 | 11.00 | 11,654 | 1.17 | 16,990 |
| 64 KiB | 4 | Open | sockboth | 5,291 | 11.67 | 11,653 | 1.33 | 17,433 |
| 64 KiB | 4 | 2,000 | fullgrace | 1,997 | 10.16 | 14,509 | 1.44 | 16,371 |
| 64 KiB | 4 | 2,000 | sockbase | 1,997 | 3.32 | 15,718 | 1.22 | 17,663 |
| 64 KiB | 4 | 2,000 | sockwide | 1,994 | 7.48 | 11,392 | 1.37 | 13,130 |
| 64 KiB | 4 | 2,000 | sockboth | 1,895 | 42.28 | 14,982 | 1.32 | 16,643 |

Matched changes are medians of per-round percentages. Counts in
parentheses show higher rates or lower p99 than the control.

| Chunk KiB | Readers | PUT limit/s | Candidate | PUT/s | PUT p99 | GET/s | GET p99 |
| ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| 16 | 0 | Open | sockbase | +7.26% (7/8) | −14.57% (6/8) | — | — |
| 16 | 0 | Open | sockwide | +2.63% (6/8) | +6.72% (3/8) | — | — |
| 16 | 0 | Open | sockboth | +2.61% (5/8) | −5.47% (5/8) | — | — |
| 16 | 4 | Open | sockbase | +3.59% (6/8) | +9.08% (2/8) | +4.29% (5/8) | −3.28% (5/8) |
| 16 | 4 | Open | sockwide | −0.89% (3/8) | +2.19% (1/8) | −1.37% (3/8) | +2.32% (3/8) |
| 16 | 4 | Open | sockboth | −0.01% (4/8) | −0.76% (4/8) | +1.08% (5/8) | −2.12% (5/8) |
| 16 | 4 | 2000 | sockbase | −0.05% (2/8) | +3.78% (3/8) | −0.67% (4/8) | +2.39% (1/8) |
| 16 | 4 | 2000 | sockwide | +0.01% (6/8) | −7.01% (5/8) | +0.02% (4/8) | −0.47% (4/8) |
| 16 | 4 | 2000 | sockboth | 0.00% (4/8) | −0.35% (4/8) | −1.97% (3/8) | −0.96% (4/8) |
| 64 | 0 | Open | sockbase | +4.47% (5/8) | −9.01% (6/8) | — | — |
| 64 | 0 | Open | sockwide | +3.92% (5/8) | −7.79% (5/8) | — | — |
| 64 | 0 | Open | sockboth | +0.60% (5/8) | +3.83% (4/8) | — | — |
| 64 | 4 | Open | sockbase | +4.15% (6/8) | −9.46% (6/8) | −3.19% (3/8) | +3.58% (3/8) |
| 64 | 4 | Open | sockwide | +0.98% (6/8) | −1.94% (5/8) | +0.04% (4/8) | +0.60% (4/8) |
| 64 | 4 | Open | sockboth | −3.21% (4/8) | +5.46% (3/8) | −2.43% (3/8) | −1.09% (5/8) |
| 64 | 4 | 2000 | sockbase | +0.01% (4/8) | −15.18% (6/8) | +0.59% (6/8) | −12.76% (5/8) |
| 64 | 4 | 2000 | sockwide | −0.21% (1/8) | +52.14% (3/8) | −7.48% (1/8) | +6.28% (2/8) |
| 64 | 4 | 2000 | sockboth | −2.47% (2/8) | +31.21% (4/8) | −1.37% (3/8) | +6.16% (4/8) |

With no readers, the 32,767-byte limit reduced PUT p99 in
six of eight pairs at each chunk size. With four readers
and no pacing, the result depended on chunk size. At 64 KiB
the median paired PUT p99 fell 9.46% while GET p99 rose
3.58%. At 16 KiB PUT p99 rose 9.08%, unlike the Python runs.
Only two of eight pairs had a lower PUT p99 at 16 KiB even
though the two unpaired medians were 11.61 and 11.20 ms.
The wider limit fared worse with pacing at 64 KiB. Its
median paired PUT p99 rose 52.14%.

### Mixed requests with the receive limits

The 32-writer tests used just one drive per run. To measure
the same binaries with independent clients, we restored the
2 MiB journal limit and ran a fresh fleet for every trial.
All clients used the same load generator. The three candidate
names below include the test prefix.

The [32 release trials](journal-alloc-httpframe-mixed.csv) and
[client checks](journal-alloc-httpframe-clients.csv) covered 3,456,000 requests,
32,000 drive reopens and 192,000 cross-drive denials.
Each of 1,000 clients issued 36 cycles on its own drive with
eight rotating paths and the 70/20/10 mix of 4, 16 and 128 KiB
payloads. The slowest client completed at least 28 requests
in the first two seconds. The one-minute [host load](journal-alloc-httpframe-mixed-host.csv)
ranged from 3.77 to 17.39. We also recorded
[pre-run counters](journal-alloc-httpframe-mixed-pre.csv) for 31 trials.

Rows in the first table are medians. The second reports
median paired changes from `fullgrace`. Counts in parentheses
show faster rates, lower p99 or lower sampled peak RSS.

| Build | Requests/s | First 2 s | With setup | p99 ms | PUT / GET / DELETE p99 ms | Peak RSS MiB | Min replies per client, first 2 s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `fullgrace` | 34,349 | 33,118 | 27,560 | 84.95 | 92.41 / 22.91 / 74.18 | 305.25 | 31 |
| `checkwiresockbase` | 31,716 | 32,928 | 25,449 | 101.24 | 108.75 / 24.80 / 99.73 | 289.96 | 30 |
| `checkwiresockwide` | 34,911 | 35,848 | 27,613 | 82.88 | 88.49 / 25.79 / 79.01 | 299.33 | 28 |
| `checkwiresockboth` | 30,409 | 30,054 | 23,644 | 92.18 | 104.03 / 21.57 / 90.09 | 286.29 | 31 |

| Candidate | Requests/s | First 2 s | With setup | p99 | PUT p99 | GET p99 | DELETE p99 | Peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `checkwiresockbase` | +2.77% (5/8) | +4.04% (5/8) | +0.90% (4/8) | +5.71% (3/8) | +3.51% (3/8) | −2.25% (4/8) | −1.69% (4/8) | −5.12% (7/8) |
| `checkwiresockwide` | +3.86% (4/8) | +10.59% (7/8) | +3.11% (4/8) | −2.51% (5/8) | +0.61% (4/8) | −3.20% (5/8) | −8.64% (5/8) | −1.21% (5/8) |
| `checkwiresockboth` | −1.40% (2/8) | −1.52% (3/8) | −1.78% (2/8) | −4.61% (5/8) | −5.85% (5/8) | −7.62% (7/8) | −3.15% (5/8) | −4.80% (7/8) |

The 32,767-byte limit alone lowered sampled peak RSS in seven
of eight pairs. It increased paired p99 by 5.71%. Releasing
headers earlier as well reduced throughput in six pairs. The
65,535-byte limit had the highest median rate. It also gained
10.59% over the first two seconds in the median pair. Across
whole runs it won just four pairs, with changes ranging from
−23.52% to +37.18%. We kept this variation in the results
and compared the wider limit directly to the original server.

### Giving each writer a separate path

We repeated the [Rust client test](#shared-file-replacements-from-the-rust-client)
with 32 files in one drive and 4,096 PUTs per trial. Each
writer replaced its own file. In the cases with reads, the
four readers each followed one of the first four paths.
We checked each overlapping GET against the payload and
ETag of a version of that path. The least active reader
completed 792 GETs. The four builds each ran twice in every
position per case.

The [128 release trials](journal-alloc-hot-httpframepaths.csv) used the
same Rust client and 128 KiB per PUT. Across eight rounds
per case, we checked 524,288 PUTs, 301,069 GETs and
4,096 files on reopen. The [host samples](journal-alloc-hot-httpframepaths-host.csv)
showed a one-minute load average ranging from 8.84 to 17.00.
Rows show medians. Open means that writers sent a new
request as soon as the previous one completed. Combined
throughput is the median of the within-run sums.

| Chunks | Readers | Offered PUTs/s | Build | PUT/s | PUT p99 ms | GET/s | GET p99 ms | Combined/s |
| ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 16 KiB | 0 | Open | fullgrace | 8,720 | 8.69 | — | — | 8,720 |
| 16 KiB | 0 | Open | sockbase | 8,611 | 8.55 | — | — | 8,611 |
| 16 KiB | 0 | Open | sockwide | 8,614 | 8.62 | — | — | 8,614 |
| 16 KiB | 0 | Open | sockboth | 8,515 | 9.31 | — | — | 8,515 |
| 16 KiB | 4 | Open | fullgrace | 6,251 | 15.58 | 5,060 | 1.80 | 11,356 |
| 16 KiB | 4 | Open | sockbase | 6,273 | 13.71 | 5,128 | 1.68 | 11,467 |
| 16 KiB | 4 | Open | sockwide | 5,903 | 14.66 | 5,175 | 1.85 | 10,893 |
| 16 KiB | 4 | Open | sockboth | 6,289 | 13.42 | 5,288 | 1.57 | 11,599 |
| 64 KiB | 0 | Open | fullgrace | 11,056 | 6.62 | — | — | 11,056 |
| 64 KiB | 0 | Open | sockbase | 10,867 | 6.77 | — | — | 10,867 |
| 64 KiB | 0 | Open | sockwide | 11,062 | 6.56 | — | — | 11,062 |
| 64 KiB | 0 | Open | sockboth | 11,118 | 6.59 | — | — | 11,118 |
| 64 KiB | 4 | Open | fullgrace | 8,300 | 11.02 | 11,091 | 1.21 | 19,036 |
| 64 KiB | 4 | Open | sockbase | 7,619 | 12.85 | 10,324 | 1.45 | 17,687 |
| 64 KiB | 4 | Open | sockwide | 9,015 | 8.57 | 10,656 | 1.13 | 19,300 |
| 64 KiB | 4 | Open | sockboth | 8,599 | 8.73 | 10,848 | 1.07 | 19,662 |

Matched changes are medians of per-round percentages. Counts in
parentheses show higher rates or lower p99 than the control.

| Chunk KiB | Readers | PUT limit/s | Candidate | PUT/s | PUT p99 | GET/s | GET p99 |
| ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| 16 | 0 | Open | sockbase | −0.29% (4/8) | −0.49% (4/8) | — | — |
| 16 | 0 | Open | sockwide | +0.52% (5/8) | +2.48% (3/8) | — | — |
| 16 | 0 | Open | sockboth | −1.98% (1/8) | +7.23% (2/8) | — | — |
| 16 | 4 | Open | sockbase | +2.08% (4/8) | +0.21% (4/8) | −2.70% (2/8) | −3.64% (5/8) |
| 16 | 4 | Open | sockwide | +1.04% (5/8) | +2.24% (3/8) | −2.12% (3/8) | +3.06% (3/8) |
| 16 | 4 | Open | sockboth | +3.69% (5/8) | −12.56% (6/8) | +3.37% (5/8) | −10.58% (6/8) |
| 64 | 0 | Open | sockbase | −2.27% (2/8) | +2.95% (3/8) | — | — |
| 64 | 0 | Open | sockwide | −1.27% (3/8) | −2.04% (4/8) | — | — |
| 64 | 0 | Open | sockboth | +0.43% (4/8) | −3.11% (5/8) | — | — |
| 64 | 4 | Open | sockbase | −13.27% (3/8) | +19.10% (3/8) | −7.33% (1/8) | +22.22% (3/8) |
| 64 | 4 | Open | sockwide | +2.33% (5/8) | −14.17% (6/8) | −1.68% (1/8) | −1.33% (5/8) |
| 64 | 4 | Open | sockboth | +2.73% (5/8) | −20.54% (5/8) | −3.02% (2/8) | −7.67% (5/8) |

With 64 KiB chunks and four readers, the 65,535-byte limit
reduced PUT p99 in six pairs, by 14.17% in the median pair.
GET throughput fell in seven pairs. The 32,767-byte limit
alone slowed both reads and writes in this case. With 16 KiB
chunks and four readers, releasing headers earlier alongside
the smaller limit reduced both PUT and GET p99 in six pairs
each. With no readers and 16 KiB chunks it lost seven of
eight throughput comparisons.

### Streaming and buffering uploads to one path

Each candidate below has its own set of control runs. Both
servers used 64 KiB chunks, paired checkpoints, page reuse
after 64 KiB and up to 12 cache entries or 768 KiB. We alternated
the order of the two builds over six pairs per case. The Python
clients wrote a single file without concurrent readers. Every
trial with a 4 KiB payload included 2,048 PUTs. The 128 KiB and
1 MiB cases used 1,024 and 128 PUTs respectively. We checked
460,800 PUTs and verified the file on reopen in all 432 trials.

The buffer column gives the threshold for streaming to storage.
At 1,024 KiB the whole upload fit. At 2 or 64 KiB it streamed.
Arrows show the control and candidate medians. Percentages are
medians of the within-pair changes. The same control binary can
have different medians across the three sets of measurements.

**[sockbase](journal-alloc-writers-largecheckwiresockbase.csv)**

| PUT KiB | Writers | Buffer KiB | Median PUT/s | Paired rate change | Faster | Median p99 ms | Paired p99 change | Lower p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 1 | 1024 | 4,623 → 4,757 | +1.75% | 6/6 | 0.37 → 0.34 | -4.29% | 4/6 |
| 4 | 1 | 2 | 4,535 → 4,607 | +0.95% | 3/6 | 0.49 → 0.45 | -17.09% | 4/6 |
| 128 | 1 | 1024 | 2,427 → 2,322 | -4.33% | 1/6 | 0.66 → 0.81 | +49.53% | 1/6 |
| 128 | 1 | 64 | 2,304 → 2,446 | +5.36% | 3/6 | 0.69 → 0.61 | -2.30% | 3/6 |
| 1024 | 1 | 1024 | 596 → 579 | -3.39% | 1/6 | 2.24 → 2.60 | +12.96% | 2/6 |
| 1024 | 1 | 64 | 439 → 439 | -0.27% | 3/6 | 3.46 → 4.04 | +18.65% | 2/6 |
| 4 | 32 | 1024 | 9,320 → 9,271 | +0.11% | 3/6 | 7.99 → 8.28 | -3.19% | 4/6 |
| 4 | 32 | 2 | 6,289 → 6,360 | +0.74% | 4/6 | 7.65 → 5.92 | -12.85% | 3/6 |
| 128 | 32 | 1024 | 6,992 → 7,087 | +1.29% | 4/6 | 6.44 → 5.30 | -17.64% | 4/6 |
| 128 | 32 | 64 | 5,145 → 5,000 | -2.33% | 0/6 | 7.64 → 7.52 | +3.47% | 2/6 |
| 1024 | 32 | 1024 | 954 → 975 | +1.24% | 4/6 | 37.66 → 35.59 | -6.37% | 4/6 |
| 1024 | 32 | 64 | 740 → 774 | +4.37% | 5/6 | 47.16 → 43.48 | -7.29% | 5/6 |

**[sockwide](journal-alloc-writers-largecheckwiresockwide.csv)**

| PUT KiB | Writers | Buffer KiB | Median PUT/s | Paired rate change | Faster | Median p99 ms | Paired p99 change | Lower p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 1 | 1024 | 4,907 → 4,929 | +0.18% | 3/6 | 0.35 → 0.35 | +5.72% | 2/6 |
| 4 | 1 | 2 | 4,907 → 4,932 | -1.04% | 2/6 | 0.34 → 0.34 | +2.78% | 2/6 |
| 128 | 1 | 1024 | 2,332 → 2,342 | -1.41% | 2/6 | 0.68 → 0.79 | +4.56% | 3/6 |
| 128 | 1 | 64 | 2,178 → 2,211 | +1.61% | 5/6 | 0.66 → 0.62 | -3.23% | 4/6 |
| 1024 | 1 | 1024 | 592 → 604 | +3.10% | 5/6 | 2.76 → 2.40 | -18.86% | 5/6 |
| 1024 | 1 | 64 | 445 → 432 | -0.12% | 3/6 | 3.60 → 3.88 | +7.03% | 3/6 |
| 4 | 32 | 1024 | 9,520 → 9,565 | -0.13% | 3/6 | 7.54 → 7.29 | -3.79% | 4/6 |
| 4 | 32 | 2 | 6,268 → 6,165 | +0.90% | 3/6 | 7.03 → 8.50 | +7.28% | 1/6 |
| 128 | 32 | 1024 | 6,989 → 7,116 | +2.19% | 6/6 | 6.58 → 5.52 | -21.13% | 6/6 |
| 128 | 32 | 64 | 5,070 → 5,059 | -0.71% | 2/6 | 7.95 → 8.07 | -4.91% | 3/6 |
| 1024 | 32 | 1024 | 970 → 998 | +2.83% | 6/6 | 36.29 → 34.42 | -6.66% | 4/6 |
| 1024 | 32 | 64 | 751 → 750 | -2.00% | 2/6 | 45.52 → 46.11 | +3.77% | 2/6 |

**[sockboth](journal-alloc-writers-largecheckwiresockboth.csv)**

| PUT KiB | Writers | Buffer KiB | Median PUT/s | Paired rate change | Faster | Median p99 ms | Paired p99 change | Lower p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 1 | 1024 | 4,885 → 4,786 | -1.45% | 2/6 | 0.36 → 0.38 | +0.00% | 3/6 |
| 4 | 1 | 2 | 4,773 → 4,908 | +2.30% | 4/6 | 0.40 → 0.34 | -11.51% | 4/6 |
| 128 | 1 | 1024 | 2,327 → 2,310 | +1.84% | 4/6 | 0.73 → 0.66 | -11.73% | 5/6 |
| 128 | 1 | 64 | 2,200 → 2,437 | +9.61% | 5/6 | 0.70 → 0.70 | -1.10% | 3/6 |
| 1024 | 1 | 1024 | 597 → 588 | -0.76% | 2/6 | 2.46 → 2.51 | -2.88% | 3/6 |
| 1024 | 1 | 64 | 440 → 443 | -0.90% | 3/6 | 3.37 → 3.48 | -1.51% | 3/6 |
| 4 | 32 | 1024 | 10,237 → 10,128 | -1.98% | 2/6 | 6.80 → 6.97 | +3.81% | 1/6 |
| 4 | 32 | 2 | 6,903 → 6,926 | +1.12% | 4/6 | 6.35 → 6.73 | +5.98% | 1/6 |
| 128 | 32 | 1024 | 7,539 → 7,886 | +3.39% | 6/6 | 6.70 → 4.78 | -29.92% | 6/6 |
| 128 | 32 | 64 | 5,530 → 5,549 | +0.82% | 4/6 | 7.74 → 6.27 | -14.63% | 5/6 |
| 1024 | 32 | 1024 | 969 → 991 | +3.50% | 6/6 | 41.52 → 39.77 | -5.40% | 4/6 |
| 1024 | 32 | 64 | 749 → 795 | +2.76% | 5/6 | 50.95 → 44.11 | -11.32% | 5/6 |

At 32 writers with 128 KiB buffered uploads, `sockwide`
improved throughput and reduced p99 in all six pairs. It
also improved throughput in all six buffered 1 MiB pairs.
It lost four of six comparisons with streamed uploads at
each of those sizes. With 4 KiB streamed uploads PUT p99
rose in five of six pairs.

`sockboth` gave the largest p99 reduction for buffered
128 KiB uploads at 32 writers. It also raised p99 for 4 KiB
uploads at this concurrency in five of six pairs with both
buffer sizes. The smaller limit alone had different costs
with just one writer. The paired p99 for buffered 128 KiB
uploads rose 49.53% and throughput fell in five of six pairs.
These tests give no single best limit for all upload sizes.

### HTTP read limits and allocations with 32 writers

All three builds reduced requested bytes in every matched
trial with a 128 KiB payload. The 4 KiB writes showed little
change. On one path with 32 writers and 64 KiB chunks,
`sockwide` cut the median paired peak live bytes by 34.74%.
The medians across trials were 14.52 and 9.46 MiB. It also
increased calls per PUT by 1.00%. These figures measure
Rust heap activity. They exclude the kernel socket buffers.

Each series compared one build with `fullgrace` on a single drive,
using the same control binary. Across 240 runs we verified
319,488 PUTs and 3,960 final files after reopening. We
counted 47,077,264 Rust allocation and reallocation calls.

- [`checkwiresockbase`](journal-alloc-writer-meter-httpframecheckwiresockbase.csv) and [its size counts](journal-alloc-writer-meter-httpframecheckwiresockbase-sizes.csv)
- [`checkwiresockwide`](journal-alloc-writer-meter-httpframecheckwiresockwide.csv) and [its size counts](journal-alloc-writer-meter-httpframecheckwiresockwide-sizes.csv)
- [`checkwiresockboth`](journal-alloc-writer-meter-httpframecheckwiresockboth.csv) and [its size counts](journal-alloc-writer-meter-httpframecheckwiresockboth-sizes.csv)

The cache held 12 entries and 768 KiB. The 32-block case used a
2 MiB reuse interval. All other cases used 64 KiB.
We counted calls and requested bytes between the client start
and finish signals. We used the [earlier counters](#memory-with-all-1000-drives-active)
and rechecked the byte bounds of all 8,160 size ranges.
Samples can miss short peaks in live memory.

The following tables show median paired changes. Parentheses
count pairs where the value fell. Each case used 128 KiB files
except Small, which used 4 KiB files. One used one writer.
Shared used 32 writers on one path. The remaining cases used
32 writers with one path each.

**Calls per PUT**

| Writers, chunk KiB | `checkwiresockbase` | `checkwiresockwide` | `checkwiresockboth` |
| --- | ---: | ---: | ---: |
| One, 16 | +2.07% (0/4) | −0.02% (3/4) | +0.27% (2/4) |
| One, 64 | +3.20% (0/4) | −0.01% (2/4) | +0.84% (1/4) |
| Separate, 16 | +2.79% (0/6) | +0.72% (2/6) | +0.58% (2/6) |
| Separate, 64 | +5.25% (0/6) | +1.44% (0/6) | +2.00% (0/6) |
| Shared, 16 | +3.17% (0/6) | +0.88% (0/6) | +0.81% (0/6) |
| Shared, 64 | +5.13% (0/6) | +1.00% (0/6) | +1.52% (0/6) |
| Small, 64 | −0.05% (2/4) | −0.15% (2/4) | −0.22% (2/4) |
| 32 blocks, 4 | +0.88% (0/4) | +0.05% (1/4) | +0.35% (2/4) |

**Requested bytes per PUT**

| Writers, chunk KiB | `checkwiresockbase` | `checkwiresockwide` | `checkwiresockboth` |
| --- | ---: | ---: | ---: |
| One, 16 | −33.85% (4/4) | −21.90% (4/4) | −43.89% (4/4) |
| One, 64 | −34.73% (4/4) | −21.98% (4/4) | −43.07% (4/4) |
| Separate, 16 | −31.57% (6/6) | −21.93% (6/6) | −40.00% (6/6) |
| Separate, 64 | −34.93% (6/6) | −24.19% (6/6) | −44.81% (6/6) |
| Shared, 16 | −31.74% (6/6) | −21.54% (6/6) | −40.93% (6/6) |
| Shared, 64 | −37.42% (6/6) | −25.28% (6/6) | −48.57% (6/6) |
| Small, 64 | +0.04% (1/4) | +0.07% (2/4) | +0.01% (2/4) |
| 32 blocks, 4 | −26.42% (4/4) | −16.54% (4/4) | −33.42% (4/4) |

**Sampled peak live bytes**

| Writers, chunk KiB | `checkwiresockbase` | `checkwiresockwide` | `checkwiresockboth` |
| --- | ---: | ---: | ---: |
| One, 16 | −15.29% (3/4) | −27.22% (3/4) | −38.83% (3/4) |
| One, 64 | −17.81% (3/4) | −9.15% (4/4) | −18.65% (4/4) |
| Separate, 16 | −56.59% (6/6) | −36.23% (6/6) | −46.00% (6/6) |
| Separate, 64 | −37.89% (6/6) | −39.96% (6/6) | −47.52% (6/6) |
| Shared, 16 | −49.31% (6/6) | −36.51% (6/6) | −52.22% (6/6) |
| Shared, 64 | −45.31% (6/6) | −34.74% (6/6) | −47.22% (6/6) |
| Small, 64 | +0.38% (2/4) | +1.78% (1/4) | +2.21% (1/4) |
| 32 blocks, 4 | −34.69% (4/4) | −30.58% (4/4) | −38.70% (3/4) |

**How the mix of allocation sizes changed**

Each row below compares that series' control and candidate.
We added up the totals across trials and divided by PUTs.
For the 128 KiB payloads, the first three rows for each build
combine 16 and 64 KiB storage chunks. The last row uses 4 KiB
chunks. The last four columns count calls requesting exactly
those sizes, from all call sites. Small counts can round to zero.

| Writers and file KiB | Candidate | PUTs per build | Calls/PUT | KiB/PUT | 32 KiB calls/PUT | 64 KiB | 128 KiB | 256 KiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| One, 128 | sockbase | 4,096 | 155.02 → 158.91 | 526.24 → 345.34 | 0.00 → 2.00 | 1.69 → 1.00 | 2.29 → 1.00 | 0.00 → 0.00 |
| 32 separate, 128 | sockbase | 24,576 | 135.26 → 140.21 | 654.57 → 438.70 | 0.03 → 1.99 | 1.61 → 1.55 | 2.49 → 1.00 | 0.29 → 0.00 |
| 32 shared, 128 | sockbase | 12,288 | 138.21 → 143.64 | 595.51 → 390.88 | 0.01 → 2.00 | 1.09 → 1.00 | 2.64 → 1.00 | 0.18 → 0.00 |
| 32 separate, 4 | sockbase | 8,192 | 88.76 → 88.76 | 35.42 → 35.47 | 0.00 → 0.00 | 0.00 → 0.00 | 0.00 → 0.00 | 0.00 → 0.00 |
| 32 separate, 128 in 32 blocks | sockbase | 4,096 | 340.94 → 343.91 | 701.63 → 514.69 | 0.12 → 1.99 | 0.65 → 0.07 | 2.24 → 1.04 | 0.09 → 0.01 |
| One, 128 | sockwide | 4,096 | 155.01 → 155.11 | 524.73 → 409.13 | 0.00 → 0.03 | 1.71 → 2.96 | 2.28 → 1.00 | 0.00 → 0.00 |
| 32 separate, 128 | sockwide | 24,576 | 135.52 → 137.22 | 653.41 → 502.80 | 0.03 → 0.03 | 1.60 → 3.49 | 2.51 → 1.00 | 0.29 → 0.00 |
| 32 shared, 128 | sockwide | 12,288 | 138.27 → 139.66 | 592.78 → 455.07 | 0.01 → 0.01 | 1.09 → 2.98 | 2.69 → 1.00 | 0.15 → 0.00 |
| 32 separate, 4 | sockwide | 8,192 | 89.33 → 89.15 | 35.48 → 35.50 | 0.00 → 0.00 | 0.00 → 0.00 | 0.00 → 0.00 | 0.00 → 0.00 |
| 32 separate, 128 in 32 blocks | sockwide | 4,096 | 341.11 → 340.94 | 698.78 → 582.72 | 0.13 → 0.17 | 0.73 → 1.94 | 2.20 → 1.05 | 0.07 → 0.01 |
| One, 128 | sockboth | 4,096 | 155.15 → 155.87 | 516.69 → 296.77 | 0.01 → 0.48 | 1.83 → 1.00 | 2.15 → 1.00 | 0.00 → 0.00 |
| 32 separate, 128 | sockboth | 24,576 | 135.70 → 137.44 | 654.39 → 377.45 | 0.03 → 0.14 | 1.59 → 1.52 | 2.49 → 1.00 | 0.30 → 0.00 |
| 32 shared, 128 | sockboth | 12,288 | 138.42 → 139.92 | 593.39 → 330.87 | 0.01 → 0.13 | 1.10 → 1.00 | 2.67 → 1.00 | 0.15 → 0.00 |
| 32 separate, 4 | sockboth | 8,192 | 88.90 → 89.02 | 35.53 → 35.55 | 0.00 → 0.00 | 0.00 → 0.00 | 0.00 → 0.00 | 0.00 → 0.00 |
| 32 separate, 128 in 32 blocks | sockboth | 4,096 | 340.11 → 341.08 | 701.60 → 466.08 | 0.12 → 0.52 | 0.66 → 0.07 | 2.25 → 1.05 | 0.08 → 0.01 |

On separate paths, `sockwide` reduced the average number of
128 KiB requests from 2.51 to 1.00 and raised the number at
64 KiB from 1.60 to 3.49. With one shared path, the largest
reduction in requested bytes came from `sockboth`, which
also releases headers earlier. Its peak fell in all six
pairs at each of the two chunk sizes. The benefit under
concurrent writes is larger than the change on [1,000 drives
with smaller payloads](#memory-with-all-1000-drives-active).

### Longer runs with 1,000 independent drives

The [32 release trials](journal-alloc-httpframelong-long.csv) cover
20,736,000 requests, 32,000 drive reopens and 192,000 cross-drive denials.
We used the same mix with 216 cycles per drive. Each build
occupied each position twice. The [client records](journal-alloc-httpframelong-clients.csv)
show at least 225 replies to each of the 1,000 clients in the first
12 seconds. The earliest finish was 17.07 seconds. The one-minute
[host load](journal-alloc-httpframelong-long-host.csv) ranged from 7.05 to 22.74.

The tables show medians and median paired changes from `fullgrace`.
Parentheses count rounds with higher throughput, lower p99 or
lower peak RSS.

| Build | Requests/s | First 12 s | With setup | p99 ms | PUT / GET / DELETE p99 ms | Peak RSS MiB | Min replies per client, first 12 s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `fullgrace` | 30,568 | 29,624 | 29,490 | 100.33 | 111.73 / 33.95 / 101.01 | 309.82 | 225 |
| `checkwiresockbase` | 31,258 | 29,380 | 29,958 | 93.15 | 103.03 / 33.03 / 95.75 | 285.25 | 302 |
| `checkwiresockwide` | 30,938 | 29,350 | 29,877 | 96.47 | 110.46 / 34.37 / 98.36 | 296.17 | 269 |
| `checkwiresockboth` | 30,715 | 30,002 | 29,645 | 99.34 | 109.83 / 34.87 / 98.40 | 287.34 | 303 |

| Candidate | Requests/s | First 12 s | With setup | p99 | PUT p99 | GET p99 | DELETE p99 | Peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `checkwiresockbase` | +0.85% (4/8) | −2.26% (3/8) | +1.12% (4/8) | −6.74% (5/8) | −6.19% (5/8) | +1.44% (4/8) | −3.39% (5/8) | −7.33% (7/8) |
| `checkwiresockwide` | −0.63% (3/8) | +0.08% (4/8) | −0.67% (3/8) | −1.65% (4/8) | −3.27% (4/8) | +2.29% (3/8) | +1.74% (3/8) | −4.49% (8/8) |
| `checkwiresockboth` | +0.59% (4/8) | +0.58% (4/8) | +0.74% (4/8) | +0.61% (3/8) | +1.50% (3/8) | +5.87% (2/8) | +0.38% (4/8) | −7.86% (8/8) |

### Throughput and progress on individual drives

We matched the server and client hashes in the
[short runs](#mixed-requests-with-the-receive-limits) and the
[long runs](#longer-runs-with-1000-independent-drives). The
64 trials covered 24,192,000 requests. Giving each round the same
weight gives the following median changes. Counts in parentheses
give the number of pairs that improved. The first two seconds
of a short test and the first twelve of a long one make up the
active intervals. No client finished during these intervals.

| Build | Pairs | Rate | Active rate | p99 | PUT p99 | GET p99 | DELETE p99 | Peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| sockbase | 16 | +1.76% (9) | +0.27% (8) | −2.06% (8) | −0.12% (8) | −1.25% (8) | −3.39% (9) | −7.03% (14) |
| sockwide | 16 | −0.34% (7) | +3.69% (11) | −2.51% (9) | −2.00% (8) | +0.70% (8) | −2.20% (8) | −3.10% (13) |
| sockboth | 16 | −0.27% (6) | −0.69% (7) | −0.09% (8) | −0.53% (8) | −1.60% (9) | −0.42% (9) | −6.53% (15) |

We kept [one row per trial](journal-alloc-wireclients.csv)
for the distribution of client progress. Each drive had one
client. The lowest reply count is the minimum over all eight
trials. The next two columns report the median across trials
of the tenth lowest count divided by the median count and
the last finish time relative to the median finish time.
The last three columns count drives that finished earlier
or had more or fewer replies during the active interval than
the same drive on `fullgrace` in that round. Each comparison
has 8,000 matched clients. Ties contribute to neither count.

| Cycles | Build | Lowest replies | p1 / median | Last finish above median | Finished earlier | More early replies | Fewer early replies |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 36 | sockbase | 30 | 90.7% | 1.8% | 5,226 | 4,643 | 2,774 |
| 36 | sockboth | 31 | 90.7% | 1.9% | 3,108 | 3,116 | 4,208 |
| 36 | sockwide | 28 | 90.2% | 2.6% | 5,319 | 6,075 | 1,597 |
| 36 | fullgrace | 31 | 91.2% | 1.5% | — | — | — |
| 216 | sockbase | 302 | 92.3% | 1.3% | 5,371 | 2,987 | 4,861 |
| 216 | sockboth | 303 | 92.0% | 1.3% | 4,874 | 3,890 | 3,922 |
| 216 | sockwide | 269 | 93.6% | 1.1% | 3,628 | 4,008 | 3,835 |
| 216 | fullgrace | 225 | 94.5% | 0.9% | — | — | — |

With `sockwide`, 5,319 drives finished sooner in the short
rounds, compared with 3,628 in the long rounds. Running order
mattered. When the build ran before its control, the median
paired rate fell 0.61%. When it ran after the control, the
rate rose 4.73%. The median paired reduction in peak RSS was
3.10% and 3.11% respectively. All eight sustained pairs had
lower peak RSS. The memory savings are more consistent than
the throughput differences.

### Repeating the writer cases that slowed down

We kept both read limits out of the server for this checkpoint.
In the first eight rounds, one limit delayed paced writes to a
shared file and the other slowed replacements on separate paths.
We ran twelve more rounds with the control and both limits,
rotating positions. All three kept the same header policy.

- [One path](journal-alloc-hot-reconfirmhot.csv) with 32 writers and
  four readers. We checked 294,912 PUTs, 1,386,264 GETs and 144
  files on reopen. The [host samples](journal-alloc-hot-reconfirmhot-host.csv)
  showed a one-minute load average between 5.88 and 9.06.
- [Separate paths](journal-alloc-hot-reconfirmpaths.csv) for all 32 writers
  with zero or four readers. We checked 589,824 PUTs, 335,337
  GETs and 4,608 files on reopen. The [host samples](journal-alloc-hot-reconfirmpaths-host.csv)
  showed a load average between 6.75 and 8.94.

The table combines the twelve repeats with the first eight
rounds on [one path](#shared-file-replacements-from-the-rust-client)
and [32 paths](#giving-each-writer-a-separate-path). We checked
that server, script and Rust client hashes matched between
sessions for each workload. Each PUT replaced 128 KiB. The
percentage in each cell is the median of 20 changes relative
to `fullgrace` in the same round. Parentheses count pairs with a
higher rate or a lower p99. Combined throughput adds PUT and
GET rates before computing the change.

| Paths | Chunks KiB | Readers | Offered PUTs/s | Limit (bytes) | PUT/s | PUT p99 | GET/s | GET p99 | Combined/s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 16 | 4 | Open | 32,767 | +0.95% (13) | +1.92% (8) | +0.18% (10) | −0.19% (10) | +0.99% (13) |
| 1 | 16 | 4 | Open | 65,535 | −0.31% (8) | +2.19% (6) | −0.35% (8) | +1.47% (8) | −0.50% (7) |
| 1 | 16 | 4 | 2000 | 32,767 | −0.01% (9) | +3.88% (8) | −0.67% (10) | +1.99% (6) | −0.49% (10) |
| 1 | 16 | 4 | 2000 | 65,535 | +0.01% (14) | −7.53% (12) | −0.75% (8) | +0.62% (9) | −0.64% (8) |
| 1 | 64 | 4 | Open | 32,767 | +1.48% (15) | −5.22% (14) | −1.07% (7) | +1.58% (6) | −0.79% (9) |
| 1 | 64 | 4 | Open | 65,535 | +0.98% (14) | −1.98% (12) | +0.39% (12) | +0.11% (9) | +0.03% (10) |
| 1 | 64 | 4 | 2000 | 32,767 | 0.00% (10) | −17.28% (13) | +1.08% (13) | −5.45% (10) | +0.51% (13) |
| 1 | 64 | 4 | 2000 | 65,535 | −0.40% (5) | +43.08% (9) | −3.17% (7) | +14.81% (6) | −2.74% (7) |
| 32 | 16 | 0 | Open | 32,767 | −0.22% (10) | +2.39% (9) | — | — | −0.22% (10) |
| 32 | 16 | 0 | Open | 65,535 | −1.93% (9) | +2.55% (7) | — | — | −1.93% (9) |
| 32 | 16 | 4 | Open | 32,767 | −0.25% (10) | +0.67% (10) | −0.13% (8) | −6.64% (13) | +2.48% (12) |
| 32 | 16 | 4 | Open | 65,535 | +1.04% (11) | +2.24% (9) | +1.15% (11) | +0.71% (10) | +2.12% (11) |
| 32 | 64 | 0 | Open | 32,767 | −1.57% (8) | +4.71% (7) | — | — | −1.57% (8) |
| 32 | 64 | 0 | Open | 65,535 | −0.27% (8) | −2.05% (12) | — | — | −0.27% (8) |
| 32 | 64 | 4 | Open | 32,767 | −9.91% (7) | +16.23% (7) | −5.02% (4) | +7.95% (9) | −6.94% (7) |
| 32 | 64 | 4 | Open | 65,535 | −1.35% (10) | −3.04% (11) | +0.22% (10) | +7.06% (10) | −3.61% (8) |

With 64 KiB chunks, four readers and a 2,000 PUT/s limit on
one path, the 65,535-byte window raised PUT p99 by 52.14% in
the first session and 29.45% in the second. With those same
chunks and readers but unrestricted writers on separate paths,
the 32,767-byte window cost 13.27% of PUT throughput in the
first session and 5.57% in the second. GET throughput also
fell in 16 of 20 pairs on separate paths.

The smaller window saved [37.42% of requested bytes and 45.31%
of sampled peak live bytes](#http-read-limits-and-allocations-with-32-writers)
in a separate measured case with one path, 64 KiB chunks and
no readers. Allocation calls rose 5.13%. We found a memory
saving in the 1,000-drive mix too, but neither limit alone
consistently sped up requests under contention.

## Where the workers wait with 1,000 drives

Three more runs used 216 cycles per client. The third also
sent 6,912 extra 128 KiB PUTs from 32 writers to drive zero.
All three completed their 648,000 mixed requests, reopened every
drive and verified 6,000 cross-drive denials. The third also
verified all 32 extra files on reopen.

We asked macOS `sample` for a six-second trace at a 2 ms
interval, starting three seconds after launching the client.
[Counts by thread group](journal-alloc-walltap.csv) cover every
leaf observation in the call trees. We reconciled them with
the per-thread totals and the sampler's list of top symbols.
These observations include time asleep or blocked in the
kernel. They cannot estimate CPU usage or the speedup from
removing work. We exclude these runs from comparisons of
throughput and latency.

| Build | Extra writers | Worker group | Observations | Waits | Sync | File checks | Writes | Lock waits |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| fullgrace | 0 | tokio-rt-worker | 6,610 | 55.8% | 0.0% | 0.0% | 0.0% | 10.3% |
| fullgrace | 0 | journal-pack | 2,644 | 50.0% | 23.7% | 5.9% | 5.9% | 3.9% |
| fullgrace | 0 | journal-meta | 2,644 | 0.1% | 35.2% | 22.7% | 9.6% | 4.5% |
| sockwide | 0 | tokio-rt-worker | 6,680 | 54.9% | 0.0% | 0.1% | 0.0% | 11.2% |
| sockwide | 0 | journal-pack | 2,672 | 49.1% | 23.2% | 6.5% | 7.3% | 3.1% |
| sockwide | 0 | journal-meta | 2,672 | 0.0% | 36.4% | 23.0% | 10.4% | 5.0% |
| fullgrace | 32 | tokio-rt-worker | 6,810 | 56.6% | 0.0% | 0.0% | 0.0% | 10.0% |
| fullgrace | 32 | journal-pack | 2,724 | 47.1% | 24.5% | 6.5% | 9.0% | 1.7% |
| fullgrace | 32 | journal-meta | 2,724 | 0.3% | 36.2% | 22.5% | 10.8% | 2.6% |

Waits include parked threads, condition waits and sleeps.
Lock waits count named mutex and read/write lock waits.
The four metadata workers rarely slept. On the control
without the extra writers, we saw 932 fsync samples, 254
writes and 599 file checks. Of the latter, 247 were in
lstat, 178 in fstatat, 131 in fstat and 42 in geteuid.
These checks catch accidental replacement, permission
changes and truncation. [Caching the open file's identity](README.md#effects-of-individual-changes)
had no consistent benefit in an earlier comparison.

The columns named `leaf_*` and `lock_*` break down selected file checks and
lock waits already included in the totals. For lock waits we
found the nearest named runtime, channel or application frame
on the sampled stack. Among 684 runtime worker lock waits on the
control, 373 were associated with Tokio timers and 164 with
Tokio notifications. On `sockwide` these counts were 408
and 180 out of 745. This suggests looking at how often an
upload joins the shutdown queue, especially when the body
frame is already available.

## Waiting for a request body during shutdown

The [worker samples](#where-the-workers-wait-with-1000-drives)
showed some of the HTTP server's lock waits in Tokio
notifications. The server enrolled every incoming body frame
in a shared shutdown queue, even if the frame was already
available. We compared four builds with **no socket read
limit** beyond Hyper's usual behavior.

- `fullgrace` keeps the existing shutdown and header handling.
- `waitframes` creates a notification future before polling the
  body and only joins the queue if that poll returns Pending.
  It checks for shutdown before each poll and before accepting
  a ready frame.
- `checkwireopen` keeps the original queue. It releases headers
  earlier for unconditional PUTs over 16 KiB or of unknown
  length. The server keeps the declared length and refusal
  policy. Conditional and Range requests keep their headers.
- `waitopen` combines the queue and header changes.

We tested a body that starts shutdown from inside its first
poll. With the control, a ready frame reached the caller
even though shutdown had begun. This reproduced the race at
the internal body reader. It does not show that an interrupted
upload replaced a file. The revised reader returned the shutdown
error for both a ready frame and a pending one. Creating the
notification future first covers a wakeup between the initial
check and waiting on the shared queue.

For the header test, the URI and a header shared a 64 KiB
buffer with the body. The control retained the buffer on the
first body poll at a declared size of 16,385 bytes. Both builds
that release headers early passed with lengths of 3, 16,385
and 131,072 bytes, one byte past the request buffer threshold
and no length. A premature end to a declared upload still
produced a 400 response.

The release HTTP suites passed 264 tests each on `waitframes`
and `checkwireopen`, and 265 on `waitopen`. We compared the
server source in each tested build byte for byte with the
source used for the measured executable. Clippy passed without
warnings.

The [eight loopback checks](journal-alloc-uploadwaitcheck.csv)
repeated the [pipeline and interruption tests](#rechecking-http1-uploads-in-release-builds)
with 64 KiB and 1 MiB buffering thresholds. We verified 184
fixed-length and 184 chunked uploads with a GET immediately
following each PUT. We also verified 112 Continue responses,
16 oversized request rejections, preservation of the previous
file after 128 interrupted uploads and all 368 files after
restart.

### Waits and early header release on 1,000 drives

The [32 release trials](journal-alloc-uploadwait-mixed.csv) and
[client checks](journal-alloc-uploadwait-clients.csv) covered 3,456,000 requests,
32,000 drive reopens and 192,000 cross-drive denials.
Each of 1,000 clients issued 36 cycles on its own drive with
eight rotating paths and the 70/20/10 mix of 4, 16 and 128 KiB
payloads. The slowest client completed at least 15 requests
in the first two seconds. The one-minute [host load](journal-alloc-uploadwait-mixed-host.csv)
ranged from 7.22 to 39.98. We also recorded
[pre-run counters](journal-alloc-uploadwait-mixed-pre.csv) for 31 trials.

Rows in the first table are medians. The second reports
median paired changes from `fullgrace`. Counts in parentheses
show faster rates, lower p99 or lower sampled peak RSS.

| Build | Requests/s | First 2 s | With setup | p99 ms | PUT / GET / DELETE p99 ms | Peak RSS MiB | Min replies per client, first 2 s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `fullgrace` | 27,605 | 27,022 | 22,113 | 101.30 | 109.45 / 36.04 / 99.63 | 301.68 | 33 |
| `waitframes` | 27,990 | 27,600 | 22,575 | 96.17 | 104.40 / 36.10 / 95.94 | 303.80 | 29 |
| `checkwireopen` | 27,144 | 27,260 | 21,858 | 97.94 | 107.35 / 34.89 / 98.52 | 291.45 | 27 |
| `waitopen` | 28,181 | 28,092 | 22,720 | 98.03 | 109.08 / 37.04 / 94.87 | 294.97 | 15 |

| Candidate | Requests/s | First 2 s | With setup | p99 | PUT p99 | GET p99 | DELETE p99 | Peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `waitframes` | +2.71% (7/8) | +1.62% (4/8) | +1.58% (6/8) | −0.28% (4/8) | +0.34% (4/8) | +7.46% (2/8) | −1.73% (5/8) | −0.35% (4/8) |
| `checkwireopen` | +0.71% (4/8) | +2.31% (4/8) | +0.08% (4/8) | −1.18% (5/8) | −4.00% (5/8) | −0.06% (4/8) | +0.12% (4/8) | −2.55% (6/8) |
| `waitopen` | +7.77% (6/8) | +6.50% (6/8) | +4.31% (5/8) | −6.11% (6/8) | −6.18% (5/8) | −3.20% (4/8) | −6.13% (6/8) | −1.45% (7/8) |

In these short trials, waiting only when a frame was pending
improved throughput in seven of eight rounds. The change in
GET p99 was less favorable. It rose 7.46% in the median pair,
and fell in just two pairs. Releasing headers as well improved
the overall rate by 7.77% relative to the control in the
median pair, with a range of −41.32% to +25.84%.

We retained the slowest run. In round eight `waitopen` completed
13,132 requests/s with a p99 of 434.88 ms, compared with 22,379/s
and 128.33 ms for `fullgrace`. The host's one-minute load average
rose from 15.88 to 39.98 between these samples. We recorded 4,570
pages swapped in during the last run and 40 during its control.
The counters cover the whole host, so we cannot attribute the
drop to any single cause.

### Waiting for frames with 32 writers

The Python client ran 120 trials with 32 writers and 128 KiB
PUTs. For each comparison we alternated the order of the
servers and used identical payloads within each pair. Each
trial wrote 4,096 files or replacements. Each pair used a
new drive for each build. In total we checked 491,520 PUTs,
114,029 GETs and 864 final files on reopen. The three
comparisons repeated the same control binary at different
times, so its medians can differ.

The data for
[waitframes](journal-alloc-writers-uploadwaitwaitframes.csv),
[checkwireopen](journal-alloc-writers-uploadwaitcheckwireopen.csv),
[waitopen](journal-alloc-writers-uploadwaitwaitopen.csv)
include both positions in each pair. We show medians for
each build and the median change within matched pairs.
For the reader cases, all clients used the same path.

| Candidate | Chunk KiB | Paths | Median PUT/s | Throughput change | Faster | PUT p99 ms | p99 change | Lower | GET/s change | GET p99 change |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `waitframes` | 16 | One | 3,227 → 3,345 | +4.53% | 2/4 | 26.02 → 22.35 | −11.73% | 2/4 | — | — |
| `waitframes` | 16 | One + 4 readers | 2,427 → 2,674 | +5.87% | 3/4 | 25.46 → 22.26 | −4.15% | 2/4 | +2.47% | −9.67% |
| `waitframes` | 64 | One | 3,981 → 4,017 | +2.98% | 2/4 | 16.59 → 13.06 | −30.40% | 3/4 | — | — |
| `waitframes` | 64 | One + 4 readers | 3,186 → 3,799 | +8.71% | 4/4 | 21.07 → 17.70 | −3.50% | 2/4 | +1.48% | −8.08% |
| `waitframes` | 64 | Separate | 5,152 → 4,922 | −4.40% | 1/4 | 19.12 → 19.41 | +1.59% | 2/4 | — | — |
| `checkwireopen` | 16 | One | 2,973 → 3,167 | +4.67% | 4/4 | 22.42 → 18.80 | −13.77% | 2/4 | — | — |
| `checkwireopen` | 16 | One + 4 readers | 2,449 → 2,477 | +3.04% | 3/4 | 27.26 → 26.52 | −4.54% | 2/4 | +0.14% | −6.24% |
| `checkwireopen` | 64 | One | 3,972 → 3,842 | −2.38% | 1/4 | 14.39 → 17.19 | −8.00% | 3/4 | — | — |
| `checkwireopen` | 64 | One + 4 readers | 3,679 → 3,513 | −6.49% | 1/4 | 16.24 → 22.51 | +35.85% | 0/4 | +0.26% | +11.30% |
| `checkwireopen` | 64 | Separate | 5,285 → 5,274 | +0.74% | 3/4 | 16.61 → 15.93 | −4.91% | 3/4 | — | — |
| `waitopen` | 16 | One | 5,208 → 4,755 | −5.60% | 1/4 | 11.21 → 13.30 | +21.00% | 0/4 | — | — |
| `waitopen` | 16 | One + 4 readers | 3,095 → 3,222 | +4.01% | 3/4 | 23.37 → 19.90 | −10.98% | 4/4 | +3.15% | −6.40% |
| `waitopen` | 64 | One | 3,607 → 3,763 | −1.40% | 1/4 | 18.47 → 19.93 | −2.24% | 2/4 | — | — |
| `waitopen` | 64 | One + 4 readers | 3,248 → 3,290 | −3.73% | 1/4 | 23.75 → 22.38 | −3.04% | 3/4 | −4.83% | −0.45% |
| `waitopen` | 64 | Separate | 5,249 → 5,143 | −1.79% | 1/4 | 15.76 → 18.53 | +7.02% | 2/4 | — | — |

For 64 KiB chunks on one path, `waitframes` reduced the
median paired PUT p99 by 30.40% without readers and 3.50%
with four readers. The throughput gain with four readers
held in all four pairs. On separate files with no readers,
the rate fell in three of four pairs. Adding early header
release to the change produced a different result on the
shared file. With 16 KiB chunks and no readers, `waitopen`
raised PUT p99 in all four pairs.

#### Rust client on one shared file

The [192 release trials](journal-alloc-hot-uploadwaithot.csv) used the
same Rust client, 32 writers and 128 KiB per PUT. In eight rounds
per case, we checked 393,216 PUTs, 596,791 GETs and
192 files on reopen. The [host samples](journal-alloc-hot-uploadwaithot-host.csv)
showed a one-minute load average ranging from 16.84 to 36.49.
Rows show medians. Open means that writers sent a new
request as soon as the previous one completed. Combined
throughput is the median of the within-run sums.

| Chunks | Readers | Offered PUTs/s | Build | PUT/s | PUT p99 ms | GET/s | GET p99 ms | Combined/s |
| ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 16 KiB | 0 | Open | fullgrace | 3,393 | 16.86 | — | — | 3,393 |
| 16 KiB | 0 | Open | waitframes | 3,382 | 19.30 | — | — | 3,382 |
| 16 KiB | 0 | Open | checkwireopen | 3,372 | 16.84 | — | — | 3,372 |
| 16 KiB | 0 | Open | waitopen | 3,258 | 16.63 | — | — | 3,258 |
| 16 KiB | 4 | Open | fullgrace | 2,376 | 29.58 | 3,133 | 4.42 | 5,508 |
| 16 KiB | 4 | Open | waitframes | 2,519 | 21.22 | 3,319 | 3.71 | 5,849 |
| 16 KiB | 4 | Open | checkwireopen | 2,333 | 27.06 | 3,007 | 4.63 | 5,340 |
| 16 KiB | 4 | Open | waitopen | 2,447 | 25.25 | 3,209 | 4.44 | 5,657 |
| 16 KiB | 4 | 2,000 | fullgrace | 1,968 | 21.17 | 3,118 | 4.58 | 5,086 |
| 16 KiB | 4 | 2,000 | waitframes | 1,971 | 27.75 | 3,181 | 4.80 | 5,106 |
| 16 KiB | 4 | 2,000 | checkwireopen | 1,980 | 20.44 | 3,361 | 4.39 | 5,349 |
| 16 KiB | 4 | 2,000 | waitopen | 1,986 | 23.40 | 3,388 | 4.15 | 5,382 |
| 64 KiB | 0 | Open | fullgrace | 3,937 | 15.85 | — | — | 3,937 |
| 64 KiB | 0 | Open | waitframes | 4,140 | 13.43 | — | — | 4,140 |
| 64 KiB | 0 | Open | checkwireopen | 3,962 | 16.36 | — | — | 3,962 |
| 64 KiB | 0 | Open | waitopen | 3,864 | 15.31 | — | — | 3,864 |
| 64 KiB | 4 | Open | fullgrace | 2,550 | 29.39 | 6,157 | 3.52 | 8,799 |
| 64 KiB | 4 | Open | waitframes | 2,811 | 28.82 | 6,254 | 3.40 | 9,064 |
| 64 KiB | 4 | Open | checkwireopen | 3,228 | 23.36 | 6,524 | 2.83 | 9,810 |
| 64 KiB | 4 | Open | waitopen | 2,948 | 30.83 | 6,541 | 3.25 | 9,380 |
| 64 KiB | 4 | 2,000 | fullgrace | 1,820 | 55.82 | 6,442 | 3.80 | 8,252 |
| 64 KiB | 4 | 2,000 | waitframes | 1,805 | 57.45 | 6,483 | 3.55 | 8,193 |
| 64 KiB | 4 | 2,000 | checkwireopen | 1,869 | 51.69 | 6,819 | 3.28 | 8,561 |
| 64 KiB | 4 | 2,000 | waitopen | 1,954 | 40.03 | 6,721 | 2.86 | 8,654 |

Matched changes are medians of per-round percentages. Counts in
parentheses show higher rates or lower p99 than the control.

| Chunk KiB | Readers | PUT limit/s | Candidate | PUT/s | PUT p99 | GET/s | GET p99 |
| ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| 16 | 0 | Open | waitframes | −0.47% (4/8) | +10.14% (4/8) | — | — |
| 16 | 0 | Open | checkwireopen | −7.31% (3/8) | +17.86% (3/8) | — | — |
| 16 | 0 | Open | waitopen | −0.11% (4/8) | −0.95% (4/8) | — | — |
| 16 | 4 | Open | waitframes | +1.68% (4/8) | +1.96% (4/8) | +0.81% (4/8) | −13.86% (5/8) |
| 16 | 4 | Open | checkwireopen | −5.29% (2/8) | +12.31% (3/8) | −3.85% (3/8) | +14.79% (2/8) |
| 16 | 4 | Open | waitopen | +3.17% (5/8) | −11.66% (5/8) | +0.82% (4/8) | −2.93% (4/8) |
| 16 | 4 | 2000 | waitframes | +1.19% (5/8) | −1.90% (4/8) | +3.88% (5/8) | −19.72% (6/8) |
| 16 | 4 | 2000 | checkwireopen | +1.22% (7/8) | −16.18% (6/8) | +5.95% (4/8) | −10.97% (6/8) |
| 16 | 4 | 2000 | waitopen | +1.32% (7/8) | +7.54% (4/8) | +10.65% (5/8) | −17.35% (6/8) |
| 64 | 0 | Open | waitframes | +2.10% (5/8) | −10.79% (5/8) | — | — |
| 64 | 0 | Open | checkwireopen | −0.73% (3/8) | −8.57% (5/8) | — | — |
| 64 | 0 | Open | waitopen | −7.52% (2/8) | +5.19% (3/8) | — | — |
| 64 | 4 | Open | waitframes | +10.31% (5/8) | −20.94% (4/8) | +5.60% (6/8) | −16.36% (5/8) |
| 64 | 4 | Open | checkwireopen | +37.01% (5/8) | −37.57% (5/8) | +8.09% (6/8) | −12.90% (5/8) |
| 64 | 4 | Open | waitopen | +14.65% (6/8) | −21.43% (5/8) | +8.35% (6/8) | −6.45% (5/8) |
| 64 | 4 | 2000 | waitframes | −0.68% (3/8) | −19.40% (4/8) | +2.84% (5/8) | −3.40% (6/8) |
| 64 | 4 | 2000 | checkwireopen | +1.11% (5/8) | +28.67% (4/8) | +7.80% (6/8) | −17.75% (6/8) |
| 64 | 4 | 2000 | waitopen | +5.23% (5/8) | −42.82% (5/8) | +3.05% (6/8) | −26.12% (6/8) |

On the shared file, the least active reader completed
643 GETs. With 64 KiB chunks and four readers without pacing,
`waitframes` improved PUT throughput in five pairs and GET
throughput in six. PUT p99 fell 20.94% in the median pair
but improved in only four of eight pairs. With no readers,
`waitopen` lost 7.52% of PUT throughput at 64 KiB. Its
throughput rose with four readers at the same chunk size.

#### Rust client on separate files

The [128 release trials](journal-alloc-hot-uploadwaitpaths.csv) used the
same Rust client, 32 writers on separate paths and 128 KiB per PUT. In eight rounds
per case, we checked 524,288 PUTs, 211,368 GETs and
4,096 files on reopen. The [host samples](journal-alloc-hot-uploadwaitpaths-host.csv)
showed a one-minute load average ranging from 15.05 to 35.88.
Rows show medians. Open means that writers sent a new
request as soon as the previous one completed. Combined
throughput is the median of the within-run sums.

| Chunks | Readers | Offered PUTs/s | Build | PUT/s | PUT p99 ms | GET/s | GET p99 ms | Combined/s |
| ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 16 KiB | 0 | Open | fullgrace | 5,367 | 16.25 | — | — | 5,367 |
| 16 KiB | 0 | Open | waitframes | 5,308 | 16.27 | — | — | 5,308 |
| 16 KiB | 0 | Open | checkwireopen | 5,109 | 16.98 | — | — | 5,109 |
| 16 KiB | 0 | Open | waitopen | 5,233 | 15.51 | — | — | 5,233 |
| 16 KiB | 4 | Open | fullgrace | 3,810 | 31.31 | 2,027 | 7.09 | 5,881 |
| 16 KiB | 4 | Open | waitframes | 3,811 | 34.04 | 2,114 | 6.25 | 5,869 |
| 16 KiB | 4 | Open | checkwireopen | 3,798 | 34.23 | 2,047 | 6.14 | 5,848 |
| 16 KiB | 4 | Open | waitopen | 3,864 | 29.63 | 2,051 | 6.13 | 5,896 |
| 64 KiB | 0 | Open | fullgrace | 6,589 | 14.54 | — | — | 6,589 |
| 64 KiB | 0 | Open | waitframes | 6,605 | 14.02 | — | — | 6,605 |
| 64 KiB | 0 | Open | checkwireopen | 7,032 | 13.05 | — | — | 7,032 |
| 64 KiB | 0 | Open | waitopen | 6,972 | 12.70 | — | — | 6,972 |
| 64 KiB | 4 | Open | fullgrace | 3,728 | 36.01 | 4,299 | 5.66 | 8,043 |
| 64 KiB | 4 | Open | waitframes | 4,675 | 23.12 | 4,456 | 3.92 | 9,663 |
| 64 KiB | 4 | Open | checkwireopen | 4,942 | 25.10 | 4,477 | 4.27 | 9,493 |
| 64 KiB | 4 | Open | waitopen | 3,962 | 32.92 | 4,131 | 5.34 | 8,215 |

Matched changes are medians of per-round percentages. Counts in
parentheses show higher rates or lower p99 than the control.

| Chunk KiB | Readers | PUT limit/s | Candidate | PUT/s | PUT p99 | GET/s | GET p99 |
| ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| 16 | 0 | Open | waitframes | −0.24% (4/8) | +9.47% (3/8) | — | — |
| 16 | 0 | Open | checkwireopen | −4.77% (2/8) | +0.90% (4/8) | — | — |
| 16 | 0 | Open | waitopen | +0.91% (4/8) | −3.76% (4/8) | — | — |
| 16 | 4 | Open | waitframes | +2.85% (6/8) | +5.37% (4/8) | +7.54% (5/8) | −11.61% (6/8) |
| 16 | 4 | Open | checkwireopen | −0.80% (3/8) | +4.00% (2/8) | +5.90% (5/8) | −12.80% (5/8) |
| 16 | 4 | Open | waitopen | +0.87% (5/8) | −2.43% (5/8) | +5.27% (6/8) | −17.25% (7/8) |
| 64 | 0 | Open | waitframes | +0.72% (4/8) | +4.04% (3/8) | — | — |
| 64 | 0 | Open | checkwireopen | +1.23% (5/8) | −10.78% (5/8) | — | — |
| 64 | 0 | Open | waitopen | +1.65% (4/8) | −4.05% (5/8) | — | — |
| 64 | 4 | Open | waitframes | +15.68% (5/8) | −21.13% (5/8) | +12.31% (6/8) | −26.58% (6/8) |
| 64 | 4 | Open | checkwireopen | +16.32% (7/8) | −22.79% (7/8) | +7.73% (7/8) | −23.70% (5/8) |
| 64 | 4 | Open | waitopen | +4.14% (5/8) | −4.79% (6/8) | −1.66% (3/8) | −13.38% (5/8) |

Here, the least active reader completed 481 GETs. With 64 KiB
chunks and four readers, waiting only on pending frames
raised PUT throughput by 15.68% and GET throughput by 12.31%
in the median pair. PUT p99 fell in five pairs and GET p99
fell in six. With 16 KiB chunks and four readers, GET p99
still fell in six pairs but PUT p99 rose 5.37% in the median
pair. No build improved every workload.

### Rechecking the shutdown queue under sustained load

The [32 release trials](journal-alloc-uploadwaitlong-long.csv) cover
20,736,000 requests, 32,000 drive reopens and 192,000 cross-drive denials.
We used the same mix with 216 cycles per drive. Each build
occupied each position twice. The [client records](journal-alloc-uploadwaitlong-clients.csv)
show at least 181 replies to each of the 1,000 clients in the first
12 seconds. The earliest finish was 21.90 seconds. The one-minute
[host load](journal-alloc-uploadwaitlong-long-host.csv) ranged from 15.54 to 42.78.

The tables show medians and median paired changes from `fullgrace`.
Parentheses count rounds with higher throughput, lower p99 or
lower peak RSS.

| Build | Requests/s | First 12 s | With setup | p99 ms | PUT / GET / DELETE p99 ms | Peak RSS MiB | Min replies per client, first 12 s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `fullgrace` | 23,641 | 23,876 | 22,721 | 139.77 | 154.01 / 59.62 / 141.64 | 292.16 | 181 |
| `waitframes` | 22,957 | 23,347 | 22,094 | 158.11 | 181.12 / 56.79 / 156.94 | 292.34 | 196 |
| `checkwireopen` | 23,093 | 23,498 | 22,210 | 147.41 | 183.45 / 58.00 / 154.50 | 290.16 | 194 |
| `waitopen` | 23,349 | 23,019 | 22,465 | 137.58 | 160.87 / 58.11 / 141.49 | 287.34 | 188 |

| Candidate | Requests/s | First 12 s | With setup | p99 | PUT p99 | GET p99 | DELETE p99 | Peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `waitframes` | −1.17% (3/8) | +1.35% (5/8) | −1.14% (3/8) | +1.60% (2/8) | +1.51% (2/8) | −0.76% (4/8) | +3.43% (2/8) | +0.60% (4/8) |
| `checkwireopen` | −0.86% (3/8) | −1.66% (3/8) | −0.37% (3/8) | +1.47% (2/8) | +5.99% (4/8) | −0.15% (4/8) | +2.76% (2/8) | −0.39% (6/8) |
| `waitopen` | −0.60% (4/8) | +1.44% (6/8) | −0.63% (4/8) | −0.91% (4/8) | +5.04% (4/8) | +2.27% (3/8) | −2.23% (5/8) | −2.11% (6/8) |

Over these longer runs no candidate increased the median
paired rate. `waitframes` lost 1.17% and `waitopen` lost
0.60%. The control's p99 was lower than `waitframes` in
six pairs. The combined change reduced peak RSS in six pairs
but raised GET p99 in five. The slowest quarter of the 32
runs had a median host load of 31.17. The fastest quarter
had a median of 24.27.

We checked that all four server builds and the client had
the same digests in both sessions. In the following table
each of the eight short and eight long pairs has equal weight.
Parentheses count pairs that improved. The active intervals
lasted two and twelve seconds respectively.

| Build | Pairs | Rate | Active rate | p99 | PUT p99 | GET p99 | DELETE p99 | Peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| waitframes | 16 | +1.57% (10) | +1.35% (9) | +1.28% (6) | +1.49% (6) | +3.17% (6) | +1.64% (7) | +0.08% (8) |
| checkwireopen | 16 | −0.86% (7) | −1.61% (7) | +0.25% (7) | −0.17% (9) | −0.06% (8) | +2.74% (6) | −1.52% (12) |
| waitopen | 16 | +1.61% (10) | +2.20% (12) | −3.92% (10) | −3.38% (9) | +1.24% (7) | −2.82% (11) | −1.80% (13) |

The [client counts and finish times](journal-alloc-readyclients.csv)
follow the [same definitions](#throughput-and-progress-on-individual-drives)
as the read limit tests. Each row compares 8,000 clients with
the corresponding drives on the control. The last three
columns omit ties.

| Cycles | Build | Lowest replies | p1 / median | Last finish above median | Finished earlier | More early replies | Fewer early replies |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 36 | checkwireopen | 27 | 89.0% | 2.1% | 4,407 | 4,202 | 3,265 |
| 36 | fullgrace | 33 | 88.5% | 1.9% | — | — | — |
| 36 | waitframes | 29 | 87.4% | 2.2% | 6,109 | 4,012 | 3,192 |
| 36 | waitopen | 15 | 88.4% | 2.1% | 5,774 | 4,996 | 2,692 |
| 216 | checkwireopen | 194 | 91.7% | 1.3% | 3,089 | 3,614 | 4,238 |
| 216 | fullgrace | 181 | 91.5% | 1.3% | — | — | — |
| 216 | waitframes | 196 | 91.8% | 1.2% | 3,149 | 4,579 | 3,234 |
| 216 | waitopen | 188 | 92.2% | 1.3% | 3,804 | 4,477 | 3,342 |

In the shorter runs 6,109 of the clients finished earlier with
`waitframes` but only 3,149 did in the longer runs. With
`waitopen` the respective counts were 5,774 and 3,804. Across
both sessions the combined change lowered median paired p99
by 3.92% and sampled peak RSS by 1.80%. The loss of throughput
on longer runs limits what we can infer from the short tests.

### Effect on worker waits

We repeated the [stack sampling](#where-the-workers-wait-with-1000-drives)
on four pairs with 1,000 clients and 216 cycles each. The
control ran first in pairs one and four. These eight extra
runs verified 5,184,000 operations, 8,000 reopens and 48,000
cross-drive denials. We excluded their timings from the tests
above. The [stack samples](journal-alloc-framequeue.csv) give
totals for each group. Percentages below are medians over
the four runs of each build. Timer and Notify are included
in Lock wait.

| Build | Workers | Observations | Lock wait | Timer | Notify | Sync | File checks | Write | Other waits |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| fullgrace | tokio-rt-worker | 26,740 | 14.07% | 7.47% | 2.69% | 0.00% | 0.01% | 0.00% | 45.52% |
| fullgrace | journal-meta | 10,696 | 8.28% | 0.00% | 0.00% | 34.13% | 20.72% | 11.87% | 0.29% |
| fullgrace | journal-pack | 10,696 | 5.01% | 0.00% | 0.00% | 21.55% | 6.37% | 6.96% | 49.84% |
| fullgrace | journal-read | 10,696 | 0.41% | 0.00% | 0.00% | 0.00% | 0.00% | 0.00% | 95.00% |
| waitframes | tokio-rt-worker | 26,900 | 13.77% | 8.45% | 1.81% | 0.00% | 0.04% | 0.00% | 45.24% |
| waitframes | journal-meta | 10,760 | 9.63% | 0.00% | 0.00% | 33.35% | 20.08% | 12.70% | 0.04% |
| waitframes | journal-pack | 10,760 | 5.33% | 0.00% | 0.00% | 21.93% | 6.64% | 8.37% | 46.23% |
| waitframes | journal-read | 10,760 | 0.41% | 0.00% | 0.00% | 0.00% | 0.00% | 0.00% | 94.52% |

On runtime workers, notification waits accounted for 801
of 26,740 observations on the control and 499 of 26,900 with
`waitframes`. The share fell in every pair, by a median of
0.71 percentage points. The overall lock wait share fell in
only two pairs. Timer waits were more common in the aggregate.
Metadata workers still spent about a third of their sampled
time syncing files and a fifth checking files. These are
wall-clock observations, including time blocked or asleep.
They do not measure CPU cost.

### Releasing request headers and allocation size

Releasing large PUT headers early accounted for most of the
allocation savings. With both changes, the server requested
15.68% fewer bytes per HTTP operation in the median pair.
The allocation count fell just 0.20%. Peak live Rust allocations
fell 2.33% and peak resident memory fell 3.38%. The queue change
alone had little effect on allocation counts or bytes.

The [16 instrumented runs](journal-alloc-uploadwaitcounts-mixed.csv) cover 1,728,000 requests,
16,000 reopens and 96,000 cross-drive denials. Each
run used 36 cycles with the same 1,000 independent clients
and eight rotating paths per drive. The [server counters](journal-alloc-uploadwaitcounts-mixed-counts.csv),
[size classes](journal-alloc-uploadwaitcounts-mixed-sizes.csv) and [live samples](journal-alloc-uploadwaitcounts-mixed-live.csv)
count 118,107,114 allocation and reallocation calls.
These are medians by build. Timings include instrumentation.

| Variant | Calls/request | B/request | Peak live MiB | Peak RSS MiB | Requests/s | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `nativefullgrace` | 68.43 | 48,002 | 246.75 | 296.64 | 29,227 | 95.77 |
| `nativewaitframes` | 68.42 | 48,022 | 248.98 | 298.31 | 27,146 | 105.72 |
| `nativecheckwireopen` | 68.28 | 40,119 | 238.10 | 282.88 | 25,378 | 114.53 |
| `nativewaitopen` | 68.28 | 40,462 | 241.50 | 286.78 | 25,574 | 111.22 |

Median changes within rounds follow, with the count of rounds
where the value fell in parentheses.

| Build vs nativefullgrace | Calls | Requested B | Peak live | Peak RSS |
| --- | ---: | ---: | ---: | ---: |
| `nativewaitframes` | -0.04% (3/4) | +0.02% (2/4) | -0.55% (2/4) | +0.85% (2/4) |
| `nativecheckwireopen` | -0.24% (4/4) | -16.39% (4/4) | -2.77% (4/4) | -5.04% (4/4) |
| `nativewaitopen` | -0.20% (4/4) | -15.68% (4/4) | -2.33% (3/4) | -3.38% (4/4) |

To see which sizes matter, we summed the bytes requested for
each allocation size over 432,000 operations per build and
divided by the operation count. These are means. We checked
each size range against the counts, requested bytes, releases
and change in live bytes. Rows with a single size refer to
allocations of exactly that size.

| Allocation size | `fullgrace` | `waitframes` | `checkwireopen` | `waitopen` |
| --- | ---: | ---: | ---: | ---: |
| <8 KiB | 11,852 | 11,852 | 11,850 | 11,849 |
| 8 KiB | 5,758 | 5,758 | 5,758 | 5,758 |
| 16 KiB | 1,978 | 1,979 | 1,963 | 1,963 |
| 32 KiB | 1,412 | 1,412 | 1,412 | 1,412 |
| 64 KiB | 10,617 | 10,603 | 8,577 | 8,577 |
| 128 KiB | 13,040 | 13,032 | 8,958 | 9,020 |
| 256 KiB | 159 | 233 | 286 | 444 |
| Other 8–256 KiB | 3,180 | 3,168 | 1,196 | 1,197 |
| Larger | 0 | 0 | 157 | 245 |
| All | 47,997 | 48,037 | 40,157 | 40,465 |

With both changes, allocations of exactly 64 and 128 KiB
accounted for 6,061 fewer bytes per operation. There were
also 269 allocations larger than 256 KiB, compared with
zero on the control. All 269 were smaller than 512 KiB.
The net change in live bytes for this range was zero over
the timed intervals. This still leaves open how much memory
is needed while a client is sending a large body.

### Header lifetime with 32 writers

For 128 KiB PUTs with 64 KiB chunks, `waitopen` cut peak
live allocations by 30.01% on one path and 30.71% on
separate paths. Every pair improved in both cases. With
4 KiB files, sampled peak live bytes increased by 1.05%
over four pairs. The small PUTs already released their
headers on the control.

Each series compared one build with `fullgrace` on a single drive,
using the same control binary. Across 240 runs we verified
319,488 PUTs and 3,960 final files after reopening. We
counted 47,123,145 Rust allocation and reallocation calls.

- [`waitframes`](journal-alloc-writer-meter-uploadwaitwaitframes.csv) and [its size counts](journal-alloc-writer-meter-uploadwaitwaitframes-sizes.csv)
- [`checkwireopen`](journal-alloc-writer-meter-uploadwaitcheckwireopen.csv) and [its size counts](journal-alloc-writer-meter-uploadwaitcheckwireopen-sizes.csv)
- [`waitopen`](journal-alloc-writer-meter-uploadwaitwaitopen.csv) and [its size counts](journal-alloc-writer-meter-uploadwaitwaitopen-sizes.csv)

The cache held 12 entries and 768 KiB. The 32-block case used a
2 MiB reuse interval. All other cases used 64 KiB.

The next three tables show median paired changes. Parentheses
count pairs where the value fell. Each case used 128 KiB files
except Small, which used 4 KiB files. One used one writer.
Shared used 32 writers on one path. The remaining cases used
32 writers with one path each.

**Calls per PUT**

| Writers, chunk KiB | `waitframes` | `checkwireopen` | `waitopen` |
| --- | ---: | ---: | ---: |
| One, 16 | +0.06% (2/4) | −0.78% (4/4) | −0.87% (4/4) |
| One, 64 | −0.31% (3/4) | −1.46% (4/4) | −1.02% (4/4) |
| Separate, 16 | +0.17% (2/6) | +0.82% (2/6) | −0.59% (3/6) |
| Separate, 64 | +0.13% (0/6) | −1.22% (5/6) | −1.00% (5/6) |
| Shared, 16 | +0.22% (2/6) | −0.39% (4/6) | −0.94% (5/6) |
| Shared, 64 | +0.25% (3/6) | −1.20% (5/6) | −0.72% (5/6) |
| Small, 64 | +0.28% (1/4) | +0.58% (1/4) | −1.04% (4/4) |
| 32 blocks, 4 | +1.97% (1/4) | −0.51% (3/4) | −1.55% (3/4) |

**Requested bytes per PUT**

| Writers, chunk KiB | `waitframes` | `checkwireopen` | `waitopen` |
| --- | ---: | ---: | ---: |
| One, 16 | −0.96% (3/4) | −9.64% (4/4) | −9.21% (4/4) |
| One, 64 | +0.33% (1/4) | −12.45% (4/4) | −13.99% (4/4) |
| Separate, 16 | +0.29% (2/6) | −4.23% (6/6) | −5.39% (6/6) |
| Separate, 64 | +0.35% (3/6) | −5.89% (6/6) | −3.38% (6/6) |
| Shared, 16 | −0.31% (4/6) | −9.22% (6/6) | −7.31% (6/6) |
| Shared, 64 | +1.28% (2/6) | −11.06% (6/6) | −8.98% (6/6) |
| Small, 64 | +0.70% (0/4) | +0.02% (2/4) | −1.07% (4/4) |
| 32 blocks, 4 | +1.73% (1/4) | −3.33% (3/4) | −3.21% (4/4) |

**Sampled peak live bytes**

| Writers, chunk KiB | `waitframes` | `checkwireopen` | `waitopen` |
| --- | ---: | ---: | ---: |
| One, 16 | −5.42% (3/4) | −17.65% (3/4) | −21.72% (3/4) |
| One, 64 | +2.23% (1/4) | −12.22% (4/4) | −11.27% (4/4) |
| Separate, 16 | +9.98% (2/6) | −30.70% (6/6) | −35.65% (6/6) |
| Separate, 64 | −3.19% (3/6) | −30.43% (6/6) | −30.71% (6/6) |
| Shared, 16 | +0.37% (3/6) | −34.03% (6/6) | −36.16% (6/6) |
| Shared, 64 | −1.95% (4/6) | −31.31% (6/6) | −30.01% (6/6) |
| Small, 64 | −2.67% (2/4) | −5.83% (3/4) | +1.05% (0/4) |
| 32 blocks, 4 | +0.92% (2/4) | −39.05% (4/4) | −26.37% (4/4) |

The last table pools all PUTs in each series, including both
16 and 64 KiB chunks for the 128 KiB cases with two chunk
sizes. Each cell compares the control with the indicated
build. The last four columns count calls per PUT at each
exact allocation size.

| Writers and file KiB | Candidate | PUTs per build | Calls/PUT | KiB/PUT | 32 KiB calls per PUT | 64 KiB | 128 KiB | 256 KiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| One, 128 | waitframes | 4,096 | 153.28 → 153.22 | 554.76 → 553.07 | 0.00 → 0.00 | 1.14 → 1.16 | 2.35 → 2.28 | 0.32 → 0.34 |
| 32 separate, 128 | waitframes | 24,576 | 139.20 → 139.66 | 701.03 → 699.08 | 0.02 → 0.02 | 1.50 → 1.49 | 1.68 → 1.66 | 0.92 → 0.92 |
| 32 shared, 128 | waitframes | 12,288 | 135.52 → 135.76 | 626.60 → 627.33 | 0.00 → 0.00 | 1.03 → 1.03 | 1.92 → 1.92 | 0.70 → 0.70 |
| 32 separate, 4 | waitframes | 8,192 | 88.83 → 89.18 | 35.06 → 35.56 | 0.00 → 0.00 | 0.00 → 0.00 | 0.00 → 0.00 | 0.00 → 0.00 |
| 32 separate, 128 in 32 blocks | waitframes | 4,096 | 345.30 → 350.46 | 766.54 → 775.13 | 0.11 → 0.11 | 0.09 → 0.08 | 2.10 → 1.78 | 0.65 → 0.85 |
| One, 128 | checkwireopen | 4,096 | 153.09 → 151.46 | 555.15 → 487.13 | 0.00 → 0.00 | 1.10 → 1.00 | 2.34 → 1.81 | 0.35 → 0.30 |
| 32 separate, 128 | checkwireopen | 24,576 | 139.25 → 138.95 | 691.59 → 653.02 | 0.02 → 0.02 | 1.50 → 1.49 | 1.74 → 1.39 | 0.85 → 0.81 |
| 32 shared, 128 | checkwireopen | 12,288 | 135.96 → 135.07 | 621.07 → 564.57 | 0.00 → 0.00 | 1.03 → 1.01 | 2.06 → 1.58 | 0.60 → 0.51 |
| 32 separate, 4 | checkwireopen | 8,192 | 87.00 → 87.43 | 33.47 → 33.68 | 0.00 → 0.00 | 0.00 → 0.00 | 0.00 → 0.00 | 0.00 → 0.00 |
| 32 separate, 128 in 32 blocks | checkwireopen | 4,096 | 351.54 → 348.03 | 756.64 → 730.54 | 0.10 → 0.10 | 0.16 → 0.07 | 1.97 → 1.57 | 0.64 → 0.69 |
| One, 128 | waitopen | 4,096 | 152.67 → 151.32 | 559.17 → 495.99 | 0.00 → 0.00 | 1.06 → 1.01 | 2.25 → 1.73 | 0.43 → 0.37 |
| 32 separate, 128 | waitopen | 24,576 | 138.82 → 137.59 | 702.28 → 670.85 | 0.02 → 0.02 | 1.49 → 1.48 | 1.62 → 1.34 | 0.96 → 0.91 |
| 32 shared, 128 | waitopen | 12,288 | 135.42 → 134.29 | 634.71 → 586.12 | 0.00 → 0.00 | 1.02 → 1.00 | 1.79 → 1.43 | 0.80 → 0.68 |
| 32 separate, 4 | waitopen | 8,192 | 86.48 → 85.42 | 32.93 → 32.28 | 0.00 → 0.00 | 0.00 → 0.00 | 0.00 → 0.00 | 0.00 → 0.00 |
| 32 separate, 128 in 32 blocks | waitopen | 4,096 | 356.94 → 351.76 | 792.38 → 765.98 | 0.10 → 0.11 | 0.07 → 0.07 | 1.57 → 1.34 | 1.02 → 0.94 |

### Live memory with 1,000 incomplete requests

To isolate the cost of retaining headers, we compared
`waitframes` → `waitopen`. In all 24 pairs, live Rust
allocations fell while waiting for the first byte. The
median saving was 8.45 MiB for 1,000 connections. At one
chunk, the saving depended on the body size and whether
the server had written the first block.

Each PUT was 113 bytes longer than one chunk. We allowed
the whole body in memory for [buffered uploads](journal-alloc-prefix-readybytesbuffer.csv)
and only one chunk for [streamed uploads](journal-alloc-prefix-readybytesstream.csv).
All requests stayed open while the client sent the first
chunk. On the streaming path we waited for every block file
to grow. On the buffered path we checked that none grew.

A first attempt stopped after ten runs. A client sending
256 KiB to each of 1,000 sockets ran out of local socket
buffer space during the eleventh. We excluded that entire
attempt, requested a 16 KiB client send buffer, drained
sends in groups of eight and restarted both series.
The send pattern can change the server's receive buffers.
These observations apply to this pattern only.

The table shows medians in MiB. The paired change is the
median difference in live bytes with the number of smaller
samples in parentheses. Over 256 KiB is the portion of the
one-chunk sample held by individual allocations larger than
256 KiB. After GETs is the last sample before restart.

| Path | Chunk KiB | After 100 | One byte | One chunk | Paired Δ at one chunk | Over 256 KiB | After GETs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Buffered | 64 | 57.77 → 49.32 | 57.99 → 49.51 | 161.53 → 154.00 | −7.42 (4/4) | 1.49 → 1.49 | 68.57 → 68.57 |
| Buffered | 128 | 57.77 → 49.31 | 57.99 → 49.50 | 228.31 → 227.34 | −0.14 (2/4) | 1.49 → 1.49 | 121.35 → 121.35 |
| Buffered | 256 | 57.77 → 49.32 | 57.99 → 49.50 | 355.61 → 356.08 | −1.48 (2/4) | 251.59 → 251.59 | 215.10 → 215.10 |
| Streamed | 64 | 61.30 → 52.85 | 61.52 → 53.03 | 164.82 → 160.53 | −4.70 (3/4) | 1.49 → 1.49 | 84.40 → 84.40 |
| Streamed | 128 | 61.30 → 52.85 | 61.52 → 53.03 | 250.47 → 220.25 | −24.61 (3/4) | 1.49 → 1.49 | 152.81 → 152.81 |
| Streamed | 256 | 61.30 → 52.85 | 61.52 → 53.03 | 395.17 → 367.70 | −26.68 (4/4) | 1.49 → 1.49 | 277.81 → 277.81 |

At one chunk both buffered builds held about 250 MiB in
allocations over 256 KiB for the largest bodies. In this
case the HTTP buffer alone needs room for 262,257 bytes
per request. Streaming kept this size class near its starting
level. Total live memory also includes storage, task and
socket buffers in the application. Resident memory at one
chunk fell in 15 pairs. Its paired change ranged from
−129.31 to +90.39 MiB. We sampled Rust counters and process
memory separately.

Of 48,000 PUTs that received 100 Continue, we interrupted
12,000 and finished 36,000. We verified the original bytes
and tags before completion on every drive. We then checked
the final bytes and tags before and after restart and tested
a different drive's token both times. All 144,000 reads,
96,000 denials and 48,000 reopens passed.

### Repeating the 32-writer tests with both upload changes

We added twelve rounds to the [first eight](#waiting-for-frames-with-32-writers).
Every case used the same Rust client and identical server
binaries across sessions. We rotated the three remaining
builds through all positions in the repeat.

* [One path](journal-alloc-hot-frameverifyhot.csv) added 216 runs,
  442,368 PUTs, 826,427 GETs and 216 files checked on
  reopen. The one-minute [load average](journal-alloc-hot-frameverifyhot-host.csv)
  ranged from 15.76 to 20.14.
* [Separate paths](journal-alloc-hot-frameverifypaths.csv) added 144 runs,
  589,824 PUTs, 247,726 GETs and 4,608 files checked on
  reopen. The [load average](journal-alloc-hot-frameverifypaths-host.csv)
  ranged from 15.36 to 25.43.

The entries below are median paired changes from `fullgrace`.
Parentheses count higher rates or lower p99 in 20 pairs for
each case. Combined counts both PUTs and GETs during writes.
Open allows the next write as soon as its predecessor
finishes. The paced tests offer 2,000 PUTs/s in total.

| Paths | Chunks KiB | Readers | Offered PUTs/s | Build | PUT/s | PUT p99 | GET/s | GET p99 | Combined/s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 16 | 0 | Open | waitframes | −0.47% (10) | −10.63% (13) | — | — | −0.47% (10) |
| 1 | 16 | 0 | Open | waitopen | +1.12% (12) | −8.57% (11) | — | — | +1.12% (12) |
| 1 | 16 | 4 | Open | waitframes | +3.54% (11) | +0.25% (10) | +4.32% (12) | −3.20% (11) | +4.01% (11) |
| 1 | 16 | 4 | Open | waitopen | −0.47% (10) | −6.91% (12) | +0.74% (10) | +4.63% (7) | −1.21% (9) |
| 1 | 16 | 4 | 2000 | waitframes | −0.22% (9) | +3.31% (8) | −3.22% (9) | +1.96% (10) | −1.63% (9) |
| 1 | 16 | 4 | 2000 | waitopen | +1.07% (13) | +3.08% (10) | +2.78% (13) | −0.90% (11) | +1.81% (15) |
| 1 | 64 | 0 | Open | waitframes | +0.17% (11) | −2.26% (11) | — | — | +0.17% (11) |
| 1 | 64 | 0 | Open | waitopen | −7.67% (7) | +13.61% (6) | — | — | −7.67% (7) |
| 1 | 64 | 4 | Open | waitframes | +4.12% (10) | +20.35% (9) | +0.30% (10) | +0.91% (10) | +0.19% (10) |
| 1 | 64 | 4 | Open | waitopen | +4.65% (12) | −17.00% (11) | +0.27% (10) | +4.81% (10) | +1.33% (11) |
| 1 | 64 | 4 | 2000 | waitframes | −3.94% (6) | +17.36% (8) | +1.42% (11) | −1.47% (11) | +1.76% (11) |
| 1 | 64 | 4 | 2000 | waitopen | −0.21% (9) | −14.31% (11) | +0.28% (10) | −11.37% (13) | −0.85% (9) |
| 32 | 16 | 0 | Open | waitframes | +0.42% (10) | +0.14% (10) | — | — | +0.42% (10) |
| 32 | 16 | 0 | Open | waitopen | +1.13% (11) | −1.26% (11) | — | — | +1.13% (11) |
| 32 | 16 | 4 | Open | waitframes | +2.27% (12) | −4.29% (11) | +0.83% (11) | +6.78% (10) | +2.68% (12) |
| 32 | 16 | 4 | Open | waitopen | +3.63% (15) | −8.04% (14) | +2.96% (12) | −5.66% (11) | +5.15% (13) |
| 32 | 64 | 0 | Open | waitframes | +2.96% (12) | −2.04% (11) | — | — | +2.96% (12) |
| 32 | 64 | 0 | Open | waitopen | −0.96% (9) | −0.57% (10) | — | — | −0.96% (9) |
| 32 | 64 | 4 | Open | waitframes | +3.82% (12) | −4.03% (12) | +7.13% (12) | −15.51% (11) | +11.96% (13) |
| 32 | 64 | 4 | Open | waitopen | +1.20% (10) | +4.05% (9) | −0.95% (9) | +0.87% (10) | +2.03% (11) |

The reductions in PUT p99 with `waitframes` in the first
eight pairs with four readers and 64 KiB chunks did not
hold on a shared path. After 20 pairs, p99 was higher by
20.35%. It still fell by 4.03% on separate paths.

With the same readers on one path, `waitopen` lowered PUT p99
by 17.00%. Removing the readers reversed the result. With
64 KiB chunks, PUT p99 rose 13.61% and throughput fell 7.67%.
With separate paths and no readers, the paired throughput
change was −0.96% and p99 fell 0.57%.

### Replacing a shared file on the original server and the journal

With 64 KiB chunks, the journal with both HTTP changes
reached 5,596 PUTs/s at eight writers and 5,622 at 32. The
extra writers raised p99 from 2.17 to 8.70 ms. The throughput
change was less than 1%. This is consistent with the
[limit on concurrent publication](#letting-writers-prepare-replacements-of-the-same-file-together).
At most four small unconditional replacements of this path
could be in flight through that part of the journal.

We ran [128 trials](journal-alloc-hot-singlepath.csv) on a
single path with no concurrent reads. We rotated the order
over eight rounds per case. Within a round the Rust client
sent the same 128 KiB payloads to all four profiles. At
one, eight and 32 writers it sent 256, 1,024 and 2,048 PUTs
per trial. All 172,032 PUTs completed. We verified the
winning bytes and ETag before and after 128 restarts. We
recorded [host samples](journal-alloc-hot-singlepath-host.csv)
for 121 trials.

* The original uses `d472ed845cce` with its SQLite defaults.
* WAL uses the `waitopen` executable with SQLite WAL enabled.
* The two journal profiles used paired checkpoints,
  reuse after 64 KiB and up to 12 cached blocks or 768 KiB
  on the drive. Both allowed the pack to grow.
  [The 1,000-drive comparison](README.md#checking-for-shutdown-during-uploads)
  uses a different workload with a 2 MiB limit per drive.

The first table shows medians. The second gives paired
changes for `waitopen` relative to each reference and the
number of pairs with a better result.

| Chunk KiB | Writers | Server | PUT/s | PUT p50 ms | PUT p99 ms |
| ---: | ---: | --- | ---: | ---: | ---: |
| 16 | 32 | original | 143 | 217.21 | 292.32 |
| 16 | 32 | WAL | 724 | 41.52 | 65.27 |
| 16 | 32 | fullgrace | 3,952 | 7.63 | 12.78 |
| 16 | 32 | waitopen | 4,125 | 7.18 | 12.78 |
| 64 | 1 | original | 372 | 2.63 | 4.24 |
| 64 | 1 | WAL | 677 | 0.95 | 14.41 |
| 64 | 1 | fullgrace | 1,818 | 0.51 | 0.94 |
| 64 | 1 | waitopen | 1,787 | 0.53 | 0.84 |
| 64 | 8 | original | 391 | 19.59 | 30.64 |
| 64 | 8 | WAL | 834 | 6.22 | 22.57 |
| 64 | 8 | fullgrace | 5,328 | 1.43 | 2.43 |
| 64 | 8 | waitopen | 5,596 | 1.41 | 2.17 |
| 64 | 32 | original | 368 | 83.56 | 122.20 |
| 64 | 32 | WAL | 800 | 38.00 | 60.62 |
| 64 | 32 | fullgrace | 5,183 | 5.74 | 8.29 |
| 64 | 32 | waitopen | 5,622 | 5.49 | 8.70 |

| Chunk KiB | Writers | Reference | PUT/s | PUT p99 |
| ---: | ---: | --- | ---: | ---: |
| 16 | 32 | original | +2755.12% (8/8) | −95.59% (8/8) |
| 16 | 32 | fullgrace | +7.56% (6/8) | −7.41% (5/8) |
| 64 | 1 | original | +346.14% (8/8) | −78.36% (8/8) |
| 64 | 1 | fullgrace | −1.44% (4/8) | −6.69% (5/8) |
| 64 | 8 | original | +1345.88% (8/8) | −92.85% (8/8) |
| 64 | 8 | fullgrace | −1.21% (4/8) | −6.27% (5/8) |
| 64 | 32 | original | +1414.90% (8/8) | −93.38% (8/8) |
| 64 | 32 | fullgrace | +10.04% (6/8) | −5.18% (4/8) |

At 32 writers and 64 KiB chunks, the median PUT rate was
15.26× the original. This measures the whole change in server
and storage. Compared with the same journal in `fullgrace`,
the latest eight pairs showed a gain, reversing the earlier
slowdown. Across all 28 pairs at this setting the median
paired rate still fell 6.10% and p99 rose 12.62%. At 16 KiB,
the rate rose 3.64% and p99 fell 7.69%.

### Checking the two halves of a GET during replacement

The original server returned a body outside the set of
complete uploads in the first Rust trial with concurrent
readers. That trial stopped on the error. We excluded its
timing and repeated the check with a Python client that
could identify each half of a GET separately.

We confirmed the [original versioning problem](../../request-performance.md#reading-a-file-while-32-writers-replace-it)
in all eight trials on that build. For example, in the
first round with 64 KiB chunks, one GET returned the first
64 KiB from version 28 and the last 64 KiB from version 32.
All 22,654 concurrent GETs on the three updated profiles
returned one complete version and its matching ETag. This
includes the control. The download fix predates the changes
to the upload handler.

In [32 trials](journal-alloc-hot-versionsplit.csv) we seeded
one 128 KiB file. Each of 32 writers then replaced it 16
times while four readers issued GETs. The client used the
recorded seed with Python's `random.Random.randbytes` to
generate the initial bytes and 512 distinct bodies. Writer
one took versions 1, 33 and so on. We indexed each half by
its exact bytes and checked uniqueness before starting.
After the writers finished, we compared the ETag on each
whole GET with the ETag returned by the matching PUT. An
ETag disagreement alone does not identify which response
carried the wrong tag.

| Chunk KiB | Server | PUTs | GETs | Mixed GETs | Runs with a mixed GET | ETag mismatches on whole bodies |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 16 | original | 2,048 | 23,119 | 2,768 | 4/4 | 165 |
| 16 | WAL | 2,048 | 10,431 | 0 | 0/4 | 0 |
| 16 | fullgrace | 2,048 | 1,309 | 0 | 0/4 | 0 |
| 16 | waitopen | 2,048 | 1,568 | 0 | 0/4 | 0 |
| 64 | original | 2,048 | 15,448 | 1,445 | 4/4 | 195 |
| 64 | WAL | 2,048 | 8,035 | 0 | 0/4 | 0 |
| 64 | fullgrace | 2,048 | 656 | 0 | 0/4 | 0 |
| 64 | waitopen | 2,048 | 655 | 0 | 0/4 | 0 |

All 61,221 GETs had the expected length and each half
matched a known payload. On the original build, 4,213 GETs
combined different halves. A further 360 had an ETag mismatch.
Each reader completed at least 29 GETs. On all four profiles
the final bytes and tag matched before and after every
restart. The GET counts vary with the time it took the
writers to finish. We use this check for correctness only.

## Memory used by the replacement client

These measurements use development builds of the replacement
example and its test harness. The client fixes and command-line
options are separate from the server used in this checkpoint.

The Rust client retains a sample for each concurrent read
until all the writers finish. Cloning the parsed ETag can
hold the entire HTTP receive buffer behind a tiny header.
We changed the client to keep only the tag bytes. In the
regression test the parser borrows 34 bytes from a 128 KiB
allocation. Dropping the original header now releases the
last shared reference while the saved value still compares
equal. The test failed with the old clone.

For the [client memory check](journal-alloc-etag-loadreader.csv)
we held the server at `waitopen`, did one seed PUT and
then used a single connection to read the same file a fixed
number of times. The two test builds differ in how they save
the ETag. We alternated the order over four pairs per case
(AB, BA, BA, AB). Each fresh process retained its samples
until every payload and tag was checked. The values below
are medians of the client process peak RSS on macOS measured
by `/usr/bin/time -l`. Changes are medians of paired ratios.

| File KiB | GETs per client | Clone MiB | Copy MiB | Change |
| ---: | ---: | ---: | ---: | ---: |
| 4 | 128 | 4.08 | 3.12 | −23.52% |
| 4 | 512 | 7.19 | 3.23 | −55.06% |
| 4 | 2,048 | 19.38 | 3.39 | −82.51% |
| 128 | 128 | 17.97 | 5.02 | −71.64% |
| 128 | 512 | 59.49 | 5.35 | −91.00% |
| 128 | 2,048 | 226.79 | 5.91 | −97.41% |

All 24 pairs used less memory after the change. We verified
43,008 GETs and reopened each of the 48 drives to check
the final file and ETag. The client still retains one small
record per response. The server and the 1,000-drive mixed
workload use separate code. These savings apply only to the
replacement client. Compare the earlier contention runs to
one another using the same client, since memory pressure on a
shared host can affect throughput and latency.

## Allowing more writers after a quiet read interval

The server at `93a94317` (`waitopen`) allows four
unconditional buffered replacements per path on a write-through
journal without a pack limit. A long line of small PUTs can
spend most of its time waiting to enter. We isolated the
effect of that limit from the storage changes in the
[earlier test](#choosing-the-limit-for-a-busy-path).
Both experimental servers use the same publication, format,
durability, quota and cache settings as the control.

Each path has 16 permits in a fair queue. A PUT of up to
128 KiB that can overlap other replacements takes one.
Larger replacements take four. A GET marks the next 16 small
submissions on that drive to take four permits each, even
for other files. The hint ages in submissions and never
revokes work already admitted. An exclusive request still
takes the entire queue. The read hint is local to a listener
and has no role in ordering or correctness.

- `guardbusy` allocates the hint separately for drives that
  support overlap when configured.
- `watchbusy` keeps one atomic counter in each drive and
  checks for eligibility when publishing. Once set, the
  counter stays full on drives that never use overlap.

### One path with the earlier client

The [108 trials on one path](journal-alloc-hot-waitpressurehot.csv)
([host samples](journal-alloc-hot-waitpressurehot-host.csv)) and
[72 trials on 32 paths](journal-alloc-hot-waitpressurepaths.csv)
([host samples](journal-alloc-hot-waitpressurepaths-host.csv))
used the client that cloned ETags. We verified 516,096 PUTs,
492,621 GETs and 2,412 files after restart. The results below
show the median paired changes for `watchbusy` on one path.
Each pair used the same random seed. Counts show favorable
rounds. Open means a writer started the next request as soon
as it received a response.

| Chunk KiB | Readers | PUT limit/s | Candidate | PUT/s | PUT p99 | GET/s | GET p99 |
| ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| 16 | 0 | Open | watchbusy | +58.64% (6/6) | −11.84% (5/6) | — | — |
| 16 | 4 | Open | watchbusy | +5.06% (4/6) | +2.04% (3/6) | +7.91% (4/6) | −17.36% (5/6) |
| 16 | 4 | 2000 | watchbusy | −0.06% (3/6) | −35.36% (4/6) | +1.93% (3/6) | −12.67% (3/6) |
| 64 | 0 | Open | watchbusy | +78.83% (6/6) | −27.02% (5/6) | — | — |
| 64 | 4 | Open | watchbusy | +4.87% (3/6) | −11.96% (3/6) | +2.19% (4/6) | −2.36% (4/6) |
| 64 | 4 | 2000 | watchbusy | −2.57% (2/6) | +16.09% (3/6) | +3.66% (3/6) | −1.34% (3/6) |

An additional test with a 2 MiB pack limit stopped at the
host free space check after ten trials. We excluded that
incomplete set, checked the client memory usage above and
ran the entire test again with the smaller samples.

### One path after copying just the ETag

The [108 release trials](journal-alloc-hot-lowerheaphot.csv) used the
same Rust client, 32 writers and 128 KiB per PUT. In 6 rounds
per case, we checked 221,184 PUTs, 421,299 GETs and
108 files on reopen. The [host samples](journal-alloc-hot-lowerheaphot-host.csv)
showed a one-minute load average ranging from 13.36 to 15.84.
Rows show medians. Open means that writers sent a new
request as soon as the previous one completed. Combined
throughput is the median of the within-run sums.

| Chunks | Readers | Offered PUTs/s | Build | PUT/s | PUT p99 ms | GET/s | GET p99 ms | Combined/s |
| ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 16 KiB | 0 | Open | waitopen | 4,165 | 11.86 | — | — | 4,165 |
| 16 KiB | 0 | Open | guardbusy | 7,294 | 9.07 | — | — | 7,294 |
| 16 KiB | 0 | Open | watchbusy | 7,174 | 9.53 | — | — | 7,174 |
| 16 KiB | 4 | Open | waitopen | 3,332 | 16.01 | 4,421 | 2.50 | 7,729 |
| 16 KiB | 4 | Open | guardbusy | 3,140 | 19.06 | 4,225 | 2.68 | 7,348 |
| 16 KiB | 4 | Open | watchbusy | 3,287 | 17.07 | 4,539 | 2.47 | 7,856 |
| 16 KiB | 4 | 2,000 | waitopen | 1,997 | 14.48 | 4,661 | 3.00 | 6,659 |
| 16 KiB | 4 | 2,000 | guardbusy | 1,997 | 4.68 | 5,017 | 2.24 | 7,015 |
| 16 KiB | 4 | 2,000 | watchbusy | 1,998 | 4.39 | 4,976 | 2.12 | 6,973 |
| 64 KiB | 0 | Open | waitopen | 5,200 | 10.19 | — | — | 5,200 |
| 64 KiB | 0 | Open | guardbusy | 8,778 | 7.86 | — | — | 8,778 |
| 64 KiB | 0 | Open | watchbusy | 9,236 | 7.93 | — | — | 9,236 |
| 64 KiB | 4 | Open | waitopen | 4,756 | 10.99 | 9,565 | 1.50 | 14,233 |
| 64 KiB | 4 | Open | guardbusy | 4,640 | 11.83 | 9,961 | 1.38 | 14,610 |
| 64 KiB | 4 | Open | watchbusy | 4,603 | 13.02 | 10,442 | 1.32 | 14,907 |
| 64 KiB | 4 | 2,000 | waitopen | 1,997 | 3.31 | 10,350 | 1.26 | 12,347 |
| 64 KiB | 4 | 2,000 | guardbusy | 1,998 | 3.64 | 10,466 | 1.20 | 12,464 |
| 64 KiB | 4 | 2,000 | watchbusy | 1,998 | 3.62 | 11,432 | 1.19 | 13,430 |

Matched changes are medians of per-round percentages. Counts in
parentheses show higher rates or lower p99 than the control.

| Chunk KiB | Readers | PUT limit/s | Candidate | PUT/s | PUT p99 | GET/s | GET p99 |
| ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| 16 | 0 | Open | guardbusy | +72.27% (6/6) | −21.44% (6/6) | — | — |
| 16 | 0 | Open | watchbusy | +64.02% (6/6) | −8.59% (4/6) | — | — |
| 16 | 4 | Open | guardbusy | −7.17% (0/6) | +11.32% (1/6) | −5.13% (2/6) | +12.57% (1/6) |
| 16 | 4 | Open | watchbusy | −0.72% (3/6) | +11.74% (1/6) | +1.46% (3/6) | −0.29% (3/6) |
| 16 | 4 | 2000 | guardbusy | 0.00% (3/6) | −39.32% (4/6) | +4.45% (5/6) | −15.56% (5/6) |
| 16 | 4 | 2000 | watchbusy | +0.03% (3/6) | −49.01% (5/6) | +12.10% (6/6) | −16.97% (6/6) |
| 64 | 0 | Open | guardbusy | +73.43% (6/6) | −24.20% (5/6) | — | — |
| 64 | 0 | Open | watchbusy | +72.70% (6/6) | −28.18% (4/6) | — | — |
| 64 | 4 | Open | guardbusy | −2.62% (2/6) | +11.60% (2/6) | +0.63% (3/6) | +5.45% (2/6) |
| 64 | 4 | Open | watchbusy | −3.91% (1/6) | +7.96% (2/6) | +4.94% (5/6) | −1.38% (3/6) |
| 64 | 4 | 2000 | guardbusy | +0.01% (4/6) | +29.48% (2/6) | −1.74% (2/6) | +0.12% (3/6) |
| 64 | 4 | 2000 | watchbusy | +0.03% (5/6) | +24.82% (2/6) | +1.46% (4/6) | +4.59% (2/6) |

At 64 KiB chunks without readers both candidates gained
throughput in six of six rounds. The median final block file
grew from 644 to 2,180 KiB. With four readers, the advantage
fell away. At 2,000 PUTs/s and 64 KiB chunks both experiments
increased PUT p99 in the median pair in both client tests.
At 16 KiB chunks `watchbusy` reduced it in both tests.

### Separate paths after copying just the ETag

The [72 release trials](journal-alloc-hot-lowerheappaths.csv) used the
same Rust client, 32 writers on separate paths and 128 KiB per PUT. In 6 rounds
per case, we checked 294,912 PUTs, 117,830 GETs and
2,304 files on reopen. The [host samples](journal-alloc-hot-lowerheappaths-host.csv)
showed a one-minute load average ranging from 14.77 to 16.13.
Rows show medians. Open means that writers sent a new
request as soon as the previous one completed. Combined
throughput is the median of the within-run sums.

| Chunks | Readers | Offered PUTs/s | Build | PUT/s | PUT p99 ms | GET/s | GET p99 ms | Combined/s |
| ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 16 KiB | 0 | Open | waitopen | 6,419 | 14.56 | — | — | 6,419 |
| 16 KiB | 0 | Open | guardbusy | 6,028 | 14.68 | — | — | 6,028 |
| 16 KiB | 0 | Open | watchbusy | 6,291 | 13.31 | — | — | 6,291 |
| 16 KiB | 4 | Open | waitopen | 5,075 | 22.98 | 2,960 | 3.64 | 7,996 |
| 16 KiB | 4 | Open | guardbusy | 5,326 | 18.98 | 3,036 | 3.67 | 8,318 |
| 16 KiB | 4 | Open | watchbusy | 5,162 | 22.80 | 3,062 | 3.21 | 8,195 |
| 64 KiB | 0 | Open | waitopen | 8,184 | 11.50 | — | — | 8,184 |
| 64 KiB | 0 | Open | guardbusy | 8,397 | 10.48 | — | — | 8,397 |
| 64 KiB | 0 | Open | watchbusy | 8,207 | 12.50 | — | — | 8,207 |
| 64 KiB | 4 | Open | waitopen | 7,090 | 14.54 | 6,818 | 1.93 | 13,882 |
| 64 KiB | 4 | Open | guardbusy | 6,777 | 16.04 | 6,623 | 2.13 | 13,381 |
| 64 KiB | 4 | Open | watchbusy | 7,224 | 14.21 | 6,771 | 1.87 | 13,985 |

Matched changes are medians of per-round percentages. Counts in
parentheses show higher rates or lower p99 than the control.

| Chunk KiB | Readers | PUT limit/s | Candidate | PUT/s | PUT p99 | GET/s | GET p99 |
| ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| 16 | 0 | Open | guardbusy | −15.54% (1/6) | +12.74% (3/6) | — | — |
| 16 | 0 | Open | watchbusy | −3.32% (1/6) | −5.40% (3/6) | — | — |
| 16 | 4 | Open | guardbusy | +5.12% (4/6) | −9.53% (3/6) | +2.77% (4/6) | −4.37% (4/6) |
| 16 | 4 | Open | watchbusy | +0.78% (4/6) | +3.50% (3/6) | +2.16% (4/6) | −7.30% (5/6) |
| 64 | 0 | Open | guardbusy | +5.79% (4/6) | −8.74% (4/6) | — | — |
| 64 | 0 | Open | watchbusy | +0.93% (4/6) | +8.54% (2/6) | — | — |
| 64 | 4 | Open | guardbusy | +0.02% (3/6) | +4.13% (2/6) | +0.20% (3/6) | +3.51% (3/6) |
| 64 | 4 | Open | watchbusy | +3.06% (5/6) | −11.24% (5/6) | +0.41% (3/6) | −3.80% (4/6) |

Only one writer used each path. More permits cannot let
another writer into a path here. At 64 KiB chunks with
four readers, `watchbusy` improved PUT p99 in five of
six pairs. Without readers, it regressed in four of six.

### Replacements on a capacity-limited pack

All three versions still serialize same-path replacements
with `block_max_bytes` set to 2 MiB. We required every
response to succeed, the final block file to respect the
limit and each version to match on reopen. Differences here
can include noise and the overhead of observing reads.

The [72 release trials](journal-alloc-hot-lowerheapcapped.csv) used the
same Rust client, 32 writers and 64 KiB chunks. In 6 rounds
per case, we checked 147,456 PUTs, 1,627,217 GETs and
72 files on reopen. The [host samples](journal-alloc-hot-lowerheapcapped-host.csv)
showed a one-minute load average ranging from 14.75 to 18.92.
Rows show medians. Open means that writers sent a new
request as soon as the previous one completed. Combined
throughput is the median of the within-run sums.

| Files | Readers | Offered PUTs/s | Build | PUT/s | PUT p99 ms | GET/s | GET p99 ms | Combined/s |
| ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 128 KiB | 32 | Open | waitopen | 1,895 | 29.15 | 22,598 | 3.55 | 24,493 |
| 128 KiB | 32 | Open | guardbusy | 1,817 | 41.95 | 22,435 | 3.55 | 24,316 |
| 128 KiB | 32 | Open | watchbusy | 1,997 | 29.87 | 23,065 | 2.85 | 24,960 |
| 128 KiB | 4 | Open | waitopen | 2,055 | 21.31 | 11,773 | 1.01 | 13,827 |
| 128 KiB | 4 | Open | guardbusy | 2,180 | 23.29 | 12,058 | 0.94 | 14,238 |
| 128 KiB | 4 | Open | watchbusy | 2,047 | 22.15 | 11,859 | 0.98 | 13,957 |
| 4 KiB | 32 | Open | waitopen | 3,199 | 17.29 | 61,262 | 1.72 | 64,857 |
| 4 KiB | 32 | Open | guardbusy | 3,205 | 18.25 | 64,375 | 1.50 | 67,776 |
| 4 KiB | 32 | Open | watchbusy | 3,673 | 15.88 | 64,167 | 1.57 | 67,601 |
| 4 KiB | 4 | Open | waitopen | 3,464 | 14.10 | 26,893 | 0.46 | 30,287 |
| 4 KiB | 4 | Open | guardbusy | 3,565 | 12.39 | 28,014 | 0.42 | 31,647 |
| 4 KiB | 4 | Open | watchbusy | 3,383 | 14.19 | 26,530 | 0.45 | 29,820 |

Matched changes are medians of per-round percentages. Counts in
parentheses show higher rates or lower p99 than the control.

| File KiB | Readers | PUT limit/s | Candidate | PUT/s | PUT p99 | GET/s | GET p99 |
| ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| 128 | 32 | Open | guardbusy | +1.51% (4/6) | +25.48% (1/6) | −0.86% (2/6) | +10.61% (3/6) |
| 128 | 32 | Open | watchbusy | +0.80% (3/6) | +3.02% (2/6) | +1.69% (6/6) | −16.74% (6/6) |
| 128 | 4 | Open | guardbusy | +4.73% (5/6) | +4.20% (2/6) | +2.64% (5/6) | −8.31% (5/6) |
| 128 | 4 | Open | watchbusy | +0.27% (4/6) | +3.10% (3/6) | +1.79% (4/6) | −3.58% (4/6) |
| 4 | 32 | Open | guardbusy | −3.86% (2/6) | +12.59% (2/6) | +5.49% (4/6) | −12.49% (5/6) |
| 4 | 32 | Open | watchbusy | +10.89% (5/6) | −7.90% (3/6) | +6.75% (4/6) | −15.92% (4/6) |
| 4 | 4 | Open | guardbusy | +6.86% (4/6) | −18.71% (4/6) | +3.81% (4/6) | −9.12% (5/6) |
| 4 | 4 | Open | watchbusy | +5.09% (4/6) | −0.09% (3/6) | +0.77% (3/6) | −1.50% (3/6) |

The smaller client enabled a full comparison with 32 readers.
At 128 KiB per file, `guardbusy` increased PUT p99 by
25.48% in the median pair. The change with `watchbusy`
was +3.02%, and GET p99 fell in all six pairs.

### Checking both read hints across 1,000 drives

The pack limit used in this workload keeps replacement
publication serialized on all three servers. Each drive had
one client and one request at a time. This checks the cost
of the HTTP changes away from a busy path.

The [18 release trials](journal-alloc-waitpressure-mixed.csv) and
[client checks](journal-alloc-waitpressure-clients.csv) covered 1,944,000 requests,
18,000 drive reopens and 108,000 cross-drive denials.
Each of 1,000 clients issued 36 cycles on its own drive with
eight rotating paths and the 70/20/10 mix of 4, 16 and 128 KiB
payloads. The slowest client completed at least 30 requests
in the first two seconds. The one-minute [host load](journal-alloc-waitpressure-mixed-host.csv)
ranged from 14.10 to 45.20. We also recorded
[pre-run counters](journal-alloc-waitpressure-mixed-pre.csv) for 17 trials.

Rows in the first table are medians. The second reports
median paired changes from `waitopen`. Counts in parentheses
show faster rates, lower p99 or lower sampled peak RSS.

| Build | Requests/s | First 2 s | With setup | p99 ms | PUT / GET / DELETE p99 ms | Peak RSS MiB | Min replies per client, first 2 s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `waitopen` | 23,851 | 24,761 | 19,332 | 121.58 | 131.44 / 55.46 / 122.99 | 292.18 | 32 |
| `guardbusy` | 22,815 | 23,516 | 18,183 | 120.27 | 132.74 / 49.44 / 115.19 | 292.94 | 31 |
| `watchbusy` | 29,671 | 30,390 | 23,718 | 89.99 | 97.25 / 29.20 / 90.40 | 295.94 | 30 |

| Candidate | Requests/s | First 2 s | With setup | p99 | PUT p99 | GET p99 | DELETE p99 | Peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `guardbusy` | −0.11% (3/6) | −0.04% (3/6) | −1.69% (3/6) | −0.77% (3/6) | +1.02% (3/6) | +1.33% (3/6) | −1.87% (4/6) | +0.20% (3/6) |
| `watchbusy` | −0.87% (3/6) | −0.54% (3/6) | +1.69% (4/6) | +7.85% (2/6) | +12.20% (2/6) | +6.07% (3/6) | +12.76% (2/6) | +1.40% (1/6) |

Comparing the two throughput medians alone would suggest
a large gain for `watchbusy`. It was faster in only three
pairs and the differences ranged from −19.04% to +46.83%.
Both hints had a slightly negative median paired rate
change. The wider window is only relevant for drives that
allow overlap.

### Allocation cost of the read hints

The [18 instrumented runs](journal-alloc-pressurecostcounts-mixed.csv) cover 1,944,000 requests,
18,000 reopens and 108,000 cross-drive denials. Each
run used 36 cycles with the same 1,000 independent clients
and eight rotating paths per drive. The [server counters](journal-alloc-pressurecostcounts-mixed-counts.csv),
[size classes](journal-alloc-pressurecostcounts-mixed-sizes.csv) and [live samples](journal-alloc-pressurecostcounts-mixed-live.csv)
count 132,736,403 allocation and reallocation calls.
These are medians by build. Timings include instrumentation.

| Variant | Calls/request | B/request | Peak live MiB | Peak RSS MiB | Requests/s | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `nativewaitopen` | 68.27 | 40,077 | 239.58 | 284.56 | 25,563 | 113.50 |
| `nativeguardbusy` | 68.28 | 40,896 | 256.60 | 293.12 | 21,628 | 418.72 |
| `nativewatchbusy` | 68.29 | 40,020 | 240.68 | 283.20 | 23,902 | 121.60 |

Median changes within rounds follow, with the count of rounds
where the value fell in parentheses.

| Build vs nativewaitopen | Calls | Requested B | Peak live | Peak RSS |
| --- | ---: | ---: | ---: | ---: |
| `nativeguardbusy` | 0.00% (3/6) | +1.86% (0/6) | +4.41% (1/6) | +3.41% (2/6) |
| `nativewatchbusy` | +0.01% (3/6) | −0.14% (3/6) | +0.93% (3/6) | +0.39% (3/6) |

The larger p99 differences here include the overhead of
counting. Four of the six instrumented `guardbusy` trials had
p99 above 375 ms. The ordinary release measurements above
did not show the same pattern. Pooled across 648,000
requests per build, most of the extra bytes with `guardbusy`
were in requests of 128 KiB or more. The figures below are
requested bytes per HTTP operation. Reallocations count the
full new size.

| Allocation size | `waitopen` | `guardbusy` | `watchbusy` |
| --- | ---: | ---: | ---: |
| <8 KiB | 11,850 | 11,844 | 11,845 |
| 8 KiB | 5,758 | 5,758 | 5,758 |
| 16 KiB | 1,963 | 1,963 | 1,963 |
| 32 KiB | 1,412 | 1,412 | 1,412 |
| 64 KiB | 8,577 | 8,578 | 8,577 |
| 128 KiB | 8,942 | 9,202 | 8,929 |
| 256 KiB | 232 | 678 | 224 |
| Other 8–256 KiB | 1,196 | 1,199 | 1,197 |
| Larger | 130 | 385 | 123 |
| All | 40,059 | 41,021 | 40,028 |

### Allocations while many writers share a file

Each series compared one build with `waitopen` on a single drive,
using the same control binary. Across 160 runs we verified
212,992 PUTs and 2,640 final files after reopening. We
counted 31,124,556 Rust allocation and reallocation calls.

- [`guardbusy`](journal-alloc-writer-meter-pressurecostguardbusy.csv) and [its size counts](journal-alloc-writer-meter-pressurecostguardbusy-sizes.csv)
- [`watchbusy`](journal-alloc-writer-meter-pressurecostwatchbusy.csv) and [its size counts](journal-alloc-writer-meter-pressurecostwatchbusy-sizes.csv)

The cache held 12 entries and 768 KiB. The 32-block case used a
2 MiB reuse interval. All other cases used 64 KiB.

The following tables show median paired changes. Parentheses
count pairs where the value fell. Each case used 128 KiB files
except Small, which used 4 KiB files. One used one writer.
Shared used 32 writers on one path. The remaining cases used
32 writers with one path each.

**Calls per PUT**

| Writers, chunk KiB | `guardbusy` | `watchbusy` |
| --- | ---: | ---: |
| One, 16 | −0.04% (4/4) | −0.07% (3/4) |
| One, 64 | −0.13% (2/4) | +0.21% (1/4) |
| Separate, 16 | −0.96% (3/6) | −2.53% (6/6) |
| Separate, 64 | −0.03% (3/6) | +0.74% (2/6) |
| Shared, 16 | −9.89% (6/6) | −8.64% (6/6) |
| Shared, 64 | −3.37% (6/6) | −3.35% (6/6) |
| Small, 64 | +0.26% (2/4) | −1.36% (3/4) |
| 32 blocks, 4 | −3.33% (3/4) | −2.49% (3/4) |

**Requested bytes per PUT**

| Writers, chunk KiB | `guardbusy` | `watchbusy` |
| --- | ---: | ---: |
| One, 16 | +3.04% (0/4) | −3.15% (3/4) |
| One, 64 | +3.19% (1/4) | +0.19% (2/4) |
| Separate, 16 | −0.46% (4/6) | −0.57% (4/6) |
| Separate, 64 | −0.50% (4/6) | +0.13% (2/6) |
| Shared, 16 | +7.14% (0/6) | +7.19% (0/6) |
| Shared, 64 | +10.38% (0/6) | +7.18% (0/6) |
| Small, 64 | −0.39% (2/4) | −1.36% (4/4) |
| 32 blocks, 4 | −0.79% (3/4) | +1.12% (1/4) |

**Sampled peak live bytes**

| Writers, chunk KiB | `guardbusy` | `watchbusy` |
| --- | ---: | ---: |
| One, 16 | +0.13% (1/4) | +9.03% (1/4) |
| One, 64 | +14.92% (0/4) | −0.00% (2/4) |
| Separate, 16 | +12.73% (1/6) | −7.47% (4/6) |
| Separate, 64 | +1.88% (2/6) | +2.40% (2/6) |
| Shared, 16 | −5.11% (5/6) | −17.73% (5/6) |
| Shared, 64 | −15.95% (5/6) | −20.08% (5/6) |
| Small, 64 | −2.91% (2/4) | +1.36% (1/4) |
| 32 blocks, 4 | +5.37% (1/4) | +15.27% (1/4) |

Both changes cut the number of calls in every shared-path
pair, while requesting more bytes in every pair. On that
path the sampled peak live bytes were lower in five of six
pairs for both builds and both chunk sizes. Sampling can
miss short peaks.

We pooled the shared-path trials for both chunk sizes below.
Each row uses its own matched control. The last four columns
count calls per PUT requesting the indicated exact size. With
`watchbusy`, 64 and 256 KiB allocations became more frequent.
The size counts reconcile with the call and byte totals. They
cannot identify which part of the server made a specific call.

| Writers and file KiB | Candidate | PUTs per build | Calls/PUT | KiB/PUT | 32 KiB calls per PUT | 64 KiB | 128 KiB | 256 KiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 shared, 128 | guardbusy | 12,288 | 134.85 → 124.58 | 574.81 → 626.85 | 0.00 → 0.00 | 1.00 → 1.26 | 1.54 → 1.48 | 0.57 → 0.74 |
| 32 shared, 128 | watchbusy | 12,288 | 134.42 → 125.22 | 581.22 → 630.08 | 0.00 → 0.00 | 1.00 → 1.26 | 1.45 → 1.41 | 0.64 → 0.78 |

### Sustained use with the per-drive counter

The [12 release trials](journal-alloc-waitsteadylong-long.csv) cover
7,776,000 requests, 12,000 drive reopens and 72,000 cross-drive denials.
We used the same mix with 216 cycles per drive. Each build
occupied each position 3 times. The [client records](journal-alloc-waitsteadylong-clients.csv)
show at least 241 replies to each of the 1,000 clients in the first
12 seconds. The earliest finish was 23.39 seconds. The one-minute
[host load](journal-alloc-waitsteadylong-long-host.csv) ranged from 22.49 to 27.16.

The tables show medians and median paired changes from `waitopen`.
Parentheses count rounds with higher throughput, lower p99 or
lower peak RSS.

| Build | Requests/s | First 12 s | With setup | p99 ms | PUT / GET / DELETE p99 ms | Peak RSS MiB | Min replies per client, first 12 s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `waitopen` | 25,255 | 24,165 | 24,057 | 131.32 | 151.59 / 46.05 / 133.84 | 285.70 | 241 |
| `watchbusy` | 25,169 | 23,627 | 23,929 | 130.14 | 147.33 / 47.11 / 133.77 | 291.50 | 246 |

| Candidate | Requests/s | First 12 s | With setup | p99 | PUT p99 | GET p99 | DELETE p99 | Peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `watchbusy` | −0.34% (3/6) | −1.41% (2/6) | −0.44% (3/6) | −2.73% (4/6) | −1.63% (3/6) | +3.03% (2/6) | +0.67% (2/6) | +2.30% (1/6) |

The rate change ranged from −5.34% to +1.00% across the six
pairs. One request at a time per drive left no opportunity to
overlap replacements. Both servers were close in throughput.
The counter version had higher sampled peak RSS in five pairs.

### Verifying a shared file after slow PUTs

In the first comparison the original server with 16 KiB
chunks ran for longer than the 15-second header deadline
and the client returned `ChannelClosed`. We left that
incomplete series out of the timings and started a new
series for **all** profiles. The first error did not say
which socket closed.

We [reproduced the disconnect](journal-alloc-paced-verification.csv)
with two writers, 4 KiB files and eight PUTs/s in aggregate on
the same `waitopen` journal. The setup connection wrote the
initial file, sat idle throughout the trial, then tried to read
the final version. In the revised client the setup socket closes
after the seed and the final read uses a new connection. Both
are outside the timed interval. No worker retries a request or
reconnects, and the server deadlines are identical within
each pair.

| Client | Paths | PUTs scheduled | Header deadline | Reuse setup socket | Fresh socket |
| --- | ---: | ---: | ---: | --- | --- |
| Replacement example | 1 | 56 | 5 s | ChannelClosed | Passed |
| Replacement example | 2 | 56 | 5 s | ChannelClosed | Passed |
| Single-path comparison | 1 | 136 | 15 s | ChannelClosed | Passed |

The revised clients verified all 248 PUT responses. Each
of the four files passed independent payload and tag
checks after restart.

In a separate pacing check the 32 workers were asked to
offer five PUTs/s in total. Each connection could wait
6.4 seconds for its next turn. The five-second request
deadline closed a worker connection even with fresh final
verification. The replacement benchmark now allows at
least a full rotation plus one second on its test server.
With a 7.4-second deadline all 64 writes and the independent
reopen check passed. The drain deadline stayed at five
seconds. This only changes the benchmark's generated
configuration for slow rates.

### Thirty-two writers on the updated journal

With 64 KiB chunks, increasing concurrency from eight to
32 writers on one path changed `waitopen` from 4,813 to
4,822 PUTs/s. Its p99 rose from 3.89 to 11.83 ms.
With 16 permits, `watchbusy` went from 6,845 to 8,391 PUTs/s,
and p99 rose from 2.63 to 10.88 ms. A deeper queue still
cost time at 32 writers. More writers could prepare
blocks together on a path that allowed overlap.

We sent 128 KiB PUTs without readers. The [128 trials](journal-alloc-hot-freshpath.csv)
used the same corrected single-path client with identical
seeds within a round. We rotated the four profiles over eight
rounds. Each position occurred twice per profile for each
case. We sent 256 PUTs at one writer, 1,024 at eight and
2,048 at 32. We verified all 172,032 responses and the
winning file and tag before and after all 128 restarts.
We recorded [host counters](journal-alloc-hot-freshpath-host.csv)
for 125 of the trials.

The original release is `d472ed845cce` with SQLite defaults.
WAL uses the `watchbusy` executable with SQLite WAL enabled.
We ran the journals with paired checkpoints, 64 KiB page
reuse and a 12-entry, 768 KiB cache. There was no pack limit.
The first table shows medians. The second compares
`watchbusy` to each reference using median per-round
differences. Counts in parentheses give the number of
rounds with higher throughput or lower p99.

| Chunk KiB | Writers | Server | PUT/s | PUT p50 ms | PUT p99 ms |
| ---: | ---: | --- | ---: | ---: | ---: |
| 16 | 32 | original | 106 | 261.81 | 1,005.50 |
| 16 | 32 | WAL | 788 | 36.62 | 117.19 |
| 16 | 32 | waitopen | 4,019 | 7.28 | 14.44 |
| 16 | 32 | watchbusy | 6,497 | 4.18 | 14.72 |
| 64 | 1 | original | 307 | 2.65 | 8.66 |
| 64 | 1 | WAL | 728 | 0.86 | 11.36 |
| 64 | 1 | waitopen | 1,357 | 0.57 | 1.82 |
| 64 | 1 | watchbusy | 1,581 | 0.57 | 1.43 |
| 64 | 8 | original | 330 | 19.37 | 122.65 |
| 64 | 8 | WAL | 853 | 5.98 | 41.25 |
| 64 | 8 | waitopen | 4,813 | 1.54 | 3.89 |
| 64 | 8 | watchbusy | 6,845 | 1.06 | 2.63 |
| 64 | 32 | original | 283 | 83.85 | 409.84 |
| 64 | 32 | WAL | 847 | 33.38 | 105.70 |
| 64 | 32 | waitopen | 4,822 | 6.28 | 11.83 |
| 64 | 32 | watchbusy | 8,391 | 3.39 | 10.88 |

| Chunk KiB | Writers | Reference | PUT/s | PUT p99 |
| ---: | ---: | --- | ---: | ---: |
| 16 | 32 | original | +5826.89% (8/8) | −98.71% (8/8) |
| 16 | 32 | waitopen | +66.31% (7/8) | −9.84% (4/8) |
| 64 | 1 | original | +398.34% (8/8) | −87.04% (8/8) |
| 64 | 1 | waitopen | +8.22% (6/8) | −12.92% (6/8) |
| 64 | 8 | original | +1816.26% (8/8) | −97.78% (8/8) |
| 64 | 8 | waitopen | +57.23% (8/8) | −46.14% (7/8) |
| 64 | 32 | original | +2886.33% (8/8) | −97.41% (8/8) |
| 64 | 32 | waitopen | +83.70% (8/8) | −9.37% (4/8) |

With 32 writers and 64 KiB chunks, the ratio of median PUT
rates was 29.66× the original and 1.74× the previous journal.
The candidate beat the previous journal's throughput in
all eight rounds. Its p99 improved in four. With 16 KiB
chunks the median p99 across runs rose slightly even though
the median paired change was negative. The mixed workload
on 1,000 separate drives is a different test.

### Checking concurrent reads with the wider publication window

We repeated the [two-half check](#checking-the-two-halves-of-a-get-during-replacement)
for [32 more trials](journal-alloc-hot-splitwatchbusy.csv).
On the original server, the first recorded mixed response
in the 64 KiB case combined version 25 with version 14.
All 22,174 reads on the updated profiles matched one full
version and the corresponding tag.

| Chunk KiB | Server | PUTs | GETs | Mixed GETs | Runs with a mixed GET | Wrong ETag on whole body |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 16 | original | 2,048 | 27,644 | 2,561 | 4/4 | 178 |
| 16 | WAL | 2,048 | 10,108 | 0 | 0/4 | 0 |
| 16 | waitopen | 2,048 | 1,255 | 0 | 0/4 | 0 |
| 16 | watchbusy | 2,048 | 1,387 | 0 | 0/4 | 0 |
| 64 | original | 2,048 | 16,983 | 1,428 | 4/4 | 170 |
| 64 | WAL | 2,048 | 7,741 | 0 | 0/4 | 0 |
| 64 | waitopen | 2,048 | 695 | 0 | 0/4 | 0 |
| 64 | watchbusy | 2,048 | 988 | 0 | 0/4 | 0 |

All 66,801 GETs had the expected length and each half could
be identified. Each reader completed at least 30 reads.
The original server mixed versions in all eight trials
and returned a mismatched ETag for another 348 whole files.
In all 32 trials the final bytes and ETag matched after
restarting. We use these GET counts for correctness only.

### Testing the writer queue under cancellation and storage limits

The release HTTP tests passed 266 cases for `watchbusy` and
Clippy passed with warnings treated as errors. We compared
the server source byte for byte with the measured build. A
new test makes four submissions after a GET and checks that
a fifth one waits. Canceling the fifth leaves the queue usable.
A separate test checks that the hint ages out, does not affect
a different drive and cannot raise the large-upload limit.

We also repeated the [pipeline and interruption checks](journal-alloc-hintreadycheck.csv)
on `waitopen` and `watchbusy` at 64 KiB and 1 MiB buffering
thresholds. All 92 fixed-length and 92 chunked uploads
passed an immediate GET and a second check after restart.
We checked 56 Continue responses, eight oversized uploads
and the previous contents after 64 interrupted uploads.

In the [version and capacity checks](journal-alloc-hintready-extra.csv)
with `watchbusy`, the four drives without a pack limit accepted
all 1,024 concurrent PUTs. All 6,454 reads verified. The
conditional races left a single winner, and the append-only
tests reconstructed the acknowledged tags from the blocks.

With a 260 KiB pack limit, the header and two complete
128 KiB versions can occupy every page. The drives accepted
10,222 of 10,240 ordinary PUTs and returned 507 for 18.
Thirteen of those refusals came from the 16 KiB chunk test
with 32 readers and no block cache. All 234,492 GETs matched
one version and its tag. All ten oversized writes returned
507 without changing the final file. Every drive passed the
reopen and conditional delete checks. This is the bounded
case in which only one replacement can publish at a time.
The [older download test](#when-an-old-reader-holds-the-last-free-pages)
explains how a temporarily pinned version can prevent reuse.

### Repeating the replacement tests with two builds

We ran 12 more pairs of `waitopen` and `watchbusy` for each
case, using the same client versions that copy only the tag
bytes. On [one path](journal-alloc-hot-morepressurehot.csv)
we checked 294,912 PUTs, 756,944 GETs and 144 files after restart.
On [32 paths](journal-alloc-hot-morepressurepaths.csv)
we checked 393,216 PUTs, 222,436 GETs and 3,072 files after
restart. We recorded host counters for [one path](journal-alloc-hot-morepressurehot-host.csv)
and [32 paths](journal-alloc-hot-morepressurepaths-host.csv)
separately.

We combined these runs with the matching six pairs above.
The table gives the median within-round changes against
`waitopen`, with the number of favorable pairs out of 18.
We checked the server, client and driver hashes, matched
the seeds and required the same number of writes.

| Paths | Chunks KiB | Readers | Offered PUTs/s | Build | PUT/s | PUT p99 | GET/s | GET p99 | Combined/s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 16 | 0 | Open | watchbusy | +52.46% (18) | −12.81% (13) | — | — | +52.46% (18) |
| 1 | 16 | 4 | Open | watchbusy | +0.85% (10) | −8.36% (11) | +0.41% (9) | +0.68% (9) | +0.86% (10) |
| 1 | 16 | 4 | 2000 | watchbusy | +0.03% (10) | −37.57% (12) | +9.17% (13) | −11.10% (11) | +6.96% (13) |
| 1 | 64 | 0 | Open | watchbusy | +72.70% (17) | −21.62% (11) | — | — | +72.70% (17) |
| 1 | 64 | 4 | Open | watchbusy | −4.29% (4) | +13.14% (5) | +0.42% (9) | −1.38% (9) | −0.95% (8) |
| 1 | 64 | 4 | 2000 | watchbusy | +0.01% (11) | +2.36% (9) | +2.49% (12) | +4.59% (8) | +2.28% (12) |
| 32 | 16 | 0 | Open | watchbusy | −1.55% (8) | −5.40% (9) | — | — | −1.55% (8) |
| 32 | 16 | 4 | Open | watchbusy | −6.65% (7) | +22.07% (7) | −4.22% (8) | −2.74% (10) | −6.43% (7) |
| 32 | 64 | 0 | Open | watchbusy | +2.34% (11) | −7.22% (10) | — | — | +2.34% (11) |
| 32 | 64 | 4 | Open | watchbusy | +2.19% (10) | −4.25% (11) | +0.41% (9) | −2.46% (10) | −0.96% (8) |

With no readers, 32 writers on a single path benefited
in 35 of the 36 throughput pairs. With four readers and
64 KiB chunks on the same path, the median pair lost 4.29%
of PUT throughput and write p99 rose 13.14%. On 32 paths
with four readers and 16 KiB chunks, PUT p99 rose 22.07%.
The median increase was 3.50% for that last case in
the first six pairs and 70.39% in the later 12.

We kept the four-permit default at this checkpoint.
Improving the rate of competing writes alone did not give
a consistent improvement with readers. The latest test
[against the original](README.md#more-writers-on-one-path-and-1000-independent-drives)
also missed 25×. The paired journal runs isolate the effect
of this queue change better than comparing separate sessions.
