# Request performance and reliability

In [six rounds on 1,000 separate drives](benchmarks/mixed-drives-20261214/README.md#more-writers-on-one-path-and-1000-independent-drives)
an experimental writer queue with the opt-in local journal
delivered **19,825 HTTP operations/s** on macOS loopback.
The original defaults reached 1,132/s and SQLite WAL reached
3,141/s. That gives the journal **17.51×** the original
rate overall, 20.45× during the first two seconds and
14.73× with setup included. Median p99 fell from
3,972 to 277 ms. All six full runs missed 25×. Only one
met the target in the first two seconds.

The larger queue helped [32 writers on the same uncapped path](benchmarks/mixed-drives-20261214/allocation-checks.md#thirty-two-writers-on-the-updated-journal).
At 64 KiB chunks, median PUT throughput increased from 4,822 to
8,391/s compared with the previous journal, and p99 fell from
11.83 to 10.88 ms. With four readers, PUT p99 sometimes rose.
On [1,000 capacity-limited drives](benchmarks/mixed-drives-20261214/allocation-checks.md#sustained-use-with-the-per-drive-counter),
where each client had one outstanding request, the median paired
rate changed by −0.34% over 216 cycles. The mixed workload's
gain over the original comes mostly from earlier storage changes.
We [kept the original queue length](benchmarks/mixed-drives-20261214/allocation-checks.md#repeating-the-replacement-tests-with-two-builds)
after repeating the 32-writer comparisons with readers.

In [six rounds on 1,000 separate drives](benchmarks/mixed-drives-20261214/README.md#checking-for-shutdown-during-uploads)
the revised upload handler with the opt-in local journal
delivered **33,529 HTTP operations/s** on macOS loopback.
The original defaults reached 1,031/s and SQLite WAL reached
5,423/s. That gives the journal **32.53×** the original
rate overall, 26.22× during the first two seconds and
25.06× with setup included. Median p99 fell from
4,352 to 76 ms. The journal cleared 25× in
6 of 6 full runs and in both timing windows in 5 of 6.
The [comparison on identical storage](benchmarks/mixed-drives-20261214/allocation-checks.md#releasing-request-headers-and-allocation-size)
separates the effect of the HTTP changes. They reduced the
median paired bytes requested per operation by 15.68% and
sampled peak RSS by 3.38%. In ordinary release runs the
[throughput change](benchmarks/mixed-drives-20261214/allocation-checks.md#waits-and-early-header-release-on-1000-drives)
was +7.77% over 36 cycles per drive and −0.60% over
[216 cycles](benchmarks/mixed-drives-20261214/allocation-checks.md#rechecking-the-shutdown-queue-under-sustained-load).

In [six rounds on 1,000 private drives](benchmarks/mixed-drives-20261214/README.md#testing-the-wider-http-receive-window-against-the-original)
the local journal with an experimental HTTP/1 read limit
delivered **37,801 HTTP operations/s**, or **36.19×**
the original defaults. It cleared 25× in both the full test
and the first two seconds in five of six rounds. All 6,000
matched drive completions cleared 25×. Median p99
fell from 4,280 to 64 ms. The
[comparison with the same storage code](benchmarks/mixed-drives-20261214/allocation-checks.md#throughput-and-progress-on-individual-drives)
isolates the effect of that read limit. Over 16 pairs, it
lowered sampled peak RSS by 3.10% and throughput by 0.34%
in the median pair. We held back both read limits after
[repeating the 32-writer tests](benchmarks/mixed-drives-20261214/allocation-checks.md#repeating-the-writer-cases-that-slowed-down).
The wider limit delayed paced writes to one path, and the
smaller one slowed writes to separate paths with four readers.

In a [36-cycle repeat](benchmarks/mixed-drives-20261214/README.md#repeating-the-36-cycle-test-after-the-reader-retry)
with the HTTP and storage changes through `8c494ffa`, the local
journal delivered **23,246 HTTP operations/s**, or **15.05×**
the original defaults. All three rounds missed 25×. The original
server reached 1,545/s and SQLite WAL reached 6,751/s. At that
original rate, 25× would require about 38,625 operations/s.

In an earlier session the [local journal with a smaller cache](local-journal.md#smaller-cache-for-1000-drives)
handled **34,735 HTTP operations per second** in the 648,000-request
test with **1,000 clients on 1,000 private drives**. The original
server handled 1,074 and the updated SQLite WAL server handled
10,748. Median journal throughput was **32.33× the original**. The [paired measurements](benchmarks/mixed-drives-20261214/README.md#rechecking-the-smaller-cache-against-the-original)
show where the improvement fell short of 25×.

Each client issued equal numbers of PUTs, verified GETs and
DELETEs on eight rotating paths. The test checked access denials
across drives and reopened every drive in a new server process.
The table includes these four repeats and [four earlier sessions](#local-journals-on-1000-drives).
All eight used the same original executable and the same workload.

| Updated build | Replies per run | Original defaults | Updated SQLite WAL | Updated local journal | Journal gain | Lowest paired gain |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `journalprivate` | 108,000 | 1,139/s | 19,163/s | 40,726/s | **35.76×** | 35.02× |
| `journalprivate` | 648,000 | 1,127/s | 19,315/s | 37,164/s | **32.99×** | 29.17× |
| `journalbatch` | 108,000 | 1,262/s | 13,587/s | 32,952/s | **26.10×** | 22.76× |
| `journalbatch` | 648,000 | 963/s | 8,689/s | 17,169/s | **17.84×** | 16.95× |
| `journalhandover`, A | 108,000 | 1,162/s | 7,921/s | 34,368/s | **29.58×** | 22.02× |
| `journalhandover`, A | 648,000 | 1,102/s | 6,559/s | 29,540/s | **26.82×** | 21.05× |
| `journalhandover`, C | 108,000 | 1,006/s | 14,238/s | 34,555/s | **34.36×** | 22.57× |
| `journalhandover`, C | 648,000 | 1,074/s | 10,748/s | 34,735/s | **32.33×** | 28.24× |
| `fullgrace`, C | 108,000 | 1,545/s | 6,751/s | 23,246/s | **15.05×** | 14.68× |
| `checkwiresockwide`, C | 108,000 | 1,045/s | 5,500/s | 37,801/s | **36.19×** | 32.40× |
| `waitopen`, C | 108,000 | 1,031/s | 5,423/s | 33,529/s | **32.53×** | 28.75× |
| `watchbusy`, C | 108,000 | 1,132/s | 3,141/s | 19,825/s | **17.51×** | 15.39× |

**Setting C** requests page reuse after 64 KiB and uses a 768 KiB
cache per drive. **Setting A** waits for 256 KiB and uses a 1 MiB
cache. With C on `journalhandover`, eight of nine pairs reached
25× both overall and in the early interval when all clients were
still active. Including startup and setup gave 27.59× for short
runs and 30.94× for long runs. The p99 request latency fell from
4,540 to 73 ms and from 4,059 to 196 ms, respectively. In the slowest short
pair the gain was 22.57× overall and 15.96× in the first two seconds.

The first nine pairs cleared 25× over the full run and during
the interval when all clients were active. In the [second
session](benchmarks/mixed-drives-20261214/README.md#repeating-the-three-server-comparison)
two of six short pairs and none of three long pairs cleared both.
The [third session](benchmarks/mixed-drives-20261214/README.md#original-defaults-sqlite-wal-and-paired-checkpoints)
used [paired checkpoints](local-journal.md#paired-checkpoints-for-small-drives)
in `journalhandover`. Five of six short pairs and two of three long
pairs cleared both checks. Overall p99 fell from 3,777 to 81 ms on
the short runs and from 4,073 to 266 ms on the long runs. Including
startup and setup gave 23.22× and 25.78× respectively. The
[individual results](benchmarks/mixed-drives-20261214/journal-hand.csv)
include the misses.

These rates count completed HTTP operations on macOS loopback. They
include client work and storage waits. They do not measure device
IOPS or the network latency of 1,000 remote machines. The target
workload uses mixed sizes and a separate token file per drive.

**Storage choice matters.** The journal uses one owner per drive
on a Unix host. It needs a private local filesystem with working
file locks, atomic rename and fsync. It is an explicit choice with a
[separate format and import procedure](local-journal.md#import-a-stopped-sqlite-drive).
Existing SQLite configurations keep their original journal policy.
WAL had faster GETs than this journal on the mixed workload.

The figures above cover specific builds. Subsequent
[allocation measurements](#allocation-costs-with-1000-separate-drives)
and [cache contention tests](#cache-memory-when-many-readers-miss-together)
track memory per drive, pending copies and throughput separately.
A resident cache count alone missed more than 1 GiB of process
memory in the 32-reader test.

With [1,000 open HTTP uploads](benchmarks/mixed-drives-20261214/allocation-checks.md#when-to-allocate-the-http-write-buffer),
the server keeps the full admission charge while allocating the
HTTP buffer as data arrives. The chunk writer needs scratch
space only for a partial chunk. At 64 KiB the two changes took
live Rust allocations before the first body byte from 185.70 to
60.71 MiB. With the filesystem change alone they were 123.20
MiB. While clients waited to send the last 113 bytes, releasing
the HTTP buffer cut live allocations from 226.39 to 163.44 MiB.
These tests allowed all 1,000 uploads to reserve space. They
checked that interrupted uploads preserved the original file and
that committed uploads survived restart. Resident memory varied
with the chunk size and the host. [Repeated release tests](benchmarks/mixed-drives-20261214/allocation-checks.md#testing-upload-buffer-changes-without-allocation-counters)
did not establish a throughput gain from the HTTP change.

### SQLite comparisons

The first [six WAL comparisons](#original-defaults-versus-wal)
gained 16.56×. A [repeat with storage checks](#repeating-the-comparison-with-storage-checks)
reached 14.22×, below the earlier 15× target. In that repeat
overall p99 fell from 3,933 to 179 ms.

| Workload at 1,000 drives | Original defaults | Updated defaults | Updated with WAL | WAL gain vs original defaults |
| --- | ---: | ---: | ---: | ---: |
| [Equal mix, storage checks](#repeating-the-comparison-with-storage-checks) | 1,119 | 7,176 | 15,909 | 14.22× |
| [216 cycles with storage checks](#repeating-the-comparison-with-storage-checks) | 1,103 | 6,201 | 15,835 | 14.36× |
| [Equal mix, first six pairs](#original-defaults-versus-wal) | 1,136 | 8,028 | 18,810 | 16.56× |
| [Same mix, 216 cycles per drive](#longer-comparison-with-the-same-mix) | 1,126 | 6,459 | 17,307 | 15.38× |
| [75% reads, earlier build](#release-comparison-with-1000-private-drives) | 3,684 | 18,615 | 32,222 | 8.75× |
| [4 KiB files, 16 KiB chunks](#earlier-4-kib-comparison) | 1,225 | 4,196 | 20,140 | 16.44× |
| [4 KiB files, 64 KiB chunks](#keeping-all-1000-drives-active) | 1,182 | 8,236 | 22,301 | 18.87× |
| [128 KiB files](#larger-files-and-additional-writers) | 466 | 5,944 | 6,861 | 14.71× |
| [4 KiB files, 216 cycles per drive](#sustained-mixed-requests) | 1,147 | 5,583 | 23,910 | 20.85× |

**Baseline matters.** The original server uses rollback journals on
new databases. The updated server also defaults to rollback and
reached 6.41× in the repeat. WAL is an explicit, persistent
setting. In an earlier test with WAL already enabled on both builds,
the gain was
1.12× for mixed sizes, 1.11× with 75% reads and
[2.08× for 4 KiB files](#isolating-the-changes).
Keeping rollback journals on both builds missed 5× in some runs.
The mixed-size test at 32 separate drives reached 3.81× with WAL.

For [32 writers on one drive](benchmarks/mixed-drives-20261214/README.md#repeating-the-32-writer-test-with-the-same-release),
the `journalhandover` comparison measured **2,230 to 8,649 PUTs/s**
with 64 KiB chunks and page reuse on macOS. PUT p99 fell from
24.73 to 7.38 ms. The append-only comparison showed a small
p99 regression at that chunk size, from 35.45 to 36.52 ms.
The [SQLite comparison](#repeating-the-writer-test-on-both-systems)
with 16 KiB chunks gave 1,138 to 3,145 PUTs/s on macOS and
442 to 1,371 in the Linux container. The [publication locks
and redundant flush](#where-writers-waited) added to the queue
for block commits. The [concurrent read tests](#reading-a-file-while-32-writers-replace-it)
also caught and verified fixes for mixed file contents and
mismatched response headers.

With the later [worker timings](benchmarks/mixed-drives-20261214/allocation-checks.md#where-the-32-writers-wait),
32 writers on separate files shared metadata syncs. Writers
on one file waited for that path's lock through the ETag lookup.
With [1,000 private drives](benchmarks/mixed-drives-20261214/allocation-checks.md#queue-delays-on-1000-drives),
the delay between dispatch and an available metadata worker
was far longer than the time spent doing the job itself.

For local SQLite storage see the
[1,000-drive setup](serve-http-runbook.md#one-thousand-clients-with-separate-drives),
[storage after deletes](#storage-after-deletes) and
[reproduction commands](#reproduction). See also the tests of
[simultaneous starts](#reconnecting-1000-http-clients),
[credential rotation](#rotating-credentials-on-1000-drives),
[lock contention](#isolation-under-lock-contention) and
[signed QUIC sessions](#quic-clients-with-separate-drives).

## What changed

An 8 MiB fixed-size write spent 28% less time preparing its block layout in
the local test below. Separate regression tests reproduced stalled downloads,
truncated reads and a cancelled QUIC write that the server had already committed.

| Path | Work avoided or failure handled | Regression check |
| --- | --- | --- |
| [Write queue handoff](benchmarks/mixed-drives-20261214/README.md#recovering-a-write-queue-when-a-worker-never-starts) | A background worker can be dropped before it runs. The handoff releases the queue and reports cancellation to waiting callers. | Stop the runtime before the first poll. Check that the waiting unlink fails, the revision stays unchanged and the next unlink succeeds. |
| [Drive ownership](benchmarks/mixed-drives-20261214/README.md#lease-checks-during-slow-storage-operations) | An interrupted renewal keeps its exact provider reply for a fresh validation. Lease checks and release share one lock. | Cancel checks during renewal and reacquisition. Race shutdown with route checks. Verify a new owner can still fence out an old one. |
| [Local journals](../providers/mount-rs-journal/src/lib.rs) | Shared workers sync each drive's block writes and journal only the changed inodes. Checkpoints bound replay. An optional scan recycles unreferenced pages. | Interrupt writes to new and reused pages. Check leases, volume IDs, readback after recovery and the live blocks held by open handles and unfinished uploads. |
| [HTTP uploads and listings](../transports/mount-rs-http/src/server.rs) | A small buffered write to a temporary sibling no longer reserves a second 8 MiB buffer. Large transport frames are split across writes. A listing stops encoding as soon as the JSON byte limit would be exceeded. | Check retained capacity, declared lengths, escaped names and an encoder that must never run after overflow. |
| [HTTP downloads](../transports/mount-rs-http/tests/http_integration.rs) | Storage reads, close and waits for space in the response queue have deadlines. The last chunk waits for close. Timed-out and cancelled downloads keep a bounded slot during cleanup. Logs distinguish status from body completion. | Block or fail close on full, empty, conditional and range requests. Drop a body, inject early EOF and check counters, slot recovery and the number of close attempts. |
| [WebDAV downloads](../transports/mount-rs-webdav/src/server.rs) | Dropping the HTTP body wakes a stalled read. The buffer is capped at the requested length. WebDAV and HTTP hand off the final buffer without copying it. | Disconnect a loopback client during a blocked read and check for close before server shutdown. |
| [HTTP publication](../transports/mount-rs-http/tests/http_integration.rs) | The chunked filesystem stages a streamed PUT through a symbolic link until commit. | Interrupt the body and reject a stale ETag. Check the link and target and require exactly one new revision for a successful replacement. |
| [WebDAV overwrites](../transports/mount-rs-webdav/tests/webdav.rs) | Refuse COPY and MOVE that would remove a source ancestor before copying the data. | Try the parent, root and paths through directory links. Verify source and sibling contents after each refusal. |
| [S3 writes](../transports/mount-rs-s3/tests/gateway.rs) | Writers serialize at publication and overlapping uploads reserve staging space on the same driver. | Pause a conditional PUT across an overwrite, overlap two bucket aliases and change a copy source between stat and open. |
| [Key-value saves](../filesystems/mount-rs-kv/src/lib.rs) and [persisted snapshots](../filesystems/mount-rs-persist/src/lib.rs) | A cancelled flush keeps its dirty buffer. Interrupted snapshots remain unhealthy until a confirmed save covers them. | Cancel while waiting and during the store call. Race a path truncate with an open, write and last close. |
| [S3 gateway](../transports/mount-rs-s3/src/session.rs) | Buffered reads fill the result directly. Early EOF fails a full or ranged GET, including embedded streams. Buffered reads and writes attempt close even on driver errors. | Deliver three of six bytes. A range inside the prefix succeeds, a longer range fails and the HTTP adapter reports truncation once. |
| [QUIC client](../crates/mount-rs-remote-client/src/connection.rs) | Cancellation during an exchange that can change server state closes the connection. Stateless queries and positioned reads can be abandoned independently. | Abort a caller after commit on both write paths, verify exactly one commit and reject further use. Also cancel renewal with a caller queued behind it. |
| [QUIC server](../crates/mount-rs-service/src/transfer.rs) | Small handshake responses use a smaller reservation. Requests can wait briefly for a global operation slot while renewal retains its own capacity. | Cancel a queued request, check every permit, exceed the data-stream limit on one connection and renew during a burst. |
| [Drive grants](../crates/mount-rs-service/src/dispatch.rs) | A shared, immutable catalog can reuse ordered grant IDs by partition and drive. Sign-in checks each grant at most once per candidate issuer policy after signature verification. | Change a client's claims and replace or remove a grant without incrementing the catalog revision. Check audit order with and without the index. |
| [Chunked filesystem](../filesystems/mount-rs-chunked/src/lib.rs) | A fixed-size write borrows whole chunks, preserves only partial edges and merges the ordered extent lists once. Previously it rebuilt and sorted the growing list for every chunk. | Compare 550 overwrites with a byte array, preserve holes and block offsets, test the largest file offset and fail the first put of a second batch. |
| [Batched changes](../filesystems/mount-rs-chunked/src/lib.rs) | Whole-file writes reuse prepared layouts and apply directly to the unpublished snapshot. Multiple creates in one directory can share its copied entries. | Force a parent timestamp overflow on create and a file timestamp overflow on replace. Check the complete inode map and next inode after each failure. |
| [HTTP publication](../transports/mount-rs-http/src/server.rs) | A lookup bucket holds weak references to gates keyed by drive and path. The gate covers the final precondition check, publication and ETag lookup. | Hold one gate and use a different key in the same bucket. Race writers using the same `If-Match` and require one winner. |
| [SQLite blocks](../providers/mount-rs-sqlite/src/storage.rs) | Grouped puts reuse statements and insert neighbouring keys. A successful transaction already satisfies the block publication barrier. | Read the whole group from another connection before an explicit flush. Force an insert error and check rollback. Check that an unfinished transaction still fails an explicit sync. |
| [SQLite startup](../providers/mount-rs-sqlite/src/storage.rs) | Create base tables and migrate the schema in one immediate transaction per database. | [Fail compatibility checks](benchmarks/mixed-drives-20261214/README.md#startup-and-setup) for block and metadata databases in both journal modes. Confirm that the failed transaction left no new tables or indexes. |
| [Snapshot saves](../filesystems/mount-rs-persist/src/lib.rs) | Mutations completed before one snapshot can share the same confirmed save. | Hold a save until 32 writers queue. Cancel and fail saves. Verify the last successful snapshot, health and counter saturation. |
| [Block cache](../filesystems/mount-rs-chunked/src/cache.rs) | A cold range read copies its slice from the provider buffer and moves that buffer into the cache. Waiting callers borrow the cached data. | Mix range and whole-block reads, cancel the first reader and check byte accounting against a provider returning an oversized allocation. |
| [SQLite read scheduling](../providers/mount-rs-sqlite/src/owner.rs) | During mixed traffic, the connection thread serves follow-up reads while gathering puts, before opening a transaction. | Queue a read and a normal job during gathering and verify their views of the data. Panic during a read and check that waiting callers receive errors. |
| [SQLite drives](../providers/mount-rs-sqlite/src/owner/pool.rs) | A bounded set of workers takes turns across independent connections. Idle drives keep their state without sleeping threads. | Block all writers, submit unrelated reads, cancel callers, poison one connection, drop the last handle during a job and verify that queued work drains. |
| [HTTP storage checks](../apps/mount-rs-cli/src/storage_check.rs) | Up to eight workers probe snapshot databases and host directories. On Unix the check avoids a second file descriptor whose close could release the database's locks. | Block a worker with 1,000 drives registered. Check recovery and overdue probes. Have a second process attempt to enter an active SQLite write transaction after a probe. |
| [Object-store blocks](../providers/mount-rs-object-store-blocks/src/lib.rs) | Concurrent reads share a verified download. A late subscriber to an upload gets its actual result even if no one was listening when the upload finished. | Cancel the first reader, corrupt a byte outside the requested slice, delete during a read, and subscribe after success or failure. |

Buffered fixed-size writes share the streamed writer's per-write limits of
64 concurrent puts and 8 MiB of chunk input per batch. A configured chunk
larger than 8 MiB runs alone. A failed batch can leave unreferenced immutable
blocks. Reclamation depends on provider support. File metadata still passes
through the existing flush and publication checks. Concurrent writers, provider buffers, transport
frames and the directory entry list all consume additional memory.

## Local measurements

On 14 December 2026 on macOS arm64, five paired release runs alternated
the order of the baseline (`d472ed84` with the timing test added) and the
new code. Each entry is the median of five run medians. Each run took 11
samples after warming the in-memory block store and verifying readback.
The single-chunk case averages 128 rewrites per sample.

| Input with 4 KiB chunks | Baseline | New |
| --- | ---: | ---: |
| 4 KiB | 8.79 µs | 8.59 µs |
| 512 KiB | 1.119 ms | 1.066 ms |
| 2 MiB | 4.788 ms | 4.364 ms |
| 8 MiB | 24.391 ms | 17.550 ms |

The test prepares a new layout from an empty file. Timed puts hash and
compare chunks already present in the warm store. The test excludes metadata
publication, persistence and network time. Small differences at 4 KiB need
more samples before drawing a conclusion.

### Concurrent range reads

Eight alternating pairs measured the [cache fill time](benchmarks/mixed-drives-20261214/cache-ranges.csv)
for eight concurrent readers of the last 64 bytes of a block. A one-entry
cache alternated between two blocks. The memory provider yielded once to
let the other readers join the same miss. The test checked all the slices,
one provider read per group and the retained byte count. Values are medians
of per-trial mean times. They include scheduling the futures on one thread.

| Block | Original (µs) | Updated (µs) | Speedup |
| ---: | ---: | ---: | ---: |
| 4 KiB | 4.20 | 3.47 | 1.21× |
| 16 KiB | 5.51 | 3.69 | 1.49× |
| 128 KiB | 22.55 | 5.76 | 3.92× |
| 1 MiB | 193.50 | 26.83 | 7.21× |

These timings isolate copying. Whole-block callers still need owned bytes.
The one-reader control for a full 1 MiB block took 45.29 µs before and
46.23 µs after. At 16 KiB it rose from 1.48 to 1.57 µs. Provider and
network latency can dominate both paths in a deployment.

### Object storage under concurrent reads and writes

The [object-store test](../providers/mount-rs-object-store-blocks/src/tests/reads.rs)
uses an in-memory provider and asks the runtime to delay each GET by
4 ms. The actual wait also includes timer and scheduling overhead. The
[results](benchmarks/mixed-drives-20261214/object-reads.csv) measure
local requests for 4 KiB slices of verified 16 KiB blocks. They isolate
the effect of overlapping requests. A real store will have different
bandwidth, request limits and latency.

| Work | Provider GETs before → after | Median time before → after |
| --- | ---: | ---: |
| 16 distinct cold blocks, eight trials | 16 → 16 | 118.94 → 16.14 ms |
| 32 concurrent readers of one cold block, eight trials | 32 → 1 | 11.38 → 7.71 ms |
| 32,768 cached ranges, four trials | 0 → 0 | 64.79 → 65.27 ms |

The provider issues up to eight range requests together. A process-wide
limit allows 32 additional concurrent requests. When those slots are
busy the next group proceeds serially. Readers of one block share a
download within the same store. Each reader checks its own bounds.
If the first reader cancels, a waiting reader can restart the fetch.

Two races and a stale cache entry were reproduced before the fixes.

- A writer joining an upload after finding its entry but before
  subscribing could receive a cancellation error even after a successful
  upload. The entry now retains either the confirmed result or the
  original error for a late subscriber.
- A read begun before deletion can still return its original bytes.
  It can no longer repopulate the cache after the deletion completes.
- If the provider reports that a block is already missing during
  deletion, the cache also discards its copy. Deletion still returns
  `ENOENT`.

```sh
./scripts/cargo-shared test --release --locked -p mount-rs-object-store-blocks \
  --lib object_read_latency -- --ignored --nocapture --test-threads=1
```

### Split-store HTTP checks

The SQLite split-store HTTP probe passed 50 checks including concurrent
writes, byte-for-byte reads, upload limits and restart. Its 32-worker load
phase now checks every read against the expected bytes and every write
against the acknowledged length. It reports p50, p95 and p99 for successful
requests. These timings include connection setup and response validation
and exclude time queued for a client worker.

### Walking a directory in pages

A page of ten names used to construct all 4,096 entries before
discarding 4,086 of them. The memory, SQLite snapshot and split-store
drivers now select names before looking up file types and copying
strings. They still check the size of the whole directory before
skipping internal uploads or names at or before the cursor. Drivers
using the default method still perform bounded enumeration.

The [HTTP walks](benchmarks/mixed-drives-20261214/README.md#directory-pages)
used a single persistent client and 4,096 files on macOS. The table
shows median wall time in milliseconds for the complete walk. Every
row includes JSON parsing and verification of all names.

| Files per page | Requests | Memory | In-memory split store | SQLite split store with WAL |
| ---: | ---: | ---: | ---: | ---: |
| 10 | 410 | 214.13 → 58.29 | 145.47 → 58.11 | 167.82 → 58.72 |
| 100 | 41 | 24.73 → 10.40 | 17.83 → 8.95 | 19.20 → 8.97 |
| 1,000 | 5 | 6.16 → 4.59 | 5.00 → 4.22 | 5.30 → 4.18 |
| Full listing | 1 | 3.96 → 4.03 | 3.77 → 3.79 | 3.84 → 3.74 |

At ten files per page the complete walk was 2.50–3.67× faster.
Single-response times changed by at most 0.10 ms. Each page still
scans the names. Choose a page size that fits the
response limit while keeping the number of round trips manageable.
The tests also removed the cursor entry and continued the walk,
exceeded the raw entry limit and checked recovery after removing the
extra entry.

### Buffered HTTP writes sharing one drive

Going from eight to 32 writers quadrupled the number of in-flight PUTs,
but the SQLite block database could still commit only one transaction at
a time. A redundant flush queued behind other commits. The HTTP lock table
also made two unrelated paths wait for each other. Concurrent block puts,
fewer index pages per transaction and eliminating the extra waits brought
32-writer p99 from **40.35 to 13.52 ms** in the short test against the
clean revision. Some queueing remains as the drive saturates.

#### Comparing the original server and reusable journals

The [first one-drive journal comparison](benchmarks/mixed-drives-20261214/README.md#queueing-on-a-single-drive)
used 1,024 PUTs per trial, each replacing 128 KiB on a
separate path per writer. Six trials per load ran on macOS
with no RAM block cache. At 32 writers, both throughput and
p99 improved in every pair at both chunk sizes.

| Chunk | Writers | Original PUT/s | Journal PUT/s | Original p99 | Journal p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 16 KiB | 8 | 802 | 5,751 | 13.03 ms | 2.39 ms |
| 16 KiB | 32 | 1,161 | 6,167 | 50.19 ms | 8.64 ms |
| 64 KiB | 8 | 1,642 | 7,392 | 7.69 ms | 1.95 ms |
| 64 KiB | 32 | 2,392 | 9,165 | 24.02 ms | 6.05 ms |

Even with the journal, quadrupling concurrency at 64 KiB
added only 24% throughput. Each writer waits for its block
batch to sync and its metadata to publish. When throughput
changes little, the extra work queues. With one outstanding
request per client, the implied average time at saturation
is 8 / 7,392 or 1.08 ms per write, rising to 32 / 9,165 or
3.49 ms. The p99 values in the table measure the tail
directly.

When all writers competed for **the same path** and four
clients read it, the original returned a mix of versions to
each of the 24 readers over six trials. The updated server
verified 12,913 timed reads and the final version after each
restart. Median throughput was 2,307 PUTs/s and 4,832 GETs/s.
This case serializes publication on one path.

#### Clean revision and integrated server

Each writer repeatedly overwrote its own file on one drive with random
128 KiB payloads and 16 KiB chunks. The client kept a warmed HTTP/1.1
socket per writer. Each row gives median throughput and the median of
per-trial latency percentiles. The two builds alternated order, using
identical payloads within a pair. The total number of PUTs per trial is
shared across all writers. See the `settled` rows in the
[individual trials](benchmarks/mixed-drives-20261214/single-drive-final.csv).

| Writers | PUTs | Pairs | PUTs/s | p50 (ms) | p95 (ms) | p99 (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 256 | 8 | 268 → 885 | 3.62 → 1.10 | 4.34 → 1.32 | 5.37 → 1.59 |
| 8 | 256 | 8 | 906 → 2,335 | 8.74 → 3.29 | 10.23 → 4.15 | 10.71 → 4.64 |
| 32 | 256 | 8 | 1,316 → 3,137 | 20.45 → 9.42 | 27.41 → 12.40 | 40.35 → 13.52 |
| 32 | 1,024 | 6 | 1,211 → 3,170 | 22.91 → 9.72 | 31.86 → 12.24 | 47.94 → 13.04 |

Throughput and p99 improved in all 30 write-only pairs against the
unmodified revision. In a separate six-pair comparison against a build
with the single-drive improvements already applied, the integrated
server was close at 32 writers and 1,024 PUTs. Throughput rose from
3,243 to 3,263 PUTs/s and p99 rose from 13.59 to 13.90 ms.

Four additional clients repeatedly read separate files on that drive.
An [earlier build](benchmarks/mixed-drives-20261214/single-drive.csv)
traded GET throughput for faster writes, dropping from 3,524 to 2,521
GETs/s with 128 KiB PUTs in six pairs. The integrated build limits the
size of a transaction during overlapping reads and adapts the time spent
serving follow-up reads. For 512 PUTs this raised GET throughput and
reduced GET p99 in five of six pairs. All six raised PUT throughput.

| PUT size | Block size | PUTs | Pairs | PUT/s | PUT p99 (ms) | GET/s | GET p99 (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 KiB | 64 KiB | 2,048 | 6 | 5,399 → 7,760 | 8.58 → 6.11 | 4,612 → 4,757 | 3.00 → 2.28 |
| 128 KiB | 16 KiB | 512 | 6 | 1,184 → 1,864 | 47.34 → 20.92 | 3,441 → 5,479 | 3.14 → 2.10 |
| 128 KiB | 16 KiB | 1,024 | 8 | 1,096 → 1,818 | 51.35 → 27.76 | 3,182 → 5,379 | 3.45 → 2.45 |
| 1 MiB | 16 KiB | 128 | 4 | 86 → 225 | 389.75 → 147.87 | 5,753 → 5,851 | 1.85 → 2.69 |
| 1 MiB | 64 KiB | 128 | 6 | 222 → 240 | 154.03 → 139.86 | 4,238 → 6,271 | 2.12 → 2.10 |
| 1 MiB | 1 MiB | 128 | 4 | 425 → 434 | 88.91 → 83.54 | 1,798 → 1,766 | 8.01 → 6.56 |

The 4 KiB test read 4 KiB files. The others read 16 KiB. Large writes
still expose trade-offs. With 16 KiB blocks, GET p99 increased in all
four pairs of 1 MiB uploads. With 1 MiB blocks GET p50 rose from 0.76
to 2.13 ms. Across all integrated comparisons with the clean revision,
the client verified 75,264 PUTs, 170,231 timed GETs and 3,216 final files.

#### Repeating the writer test on both systems

The [136-run repeat](benchmarks/mixed-drives-20261214/writer-repeat.csv)
uses the server with the updated listener. Each cell compares the clean
revision with the updated server. The 128 KiB PUTs used 16 KiB chunks
and separate files on one drive. Both servers used their default
rollback journals. Rates and p99 latencies are medians across six
alternating pairs at 32 writers and four pairs otherwise.

| Writers | PUTs per trial | macOS PUTs/s | macOS p99 (ms) | Linux PUTs/s | Linux p99 (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 256 | 244 → 841 | 5.49 → 2.16 | 61 → 237 | 22.82 → 6.24 |
| 8 | 512 | 789 → 2,044 | 12.77 → 5.74 | 236 → 577 | 45.03 → 20.60 |
| 32 | 1,024 | 1,138 → 3,145 | 50.33 → 14.48 | 442 → 1,371 | 110.87 → 32.11 |
| 64 | 1,024 | 1,262 → 3,215 | 64.63 → 23.37 | 577 → 1,368 | 132.74 → 56.67 |

At 32 writers the updated server was faster and had lower p99 in
all 12 pairs. With 64 writers, macOS gained 2% throughput over 32
and the Linux container gained none. The added requests mostly
queued. Adding four readers to 32 writers and running 512 PUTs
reduced write throughput on both systems. With the changes, macOS
went from 1,024 to 1,741 PUTs/s and 2,575 to 4,550 GETs/s. Linux
went from 424 to 693 PUTs/s and 891 to 1,164 GETs/s.

The best journal choice for an isolated busy drive varied by host.
With WAL on both builds, the 32-writer test on macOS went from
1,351 to 1,867 PUTs/s and 43.74 to 23.37 ms p99. In the Linux
container it went from 897 to 1,671 PUTs/s and 61.79 to 24.75 ms.
Using rollback on the clean build and enabling WAL on the updated
build gave 1,078 to 1,855 PUTs/s on macOS and 415 to 1,614 on Linux.

#### Where throughput levels off

The [final sweep](benchmarks/mixed-drives-20261214/writer-journals.csv)
(`guardwriters`) compared the unmodified revision with the updated
server. The 100 trials covered 118,784 PUTs and 51,734 timed GETs.
After restart the test checked all 3,016 winning files. The write-only
results below use separate files on one drive, 128 KiB PUTs, 16 KiB
chunks and rollback journals.

| Writers | PUTs per run | Pairs | Clean → updated PUTs/s | p50 (ms) | p95 (ms) | p99 (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 256 | 4 | 266 → 858 | 3.63 → 1.11 | 4.46 → 1.50 | 5.75 → 2.21 |
| 8 | 512 | 4 | 871 → 2,172 | 9.06 → 3.34 | 10.98 → 4.82 | 14.56 → 12.49 |
| 32 | 1,024 | 6 | 1,182 → 3,156 | 23.02 → 9.71 | 32.06 → 13.04 | 47.64 → 14.48 |
| 64 | 1,024 | 4 | 1,363 → 3,017 | 47.29 → 20.84 | 54.14 → 24.55 | 56.70 → 26.13 |

At **32 writers**, throughput rose **2.67×** and p99 fell **70%**.
Every pair improved. The slowest p99 on the updated server was 17.82 ms,
below the fastest original p99 of 46.35 ms. Doubling concurrency to
64 writers cost 4.4% of throughput and raised p99 by 80%. The block
database on that drive still commits transactions serially.

With 32 writers and four extra readers requesting separate 64 KiB files
during 512 PUTs, PUT throughput rose from 1,075 to 1,760/s and GET
throughput from 2,561 to 4,642/s. PUT p99 fell from 49.3 to 22.8 ms
and GET p99 from 7.40 to 2.79 ms.

At 4 KiB with 64 KiB chunks, 32 writers and no readers, throughput rose
from 6,607 to 10,107 PUTs/s and p99 fell from 7.11 to 4.73 ms. With
four readers the updated server reached 7,759 PUTs/s and 4,874 GETs/s,
up from 5,413 and 4,620 respectively. These comparisons used rollback
journals. With WAL already enabled on both builds, four readers and
32 writers, median PUT throughput fell from 8,621 to 8,557/s. GETs
rose from 2,661 to 2,781/s but GET p99 rose from 4.54 to 5.10 ms.

The earlier 32-writer comparisons at 128 KiB without readers reached
3,199 PUTs/s after the range-read work, 3,309 in `endwriters` and
3,278 in `stablewriters`. The latter included the GET version fix.
Five of its six pairs improved p99. One rose from 49.32 to 73.43 ms.

#### Reading a file while 32 writers replace it

In a [repeat with four readers](benchmarks/mixed-drives-20261214/allocation-checks.md#checking-the-two-halves-of-a-get-during-replacement)
the original server returned 4,213 mixed bodies and another
360 ETag mismatches in 38,567 GETs. All 22,654 GETs on the
updated SQLite WAL and journal profiles passed. The
[writer-only comparison](benchmarks/mixed-drives-20261214/allocation-checks.md#replacing-a-shared-file-on-the-original-server-and-the-journal)
on one path went from 368 to 5,622 PUTs/s with 64 KiB
chunks and 32 writers. Median p99 fell from 122.20 to
8.70 ms. Increasing the number of writers from eight to 32
on this journal raised p99 fourfold with little improvement
in throughput.

The original server could send **HTTP 200 and the correct length with
bytes from two different writes**. Each 64 KiB read looked up the live
layout again. The inode could stay the same while the extent list
changed between frames. The split store now retains the selected inode
leaf for a download. MemoryFs shares its data and copies on modification.
Neither holds a write gate while the client consumes the response.
Explicitly opened ordinary handles keep seeing changes.

For a split-store download, the active handle keeps one inode layout
alive. A regression test replaced a file twice and ran block reclamation
between response frames. Before the fix only the current block survived.
All five blocks needed by the current and two earlier versions now survive
until the last reader of each version closes or drops the handle. This
applies to providers that support scoped reconciliation. In MemoryFs an
explicit close releases the old allocation even if the caller retains the
closed handle. A failed open at descriptor exhaustion no longer creates
or truncates a file or leaks a reference.

The [paired trials](benchmarks/mixed-drives-20261214/writer-versions.csv)
used one drive and one path. Each of four readers compared every GET
against complete random payloads, including the warm-up version.
After the last PUT all writers had to agree on one writer's final
payload. A new server process had to return those exact bytes.

| File size | Upload path | Pairs | Clean trials passing | Fixed trials passing | Fixed PUT/s | Fixed GET/s | Fixed PUT / GET p99 (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 128 KiB | Buffered | 4 | 0 | 4 | 707 | 4,559 | 59.56 / 1.58 |
| 128 KiB | Streamed | 4 | 0 | 4 | 442 | 4,847 | 85.97 / 1.41 |
| 4 KiB | Buffered | 4 | 4 | 4 | 1,104 | 11,169 | 31.69 / 0.68 |
| 4 KiB | Streamed | 4 | 4 | 4 | 1,098 | 10,950 | 32.31 / 0.68 |

In the final comparison (`guardfile`), all four readers on the clean
build stopped at a full-length, invalid 128 KiB response in each
trial, for 32 observed errors. The fixed server passed 35,807 timed
128 KiB GETs and 82,171 timed 4 KiB GETs. The earlier `pinfile`
comparison found the same failure in all eight clean trials. The CSV
leaves rates and latency blank when verification failed.

The small controls stayed within one frame. Clean GET throughput was
11,386/s buffered and 11,211/s streamed, slightly faster than on the
updated build. Without readers, 32 writers replacing a single 128 KiB
file went from 285 to 1,010 buffered PUTs/s and p99 from 126 to 40 ms.
Streaming the same payload gave 611 to 730 PUTs/s and p99 of 60 to
53 ms. The separate-file streaming control gave 706 to 727 PUTs/s.
Publishing one path still serializes its precondition check, update
and tag lookup.

To reproduce, use `scripts/serve-http-e2e.py --write-profile --same-file
--writers 32 --readers 4 --writes 512 --trials 4 --put-bytes 131072
--read-bytes 131072 --chunk-bytes 16384` followed by the binary and
a temporary directory. Add `--buffer-bytes 16384` to stream uploads.
With `--baseline` pointing to the clean revision, the script exits with
a failure if either build returns an invalid version.

**Concurrent HEAD requests.** Even with GETs fixed, a separate lookup
for the entity tag let a replacement land between the size and tag
lookups. The split-store driver now returns both from the same inode
version. This also applies to the HTTP precondition check. Other
drivers with content tags need to implement `stat_with_content_tag`
for the same guarantee.

In [four alternating pairs](benchmarks/mixed-drives-20261214/head-versions.csv)
32 writers alternated between 4 and 12 KiB versions on one path while
eight readers issued HEAD requests. Each run recorded the entity tag
and size of every successful PUT, checked every HEAD against those
pairs and verified the final GET. Before the combined lookup
(`pinned1`), 107 of 230,096 HEAD responses paired a tag with the wrong
length. After it (`guarded1`), all 227,563 matched.

#### Journal choice with 32 writers

The `finalwriters` [paired trials](benchmarks/mixed-drives-20261214/writer-journals.csv)
compare journal modes **after grouping block reads**. The test also
reopened every drive in another process and verified the last bytes
of all 32 files. Across 88 server runs it checked 88,064 PUTs, 61,395
timed GETs and 2,816 files after restart. In each cell the clean
revision comes first. Rates are operations per second. Latencies are
median p99 in milliseconds.

| Work per trial | Journal, clean → updated | PUT/s | PUT p99 | GET/s | GET p99 |
| --- | --- | ---: | ---: | ---: | ---: |
| 1,024 PUTs | Rollback → rollback | 1,155 → 3,213 | 49.9 → 12.8 | — | — |
| 1,024 PUTs | Rollback → WAL | 1,171 → 2,062 | 48.3 → 21.6 | — | — |
| 1,024 PUTs | WAL → WAL | 1,533 → 2,096 | 38.8 → 20.9 | — | — |
| 512 PUTs with readers | Rollback → rollback | 1,116 → 1,810 | 47.8 → 20.2 | 2,619 → 4,858 | 7.93 → 2.16 |
| 512 PUTs with readers | Rollback → WAL | 1,106 → 1,519 | 48.2 → 31.0 | 2,629 → 3,256 | 7.20 → 8.37 |
| 512 PUTs with readers | WAL → WAL | 1,491 → 1,483 | 34.4 → 29.9 | 1,644 → 3,394 | 11.6 → 8.34 |
| 2,048 small PUTs with readers | Rollback → rollback | 5,547 → 7,793 | 8.46 → 6.07 | 4,680 → 4,747 | 2.90 → 2.34 |
| 2,048 small PUTs with readers | Rollback → WAL | 5,369 → 8,356 | 8.75 → 8.48 | 4,617 → 2,755 | 3.04 → 4.91 |

The first six rows use 128 KiB PUTs with 16 KiB chunks, six pairs
each. The four readers fetch separate 64 KiB files. The final two
rows use 4 KiB PUTs and GETs with 64 KiB chunks, four pairs each.
Enabling WAL on the updated server (`--wal`) also puts these two
databases on a worker pool. When WAL is already on disk
(`--existing-wal`), both servers keep dedicated workers here.
With 128 KiB PUTs the default rollback mode was faster on one busy
drive. With 4 KiB PUTs enabling WAL raised write throughput at a
substantial cost to readers.

#### SQLite block pages with 32 writers

On one busy drive, the size of the pages written to the WAL mattered
more than the size of the write batches. In [58 diagnostic runs](benchmarks/mixed-drives-20261214/wal-writers.csv)
increasing the automatic checkpoint threshold from 1,000 to 8,192
pages raised the median PUT p99 from 23 to 69 ms with no throughput
gain. Skipping the short wait to gather concurrent reads helped PUTs
under mixed load but cut the four readers from 3,160 to 427 GETs/s.
Both configurations retain read grouping, full synchronous commits and
separate databases for metadata and blocks.

After [80 page and checkpoint trials](benchmarks/mixed-drives-20261214/wal-writer-pages.csv),
the [repeat tests](benchmarks/mixed-drives-20261214/wal-writer-sizes.csv) ran
with four payload and chunk combinations on macOS. Each cell compares
the same WAL server with 4 KiB pages and 1,000-page checkpoints against
16 KiB block pages and 256-page checkpoints. These are medians. The
last column gives block database size after shutdown for the write-only runs.

| PUT / chunk | Readers | PUT/s | PUT p99 (ms) | GET/s | GET p99 (ms) | MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 128 / 16 KiB | 0 | 2,050 → 3,740 | 20.9 → 10.9 | — | — | 132.8 → 144.8 |
| 128 / 16 KiB | 4 | 1,510 → 2,564 | 29.0 → 16.6 | 3,108 → 4,216 | 8.6 → 4.5 | — |
| 128 / 64 KiB | 0 | 2,214 → 4,205 | 19.4 → 10.2 | — | — | 129.2 → 132.2 |
| 128 / 64 KiB | 4 | 1,602 → 2,929 | 27.6 → 14.5 | 3,197 → 4,503 | 8.4 → 4.0 | — |
| 16 / 64 KiB | 0 | 8,227 → 9,525 | 10.8 → 7.1 | — | — | 33.2 → 36.2 |
| 4 / 64 KiB | 0 | 9,852 → 10,489 | 7.6 → 6.5 | — | — | 9.2 → 10.9 |

With 128 KiB PUTs the larger pages improved both throughput and p99
in all 20 paired trials, including the ten with readers. Space matters
too. With 16 KiB chunks, 32 KiB pages took about 257 MiB for 128 MiB
of writes. The [1,000-drive comparison](#original-defaults-versus-wal)
leaves the page size unset. To test larger pages on a **new** busy
drive, see [capacity planning](serve-http-runbook.md#capacity). This
command pairs the default WAL layout with the larger pages on the
same release. Add `--readers 4 --read-bytes
65536` and use 512 writes to include concurrent GETs.

```sh
python3 -I scripts/serve-http-e2e.py --write-profile --wal \
  --block-page-bytes 16384 --writers 32 --writes 1024 --trials 6 \
  "$CARGO_TARGET_DIR/release/mount-rs" "$(mktemp -d)"
```

#### Isolating the writer changes

The earlier debug run had a 40.01 ms p99 at 32 writers. The comparison below
uses release builds of the checkout immediately before and after the
concurrent write changes. Both include the fixed-size layout improvement
above. Performance varies with the host and storage load.

The [individual single-drive trials](benchmarks/mixed-drives-20261214/single-drive.csv)
include the paired comparisons and the repeat. On macOS arm64, the
HTTP/1.1 client used one warmed loopback connection and
one file per writer. Each trial divided 256 random 128 KiB PUTs among the
writers on a fresh drive with separate SQLite metadata and block databases,
16 KiB chunks and full synchronous commits. The two builds got identical
payloads per pair. The order of builds alternated and the load order rotated.
Each cell gives the median of 12 trials, before → after. Percentiles use
nearest rank per trial. Timing includes the response and length check.
Throughput covers the first release of the writers through the last PUT.
Generation, warmups and byte-for-byte final reads were outside that interval.

| Writers | PUTs/s | p50 (ms) | p95 (ms) | p99 (ms) |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 687 → 861 | 1.38 → 1.11 | 1.88 → 1.41 | 2.43 → 1.72 |
| 8 | 1,598 → 2,334 | 5.06 → 3.28 | 5.94 → 4.08 | 6.33 → 5.04 |
| 32 | 2,336 → 3,228 | 12.32 → 9.46 | 14.59 → 11.96 | 24.93 → 13.22 |

Longer trials let the block database grow over more commits. At 32 writers,
each build processed 128 MiB or 512 MiB per trial, respectively.

| PUTs per trial | Pairs | PUTs/s | p50 (ms) | p95 (ms) | p99 (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1,024 | 6 | 1,862 → 3,180 | 15.55 → 9.74 | 22.58 → 12.58 | 33.86 → 15.65 |
| 4,096 | 4 | 1,630 → 3,292 | 18.15 → 9.78 | 24.78 → 12.35 | 39.50 → 16.59 |

At 32 writers all 22 write-only pairs in this round improved throughput
and all three percentiles. The worst patched trial had a 33.18 ms p99.
All 88,064 PUTs across the three comparisons acknowledged the expected
size and all 1,732 final files matched.

A fresh build matched the measured executable byte for byte. After the
workspace tests, a second round ran only the 32-writer load. Both builds were
slower, especially in the tail, and all 18,432 PUTs and 1,152 files checked
out. The variation is large enough to matter when sizing a deployment.

| Repeat | Pairs | PUTs/s | p50 (ms) | p95 (ms) | p99 (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 256 PUTs | 12 | 1,531 → 2,272 | 18.36 → 11.98 | 24.52 → 22.35 | 38.45 → 24.20 |
| 1,024 PUTs | 6 | 1,374 → 2,134 | 19.79 → 13.07 | 36.66 → 28.66 | 42.84 → 40.40 |

Across the two rounds at 32 writers, p99 fell in 36 of 40 pairs. It fell
in just three of the six longer repeat pairs. The highest p99 on the
patched build was 61.29 ms. These local trials do not establish a
production latency bound.

#### Concurrent reads and transaction size

When a block read overlaps queued puts the next transaction yields at
640 KiB of input or 64 blocks. A single block can cross the byte limit.
After a full batch the time budget for follow-up reads is three quarters
of the last commit time, capped at 875 µs. After an underfilled batch it
scales with the number of outstanding puts, up to 1,250 µs. A single
oversized block needs no gathering delay. These limits bound the wait
for additional reads. A running read can finish later.

Removing the extra flush made the next transaction start sooner. In the
first prototype this delayed small GETs. The intermediate version tested
below waited up to one quarter of the last commit time, capped at 750 µs.
Write-only traffic retains its separate 250 µs limit.

In six more pairs per writer count, four additional clients repeatedly read
separate 16 KiB files during 512 PUTs. Results below cover 32 writers. Every
GET was byte-checked, including any that ended outside the timed interval.

| Operation | Requests/s | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| PUT | 2,039 → 2,875 | 13.91 → 10.73 | 18.56 → 12.86 | 28.84 → 14.87 |
| GET | 2,185 → 2,454 | 0.70 → 0.38 | 8.00 → 5.94 | 9.95 → 6.65 |

At eight writers, median GET p50 fell from 0.72 to 0.43 ms. Across all
three loads, the mixed runs checked 126,768 timed GETs, 18,432 PUTs and
492 final files.

#### Sensitivity to request size and rate

Earlier probes used 64 KiB chunks and 32 writers. Each writer issued the
next PUT as soon as its previous one finished. With readers, each of four
additional clients fetched a separate 4 KiB file during small writes or a
16 KiB file during large writes. The main trade-off was slower small reads
when writers could consume all the extra capacity.

| PUT size | Readers | Pairs | PUTs/s | PUT p50 (ms) | PUT p99 (ms) | GET p50 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 KiB | 0 | 12 | 5,280 → 6,857 | 5.72 → 3.75 | 9.25 → 8.32 | — |
| 4 KiB | 4 | 30 | 4,175 → 5,780 | 6.95 → 4.42 | 13.79 → 10.39 | 0.89 → 1.35 |
| 1 MiB | 0 | 6 | 282 → 328 | 96.18 → 82.47 | 143.96 → 129.13 | — |
| 1 MiB | 4 | 12 | 286 → 296 | 94.52 → 91.06 | 142.56 → 146.58 | 0.82 → 0.53 |

The 4 KiB mixed workload delivered 3,704 → 2,439 GETs/s. Its GET p99 rose
from 4.03 to 5.34 ms. PUT stalls varied sharply between trials. In separate
traces some inserts and commits took 59–72 ms. The traces identify the
waiting stage but cannot establish the cause inside SQLite or the device.

To separate server throughput from offered load, another test scheduled
8,192 small writes at 4,000/s over 32 clients, with the same four readers.
Across six pairs the servers completed 3,722 → 3,991 PUTs/s within the
scheduled interval and 3,032 → 4,241 GETs/s. PUT p99 was 16.48 → 13.79 ms
from sending the request or 221.33 → 27.68 ms from its intended start.
The latter includes time waiting for that client's previous write. In
shorter paced runs the tail sometimes went the other way. At 4,000/s over
2,048 writes, p99 from sending was 11.62 → 69.03 ms.

#### Where writers waited

Four additional traced trials of 1,024 PUTs per build at 32 writers isolated
the following waits. Tracing adds overhead and was off for the table above.
Stage percentiles describe separate distributions and cannot be added.

- **Block storage.** Each PUT submits eight immutable blocks to one SQLite
  owner. Scattered random keys made each transaction touch many old index
  pages. Blocks committed together now share the first two random bytes of
  their 32-byte IDs. Each retains 30 independent random bytes. The 64-digit
  hex format, uniqueness constraint and rollback on collision are unchanged.
  Both SQL statements are prepared once per transaction. Mean time to store
  the blocks, including queueing, fell from 12.51 to 9.73 ms. The 32,768
  blocks took 486 transactions before and 272 after. Metadata batches rose
  from 384 to 525, with no whole-file replays on either build.
- **Publication barrier.** SQLite replies to each put after commit. A second
  job checked autocommit and could wait behind someone else's transaction.
  The p95 interval for that check fell from 13.08 to 0.13 ms. Other providers
  and buffering wrappers still flush unless they explicitly guarantee the
  same barrier. Explicit syncs still reach the provider.
- **HTTP publication lock.** The p99 wait fell from 21.83 to 0.23 ms.
  With the block writer deliberately stalled on `/client-6`, a zero-byte PUT
  to `/client-19` used to stall too. It now completes, while another write to
  `/client-6` still waits. This repeated three times.
- **Upload budget.** The 32 bodies fit the 4 MiB budget exactly. A separate
  sweep of three 384-PUT trials per load measured median admission times of
  0.02, 5.36 and 10.48 ms at 32, 48 and 64 writers. Increasing this limit
  would miss the main bottleneck at 32.

In six separate 512-PUT runs per build at 32 writers, median peak server
RSS was 39.3 → 39.7 MiB. Server process CPU time, including startup,
warmup, final reads and shutdown, was 602 → 575 µs per timed PUT.

The gains were concentrated on a shared SQLite block store. In ten
512-PUT pairs, replacing just the block store with memory gave 3,412 →
3,460 PUTs/s. Splitting 32 writers across four independent SQLite drives
on the same machine gave 3,178 → 3,216 PUTs/s. In that case p50 rose
from 8.99 to 9.73 ms and p99 fell from 16.92 to 13.02 ms.

A fixed-size SQLite probe held the SQL statement count and 128 commits
constant while writing 16,384 blocks. Across two runs of each key scheme
with 4 KiB pages, the new scheme reduced SQLite pager misses from about
8,840 to 530 and page writes from about 80,530 to 68,870. These are SQLite
counters, not device IOPS. Larger database pages sped up this workload but
nearly doubled disk use for 8 KiB files. A 2 MiB transaction cap hurt 1 MiB
uploads. The default page size, upload budget and durability are unchanged.

In a separate failure test, 32 PUTs waited behind a held SQLite write
transaction. None acknowledged early. Refusing all 32 subsequent inserts
preserved every previous file and the block count. All 32 replacements
succeeded on retry and matched after process restart. SQLite integrity checks
passed for both databases. Disconnecting 32 clients partway through the
body preserved every old version. Disconnecting after body receipt while
the database was blocked left only complete files. All 32 subsequent writes
matched after restart. A lost response can still leave the client unsure
whether its write committed.

The independent coordinator test also passed with eight separate SQLite
connections per database in both DELETE and WAL journal modes. Each run
checked 2,008 acknowledged operations, fresh reopen and database integrity.
This tests coordination between independently opened stores. The HTTP
benchmarks above all used a single server.

### Other checks and reproduction

The QUIC service soak completed 12,800 operations with zero unexpected errors
across eight clients and two memory-backed drives. It uses the generic request
codec and includes expected cross-drive denials.

Run from the checkout root. The timing test is opt-in and should run alone.

```sh
./scripts/cargo-shared test --release --locked -p mount-rs-chunked --lib \
  fixed_rewrite_profile -- --ignored --nocapture --test-threads=1
./scripts/test-quic-load.sh soak
. ./scripts/cargo-shared-env.sh
./scripts/cargo-shared build --release --locked -p mount-rs-cli
python3 -I scripts/serve-http-e2e.py "$CARGO_TARGET_DIR/release/mount-rs" "$(mktemp -d)"
./scripts/cargo-shared test --release --locked -p mount-rs-sqlite --lib \
  grouped_block_pager_work -- --ignored --nocapture --test-threads=1
```

To compare releases, save the earlier release executable separately before
rebuilding and set `BASELINE` to its absolute path. Omit `--baseline` and its
argument for a single build. The client holds the trial's payloads in memory
(32 MiB for 256 PUTs, 128 MiB for 1,024 or 512 MiB for 4,096).

```sh
python3 -I scripts/serve-http-e2e.py --write-profile --baseline "$BASELINE" \
  --trials 12 --writes 256 "$CARGO_TARGET_DIR/release/mount-rs" "$(mktemp -d)"
python3 -I scripts/serve-http-e2e.py --write-profile --baseline "$BASELINE" \
  --trials 6 --writes 1024 "$CARGO_TARGET_DIR/release/mount-rs" "$(mktemp -d)"
python3 -I scripts/serve-http-e2e.py --write-profile --baseline "$BASELINE" \
  --writers 32 --trials 4 --writes 4096 "$CARGO_TARGET_DIR/release/mount-rs" "$(mktemp -d)"
python3 -I scripts/serve-http-e2e.py --write-profile --baseline "$BASELINE" \
  --readers 4 --trials 6 --writes 512 "$CARGO_TARGET_DIR/release/mount-rs" "$(mktemp -d)"
```

For the repeat, add `--writers 32` to the first two commands. For the
clean revision comparison, use eight trials of 256 PUTs, then use
`--writers 32` with the 1,024-PUT and four-reader commands. To change
the payload or chunk size, set `--put-bytes` or `--chunk-bytes`.
For the journal comparison, repeat the 32-writer commands with
`--wal` and `--existing-wal`. Use `--read-bytes 65536` with four
readers and 512 PUTs. For the small files use four trials with
`--readers 4 --writes 2048 --put-bytes 4096 --chunk-bytes 65536`.
The default is 131,072 bytes per PUT in 16,384-byte chunks. The reader
file size is the smaller of the PUT size and 16,384 bytes.

To run the independent coordinator checks on Unix with disposable files, use

```sh
for journal in DELETE WAL; do
  MOUNT_RS_SQLITE_MULTIWRITER_LOAD=1 MOUNT_RS_SQLITE_MULTIWRITER_JOURNAL="$journal" \
    ./scripts/cargo-shared test --release --locked -p mount-rs-core \
      --test concurrent_sqlite_load independent_sqlite_coordinators_load_and_check_integrity \
      -- --exact --ignored --nocapture
done
```

For diagnosis, set `MOUNT_RS_TRACE_REQUESTS=1` on a separate profile run.
Group stderr events by process and operation ID, then subtract successive
`elapsed_us` values. `whole_write` records preparation, block storage, the
flush barrier and publication. `atomic_write` records path lock acquisition.
`put_batch` separates inserts from commit. `apply_batch` counts the mutations
sharing one metadata publication.

## Mixed requests on separate drives

### Local journals on 1,000 drives

The [first release comparison](benchmarks/mixed-drives-20261214/README.md#release-comparison-with-1000-private-drives)
uses the original server (`d472ed84`) and one updated executable
(`journalprivate`) serving either SQLite WAL or local journals.
700 clients used 4 KiB files, 200 used 16 KiB and 100 used
128 KiB. Each drive had 64 KiB storage chunks. Client setup
ran 32 at a time. All 1,000 clients then started together with
one outstanding request per connection. The timer ran through
the slowest client's last verified response.

The figures that follow describe the first session. See the
[repeat under different host conditions](benchmarks/mixed-drives-20261214/README.md#repeating-the-three-server-comparison)
for the later `journalbatch` runs and the [paired checkpoint
measurements](benchmarks/mixed-drives-20261214/README.md#original-defaults-sqlite-wal-and-paired-checkpoints)
for `journalhandover`. The [smaller cache comparison](benchmarks/mixed-drives-20261214/README.md#rechecking-the-smaller-cache-against-the-original)
uses the same `journalhandover` binary. Each report includes
failed performance checks and latency by operation.
The four sessions shared one host at different times. To compare
cache settings directly, use the [four rotated rounds](benchmarks/mixed-drives-20261214/README.md#selecting-cache-and-reuse-settings).

The [commands](#reproduce-the-journal-comparison) allow 1,024
connections on all three servers and set ten runtime workers,
a 1 MiB cache per drive and 128 KiB HTTP reads on both updated
profiles. The original keeps its defaults for those settings.
Each journal run had to beat its paired original by at least 25×
over the full run and while **all 1,000 clients** were active.
The short trials used two seconds for the common interval,
the long trials twelve. The first journal client finished
after 2.504 and 17.119 seconds respectively.

| Run | Original p99 | WAL p99 | Journal p99 | Journal elapsed time | Journal ops/s during active interval |
| --- | ---: | ---: | ---: | ---: | ---: |
| 36 cycles per drive, six runs | 3,840 ms | 142 ms | 64 ms | 2.65 s | 40,042 |
| 216 cycles per drive, three runs | 3,796 ms | 172 ms | 109 ms | 17.44 s | 36,074 |

The lowest gain in a common interval was **32.14×**.
Over 216 cycles, GET p99 was 0.64 ms for WAL and 4.14 ms
for journals. PUT p99 was 250.24 ms and 121.01 ms respectively,
and DELETE p99 was 108.70 ms and 117.48 ms.
These are median per-run percentiles. The [individual results](benchmarks/mixed-drives-20261214/README.md#completion-times-for-individual-clients)
pair 9,000 client completion times across the two workloads.

The journal cut each client's completion time by a factor of
at least 25 in all **6,000 short pairs** and **2,991 of 3,000
long pairs**. The minimum gains were 27.39× and 23.92×.
The slowest single journal request took 546 ms.

The [breakdown by interval](benchmarks/mixed-drives-20261214/README.md#how-much-do-startup-and-the-last-clients-cost)
also counts startup and setup separately from timed operations.
Including startup and setup gave gains of **25.18×** and
**31.16×** for the journal, comparing medians. Three of six
short pairs and all three long pairs reached 25× on this basis.
The lowest gains with setup were 24.42× and 27.57× respectively.

After the common interval, the journal completed 34,351,
28,154 and 40,823 operations/s in the three long trials.
That last portion of the second run was just under 25× at
24.99×. The full run reached 29.17× and its first twelve
seconds reached 32.14×.

After 216 cycles, [page reuse](local-journal.md#reuse-pages-after-deletes)
held total block file size to 439 MB at the median. The
[earlier append-only runs](benchmarks/mixed-drives-20261214/journal-target.csv)
used 4,336 MB. Both sizes exclude metadata logs. Reuse cannot
shrink an existing file. The 2 MiB limit per drive in the tests
fits this small working set. Size it for the real workload.

The [first reuse series](benchmarks/mixed-drives-20261214/README.md#comparing-the-original-defaults-wal-and-reusable-journals)
reached 33.55× and 26.70×. One [earlier append-only pair](benchmarks/mixed-drives-20261214/README.md#original-defaults-versus-local-journals)
fell to 24.28×. These results depend on storage, request size,
client count and concurrency.

A [longer journal check](benchmarks/mixed-drives-20261214/README.md#restart-isolation-and-sustained-traffic)
completed 12,960,000 mixed requests at **33,301/s** in 389 s.
Every drive renewed its lease and reopened successfully.
A separate all-pairs test checked 5,994,000 denials across the
1,000 credentials. When we terminated the server during a burst
of 1,000 writes, all 373 writes with complete acknowledgements
survived. Four other writes also committed, so a missing reply
requires a readback before retrying.

### Original defaults versus WAL

The [18 runs](benchmarks/mixed-drives-20261214/fleet-mix.csv)
compared the release built from `d472ed84` with the updated release
including the one-frame read and HTTP routing changes. The same
client ran all six orderings of the three server profiles. Each
profile started with new local databases. Both builds allowed
1,024 connections for the test, up from the default 256, with
identical timeouts. The original used its default SQLite settings.
Both updated profiles checked for distinct active credentials.
Only the last column below enabled `http.sqlite_wal`. All three
used full synchronous commits and no optional block cache.

Clients opened connections 32 at a time, then all 1,000 started
work at one barrier. Each held a separate connection, token file
and drive with its own metadata and block databases. The test
used 64 KiB storage chunks and 64 KiB HTTP reads. Each drive had
eight rotating paths. Seven hundred clients used 4 KiB files,
200 used 16 KiB and 100 used 128 KiB. Each client completed 36
cycles of one PUT, one GET and one DELETE, for 108,000 verified
requests per run. The table gives medians of the six measurements
per profile. Latencies are medians of per-run percentiles.

| Measurement | Original defaults | Updated defaults | Updated with WAL |
| --- | ---: | ---: | ---: |
| Ops/s through the last reply | 1,136 | 8,028 | 18,810 |
| Gain over original defaults | 1.00× | 7.07× | 16.56× |
| Ops/s during the first three seconds | 1,052 | 8,296 | 18,322 |
| Time through the last reply (s) | 95.09 | 13.45 | 5.74 |
| Time between first and last client to finish (s) | 21.416 | 0.228 | 0.108 |
| All requests p50 (ms) | 596.75 | 121.88 | 51.33 |
| All requests p99 (ms) | 3,777.16 | 310.37 | 134.78 |
| PUT p99 (ms) | 4,291.02 | 375.26 | 143.19 |
| GET p99 (ms) | 497.70 | 1.30 | 1.46 |
| DELETE p99 (ms) | 3,790.26 | 157.77 | 77.82 |
| Server threads after readback | 2,011 | 31 | 31 |
| Server RSS after readback (MiB) | 1,271 | 983 | 1,007 |
| Server startup (s) | 4.27 | 2.35 | 2.61 |
| Clean shutdown (s) | 1.26 | 1.11 | 1.64 |

The 15× check requires every pair to pass over the full run and
over the initial three seconds with all clients still active.
The smallest WAL gains were 15.93× and 16.40× respectively.
In those first three seconds, individual clients completed 0–7
operations on the original, 24–26 on the updated defaults and
52–59 with WAL. All 1,944,000 timed requests passed. Outside
timing the tests verified 18,000 drive reopens and 108,000
expected denials of another drive's credentials. The timed phase
had no retry or reconnection.

After [building the reference and updated releases](#reproduction),
use the following command. Choose a new log name for each comparison.

```sh
python3 -I scripts/bench-http-drives.py \
  --baseline "$BASELINE" --binary "$CARGO_TARGET_DIR/release/mount-rs" \
  --client "$CARGO_TARGET_DIR/release/examples/drive_load" \
  --clients 1000 --setup 32 --files 8 --cycles 36 --reads-per-cycle 1 \
  --size 4096,4096,4096,4096,4096,4096,4096,16384,16384,131072 \
  --chunk-size 65536 --wal --token-files --require-distinct-tokens \
  --trials 6 --min-run-interval 21 --timeout 420 --fresh-checks \
  --client-times --active-seconds 3 --require-speedup 15 \
  --run-log fleet-mix.jsonl
```

#### Longer comparison with the same mix

The [nine longer runs](benchmarks/mixed-drives-20261214/fleet-long.csv)
used 216 cycles per client. Each of the three profiles ran once in
each position. Every run verified 648,000 operations. The 15× check
passed in all three WAL pairs, over the full run and during the first
20 seconds when every client still had work. The smallest gains were
15.37× and 16.61× respectively.

| Median measurement | Original defaults | Updated defaults | Updated with WAL |
| --- | ---: | ---: | ---: |
| Ops/s through the last reply | 1,126 | 6,459 | 17,307 |
| Ops/s during the first 20 seconds | 1,133 | 7,837 | 18,860 |
| Time through the last reply (s) | 575.70 | 100.33 | 37.44 |
| Time between first and last client to finish (s) | 111.640 | 0.354 | 0.226 |
| All requests p50 (ms) | 609.34 | 131.12 | 51.20 |
| All requests p99 (ms) | 3,821.45 | 861.47 | 237.18 |
| PUT p99 (ms) | 4,361.23 | 1,226.74 | 384.89 |
| GET p99 (ms) | 504.86 | 0.75 | 0.85 |
| DELETE p99 (ms) | 3,779.69 | 690.41 | 171.78 |
| Server RSS after readback (MiB) | 2,398 | 1,054 | 1,115 |
| Clean shutdown (s) | 1.45 | 1.38 | 3.84 |

All three WAL runs landed between 17,296 and 17,488 operations/s.
In the first 20 seconds each client completed 367–391 operations
with WAL, 147–164 with the updated defaults and 9–35 on the original.
Both updated profiles showed higher PUT and DELETE p99 than in the
shorter test. Median live file sizes just before shutdown with WAL
were 4.49 GB of main databases and 1.10 GB of WAL files. Plan for
[growth from retained blocks](#separate-metadata-and-block-databases)
when sizing a longer-lived deployment.

Use the command above with `--cycles 216 --trials 3 --active-seconds 20
--timeout 1200` in place of those four options and a new run log.

### Repeating the comparison with storage checks

The [same 18 runs](benchmarks/mixed-drives-20261214/fleet-verified.csv)
on the later `fleet` build gave **14.22×** with WAL. This time,
just one of six pairs reached 15× through the last reply and three
reached it during the first three seconds. The slowest gains were
13.17× and 14.10× respectively. The 1,944,000 operations passed all
data checks, including verification after restart. Each client
made one attempt per timed request. Use the [first command](#original-defaults-versus-wal)
with `--require-distinct-sqlite-files` and a new log file.

| Median measurement | Original defaults | Updated defaults | Updated with WAL |
| --- | ---: | ---: | ---: |
| Ops/s through the last reply | 1,119 | 7,176 | 15,909 |
| Ops/s during the first three seconds | 1,031 | 7,445 | 15,652 |
| Time through the last reply (s) | 96.51 | 15.07 | 6.79 |
| Time between first and last client to finish (s) | 21.572 | 0.281 | 0.136 |
| All requests p50 (ms) | 594.28 | 136.13 | 59.22 |
| All requests p99 (ms) | 3,933.28 | 350.79 | 179.18 |
| PUT p99 (ms) | 4,524.24 | 492.01 | 193.28 |
| GET p99 (ms) | 524.31 | 2.43 | 2.14 |
| DELETE p99 (ms) | 3,892.69 | 241.39 | 127.40 |
| Server threads after readback | 2,011 | 31 | 31 |
| Server RSS after readback (MiB) | 1,122 | 935 | 956 |
| Server startup (s) | 5.13 | 3.08 | 3.35 |
| Clean shutdown (s) | 1.44 | 1.31 | 2.09 |

During the first three seconds, clients completed 0–8 requests
with the original, 21–27 with the updated defaults and 42–54 with
WAL. Even the 100 clients handling 128 KiB files each completed
42–53 operations in that time with WAL. Across the six trials
WAL took 5.97–7.18 seconds to finish the same amount of work.
Startup and shutdown varied on the unchanged original binary
as well. These comparisons alone cannot separate host variation
from differences between builds.

The [216-cycle repeat](benchmarks/mixed-drives-20261214/fleet-endure.csv)
put the WAL gain at **14.36×**. Each run verified all 648,000
operations. One WAL pair out of three reached 15× through the last
reply, two reached 15× in the first 20 seconds and none reached 25×.
All clients still had work at 20 seconds. On WAL each client had
completed between 306 and 391 requests by then.

| Median measurement | Original defaults | Updated defaults | Updated with WAL |
| --- | ---: | ---: | ---: |
| Ops/s through the last reply | 1,103 | 6,201 | 15,835 |
| Ops/s in the first 20 seconds | 1,063 | 7,180 | 17,863 |
| Ops/s after the first 20 seconds | 1,104 | 5,970 | 14,118 |
| Time through the last reply (s) | 587.55 | 104.49 | 40.92 |
| First to last client finish (s) | 110.47 | 0.42 | 0.26 |
| All requests p99 (ms) | 3,943.04 | 818.23 | 277.46 |
| PUT p99 (ms) | 4,513.54 | 1,015.95 | 418.68 |
| GET p99 (ms) | 542.82 | 1.26 | 1.19 |
| DELETE p99 (ms) | 3,896.32 | 686.11 | 213.05 |
| RSS after readback (MiB) | 2,365 | 1,040 | 1,106 |
| Clean shutdown (s) | 1.70 | 1.37 | 3.08 |

To test the effect of the build, a [separate comparison](benchmarks/mixed-drives-20261214/wal-history.csv)
interleaved the earlier and later releases with WAL on both. It ran
all six orders with the same client. The earlier release delivered
17,341 operations/s, the later release 17,142 and the later release
with the storage checks enabled 17,256. The 1.2% spread between
these medians was much smaller than the difference between the
original and repeat measurements taken several hours apart.

### Release comparison with 1,000 private drives

This earlier [52-run macOS test](benchmarks/mixed-drives-20261214/final-mix.csv)
compares the original release at `d472ed84` with the
server that includes the schema and listener changes. Each run used
1,000 separate token files, two SQLite databases per drive and one
persistent connection per client during measurement. Setup admitted
32 clients at a time. Each drive used eight rotating paths, 64 KiB
chunks and a file size of 4, 16 or 128 KiB (70%, 20% and 10% of drives
respectively). The client verified every reply, then checked file
contents, deleted paths and credentials after a restart.

**Equal reads, writes and deletes.** All six orderings of the three
profiles completed 36 cycles per client. That is 108,000 requests per
trial and 1,944,000 in total. The table gives median rates in operations
per second, median per-trial p99 in milliseconds and the median gap
between the first and last client finishing.

| Profile | Ops/s | First 3 s ops/s | All p99 | PUT p99 | GET p99 | DELETE p99 | Finish gap |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Original defaults | 1,110.5 | 1,048 | 3,906 | 4,491 | 521 | 3,872 | 21.00 s |
| Updated defaults | 7,142.4 | 7,303 | 398 | 510 | 1.49 | 245 | 0.25 s |
| Updated with WAL | 15,817.2 | 16,095 | 191 | 272 | 2.49 | 171 | 0.12 s |

Relative to the original defaults, the updated defaults gained **6.43×**
and WAL gained **14.24×**. Every pair exceeded 5× over the entire run.
The lowest paired WAL gains were 10.78× for the full run and 11.09×
over the first three seconds. The updated defaults missed that shorter
test once at 4.86×. No client finished within the three-second window.
On the original server, between two and 29 clients per trial received
no reply in the window. On the updated server every client received
13–27 replies with defaults or 31–58 with WAL.

Both updated profiles used 31 server threads, down from 2,011.
Median RSS sampled after the workload fell from 1,156 MiB to 980
with defaults and 972 with WAL. These samples can miss peaks.

**75% reads.** Each drive ran 24 cycles with six GETs, one PUT
and one DELETE per cycle. The 18 trials verified 3,456,000 timed
requests. File sizes, paths, credentials and trial order stayed
the same as in the equal mix.

| Profile | Ops/s | First 3 s ops/s | All p99 | PUT p99 | GET p99 | DELETE p99 | Finish gap |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Original defaults | 3,683.9 | 2,766 | 1,835 | 2,671 | 388 | 2,208 | 7.98 s |
| Updated defaults | 18,614.9 | 18,104 | 309 | 329 | 12.52 | 173 | 0.36 s |
| Updated with WAL | 32,222.3 | 33,076 | 182 | 196 | 14.12 | 103 | 0.24 s |

The updated defaults gained **5.05×** by median rate but cleared
5× in only four of six pairs. WAL gained **8.75×**. The lowest WAL
gain was 8.15× over the entire trial and 9.67× over the first three
seconds. The original clients completed 1–26 requests each during
that window. With the changes each completed 40–58 by default or
80–106 with WAL. As with equal traffic, WAL improved both write
methods while GET p99 was slightly higher than on the new defaults.

**WAL already enabled.** Four alternating pairs per mix started
with the same on-disk journal mode on both servers. With equal
traffic, median throughput rose from 15,990 to 17,942 operations/s
(1.12×). Overall p99 fell from 322 to 139 ms and GET p99 fell from
87.26 to 2.68 ms. With 75% reads the corresponding changes were
25,997 to 28,747 operations/s (1.11×), 220 to 199 ms overall p99
and 74.56 to 13.10 ms GET p99. These trials isolate the benefit of
the code changes for installations already using WAL.

### Comparing local storage formats

The [first storage experiment](benchmarks/mixed-drives-20261214/storage-pilot.csv)
kept 1,000 private drives, the equal request mix, the 70/20/10 split
of 4, 16 and 128 KiB clients and the same HTTP checks. The rows below show medians of
the 40-run comparison, excluding its three preliminary runs.
No optional block cache was in use. All changes waited for a sync.

| Metadata and blocks | Runs | Ops/s | PUT p99 (ms) | GET p99 (ms) | RSS (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQLite WAL for both | 6 | 17,642 | 159.0 | 1.97 | 1,038 |
| SQLite WAL and immutable block file | 4 | 23,658 | 91.1 | 7.23 | 550 |
| Local journal and immutable block file | 4 | 26,490 | 113.2 | 7.11 | 286 |
| Local journal with 12 metadata tasks and 8 block writers | 2 | 29,327 | 79.6 | 148.69 | 284 |

The last row combined runs at 26,807 and 31,847 operations/s.
The two GET p99 values were both over 140 ms. The prototype
rewrote the full namespace on every change and spent about 374 MB
across 1,000 journals on 36 cycles plus setup. These tests motivated
separate read workers and logging just the changed inodes.
The [experiment notes](benchmarks/mixed-drives-20261214/README.md#local-storage-experiments)
describe the temporary formats, settings and sync points.

### Separating reads from writes

The [worker experiments](benchmarks/mixed-drives-20261214/storage-workers.csv)
compared journal layouts, queue assignments and runtime thread
counts. These are selected medians from the 46 timed runs after the
three initial checks. All the delta cases below aligned each log
append to 4 KiB. The last four enabled a 1 MiB, 16-entry block cache
per drive and 128 KiB HTTP reads.

| Prototype | Runs | Ops/s | PUT p99 (ms) | GET p99 (ms) | RSS (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Whole namespace, Tokio blocking tasks | 6 | 30,741 | 82.8 | 7.67 | 287 |
| Delta, Tokio blocking tasks | 2 | 31,767 | 95.4 | 7.62 | 291 |
| Delta, separate pools, 4 runtime threads | 2 | 38,053 | 63.9 | 35.08 | 292 |
| Delta, Tokio blocking tasks, cached | 2 | 36,787 | 74.4 | 3.40 | 635 |
| Delta, 8 shared workers, cached | 2 | 40,513 | 105.0 | 42.54 | 643 |
| Delta, 7 mutation and 2 read workers, cached | 2 | 40,253 | 71.3 | 6.69 | 646 |
| Delta, separate pools, 4 runtime threads, cached | 2 | 41,542 | 68.4 | 31.78 | 677 |

The shared queue let write bursts delay reads. Reserving read workers
kept GET p99 lower in the two cached runs with seven mutation workers,
at similar throughput. The best median throughput came with four
runtime threads. The same separate pools with the default runtime
produced one run at 40,778 and one at 30,991 operations/s, with PUT
p99 of 91 and 777 ms. This variation is why the release comparison
checks individual pairs and a longer workload.

The [worker notes](benchmarks/mixed-drives-20261214/README.md#storage-worker-experiments)
cover queue sizes, settings and slower cases.

### Choosing the journal configuration

The [30 runs on the first integrated release](benchmarks/mixed-drives-20261214/journal-settings.csv)
tested HTTP reads, cache limits and runtime threads. They used the
same 1,000-drive mix, with one-second active counts for diagnostics.
The full-run medians below include the slowest client's last request.
Each row with a cache used a 1 MiB limit and 16 entries per drive.

| Runtime threads | Cache | HTTP read | Runs | Ops/s | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) | RSS (MiB) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default | Off | 64 KiB | 4 | 36,215 | 97.09 | 9.42 | 41.77 | 310 |
| Default | Off | 128 KiB | 2 | 35,679 | 109.63 | 8.98 | 50.53 | 313 |
| Default | On | 64 KiB | 2 | 37,915 | 103.94 | 8.87 | 55.19 | 656 |
| Default | On | 128 KiB | 2 | 38,320 | 110.88 | 8.61 | 53.33 | 656 |
| 4 | On | 128 KiB | 2 | 38,351 | 87.01 | 28.25 | 61.82 | 638 |
| 6 | On | 128 KiB | 2 | 40,359 | 78.48 | 18.45 | 66.92 | 631 |
| 8 | On | 128 KiB | 2 | 38,663 | 88.75 | 8.17 | 42.77 | 646 |
| 10 | On | 128 KiB | 2 | 39,783 | 84.16 | 7.56 | 42.69 | 650 |

The ten-thread setting gave up 1.4% throughput relative to six threads
but had lower GET and DELETE p99. This was a ten-core host. Leaving
the thread count at its default also produced 36 total server threads
during the sample. The [run notes](benchmarks/mixed-drives-20261214/README.md#choosing-journal-settings)
cover the smaller caches and initial checks. These tuning runs used
no original-server reference.

### One-frame reads

The [storage controls](benchmarks/mixed-drives-20261214/wal-costs.csv)
ran 1,000 clients on the same mixed sizes and paths as the release test.
The standalone memory filesystem handled about 72,000 operations/s
on the equal mix. The split store with two memory providers reached
49,713. Keeping only the blocks on SQLite gave 24,608 and keeping only
metadata on SQLite gave 26,749. With both on SQLite and WAL enabled the
rate was 16,647. These were single diagnostic runs. Only the two-database
setup provides the required persistence.

A full GET that fits in one read chunk can now use a single lookup and
read. The split store takes the data and tag from the same version and
checks the lease again after block I/O. For an eligible file the
server avoids a handle registration, a second path lookup, a streaming
task and a channel. Larger responses, ranges and conditional requests
retain the normal path. The [HTTP guide](../transports/mount-rs-http/README.md)
describes when the shortcut applies.

In [12 paired trials](benchmarks/mixed-drives-20261214/wal-reads.csv)
the new read path improved throughput in every pair. These comparisons
use the updated server on **both** sides. The rows below show medians
over the two pairs per setting with 64 KiB reads, SQLite WAL and full
synchronous commits. The cache, when enabled, held up to 1 MiB or 16
blocks per drive.

| Workload | Earlier ops/s | One-frame ops/s | Change | Overall p99 (ms) | GET p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Equal mix | 19,288 | 20,104 | +4.2% | 127.5 → 121.2 | 1.09 → 1.02 |
| Equal mix, cache | 19,757 | 20,214 | +2.3% | 123.7 → 125.6 | 1.07 → 0.85 |
| 75% reads | 33,690 | 36,682 | +8.9% | 169.2 → 154.3 | 20.65 → 21.53 |
| 75% reads, cache | 40,109 | 41,508 | +3.5% | 147.8 → 147.6 | 7.74 → 4.05 |

In the remaining pairs, increasing the HTTP read chunk to 128 KiB with
the cache gave 20,013 → 20,418 on the equal mix and 40,254 → 43,899
with 75% reads. With both providers in memory and 64 KiB reads, the
changes were 70,271 → 74,262 and 68,883 → 79,569. All 24 runs together
verified 5.4 million timed replies. The 20 persistent runs checked
all drives after restart.

The server also borrows unescaped path segments and the selected
drive configuration during dispatch. A pending one-frame read now
wakes on shutdown and gives back its download slot on cancellation
or timeout. A test replaces the lease owner while the provider is
reading a block and verifies that a failed renewal prevents the
response from using those bytes.

In [eight more pairs](benchmarks/mixed-drives-20261214/wal-routing.csv)
with these changes, median rates without a cache went from 19,360
to 19,842 operations/s on equal traffic and from 36,564 to 37,325
with 75% reads. With the cache, the corresponding changes were
19,918 → 19,309 and 43,257 → 43,726. The two cached equal-mix pairs
differed in direction (+3.8% and −9.8%). GET p99 with 75% reads rose
from 13.87 to 19.49 ms without the cache and from 5.28 to 8.18 ms
with it. Each comparison here includes one-frame reads on both
servers and uses 64 KiB HTTP reads.

### Earlier 4 KiB comparison

With **1,000 clients and separate drives**, the median rate rose from
**1,225 to 20,140 operations/s** with SQLite WAL enabled on the updated
server. With the updated defaults it rose to **4,196 operations/s**.
Server threads fell from 2,011 to 19 in both cases. All 54 trials
completed without client retries. They verified 1,748,736 timed
operations and checked 23,184 drives after restarting the servers.

| Separate drives | Original ops/s | Updated defaults | Gain | Updated with WAL | Gain vs original | p99 in ms, original / default / WAL |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | 3,933 | 6,068 | 1.54× | 14,499 | 3.69× | 22.7 / 41.9 / 22.7 |
| 256 | 2,220 | 3,542 | 1.60× | 22,483 | 10.13× | 368 / 1,007 / 32.4 |
| 1,000 | 1,225 | 4,196 | 3.42× | 20,140 | 16.44× | 3,441 / 1,643 / 138 |

At 1,000 clients the updated defaults brought GET p99 from 410 to 7.95 ms,
PUT from 3,905 to 1,988 ms and DELETE from 3,424 to 1,324 ms. With WAL
these were 6.45, 142 and 76.3 ms respectively. The slowest individual
response took 8.73 seconds on the original build, 4.01 seconds with
the new defaults and 297 ms with WAL.

**How often the 5× target held.** With WAL, all six pairs passed at
1,000 drives (15.16–17.26×) and 256 drives (8.70–10.59×). None passed
at 32 drives. With the default rollback journals, two pairs passed at
1,000 drives and none at 256 or 32. The six default runs at 1,000
drives ranged from 2,833 to 8,325 operations/s. Even when throughput
improved, long syncs could hurt latency. At 32 drives PUT p99 rose from
41.9 to 103 ms and at 256 drives from 425 to 1,141 ms. With WAL these
values fell to 30.6 and 34.5 ms.

**Workload.** The `guard mixed` rows compare a clean release build of
`d472ed845cce85aa1d4822f14adbad86b5656f67` with an earlier build
(`guarded1`) on a ten-core Apple Silicon Mac. Each client holds a
persistent HTTP/1.1 connection to its own drive and issues equal numbers
of 4 KiB PUTs, 4 KiB GETs and DELETEs on eight rotating paths. Each
trial uses fresh files with 16 KiB chunks. There are 16 cycles per
client at 1,000 drives, 32 at 256 and 256 at 32. Each table entry is
the median of the six trial values, one for each ordering of the
three configurations. See the [individual measurements](benchmarks/mixed-drives-20261214/http-runs.csv)
and [summary](benchmarks/mixed-drives-20261214/http-summary.csv).

The original server uses SQLite DELETE journals on new files. The updated
defaults use TRUNCATE rollback journals for pooled connections. Enabling
WAL changes the on-disk journal mode persistently. All three configurations
use full synchronous commits. See [existing WAL databases](#isolating-the-changes)
for the separate upgrade comparison.

Earlier runs illustrate the variability of rollback journals. At
1,000 drives the `integrated server` comparison gave 1,212 → 6,167
operations/s (5.09×, three pairs over 5×), and `versioned downloads`
gave 1,217 → 5,118 (4.21×, two pairs over 5×). With WAL the respective
rates were 21,157 and 20,503, above 5× in all pairs.

### Keeping all 1,000 drives active

Some clients can finish early in a fixed-work test. A second test
measures responses delivered in a common interval at the beginning.
It rejects the trial if **any** client completes its assigned work by
the cutoff. All clients then finish the full workload, check the
files and reopen them in a new process. A request in progress at
the cutoff counts only in the full run.

With **64 KiB chunks** (the CLI default), each of 1,000 clients ran
36 cycles of 4 KiB PUTs, GETs and DELETEs on eight paths. The
`guard CLI chunk size` comparison ran all six orderings. It checked
1,944,000 operations, plus the untimed verification on both sides of
18,000 drive reopens. The last column spans individual clients across
all six trials.

| Server | Full ops/s | Full p99 (ms) | First 3 s ops/s | Lowest paired gain, full / first 3 s | Replies per client in 3 s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Original | 1,182 | 3,561 | 1,085 | — | 0–8 |
| Updated defaults | 8,236 | 297 | 7,813 | 4.67× / 2.29× | 6–27 |
| Updated with WAL | 22,301 | 126 | 20,986 | 18.05× / 16.60× | 60–67 |

At the median, defaults gained 6.97× over the full run and 7.20× in
the first three seconds. One pair missed 5× on each measure. With
WAL, the gains were **18.87× and 19.35×**. The
[benchmark](../scripts/bench-http-drives.py) required at least 5× on
**both measures in every WAL pair** against the original defaults.
All six passed. On the original server, 25 of 6,000 client measurements
had no completed reply in the first three seconds. The updated server
had none in either profile.

### Different file sizes across 1,000 drives

With the CLI's default 64 KiB chunks, 700 clients used 4 KiB files,
200 used 16 KiB and 100 used 128 KiB. Every client issued 16 PUTs,
16 GETs and 16 DELETEs over eight paths. The sizes are a test mix.
Each drive kept its assigned size throughout. All six orderings
completed without retries, with fresh sockets for untimed verification
before shutdown and a second check after reopening every drive.

| Server | Median ops/s | Gain | Pairs ≥ 5× | Overall p99 (ms) | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Clean | 1,150 | 1.00× | — | 3,713 | 4,273 | 472 | 3,652 |
| Updated defaults | 8,249 | 7.17× | 5/6 | 273 | 275 | 10.6 | 143 |
| Updated with WAL | 18,170 | 15.80× | 6/6 | 142 | 151 | 8.75 | 80.1 |

The `guard mixed sizes` series verified 864,000 timed operations.
The slowest default run reached 3,471 operations/s and 1,648 ms p99.
That pair gained 3.01×. The other five gained 6.84–7.44×. WAL gained
15.14–16.28×. The longest request took 8.80 seconds on the clean build,
2.07 seconds with the updated defaults and 164 ms with WAL. In two
earlier six-pair series, the integrated server gained 7.17× with defaults
and 15.27× with WAL. The build with versioned downloads gained 6.22×
and 14.94× respectively.

Within each size group, the [client completion times](benchmarks/mixed-drives-20261214/mixed-sizes.csv)
measure from the common start through each client's final timed reply.
For the 4 KiB group, the median of the six p50 values fell from 39.89
seconds to 5.76 with the defaults and 2.61 with WAL. For the 128 KiB
group, the corresponding values were 41.61, 5.78 and 2.64 seconds.

### Mixed traffic with separate credential files

The [1,000-drive example](serve-http-runbook.md#generate-a-1000-drive-http-configuration)
uses private token files and 64 KiB chunks. The `guard file credentials`
tests use these settings with temporary storage, one client and token per
drive, and one open HTTP connection per client. Ten successive drives
use seven 4 KiB files, two 16 KiB files and one 128 KiB file per cycle,
each drive keeping its assigned size. Every client performs equal numbers
of PUTs, GETs and DELETEs on eight paths. Each row covers all six
orderings of the three configurations.

| Drives | Cycles per client | Original ops/s | Updated defaults | Gain | Updated with WAL | Gain | WAL pairs ≥ 5× |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | 256 | 4,118 | 5,092 | 1.24× | 15,702 | 3.81× | 1/6 |
| 256 | 32 | 2,171 | 7,959 | 3.67× | 19,241 | 8.86× | 6/6 |
| 1,000 | 36 | 1,116 | 6,934 | 6.21× | 18,646 | 16.70× | 6/6 |

At 1,000 drives, p99 fell from 3,862 to 713 ms with defaults and to
135 ms with WAL. The updated server used 27 threads, including eight
token readers. The original used 2,011. The defaults cleared 5× in
four pairs at 1,000 clients and none at 32 or 256. With WAL the lowest
gain at 1,000 clients was **14.04×** for the full trial and **11.15×**
for the first three seconds. All clients still had work after that
interval. Each received 32–59 verified replies in the WAL profile.
At 32 drives the 5× check failed, even though WAL reduced median p99
from 23.0 to 7.33 ms.

**Repeat before grouping schema changes.** [Six more pairs](benchmarks/mixed-drives-20261214/request-mix.csv)
at 1,000 drives (`even1000`) gave 1,119 → 5,856 operations/s at the
new defaults and **18,623 with WAL (16.64×)**. Median p99 went from
3,817 to 1,008 and 137 ms respectively. The new defaults passed 5×
in three pairs. All six WAL pairs passed. The slowest gain was 12.38×
over the full run and 9.65× over the first three seconds. In that
window each client received 30–59 replies with WAL.

**Tuning at 32 drives.** A [72-run comparison](benchmarks/mixed-drives-20261214/filewidth.csv)
kept the workload and credential files unchanged and varied the chunk
size and worker limit. Each cell reports median operations/s and p99
in milliseconds for six trials. Compare with the original in the same
column. The original uses rollback journals. The worker rows use WAL.

| Server | 64 KiB chunks | 128 KiB chunks |
| --- | ---: | ---: |
| Original | 3,899 / 24.3 | 4,271 / 21.3 |
| 4 workers | 12,174 / 15.9 | 15,009 / 6.71 |
| 6 workers | 13,210 / 13.1 | 16,245 / 6.63 |
| 8 workers | 15,897 / 7.53 | 14,224 / 10.6 |
| 12 workers | 14,183 / 8.94 | 15,391 / 7.86 |
| 16 workers | 13,667 / 12.0 | 13,523 / 11.8 |

The largest median gain was 4.08× with the current defaults for workers
and chunk size. Six workers and larger chunks gave 2.2% more throughput
than that setting. Only two of 60 individual WAL comparisons reached
5×. Both compared with the same slow original run. No setting reached
5× at the median.

**Same journal mode.** In four alternating pairs with WAL enabled on
both builds, 1,000 clients ran the same workload with token files.
Median throughput rose from 13,124 to 19,452 operations/s (**1.48×**)
and p99 fell from 550 to 134 ms. Gains ranged from 1.28× to 1.77×.
The 16.70× result above includes the change to WAL.

**Simultaneous start and sustained traffic.** One additional WAL trial
started all 1,000 clients together and ran 216 cycles per drive. The
server completed 648,000 operations in 34.36 seconds (**18,861/s**)
with 133 ms p99. Each client got 379–386 verified replies in the first
20 seconds. All leases renewed without a change of owner or fence.
The highest samples were 27 threads, 1,185 MiB resident memory and
7,010 descriptors. A clean shutdown took 3.58 seconds. All clients
reconnected together and verified their files. The
[storage audit](#separate-metadata-and-block-databases) covers disk
usage after closing the reopened drives.

To repeat the six-pair test, use the [release builds](#reproduction)
and set `BASELINE` as described there. The command exits unsuccessfully
if any WAL pair misses 5× over the full run or the first three seconds.

```sh
python3 -I scripts/bench-http-drives.py \
  --baseline "$BASELINE" --binary "$CARGO_TARGET_DIR/release/mount-rs" \
  --client "$CARGO_TARGET_DIR/release/examples/drive_load" \
  --clients 1000 --files 8 --cycles 36 --trials 6 --chunk-size 65536 \
  --size 4096,4096,4096,4096,4096,4096,4096,16384,16384,131072 \
  --wal --token-files --client-times --fresh-checks --timeout 1800 \
  --active-seconds 3 --require-speedup 5
```

For the resource trial, omit `--baseline` and `--require-speedup`,
set `--trials 1 --cycles 216 --active-seconds 20` and add
`--setup 1000 --sample-resources --storage-audit`. Allow room for
all database files, temporary sidecars and open sockets.

### When reads account for 75% of requests

This [second workload](benchmarks/mixed-drives-20261214/request-mix.csv)
kept the same private token files, payload sizes, 64 KiB chunks and
eight paths per client. Each cycle read six distinct live files,
created one file and deleted one. All six orders of the three profiles
ran on fresh databases. Rates are median operations per second. The
last two columns compare the updated WAL profile with original defaults.

| Drives | Cycles per drive | Original | Updated defaults | Updated with WAL | Gain | Pairs ≥ 5× |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | 256 | 8,162 | 8,640 | 32,323 | 3.96× | 0/6 |
| 256 | 32 | 7,505 | 19,214 | 35,409 | 4.72× | 1/6 |
| 1,000 | 24 | 3,758 | 19,161 | 33,670 | 8.96× | 6/6 |

At 1,000 clients the smallest WAL gain was 8.73× over the full run
and 11.82× over the first three seconds. Each client completed 94–112
verified operations in that interval. Two original trials each had one
client still waiting for its first reply. The updated default profile
reached a median 5.10× and passed in four pairs.

**Latency by operation.** A large share of quick GETs can hide slow
writes. The table shows median p99 in milliseconds, original defaults
followed by the updated server with WAL.

| Drives | All | PUT | GET | DELETE |
| ---: | ---: | ---: | ---: | ---: |
| 32 | 15.7 → 4.96 | 231 → 8.81 | 4.09 → 1.12 | 82.1 → 3.66 |
| 256 | 179 → 42.1 | 245 → 48.2 | 56.9 → 4.17 | 177 → 26.4 |
| 1,000 | 1,828 → 169 | 2,628 → 185 | 372 → 10.5 | 2,188 → 108 |

**If WAL is already enabled**, four alternating pairs at 1,000 drives
gave 31,338 → 31,639 operations/s (1.01×). Overall p99 rose from
207 to 229 ms. Median throughput over the first three seconds fell
from 32,318 to 30,250 operations/s. The median p99
of each request type fell, from 303 to 286 ms for PUT, 64.6 to 13.7 ms
for GET and 262 to 175 ms for DELETE. The pooled percentile depends on
the full latency distributions. The new server used 27 threads and
975 MiB median resident memory after the workload, compared with 2,011
threads and 1,167 MiB previously.

Use the [token-file command](#mixed-traffic-with-separate-credential-files)
with `--cycles 24 --reads-per-cycle 6`. For the two smaller workloads,
change both the client and cycle counts as shown, and omit the active
window and the 5× requirement. A separate test used five cycles at
1,000 drives with `--range-bytes 2048 --hot-writers 32`. All 30,000
range requests returned the right bytes. All 32 writers' files and
the mixed clients' final files matched after restart.

### Per-drive block cache

**Read-heavy traffic.** A separate set of trials compared the updated
server with WAL to the same server with a process-local cache of up to
16 immutable blocks and 1 MiB per drive. Each drive still committed its
writes to storage. The workload had six verified GETs per PUT and DELETE
on eight paths. The working set fit in the cache. These measurements
cover warm reads. Each row gives medians across six runs per profile.

| Drives | Original ops/s | Updated WAL | WAL + cache | Cache gain vs updated WAL | GET p99 ms, WAL → cached | Overall p99 ms, WAL → cached | RSS MiB, WAL → cached |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | 11,165 | 32,509 | 37,106 | 14.1% | 1.11 → 0.65 | 5.06 → 5.09 | 111 → 126 |
| 256 | 7,408 | 35,998 | 42,042 | 16.8% | 4.60 → 1.64 | 40.2 → 37.1 | 303 → 389 |
| 1,000 | 32,043 | 33,079 | 36,866 | 11.4% | 21.5 → 9.44 | 184 → 228 | 973 → 1,314 |

The original used rollback journals at 32 and 256 drives. At 256 the
cache lifted the median gain from 4.86× to **5.68×** and the number of
pairs reaching 5× from two to six. At 32 the gain was 3.32× with the
cache, with no pairs reaching 5×. Baselines varied across experiments.

At **1,000 drives all three profiles started in WAL mode**. Relative
to the original, the updated server gained 1.03× without the cache
and 1.15× with it. The cache beat the updated uncached server in five
of six pairs. It reduced median GET p99 at a cost of 341 MiB extra
resident memory and higher overall p99. RSS is sampled after the load
and before shutdown. It can miss peaks. Keep the cache optional and
measure the production working set.

**Equal PUTs, GETs and DELETEs.** In a further six comparisons per
client count, the original always used rollback journals. The last
three columns compare the updated server with and without the cache.
Each trial used the same private tokens and mix of file sizes as the
[main comparison](#mixed-traffic-with-separate-credential-files).

| Drives | Original ops/s | Updated WAL | WAL + cache | Cached faster | Overall p99 ms, WAL → cached | RSS MiB, WAL → cached |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | 4,319 | 13,634 | 16,296 | 6/6 | 12.9 → 6.43 | 114 → 127 |
| 256 | 2,262 | 19,304 | 19,212 | 3/6 | 38.2 → 42.3 | 306 → 394 |
| 1,000 | 1,116 | 15,243 | 16,918 | 4/6 | 188 → 189 | 1,018 → 1,194 |

At 1,000 drives, both updated profiles exceeded 5× against the
original in all six pairs. The smallest gains were 9.40× without a
cache and 9.65× with one. The cache increased median throughput by
11.0% relative to WAL alone, but in the worst pair it lowered throughput
by 31.5%. During the first three seconds, median rates were 16,113/s
without a cache and 15,831/s with it. At 256 drives both profiles
exceeded 5× in every pair. At 32 neither profile did.

The [individual trials](benchmarks/mixed-drives-20261214/drive-cache.csv)
include both mixes. To repeat, add `--block-cache 1048576 16` to the
corresponding token-file commands. For the 1,000-drive read-heavy
comparison use `--existing-wal` instead of `--wal` and omit
`--require-speedup`.

### Linux container

The [Linux trials](benchmarks/mixed-drives-20261214/README.md#linux)
used a separate arm64 container in the Docker VM on the same Mac. Both
server and client ran inside its three-CPU, 3 GiB limit. SQLite files
lived on the writable overlay. These results describe this virtual disk
and CPU quota. Measure on the deployment filesystem before sizing a pool.

**Writers sharing one drive.** The [single-drive runs](benchmarks/mixed-drives-20261214/linux-writers.csv)
used 128 KiB PUTs to one path per writer with 16 KiB chunks. Both builds
used rollback journals. Each row reports medians of alternating pairs.
The original build gained 73% throughput going from eight to 32 writers
while p99 more than doubled. With the changes, throughput rose 146%
and p99 rose 29%. Adding another 32 writers then raised latency with
no further throughput gain.

| Writers | PUTs per run | Pairs | PUTs/s | PUT p99 (ms) |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 256 | 4 | 51 → 202 | 26.92 → 7.31 |
| 8 | 512 | 4 | 228 → 513 | 51.25 → 26.91 |
| 32 | 1,024 | 6 | 393 → 1,260 | 123.84 → 34.84 |
| 64 | 1,024 | 4 | 500 → 1,234 | 152.88 → 63.66 |

At 32 writers both metrics improved in all six pairs. When both
builds used WAL, throughput rose from 812 to 1,463 PUTs/s and p99
fell from 67.46 to 29.96 ms. Starting the original with rollback
and enabling WAL on the updated build gave 372 to 1,368 PUTs/s
and 131.36 to 33.04 ms.

Four background readers sharing the drive changed the result. In
four pairs of 512 PUTs with 32 writers and rollback journals, write
throughput rose from 364 to 617 PUTs/s and p99 fell from 121 to
62 ms. The 64 KiB reads went from 783 to 912 GETs/s and 18.1 to
9.8 ms p99. Median GET latency rose from 4.15 to 5.77 ms.

**Why the Linux HTTP worker limit differs.** With eight workers and
32 drives, the [initial comparison](benchmarks/mixed-drives-20261214/linux.csv)
gave 1,616 operations/s on the original revision, 695 with the updated
defaults and 3,137 with WAL. Overall p99 was 51.7, 105.2 and 25.6 ms.
With 1,000 drives and WAL already enabled on both builds, eight workers
cut GET p99 from 148 to 3.37 ms but throughput fell from 4,459 to 2,270
operations/s. The reserved reader could still serve reads while other
drives waited for commits.

The [worker sweep](benchmarks/mixed-drives-20261214/linux-workers.csv)
kept the same binaries, tokens, eight paths and mixed file sizes.
Each cell is **one trial** in operations/s. The 32-drive runs used 96
cycles per client and larger runs used 16. Each cycle included one
PUT, one GET and one DELETE.

| Workers | WAL, 32 drives | WAL, 256 drives | WAL, 1,000 drives | Rollback, 1,000 drives |
| ---: | ---: | ---: | ---: | ---: |
| 8 | 1,526 | 2,596 | — | — |
| 16 | 4,965 | 4,202 | 4,314 | — |
| 24 | 5,460 | — | — | — |
| 32 | 5,607 | 3,133 | 5,693 | 1,627 |
| 64 | 3,384 | 6,347 | 5,708 | 2,272 |
| 128 | — | 5,993 | 5,328 | 2,289 |
| 256 | — | 5,528 | 4,874 | 3,131 |
| 512 | — | — | 4,865 | — |

At 1,000 drives, 32 and 64 workers gave similar WAL throughput, with
overall p99 of 387 and 436 ms and GET p99 of 43.1 and 137 ms.
At 256 drives, 64 workers doubled
throughput over 32 but GET p99 rose from 13.3 to 47.3 ms. At 32 drives
fewer workers could be better. The Linux HTTP default of 64 limits
thread use across large deployments. With rollback journals the
256-worker trial was faster, but the same limit cut WAL throughput
by 15%. Storage latency also varied during the sweep. Opening the
1,000 rollback drives sequentially took 26–50 seconds before the
schema change.

**CPU and storage use.** With 64 HTTP SQLite workers, the updated
server and client used nearly all three available CPUs in the WAL
[diagnostic runs](benchmarks/mixed-drives-20261214/linux-usage.csv).
On 1,000 drives with equal counts of reads, writes and deletes, the
server used 2.56 CPUs. The entire container used 2.85, of which 1.72
ran kernel code. More storage threads have limited room to help when
the process group is already hitting its CPU quota.

| Drives | Workload | Ops/s | Server CPUs | Total CPUs | Kernel CPUs | Server write calls/s |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 32 | Equal mix, WAL | 5,330 | 2.66 | 2.99 | 1.98 | 64,622 |
| 256 | Equal mix, WAL | 6,534 | 2.69 | 2.99 | 1.81 | 73,735 |
| 1,000 | Equal mix, WAL | 5,223 | 2.56 | 2.85 | 1.72 | 61,795 |
| 1,000 | 75% reads, WAL | 9,260 | 2.46 | 2.95 | 1.62 | 53,866 |
| 1,000 | Equal mix, rollback | 2,589 | 2.35 | 2.61 | 1.94 | 46,050 |

Each row is one trial with a separate sampling thread. The CPU and
system call columns cover the middle of the run, excluding the first
and last two seconds. Kernel time is part of total CPU time. The write
calls include work other than database writes. A single client PUT can
require many writes and syncs. These counters cannot measure device IOPS.

### Larger files and additional writers

With **128 KiB** files on three rotating paths, both updated profiles
cleared 5× in every pair at 256 and 1,000 clients. At 32 clients, the
defaults cleared it twice and WAL cleared it three times. Each row in
the `guard large files` comparison gives medians of three rotated trials
per configuration. Each client ran 128, 16 or four cycles as the fleet
grew. Across 27 runs, the test verified 329,184 timed operations and
reopened 11,592 drives after restart.

| Drives | Clean ops/s | Default ops/s | Gain | WAL ops/s | Gain | p99 in ms, clean / default / WAL |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | 983 | 5,111 | 5.20× | 6,792 | 6.91× | 94.6 / 14.6 / 19.6 |
| 256 | 582 | 5,690 | 9.78× | 7,673 | 13.19× | 1,528 / 103 / 82.9 |
| 1,000 | 466 | 5,944 | 12.74× | 6,861 | 14.71× | 7,172 / 417 / 357 |

At 1,000 drives, PUT p99 fell from 7,713 to 450 ms with the defaults.
GET p99 fell from 638 to 209 ms and DELETE from 2,632 to 107 ms.
The gains are ratios of medians using unrounded rates. At 32 drives
the individual default pairs achieved 5.47×, 5.34× and 4.17×.

Median resident memory after the 128 KiB test on 1,000 drives was
1,719 MiB for the original build, 1,304 MiB for the updated defaults
and 1,235 MiB with WAL. The corresponding 4 KiB samples were 741, 683
and 650 MiB. Readings after the workload can miss peaks during setup,
transfers and verification.

**A busy drive in a fleet.** A separate test combined the original
1,000 clients doing 4 KiB operations with 32 additional connections
writing to drive zero. The listener had 1,056 slots. All clients started
at the same barrier. The mixed rate counts the same 48,000 requests up
to the last mixed reply. The writer rate counts 512 extra 128 KiB PUTs
through the last extra reply. All 32 files passed restart validation in
all nine trials. These rates have separate denominators.

| Build | Mixed ops/s | Mixed p99 (ms) | Extra PUTs/s | Extra PUT p99 (ms) | Time for drive zero's mixed client (s) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Clean | 1,296 | 4,429 | 13.77 | 13,650 | 36.95 |
| Default | 8,536 | 272 | 91.17 | 589 | 5.62 |
| WAL | 20,397 | 125 | 217.79 | 274 | 2.35 |

Default mixed throughput rose 6.59× at the median and WAL rose 15.74×.
Both profiles cleared 5× in all three pairs. Counting all 48,512
operations through the later of the two finish times gave 1,305,
8,627 and 20,615 operations/s respectively. In an earlier comparison
with `integrated1` one default pair only reached 3.50×.
Use `--hot-writers 32 --fresh-checks --client-times` to reproduce this
test and `--size 131072 --files 3` for the larger-file runs.

### Reading multiple blocks per request

The [chunked reader](../filesystems/mount-rs-chunked/src/lib.rs) can
submit adjacent read requests to a block store together. For SQLite a
single worker turn can now read up to eight ranges totalling at most
256 KiB in one read transaction. Larger groups fall back to individual
reads. Single ranges use a separate lookup. Stores can opt in to
grouping. Sparse regions still read as
zeros and a missing or short block fails the read.

In four alternating pairs per size and journal mode, each GET read
128 KiB in eight 16 KiB blocks. The three operations used separate
paths. The table compares the server immediately before and after
grouping. Times are median p99 in milliseconds.

| Journal | Drives | GET | PUT | All operations | Operations/s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Rollback | 32 | 22.5 → 10.9 | 16.8 → 17.6 | 19.2 → 14.9 | 5,003 → 5,157 |
| Rollback | 256 | 163 → 75 | 81 → 90 | 153 → 84 | 5,485 → 5,777 |
| Rollback | 1,000 | 569 → 226 | 347 → 551 | 545 → 537 | 5,232 → 5,066 |
| WAL | 32 | 34.3 → 18.3 | 33.9 → 50.8 | 28.0 → 26.0 | 6,541 → 6,551 |
| WAL | 256 | 139 → 69.5 | 94 → 99 | 118 → 89 | 7,050 → 7,047 |
| WAL | 1,000 | 639 → 221 | 328 → 408 | 629 → 385 | 5,868 → 6,253 |

Grouping improves GET and overall p99 at every size here. PUT p99
increases in every row. With 1,000 rollback drives the throughput cost
was 3.2%. The `grouped block reads` rows in the
[measurements](benchmarks/mixed-drives-20261214/http-runs.csv) include
the individual runs and DELETE timings.

For a second comparison, 1,000 WAL clients each ran eight cycles,
with all six orderings of three builds. The third also skipped empty
commit jobs left in the worker queue when a preceding transaction
stored several blocks together.

| Scheduling | Operations/s | p50 (ms) | p99 (ms) | GET p99 (ms) | PUT p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| One range per worker turn | 5,119 | 120 | 947 | 1,136 | 394 |
| Grouped reads | 5,205 | 160 | 531 | 540 | 587 |
| Grouped reads and skipping empty jobs | 5,226 | 61 | 1,059 | 44 | 1,174 |

Skipping the jobs let priority reads run sooner, but nearly doubled
overall p99 compared with grouping alone. The server keeps grouping
alone. The `large file scheduling` comparison uses fresh connections
for verification after the timed requests.

#### Single-block ranges

For one slice shorter than half the stored block, the SQLite provider
can read just the requested bytes from a block larger than 16 KiB.
It keeps the lookup active until the read completes. Otherwise a delete
and insert between lookup and opening the SQLite BLOB could reuse
the same row number and return another block's data. A regression test
forces that replacement from a second WAL connection. Missing, short,
malformed and overflowing extents are also checked.

The [storage comparison](benchmarks/mixed-drives-20261214/sqlite-ranges.csv)
alternates whole-block retrieval plus copying with the single-range
implementation. There are six pairs per cell, 16 immutable blocks,
a 256 KiB SQLite page cache target and a byte check on every read.
The three positions rotate between the beginning, middle and end.

| Stored block | Read | Original reads/s | Updated reads/s | Original → updated p99 (µs) |
| --- | --- | ---: | ---: | ---: |
| 4 KiB | 4 KiB | 91,798 | 91,181 | 15.3 → 16.4 |
| 16 KiB | 4 KiB | 73,497 | 74,134 | 19.2 → 19.3 |
| 64 KiB | 4 KiB | 46,390 | 58,872 | 26.1 → 26.8 |
| 64 KiB | 64 KiB | 38,567 | 38,388 | 31.3 → 31.7 |
| 1 MiB | 4 KiB | 5,120 | 11,057 | 205 → 173 |
| 1 MiB | 1 MiB | 3,774 | 3,760 | 283 → 284 |

Position still matters. For 4 KiB slices of a 1 MiB block, median
latency fell from 194 to 12 µs at the beginning, 195 to 92 µs in the
middle and 195 to 167 µs at the end. Late reads can still traverse
many overflow pages.

```sh
./scripts/cargo-shared test --release --locked -p mount-rs-sqlite \
  --lib sqlite_range_reads -- --ignored --nocapture --test-threads=1
```

#### Mixed reads and writes through HTTP

An experimental build (`blob2`) applied the range lookup to both
single and grouped reads. Four alternating pairs per workload compare
it with the grouped reader (`ranges1`) on WAL. The final three rows are
longer checks. All rows use three paths per drive. Each latency is the
median p99 in milliseconds for the indicated operation.

| Clients | File / GET | Cycles | Operations/s | GET | PUT |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1,000 | 4 KiB / whole | 12 | 22,662 → 22,582 | 6.54 → 7.08 | 117 → 113 |
| 256 | 64 KiB / 4 KiB | 16 | 13,060 → 13,190 | 2.68 → 3.29 | 58.5 → 58.7 |
| 32 | 1 MiB / 4 KiB | 12 | 1,752 → 1,689 | 4.82 → 3.27 | 90.4 → 126 |
| 128 | 256 KiB / 64 KiB | 12 | 3,833 → 3,960 | 4.17 → 4.32 | 308 → 290 |
| 1,000 | 128 KiB / 4 KiB | 4 | 2,933 → 3,401 | 26.5 → 23.1 | 1,750 → 989 |
| 1,000 | 128 KiB / whole | 4 | 4,048 → 3,456 | 448 → 484 | 689 → 813 |
| 256 | 64 KiB / 4 KiB | 32 | 12,782 → 13,037 | 2.24 → 1.47 | 71.9 → 62.2 |
| 32 | 1 MiB / 4 KiB | 36 | 1,769 → 1,706 | 4.00 → 2.76 | 81.5 → 113 |
| 32 | 1 MiB / whole | 24 | 939 → 1,547 | 105 → 19.8 | 69.8 → 142 |

The 32- and 36-cycle comparisons ran six pairs each. The 1 MiB files
use a 1 MiB chunk and the HTTP server streams the full response in
64 KiB pieces. The faster reads in that workload came with longer
write tails. In all six 36-cycle pairs PUT p99 was higher. For the
128 KiB whole-file test, eight 16 KiB blocks fit in one read group.
That regression prompted a separate comparison of the two lookups.

The repeat used all six orders of three builds, 1,000 clients with WAL
and whole 128 KiB reads. The single-slice version keeps the grouped
query unchanged. Each column reports the median across six trials.

| Cycles | Range lookup | Operations/s | p99 (ms) | GET p99 (ms) | PUT p99 (ms) |
| ---: | --- | ---: | ---: | ---: | ---: |
| 4 | Original | 7,953 | 301 | 184 | 317 |
| 4 | Single and grouped | 7,859 | 297 | 184 | 312 |
| 4 | Single only | 7,857 | 302 | 182 | 318 |
| 8 | Original | 5,230 | 645 | 600 | 666 |
| 8 | Single and grouped | 5,463 | 527 | 435 | 568 |
| 8 | Single only | 5,294 | 600 | 611 | 687 |

The four-cycle slowdown did not repeat. The original build itself ran
almost twice as fast as it had earlier. Compare within a series. The
eight-cycle results favoured applying the lookup to groups, but that
added complexity for an inconsistent benefit. The implementation keeps
the original grouped query and optimises individual slices.

### Sustained mixed requests

**216 cycles on 1,000 drives.** In each of three rotated comparisons,
every client issued 648 operations on eight paths. The `initial 20 seconds`
series used 4 KiB files and 16 KiB chunks. It verified **5,832,000**
timed operations and reopened 9,000 drives. The first interval counts
only responses received within 20 seconds of a common start. All clients
still had work at that point. The other columns cover the complete run.
The spread measures the gap between the first and last client to finish.

| Server | First 20 s ops/s | Full ops/s | Full gain | Full p99 (ms) | Spread (s) | Median elapsed (s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Original | 1,109 | 1,147 | — | 3,666 | 93.040 | 565.1 |
| Updated defaults | 8,280 | 5,583 | 4.87× | 946 | 0.364 | 116.1 |
| Updated with WAL | 24,090 | 23,910 | 20.85× | 104 | 0.118 | 27.1 |

With WAL, the first 20 seconds gained 21.05–22.21× and the complete
runs gained 20.03–21.08×. With defaults, two of three pairs cleared
5× over the first 20 seconds and one cleared it for the full run.
Individual clients completed 10–34 requests in the first 20 seconds
on the original build, 84–170 with the updated defaults and 480–485
with WAL. The [completion records](benchmarks/mixed-drives-20261214/client-fairness.csv)
show that the same drive finished last on all three original runs.
Drives that shared more publication locks with other drives tended
to finish later (rank correlation 0.88–0.89). The updated build used
per-path locks and the magnitude was below 0.07 in all six runs.

**Earlier 72-cycle comparison.** With 72 cycles per client and 1,000
drives, only WAL cleared 5× in every pair. Each of three trials per
setting verified 216,000 timed
operations. In the `sustained integrated` run the default journal
profile met the target in two of three pairs. The spread is the time
between the first and last clients finishing all their timed requests.

| Build | Operations/s | Gain | Pairs ≥ 5× | p99 (ms) | GET p99 (ms) | PUT p99 (ms) | DELETE p99 (ms) | Spread (s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Clean | 1,159 | 1.00× | — | 3,606 | 448 | 4,097 | 3,607 | 34.883 |
| Updated defaults | 6,502 | 5.61× | 2/3 | 871 | 0.61 | 1,128 | 801 | 0.381 |
| Updated with WAL | 22,554 | 19.46× | 3/3 | 134 | 0.67 | 148 | 74.5 | 0.098 |

The first default trial took 50.8 seconds and improved throughput
3.67×. The next two took 31.6 and 33.2 seconds, improving 5.84×
and 5.73×. The WAL trials took 9.5–12.4 seconds and gained
15.02–19.89×. The clean revision took 185–190 seconds.

The earlier `sustained fresh checks` comparison used the same clean
revision and the `scale` build before the scheduling and download changes.

| Build | Operations/s | Gain | Pairs ≥ 5× | p99 (ms) | GET p99 (ms) | PUT p99 (ms) | DELETE p99 (ms) | Spread (s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Clean | 1,149 | 1.00× | — | 3,637 | 460 | 4,110 | 3,606 | 39.018 |
| Updated defaults | 5,723 | 4.98× | 1/3 | 982 | 0.56 | 1,079 | 816 | 0.427 |
| Updated with WAL | 23,233 | 20.21× | 3/3 | 125 | 0.68 | 132 | 72 | 0.091 |

That spread mattered during verification. Three earlier runs of the
clean server [failed during readback](benchmarks/mixed-drives-20261214/http-incomplete.csv)
on the same drive. Early finishers waited for everyone else and could
exceed the 30-second HTTP idle timeout. Two runs recorded 41.4 and
37.2 seconds of idle time on the first failing socket. Those attempts
are excluded. For the complete comparison all clients used a fresh
connection for untimed readback on all builds. There was no reconnect
or retry in the timed phase.

The old server hashed drive and path into 1,024 write locks. For each
client we counted paths on *other* drives sharing its eight locks.
The first failing client had the smallest count (38, compared with a
median of 62). More sharing predicted a later finish on the clean build.
[Spearman rank correlations](benchmarks/mixed-drives-20261214/client-fairness.csv)
were 0.804–0.807 across those three runs. With individual publication gates
all six correlations were between −0.032 and 0.035. In the integrated
repeat, the same correlations ranged from 0.783 to 0.797 on the clean
build and from −0.064 to 0.018 with individual gates.

To isolate this effect, four alternating pairs used the same diagnostic
binary with WAL, 1,000 clients and 36 cycles each. Both paths performed
the gate lookup. One then took the original shared lock instead of the
path's own lock. The old locks reproduced the correlation (0.742–0.755)
and a median 1.09-second spread. Individual gates reduced the spread to
77 ms and overall p99 from 186 to 122 ms. Median throughput was 3.4%
lower at 22,501 versus 23,285 operations/s. Avoiding delays on unrelated
drives explains the change in completion times. The much larger
throughput gain came from other changes.

### Isolating the changes

Moving to shared workers saved 1,992 threads at 1,000 clients. The choice
of baseline matters. Two earlier six-pair experiments held the journal
mode constant at SQLite's DELETE throughout.

- Against a build that already had the single-drive improvements, sharing
  workers and the other multi-drive changes raised median throughput
  from 806 to 5,412 operations/s (6.71×). All six pairs cleared 5×.
  Median p99 fell from 3,699 to 408 ms.
- A later comparison against the unmodified revision gave 1,178 to
  5,289 operations/s (4.49×). No pair cleared 5×. At 32 drives the
  shared build regressed from 4,336 to 3,267 operations/s and p99
  rose from 18.9 to 80.4 ms. The slowest PUTs accounted for much of
  this variation.

The pooled connections now use SQLite's TRUNCATE mode for default
rollback journals. A commit empties the journal so the next transaction
can reuse it. The mode is local to the connection, leaves existing WAL
databases alone and keeps full synchronous commits. In four alternating
pairs on 1,000 drives this raised median throughput from 5,351 to
6,738 operations/s. Median p99 increased from 434 to 1,066 ms. Two runs
stalled, while the other two exceeded 8,400 operations/s with p99
under 300 ms. Changing the journal policy alone cannot guarantee
consistent latency.

**Existing WAL databases.** In the `guard same WAL` comparison both
builds opened databases prepared in WAL mode. All four alternating
pairs at 1,000 drives ran the same 16 cycles on eight paths. Median
throughput rose from **11,096 to 23,052 operations/s (2.08×)**.
Median p99 fell from 633 to 114 ms, with a worst response of 1,298 ms
on the original build and 126 ms on the updated one. Median p50 rose
from 33.5 to 41.5 ms. The clean build ranged from 8,983 to 15,451
operations/s and the new build from 22,707 to 23,290. Gains ranged
from 1.47× to 2.59×.

An earlier four-pair comparison (`integrated same WAL`) gave 18,766
to 21,971 operations/s (1.17×) and p99 fell from 383 to 124 ms.
The clean revision reached 22,295 operations/s in one trial.
The `pinned1` repeat gave 18,491 to 21,599 operations/s (1.17×),
with one pair slower. The original server's performance in WAL mode
varied substantially between runs.

Earlier four-pair comparisons against the clean revision also show
substantial baseline variation. The `settled` build gave 8,729 to
22,136 operations/s (2.54×) and the `scale` build gave 14,547 to
21,730 (1.49×), with the clean revision winning one pair. A control
starting after the single-drive fixes gave 10,035 to 22,867 (2.28×).
None of the WAL-to-WAL comparisons reached 5× at the median.

### SQLite workers and disk syncs on macOS

The earlier server allocated one worker thread per SQLite connection.
With 1,000 split stores that meant 2,000 SQLite threads in addition to the
HTTP runtime. The new server keeps all 2,000 connections but limits active
SQLite work to eight workers by default on macOS. [Linux HTTP servers](#linux-container)
default to 64. Each connection has one position
in the ready queues, even if several callers are waiting on it. With at
least four workers, one serves only priority block reads. The others
alternate between waiting reads and ordinary work. All writes to one
connection still execute serially.

With WAL on 1,000 private drives, adding workers above eight did
little for throughput and sometimes hurt read latency. The
[worker comparison](benchmarks/mixed-drives-20261214/wal-workers.csv)
used the same mixed sizes as the release comparison, before the
one-frame read change. Each cell shows **ops/s and GET p99 in ms**
from one run. The cache columns use a 1 MiB, 16-block limit per drive.

| SQLite workers | Equal mix | Equal mix, cache | 75% reads | 75% reads, cache |
| ---: | ---: | ---: | ---: | ---: |
| 5 | 17,132 / 1.1 | 17,676 / 0.8 | 32,759 / 15.0 | 38,159 / 14.7 |
| 8 | 19,256 / 4.2 | 19,793 / 1.1 | 33,276 / 9.8 | 39,761 / 4.0 |
| 16 | 18,351 / 4.0 | 19,287 / 2.1 | 34,062 / 52.4 | 41,391 / 30.9 |
| 24 | 18,238 / 8.1 | 19,505 / 4.7 | 31,617 / 64.8 | 40,057 / 46.8 |

The worker limit affects both commit contention and read latency.
With 1,000 active clients, 12 cycles each, TRUNCATE and three trials per
setting, eight workers gave the highest median throughput. Five and six
were close. Three workers left no dedicated reader. At that setting
median GET p99 was 41.7 ms, compared with 7.7 ms at eight. These results
are sensitive to the host and concurrent disk activity.

| Workers | Median ops/s | Lowest ops/s | Median p99 (ms) |
| ---: | ---: | ---: | ---: |
| 3 | 6,976 | 6,096 | 373 |
| 4 | 7,612 | 7,555 | 298 |
| 5 | 8,161 | 8,097 | 286 |
| 6 | 8,250 | 7,471 | 287 |
| 8 | 8,327 | 8,205 | 283 |
| 10 | 8,246 | 4,255 | 286 |
| 12 | 5,971 | 5,716 | 1,011 |
| 16 | 7,160 | 7,067 | 340 |

The integrated server repeated the smaller 4 KiB workloads at different
worker limits, four trials per size, limit and journal mode. Each cell
shows **median ops/s and median p99 in milliseconds**. Eight workers
had the lowest median WAL latency at both sizes. With 256 clients,
16 workers raised WAL throughput by 2.9% but increased p99 by 7.2%.

| Journal | Workers | 32 drives | 256 drives |
| --- | ---: | ---: | ---: |
| Rollback | 4 | 7,749 / 10.1 | 6,867 / 504 |
| Rollback | 6 | 4,335 / 143 | 6,652 / 453 |
| Rollback | 8 | 6,064 / 11.5 | 8,501 / 69 |
| Rollback | 12 | 7,547 / 10.6 | 5,696 / 514 |
| WAL | 4 | 17,127 / 5.4 | 19,094 / 33.2 |
| WAL | 8 | 18,756 / 5.1 | 22,372 / 30.8 |
| WAL | 12 | 18,019 / 6.7 | 21,456 / 33.6 |
| WAL | 16 | 16,989 / 8.7 | 23,022 / 33.0 |

The eight-worker rollback runs at 256 drives ranged from 3,280 to 8,939
operations/s. Three were fast, one stalled. Even the fastest median in
each rollback column included at least one request over 600 ms. A fixed
worker count did not eliminate long write stalls.

A second sweep used six trials for each of six arrangements at both
sizes. Each cell shows median operations/s and median p99 (ms) in
the `directories and workers wider` suite. The subdirectory variant
gave each drive a separate parent directory on the same filesystem.

| Worker limit and layout | 32 drives | 256 drives |
| --- | ---: | ---: |
| 4 | 8,035 / 9.23 | 7,712 / 74.76 |
| 8 | 6,367 / 27.24 | 8,461 / 71.75 |
| 8 with subdirectories | 4,577 / 16.49 | 3,908 / 925.26 |
| 16 | 5,544 / 14.22 | 7,274 / 86.89 |
| 32 | 3,028 / 36.31 | 3,325 / 191.17 |
| 64 | 4,464 / 18.17 | 1,853 / 337.51 |

Four workers beat eight in half of the 32-drive pairs and two of six
256-drive pairs. The slowest request still exceeded 1.7 seconds at
both sizes with four workers. A limit of 64 on 32 split drives allows
one thread per connection and uses the original DELETE journal mode.
Adding workers or subdirectories did not consistently help.

An earlier controlled comparison (`page and journal controls pjrn`)
replaced TRUNCATE with PERSIST while retaining full synchronous commits.
PERSIST lowered median throughput from 7,871 to 3,021 operations/s at
32 drives, from 8,553 to 2,023 at 256 and from 8,421 to 1,929 at 1,000.
At 1,000 drives p99 increased from 278 to 2,729 ms. The server keeps
TRUNCATE on pooled connections using rollback journals.

Even a small pool can stall. In one instrumented run with 32 independent
drives, a SQLite block commit took 1.76 seconds. All eight workers were
busy at its midpoint, and another job waited 1.07 seconds in the queue.
A 256-drive run with 12 workers showed a 673 ms block commit and a 798 ms
queue wait. These were individual outliers in early tests using a single
path per client.

A diagnostic build timed calls to SQLite's Unix file interface. Across
[20 trials](benchmarks/mixed-drives-20261214/sqlite-vfs.csv), **all 175
file calls that took at least 100 ms were syncs**. The traces cover
setup, the mixed workload and verification in the first process.

- In one 32-drive trial, all seven general workers spent 908–916 ms in
  overlapping syncs on block and metadata files or their journals. The
  slowest PUT took 1,057 ms and DELETE 957 ms. GET stayed under 1 ms.
  The overall p99 of 9.9 ms hid that stall.
- At 1,000 drives with 36 cycles per client, seven simultaneous syncs
  occupied 6.97 seconds of a 23.09 second observation. The timed
  workload reached 5,213 operations/s, with a 1,869 ms overall p99 and
  0.8 ms GET p99. Two repeats reached 8,252 and 8,214 operations/s at
  276 and 278 ms p99. One of those also had long syncs during setup.

The reserved reader can keep serving unrelated GETs during write stalls.
Elapsed times include scheduling delays. Distinguishing filesystem,
device and scheduling costs would require host tracing.

### Restarting across SQLite releases

The [upgrade test](benchmarks/mixed-drives-20261214/README.md#checking-compatibility-across-restarts)
alternated the original and updated releases on the same databases
at 32 and 1,000 drives. The updated server enabled WAL on the
original files. Each build read the other's writes, including
namespace changes still waiting to be consolidated. All three
readback phases passed at each scale. The final 1,000-drive launch
checked 60,500 blocks with 1,058,816,000 payload bytes. WAL stayed
enabled when both builds omitted the setting.

### Opening 1,000 SQLite drives

Creating the SQLite tables and applying migrations in a single
transaction avoids an extra schema commit on each of 2,000 databases.
A failure rolls the schema changes back on that database. Each drive
opens in configuration order by default. Enabling WAL remains a persistent
change even if a later schema check fails.

The [macOS comparison](benchmarks/mixed-drives-20261214/opening.csv)
held the SQLite worker limit at eight. The earlier server already
used the worker pool. The updated server also includes the listener
changes below. Each cell reports median seconds to readiness in four
alternating pairs, before and after. The tests reopened the databases
after four mixed cycles on each drive. These times exclude client
setup and all timed requests.

| Journal | New databases (s) | Existing databases (s) |
| --- | ---: | ---: |
| Rollback | 4.31 → 2.95 | 1.21 → 1.16 |
| WAL | 3.71 → 3.24 | 1.49 → 1.46 |

All eight fresh starts were faster. Launching against existing databases
saved little. See also the [schema failure tests](benchmarks/mixed-drives-20261214/README.md#startup-and-setup).

In [36 runs with the released option](benchmarks/mixed-drives-20261214/opening-release.csv),
both private-drive checks were on and eight SQLite workers served
1,000 drives. The table shows median seconds across six orders per
journal mode. These trials measured the updated server throughout.

| Journal | Simultaneous opens | First ready (s) | Reopened (s) | First shutdown (s) |
| --- | ---: | ---: | ---: | ---: |
| Rollback | 1 | 2.56 | 1.08 | 1.10 |
| Rollback | 2 | 2.06 | 0.82 | 1.16 |
| Rollback | 4 | 1.91 | 0.74 | 1.26 |
| WAL | 1 | 2.79 | 1.31 | 1.69 |
| WAL | 2 | 2.16 | 0.93 | 1.72 |
| WAL | 4 | 2.12 | 0.89 | 1.79 |

Four simultaneous opens improved both initial readiness and reopening
in all 12 comparisons with one at a time. The benefit was mostly
available at two. The first shutdown took longer at four, especially
with rollback journals. This option only applies to independent SQLite
drives.

### Reconnecting 1,000 HTTP clients

For the [journal release and 1,000 private drives](benchmarks/mixed-drives-20261214/README.md#connecting-1000-clients-to-the-release),
**42 of 42** trials allowing 32 to 768 clients to connect at
a time passed. With all 1,000 allowed to start together, **16
of 18** passed. One group saw connection resets before seeding
completed, another during checks after restart. No failed run
contributes a rate. The second series with 32 extra writers
had its fastest median setup at 128 simultaneous clients
(0.638 s). The [main comparisons](#local-journals-on-1000-drives)
kept the setup limit at 32 and ran all 1,000 clients at once
for the measured work.

In a [48-trial comparison of one and eight processes](benchmarks/mixed-drives-20261214/README.md#distributing-a-burst-of-new-connections)
all 24 attempts with setup limited to 32 passed. One of the 24
simultaneous starts failed on a new socket during readback. Eight
processes took over four times as long for simultaneous setup and
raised p99. Use one process for this workload and limit the number
of new connections in progress.

Steady-state concurrency and a simultaneous start exercise different
limits. With 1,024 connection slots and the original single accept task,
all six bursts in an alternating comparison failed before the timed load.
Between 82 and 323 clients per trial saw their first PUT fail, 1,360
failures across 6,000 clients. The first error in every trial was a
connection reset. The host's TCP listen backlog limit was 128. Raising the
requested backlog alone still produced resets in three attempts.

Above 256 slots the next build ran up to eight accept tasks on one
listener. Each new connection yielded to runnable tasks before its first
request. This passed the six paired bursts, but two of eight repeats
still failed. A further change let a new connection yield again while
the live connection count increased, up to eight yields total. No timer
delays an established connection.

All eight trials of this version passed, as did eight repeats on each of
four later builds. Each run used 1,000 simultaneous starts, three cycles
per client, a shutdown and another 1,000 simultaneous starts with readback.
Half used WAL. The latest eight (`guardburst`) verified 72,000 timed
operations. Medians were 3,453 operations/s with rollback journals and
20,718 with WAL. The earlier `burstend` repeat reached 8,356 and 22,719
respectively. The [burst results](benchmarks/mixed-drives-20261214/http-bursts.csv)
include the earlier failures. Two further trials with 12 cycles per drive
reached 8,416 operations/s with rollback journals and 21,565 with WAL.
There were no client retries in these tests.

Testing several consecutive reconnects exposed a further limit. When
the runtime was busy serving requests, all eight accept tasks could wait
behind them. The server now gives up to four of those loops their own
threads. The loops share the listener, the active connection limit and
the shutdown signal. For 256 or fewer connections the server still uses
one task. If an accept thread cannot start, the runtime takes its place.
The CLI reports the final accept and connection-limit counters on
shutdown as well as changes during the run. Neither counter can detect
a socket dropped before the server sees it.

The [repeat connection tests](benchmarks/mixed-drives-20261214/README.md#repeat-connections)
compared eight runtime tasks with four runtime tasks and four dedicated
threads on macOS. Each SQLite trial used 1,000 private drives, mixed file
sizes, WAL and 32 extra writers. Five groups of connections covered
seeding, checks and the timed workload, readback, restart and verification.
A reset in any phase failed the entire trial. The runtime thread count
applies to the server alone. The two versions alternated order each pair.

| Server runtime | Concurrent starts | Earlier listener | Updated listener |
| --- | ---: | ---: | ---: |
| Default | 1,000 | 6/6 passed | 6/6 passed |
| Two workers | 1,000 | 0/6 passed | 6/6 passed |
| Two workers | 32 | 4/4 passed | 4/4 passed |

In the listener comparison the updated server passed 15/15 SQLite
trials with simultaneous starts at the default thread count and 21/23 with two
workers. One GET failed before shutdown and one after restart. Neither
failure produced a server connection-limit event. A **later** test on
the same macOS server binary with a rebuilt client and the default
thread count lost 94 of 1,000 clients during setup. The first reported
error was a connection reset on a PUT. The server passed another
simultaneous start with 75% reads and the crash test. For a separate test
using memory and one runtime worker, 3/8 paired runs passed with the
earlier listener and 8/8 with the updated listener. Success under a
burst depends on the host and its listen queue. **Stagger reconnects.**
With [32 connections being established at once](benchmarks/mixed-drives-20261214/restart.csv),
the eight-path test passed with 1,000 active clients plus 32 writers,
including checks of all their files after restart.

The [next round of 81 connection trials](benchmarks/mixed-drives-20261214/README.md#more-simultaneous-starts-with-wal)
compared that listener with two prototypes. One introduced a short
delay on a new connection during a burst. The other also accepted
pending sockets in batches of up to 32. At the default worker count,
**each version lost connections in two out of six** simultaneous
starts with SQLite. With 32 starts at a time, all nine trials passed
with the same 1,000 clients and 32 extra writers. There were no
retries.

The [follow-up listener tests](benchmarks/mixed-drives-20261214/README.md#draining-a-queue-of-new-connections)
kept the same listener as a control. It passed all 16 simultaneous
SQLite starts, as did two prototypes that accepted sockets in batches
without a delay. A third prototype lost 771 clients during setup across
three failed trials. No prototype improved on the control in this test.
The earlier failures on the same host are still relevant when planning
a restart.

### Rotating credentials on 1,000 drives

With one token file per drive, a single blocked read could hold up
every other drive's credential change. The HTTP server now uses up to
eight readers and keeps reloads for a given drive in order. A blocked
file still delays revocation on its own drive. Check the outcome for
that drive before relying on a revocation. See the
[rotation procedure](serve-http-runbook.md#rotation).

Across [four alternating pairs](benchmarks/mixed-drives-20261214/token-files.csv),
the median time to process 1,000 changed token files after SIGHUP fell
from 49.47 to 22.60 ms. These times span the signal to the last reload
event in 32 scans per build. Writing the files precedes timing.

Each trial then held the first token file open as a blocked pipe for
two seconds. During the hold, the earlier server rotated zero other
drives. The new one rotated all 999 in 21.31–23.06 ms. All 1,000
drives accepted the new tokens after release. The eight trials checked
72,000 HTTP responses covering the current, previous and neighbouring
drive's tokens. A separate run using the
[runbook configuration](serve-http-runbook.md#capacity) with temporary
paths also passed these checks and reopened all 2,000 databases.

With [`http.require_distinct_tokens`](serve-http-runbook.md#tokens) enabled,
[three 1,000-drive tests](benchmarks/mixed-drives-20261214/private-credentials.csv)
tried to add another drive's active token to each rotation. All 3,000
changes failed and each drive kept its previous credentials. When all
drives requested the same fresh token, exactly one per trial accepted
it. Repeating the scan kept that assignment. All 42,000 HTTP checks
passed. The median time for a valid 1,000-file change was 24.26 ms
across 24 scans. This optional check covers active credentials within
one process. Keep retired tokens out of future rotations and give each
drive its own backing files.

A token file can change after the startup checks. On Unix even closing
a second read-only descriptor to a SQLite file can release the process's
file locks. With `http.require_distinct_sqlite_files`, reload checks
the replacement against reserved storage paths before opening it. A
[regression test](../apps/mount-rs-cli/src/token_reload.rs) holds a
transaction open during the check and verifies from a second process
that the writer still has the lock.

In [four more pairs](benchmarks/mixed-drives-20261214/fleet-rotation.csv)
the new check rejected all 4,000 replacement paths pointing at live
databases or sidecars. Per 1,000 valid rotations the median time
increased from 29.00 to 33.96 ms. With one file blocked, the other
999 completed in 32.66–34.27 ms on the updated release.

### Isolation under lock contention

SQLite can also wait for other connections. In a pooled block read, block
put, lease change, metadata publication or snapshot save, a busy database
gets a short wait of 5 ms. If it is still locked, the caller backs off
without holding a worker. Only reads and writes known to have made no
commit qualify. Every new write attempt checks its preconditions again.
The usual five-second budget applies to reads, lease changes, publication
and snapshot saves. Block puts use their existing separate retry budget.
Slow filesystem calls, commits and other SQLite operations can still
occupy workers.

In a fault test eight external connections each held a lock on a separate
database for three seconds. After starting eight blocked requests, the
test issued a GET and PUT on two other drives. For the lease test it
timed the locks to coincide with the scheduled renewals instead. Each row
compares the shared pool immediately before and after the relevant fix.
These are individual observations, in milliseconds.

| Contended operation | Drives | Unrelated GET before / after | Unrelated PUT before / after |
| --- | ---: | ---: | ---: |
| Block puts, rollback journal | 1,000 | 4.3 / 1.3 | 2,867 / 3.7 |
| Metadata publication, rollback journal | 1,000 | 4.3 / 1.0 | 2,857 / 3.2 |
| Block reads, exclusive locks | 1,000 | 2,859 / 2.9 | 2,860 / 6.6 |
| Lease renewals, rollback journal | 32 | 3.9 / 0.9 | 1,778 / 1.8 |
| Lease renewals, WAL | 32 | 3.1 / 3.5 | 1,767 / 4.6 |

The [seven final repeats](benchmarks/mixed-drives-20261214/locked-drives.csv)
also covered WAL block puts and metadata publications. No locked operation
completed early. In the five 1,000-drive tests, the unrelated GET took
0.51–2.34 ms and the PUT 1.24–4.68 ms. During scheduled lease renewals on
32 drives, those calls took at most 4.47 and 6.29 ms.

Retries exposed a second problem. If a transaction with 32 blocks hit a
lock, its 32 retries each needed a separate transaction. The same worker
could make all 32 attempts in succession. The pool now yields after one
retry and serves one queued priority read at a time per connection.

With 32 drives, eight block databases locked for three seconds and a
512 KiB PUT per locked drive, two other clients repeatedly issued a GET
and a 4 KiB PUT on separate drives. They waited 15 ms after each response.
Across four paired trials per mode the median of the unrelated PUT
medians fell from 200 to 9.9 ms with the rollback journal and 199 to
7.4 ms with WAL. The slowest such PUT fell from 249 to 23 ms and 227 to
17 ms respectively. No blocked request acknowledged early. After release,
each database held the original block and exactly 32 new blocks, and
readback matched on every affected drive.

In another test, a second SQLite connection changed the lease owner
and incremented the fence after the
server had stored a replacement block and before it could publish metadata.
In both journal modes the stale PUT returned HTTP 503 with `ESTALE`. The
server preserved the successor's token and exited with an error on shutdown
after losing ownership. Once the test released the successor's lease, a
restart recovered the old bytes and the neighbouring drive's successful
write.

### Running out of space on one drive

In the [first eight HTTP trials](benchmarks/mixed-drives-20261214/sqlite-capacity.csv),
32 writers tried to replace files on a drive whose SQLite block
database could no longer grow. The server used both rollback and WAL
in separate runs. Before the error mapping change all 128 failed PUTs
reported `500 EIO`. After the change all 128 reported
`507 ENOSPC`. The server did not suggest an immediate retry.
Only SQLite's actual `SQLITE_FULL` code qualifies. A trigger that
returns the same wording still produces an I/O error.

Each of those trials used 32 drives. All 248 independent PUTs to the other
drives succeeded. The affected database still contained exactly the
32 original blocks. Every original file passed readback during the
failure and after restart. With the limit lifted, all 32 replacements
per trial succeeded and survived another restart. Readiness remained
healthy while only the block database was full.

Four repeats with 1,000 drives returned `507 ENOSPC` on all 128
failed replacements. All 3,996 PUTs to other drives succeeded.
These tests imposed the limit in a diagnostic build.

The [release check](benchmarks/mixed-drives-20261214/fleet-capacity.csv)
instead set [`sqlite_block_max_bytes`](serve-http-runbook.md#one-thousand-clients-with-separate-drives)
on one drive. Across six trials with 1,000 drives, 192 replacements
failed with `507 ENOSPC` and all 5,994 independent writes succeeded.
The original files survived restart and replacements succeeded after
lifting the limit. This setting caps the logical size of the block
database on that connection. Allow separate space for metadata and
journal files.

The [SQLite tests](../providers/mount-rs-sqlite/src/storage.rs)
also cover rollback of a single 32-write transaction, a metadata
publication that had to clear earlier changes, and a
[snapshot save](../providers/mount-rs-sqlite/src/lib.rs) at capacity.
Both failed publications preserved their previous revisions. A
metadata write can need space even to release the writer lease.
These tests impose a database page limit and leave free space on the
host. A full filesystem can interrupt unrelated writes too.

### Memory and shutdown

In a [longer run](benchmarks/mixed-drives-20261214/endurance.csv) with
WAL, **1,000 clients completed 2,880,000 verified operations in 147.64 s**
(19,507/s). All clients started together, each with its own token file,
eight paths and 4 KiB files. In the first minute every client completed
1,270–1,277 requests, or 21,221/s in aggregate. The last client finished
239 ms after the first. Overall p99 was 223 ms. PUT, GET and DELETE p99
were 342, 0.62 and 184 ms respectively.

The [140 samples](benchmarks/mixed-drives-20261214/endurance-resources.csv)
peaked at 830 MiB RSS, 27 threads and 7,018 descriptors. All 1,000 leases
renewed without a change of owner or fence. Shutdown took 2.92 s. The
restarted server reopened every drive and passed all data and isolation
checks. Disk use [continued to grow](#separate-metadata-and-block-databases)
even with a fixed set of live files. This was one run for capacity
planning. To repeat it after the [release builds](#reproduction), run

```sh
python3 -I scripts/bench-http-drives.py \
  --binary "$CARGO_TARGET_DIR/release/mount-rs" \
  --client "$CARGO_TARGET_DIR/release/examples/drive_load" \
  --clients 1000 --setup 1000 --files 8 --cycles 960 \
  --size 4096 --chunk-size 65536 --wal --token-files --fresh-checks \
  --client-times --active-seconds 60 --sample-resources --storage-audit --timeout 480
```

In two separate runs with resource sampling, every drive renewed its
writer lease without a change of owner or fence. Both servers used 19
threads. Each client held a single socket open. The samples include
client setup and verification and can miss brief peaks. The runs have
different lengths and are for sizing.

| Journal | Verified operations | Ops/s | Elapsed | p99 | Highest sampled RSS | Open descriptors | Clean shutdown |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Rollback | 360,000 | 5,219 | 68.98 s | 1,128 ms | 819 MiB | 3,018 | 1.10 s |
| WAL | 1,200,000 | 20,864 | 57.51 s | 288 ms | 883 MiB | 7,010 | 2.29 s |

All 1,000 clients completed 120 cycles each with rollback journals and
400 each with WAL. The last client finished 65 ms and 29 ms after the
median client respectively. Before the WAL server shut down, the main
database files totalled 1.94 GB and the WAL files 1.09 GB. Both fresh
servers reopened every drive and all contents matched.

The updated server also ran the [different-size workload](#different-file-sizes-across-1000-drives)
for 72 cycles per client with 1,000 simultaneous starts and resource
sampling. Each journal mode completed 216,000 operations with 19 threads.
The two rows are single observations. The RSS column includes the sample
taken immediately after the load generator exited.

| Journal | Ops/s | Elapsed | p99 | Highest sampled RSS | Open descriptors | Clean shutdown |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Rollback | 6,654 | 32.46 s | 845 ms | 1,027 MiB | 3,017 | 1.14 s |
| WAL | 19,347 | 11.16 s | 123 ms | 1,178 MiB | 7,010 | 2.26 s |

No owner or fence changed. All leases renewed in the rollback run.
The shorter WAL run ended without an observed renewal. Each of the
2,000 split stores across both runs passed readback after restart.

For a separate checkpoint experiment, two pairs of runs each performed
450,000 operations across 1,000 drives with WAL and one path per client.
With SQLite's original page cache and checkpoint settings the WAL files
totalled 5.25 GB and clean shutdown took 25.1 seconds. With a 256 KiB cache
target per connection and staggered checkpoints, the WAL files totalled
1.07 GB, shutdown took 1.73 seconds and median throughput rose from 20,288
to 27,584 operations per second. These sizes exclude the main databases.

Shorter checkpoint intervals hurt sustained throughput in smaller pools.
At 128 clients running 192 cycles each on eight paths, the original
1,000-page threshold gave a median 22,881 operations/s and 21 ms p99
across four trials. Staggering around 128, 192 or 256 pages yielded
7,292–11,973 operations/s and 129–279 ms p99.

A second sweep at longer intervals kept the standard cache on up to
256 connections. The table compares the original 1,000 pages with a
threshold of 600–999 pages selected by hashing each database path.
All variants used WAL and full synchronous commits. The 4 KiB trials
used eight paths and six pairs. The others used three paths and four
trials per setting. WAL sizes are decimal MB just before shutdown.

| Drives | File / GET | Cycles | Operations/s | Overall p99 (ms) | PUT p99 (ms) | WAL (MB) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 32 | 4 KiB / whole | 256 | 19,048 → 19,177 | 5.04 → 5.04 | 5.53 → 5.48 | 264 → 212 |
| 128 | 4 KiB / whole | 192 | 24,066 → 24,637 | 16.4 → 16.1 | 17.6 → 17.3 | 985 → 828 |
| 32 | 128 KiB / whole | 128 | 7,112 → 7,027 | 27.8 → 19.2 | 47.6 → 35.1 | 266 → 215 |
| 32 | 1 MiB / 4 KiB | 36 | 1,748 → 1,791 | 101 → 86 | 153 → 117 | 166 → 151 |
| 32 | 1 MiB / whole | 24 | 1,581 → 1,545 | 106 → 91 | 155 → 126 | 158 → 141 |

For whole 1 MiB reads that cost 2.3% of throughput, and DELETE p99
rose from 51 to 61 ms. Shorter intervals can make stalls worse. A
480–799 page window raised PUT p99 to 202 ms for the 4 KiB slices.
The pool uses the 600–999 page range when databases outnumber workers,
scaling it down with the cache budget to 96–159 pages at 2,000 databases.
Small pools with a worker per database keep the original checkpoint
setting. Checkpoint scheduling only affects connections using WAL.

#### WAL settings on 1,000 private drives

On the mixed-size workload, changing the server thread count and
SQLite file layout gave smaller effects than switching from rollback
journals to WAL. All the following tests ran with the 1 MiB block
cache per drive, 128 KiB HTTP reads, 64 KiB storage chunks, eight
SQLite workers and full synchronous commits.

In the [runtime tests](benchmarks/mixed-drives-20261214/wal-runtime.csv),
four Tokio workers gave 44,659 operations/s with 75% reads. Ten gave
41,615 and 41,174 in the two controls. With equal traffic four workers
gave 18,098. The two ten-worker controls ranged from 14,488 to 19,861.
Their PUT p99 ranged from 132 to 514 ms, with GET p99 at 1.3 ms in
both. A single run can give misleading results even on the same host.

In the [file layout trials](benchmarks/mixed-drives-20261214/wal-layout.csv)
the standard 4 KiB pages on both databases gave 19,059 and 20,122
operations/s on the equal mix. No alternative exceeded both runs.
With 2 KiB metadata pages and 4 KiB block pages, throughput was 19,816
and WAL files occupied 776 MiB before shutdown. With 16 KiB metadata
pages those figures were 13,312 and 2,511 MiB.

Reducing the automatic checkpoint range from 96–159 to 48–79 pages
for block databases alone gave 18,030 operations/s and 779 MiB of
WAL files in the equal mix. The controls for this sweep gave 16,086
and 17,499 with 1,017 MiB each. Applying the shorter interval to
both databases reduced WAL files to 529 MiB, but gave 13,913
operations/s and PUT p99 of 472 ms. Every non-default setting had
only one trial per workload. These measurements give no reason to
increase the page size or defer more work to shutdown.

#### Choosing block pages separately on each drive

In the [later comparison](benchmarks/mixed-drives-20261214/wal-recheck.csv)
all drives kept the same 64 KiB storage chunks. The block database
page size varied by the typical file size on that drive. SQLite
metadata pages stayed at 4 KiB. These are WAL measurements on the
same `fleet` release, with two runs per alternative.

| SQLite workers | Block pages on 4 / 16 / 128 KiB drives (KiB) | Cache per drive | Ops/s | PUT p99 (ms) | GET p99 (ms) | Server RSS (MiB) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 8 | 4 / 4 / 4 | off | 17,735 | 151.7 | 1.82 | 1,036 |
| 8 | 4 / 4 / 16 | off | 18,417 | 138.2 | 1.88 | 1,247 |
| 8 | 4 / 16 / 16 | off | 18,770 | 134.6 | 3.43 | 1,338 |
| 8 | 4 / 4 / 64 | off | 19,159 | 134.8 | 2.21 | 1,474 |
| 8 | 4 / 16 / 16 | 1 MiB | 20,553 | 138.2 | 1.83 | 1,684 |
| 12 | 4 / 16 / 16 | 1 MiB | 22,035 | 127.3 | 1.57 | 1,681 |
| 16 | 4 / 16 / 16 | 1 MiB | 21,517 | 127.6 | 2.63 | 1,694 |

The first row uses six control runs. Cached profiles also raised
the HTTP read size from 64 to 128 KiB. The two 12-worker runs
delivered 21,991 and 22,079 operations/s, with 1.56 GB of WAL
files just before exit. Compare memory and disk budgets before
choosing these settings. File size was predictable for the full
trial on every drive. The page size persists even if workloads
change.

In a [six-pair repeat](benchmarks/mixed-drives-20261214/drive-pages.csv)
both page changes helped throughput in all six orders. The runner
also checked the page sizes and WAL flags on every database after
restart and shutdown. The middle option had a slower median PUT p99
despite better overall throughput.

| Pages on 4 / 16 / 128 KiB drives (KiB) | Ops/s | Median paired gain | PUT p99 (ms) | RSS (MiB) | Live WAL (MiB) | Closed block databases (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 / 4 / 4 | 17,538 | Reference | 151.1 | 1,041 | 1,026 | 868 |
| 4 / 4 / 16 | 18,416 | 5.7% | 158.6 | 1,246 | 1,182 | 886 |
| 4 / 16 / 16 | 18,882 | 7.7% | 134.8 | 1,335 | 1,481 | 910 |

With 16 KiB pages on the 300 larger-file drives, the extra 41 MiB
in closed block files came from 23 MiB across the 200 medium
drives and 18 MiB across the 100 largest. The extra space in live
WAL files was about 454 MiB. All three options used eight SQLite
workers and 64 KiB reads without a block cache.

In the separate 36-run series where all drives kept 4 KiB pages,
the eight controls gave 16,956 operations/s. With 48 SQLite
workers, GET p99 rose from 3.29 to 18.13 ms and throughput fell
to 16,146. With eight SQLite workers, four Tokio threads, a
1 MiB cache per drive and 128 KiB HTTP reads, throughput was
18,050 operations/s.

#### Where the long write stalls occurred

The [timed runs](benchmarks/mixed-drives-20261214/wal-timing.csv) used
a diagnostic build of the updated server. The [file trace](benchmarks/mixed-drives-20261214/wal-file-calls.csv)
timed SQLite calls separately on each worker. Seven workers issued
syncs and the eighth only read data. In the two 216-cycle runs using
rollback journals, all seven were inside slow sync calls together for
12.54 and 12.78 seconds. With WAL those times fell to 1.84 and 3.07
seconds. GET p99 stayed below 1 ms in all four runs. A separate reader
limited the effect on clients that were ready to read.

| Journal and cycles per drive | Runs | Ops/s | PUT p99 (ms) | Approx. writes per op | Approx. syncs per op | Longest sync (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Rollback, 36 | 2 | 7,957 | 293 | 16.0 | 3.99 | 19 |
| WAL, 36 | 5 | 18,910 | 143 | 10.6 | 1.09 | 33 |
| Rollback, 216 | 2 | 6,135 | 1,239 | 16.4 | 4.02 | 1,618 |
| WAL, 216 | 2 | 16,678 | 423 | 10.8 | 1.10 | 383 |
| WAL, 216 with earlier block checkpoints | 2 | 17,158 | 400 | 10.9 | 1.16 | 374 |

These equal-mix runs used the same eight paths per drive and no block
cache. The first four numeric measures after the run count are medians.
To estimate calls per request, divide each run's call rate over the
[interior measurement windows](benchmarks/mixed-drives-20261214/README.md#timing-sqlite-file-operations)
by its overall HTTP rate. These calls include checkpoint work and
lease renewals. Durations include time waiting to be scheduled.
They do not identify device service time.

Of the 1,329 syncs that took at least 10 ms across the two long WAL
controls, 922 were on main database files and 407 on the WAL files.
Reducing just the block checkpoint range to 48–79 pages lowered median
WAL space from 1,047 to 798 MiB. PUT p99 improved from 486 to 392 ms in
one pair but rose from 361 to 409 ms in the other. The default stays
at 96–159 pages with 2,000 connections.

The separate [28 tuning runs](benchmarks/mixed-drives-20261214/wal-knobs.csv)
varied HTTP buffering, vectored writes, SQLite caches, namespace changes
and the block read queue. The equal-mix controls delivered 17,232 and
17,084 operations/s. The best alternative reached 17,522. With 75% reads
the controls alone varied from 43,379 to 36,299. No setting warranted
a change to the defaults based on these single trials.

#### Allocation costs with 1,000 separate drives

For small drives two tables accounted for much of the memory
required just to mount a filesystem. One counted references to
open inodes. The other coordinated cache misses so that callers
waiting for a block could share a read. Together they accounted
for about 250 MiB across 1,000 drives, before any file was opened.

The [footprint test](benchmarks/mixed-drives-20261214/README.md#memory-after-the-first-cache-miss-and-open)
measures live Rust allocations in one process, using in-memory
storage to exclude the network and journal. Allocating both tables
at first use saved memory until every drive used them. Allocating
open references in groups of 64 and sizing the miss table to
the cache kept the saving after use.

| Phase across 1,000 drives | Original MiB | Delayed MiB | Smaller MiB |
| --- | ---: | ---: | ---: |
| Mounted | 275.93 | 26.06 | 26.31 |
| One 4 KiB file per drive | 289.98 | 40.11 | 40.37 |
| One cache miss per drive | 289.98 | 165.11 | 55.99 |
| One open handle per drive | 291.10 | 291.23 | 64.92 |

A [later footprint test](benchmarks/mixed-drives-20261214/allocation-checks.md#memory-across-1000-open-files)
compared `73ef6a95` with a build that allocates waiter queues on
first contention and skips the access-time table on `noatime`
drives. Across 1,000 cached drives, live memory at mount went
from 26.92 to 15.84 MiB. With one file open on every drive it
went from 64.10 to 37.76 MiB. The first contended wait on a
gate costs one extra allocation. Strict access-time tracking
still has its table.

A [follow-up using HTTP](benchmarks/mixed-drives-20261214/allocation-checks.md#idle-memory-after-the-queue-change)
measured live allocations of 59.21 and 29.88 MiB after four
rounds of reconnects and 15 seconds idle, both with two-second
cache expiry. RSS was 428.25 and 391.56 MiB respectively.
The [release throughput comparison](benchmarks/mixed-drives-20261214/allocation-checks.md#release-results-with-1000-independent-clients)
showed considerable variation. The median paired change relative
to the previous journal server was +3.72% over 36 cycles and
−7.23% over 216 cycles. A [repeat with identical copies of
each server](benchmarks/mixed-drives-20261214/allocation-checks.md#repeating-the-long-run-with-identical-executables)
covered another 20,736,000 operations. Paired throughput
changed by −1.21% and p99 rose by 17.54%. The median absolute
throughput gap between identical copies was 17–19%.

For the HTTP tests, we counted allocator calls and bytes in the
server during verified PUT, GET and DELETE requests on separately
authenticated local journals. The [full candidate](benchmarks/mixed-drives-20261214/README.md#reducing-allocation-traffic-during-requests)
also reduced path copies, validation scratch space and repeated
metadata encoding allocations. Median calls per request fell from
117 to 82 and bytes requested from 71,773 to 66,013. Those are
cumulative allocations, including memory reused by the allocator.
They cannot be multiplied by the request rate to size a server.

In [six release rounds](benchmarks/mixed-drives-20261214/README.md#release-tests-after-the-memory-changes)
without counters, the median sampled peak RSS fell from 628 to
416 MiB. Throughput fell from 41,815 to 32,599 operations/s and
p99 rose from 59 to 248 ms. This comparison used two journal
builds. The [original-default comparison](#local-journals-on-1000-drives)
starts from SQLite.

The [longer comparison](benchmarks/mixed-drives-20261214/README.md#separating-stalls-from-sustained-throughput)
doubled each run to 432 cycles. The direction of the rate change
reversed. Median throughput rose from 30,727 to 37,752/s and p99
fell from 240 to 155 ms. Median sampled peak RSS fell from 668 to
454 MiB. Across the two series the candidate used less memory in
ten of ten pairs and was faster in five. With [32 extra
writers](benchmarks/mixed-drives-20261214/README.md#adding-32-writers-to-a-busy-drive)
on one drive, the mixed rate improved in all six pairs while
the additional writers' median rate fell 1%.

For capacity planning also allow for larger caches, longer directory
listings, many handles per drive, bodies in flight, the operating
system and any other services on the host.

#### Cache memory when many readers miss together

The cache accounts for resident blocks. Under contention,
successful reads and puts can finish faster than their copies
can enter the cache index. The
[stalled index test](benchmarks/mixed-drives-20261214/README.md#limiting-memory-while-the-cache-index-is-busy)
showed 64 MiB of waiting payloads with a 768 KiB cache. After the
fix the same puts left at most 768 KiB waiting. We verified each
write through the empty cache and directly in the backing store.

This also mattered [without stalling the index](benchmarks/mixed-drives-20261214/README.md#memory-under-sustained-cache-misses).
With 32 threads reading random 64-byte slices of 1 KiB blocks
on one in-memory drive, median process peak RSS fell from 1,205
to 26 MiB. Median throughput rose from 2.85 to 3.12 million
reads/s. At 100% hits the shorter comparison lost 10% and the
longer comparison gained 6%. Both used a local in-memory store.

For a drive configured with byte and entry limits, allow for
both resident data and an optional waiting queue. The queue
holds up to the same byte limit and at most the smaller of
64 entries or the configured entry limit. A full queue skips
the cache insertion. Successful writes have already reached
the backing store at that point. These limits exclude callers'
buffers, outstanding provider operations, indexing overhead
and evicted blocks still in use by readers.

The [HTTP results](benchmarks/mixed-drives-20261214/README.md#long-http-runs-with-and-without-the-queue-limit)
were mixed. The bounded cache lowered median sampled peak server
RSS from 488 to 411 MiB in four long pairs with 1,000 journal
drives. Median throughput dropped from 35,557 to 25,371/s and
p99 rose from 163 to 389 ms. With volatile providers the shorter
1,000-drive test lost 8% in throughput. When both journal servers
[ran together on 500 drives each](benchmarks/mixed-drives-20261214/README.md#running-both-journal-servers-at-the-same-time)
their rates tracked one another closely. The median difference
within a pair was +0.28%. Use the queue limit for predictable
memory under contention. There was no consistent HTTP speedup.

With the [block cache disabled](benchmarks/mixed-drives-20261214/README.md#trading-cache-capacity-for-memory-on-the-http-server),
all six 1,000-drive trials stayed below 221 MiB sampled server
RSS at 216 cycles per drive. That setting sends every block
read to storage. Include tail latency and provider costs when
choosing a cache size.

#### Accurate cache statistics during eviction

A reader can still hold a block when a writer evicts it.
Previously the writer collected a final hit count while the
reader could still update it. We now keep the counters for the
life of the cache, spreading updates across eight groups per
cache. They occupy 1 KiB in total. Each cached block sheds
one 8-byte counter. Sampling the counters takes the same work
at any cache capacity. Wait for requests to finish before
checking exact totals.

In the [repeat comparison](benchmarks/mixed-drives-20261214/README.md#counting-reads-during-eviction),
the old counters missed 33,545 of 100,663,296 lookups. The new
ones recorded all of them. With 32 readers repeatedly accessing
one warm block, median throughput rose from 11.63 to 35.75
million reads/s and p99 fell from 1.50 to 0.73 µs. When the
same readers cycled over 32 blocks with space for 12, throughput
was about 1.85 million/s either way. The tests used one
in-memory store.

#### Which allocations matter most?

In two [allocation traces](benchmarks/mixed-drives-20261214/README.md#where-the-server-allocates-memory)
on 1,000 drives, 47% of allocator calls requested at most
32 bytes and accounted for less than 1% of the bytes. Buffers
of exactly 64 or 128 KiB accounted for about 46% of the bytes.
HTTP/1 receive buffer growth accounted for about 29% across
all sizes. These categories overlap. The full counters measured
82.49 calls and 61,658 requested bytes per completed operation.
The trace covers the server process with the earlier memory
changes, including allocation and reallocation during requests.

Two more runs on the same workload counted 46,534 direct
cache insertions each, with zero queued or skipped due to a
full queue. The queue limit matters for concurrent access to
one drive. Clients on separate drives each had their own cache.

The [six-build comparison](benchmarks/mixed-drives-20261214/README.md#comparing-allocation-changes-with-the-same-counters)
measured 117 calls and 67,557 requested bytes per operation
on an early journal build. With the queue limit, this fell to
82 calls and 61,773 bytes. A prototype that also changed
whole-file publication and cache indexing reached 76 calls
and 59,731 bytes. It reduced sampled peak RSS from 630 MiB on
the early build to 365 MiB, but lost three of six throughput
comparisons against the bounded cache. In [four more pairs](benchmarks/mixed-drives-20261214/README.md#passing-the-stored-buffer-back-to-the-cache),
returning the worker buffer instead of copying it saved another
10.9% in requested bytes. Peak RSS rose in three of those pairs.
Use a separate uninstrumented run to assess throughput.

[Tests without HTTP or disk I/O](benchmarks/mixed-drives-20261214/README.md#when-the-file-contains-many-blocks)
show why counting calls alone can mislead. Replacing an 8 MiB
file in 2,048 blocks saved 6,160 allocator calls and 820 KB,
yet improved elapsed time by only 1.4%.

[Releasing the HTTP header buffer earlier](benchmarks/mixed-drives-20261214/README.md#testing-early-release-of-http-request-storage)
saved 8% of requested bytes in a separate experiment. Sampled
peak RSS fell from 359 to 333 MiB on 36 cycles per client and
from 376 to 369 MiB on 216 cycles. We kept the existing handler.
With 32 writers sharing a file and four readers, no block cache
and 64 KiB chunks, the experiment raised median PUT p99 from
16.97 to 19.81 ms across twelve pairs.

A [16-run follow-up](benchmarks/mixed-drives-20261214/allocation-checks.md#buffer-allocation-and-resident-memory)
sampled live Rust bytes, the macOS allocator and process RSS
during the same requests. Combining the earlier header change
with a limit on HTTP/1 socket reads reduced requested bytes
from 60,472 to 50,022 per operation. Peak live Rust memory fell
from 299 to 271 MiB. Median peak RSS rose from 393 to 455 MiB.
We kept the existing HTTP/1 reader.

#### Do fewer allocations improve write latency?

[Release builds with allocation counting disabled](benchmarks/mixed-drives-20261214/README.md#checking-the-write-path-without-allocation-counters)
tested moving prepared data through the queue and returning it
to the caller for retries. With 32 writers on separate files,
128 KiB uploads and 64 KiB chunks, median p99 fell from 6.32 to
5.91 ms. When 32 extra writers shared a drive with one of 1,000
active clients, PUT p99 for the mixed workload increased in
all six pairs. Reusing the storage buffer also gave mixed
results on one drive, improving some large writes while slowing
4 KiB uploads. The comparisons use the same journal settings
within each pair.

The [pending access time experiment](benchmarks/mixed-drives-20261214/README.md#keeping-pending-timestamps-without-copying-the-old-layout)
showed a larger difference in memory traffic. For an 8 MiB file
in 2,048 blocks, updating the timestamp on surviving inodes after
the batch edit reduced the cost of deleting the last closed link
from 2,083 allocations to 30. Both versions used strict access
times and verified the preceding read.

#### When block batching affects a PUT

A [held-write test](benchmarks/mixed-drives-20261214/README.md#when-the-first-block-never-finishes)
found that an error from a later block could wait indefinitely
behind the first one with the previous ordered join. The change
in behavior started at 31 blocks per request, even for a single
writer. The new batch preserves file order for completed extents
and reports a failed put as soon as it observes the error.

For 128 KiB in 32 blocks, [allocation measurements](benchmarks/mixed-drives-20261214/README.md#allocations-and-errors-when-a-write-spans-many-blocks)
showed a drop from 34,843 to 22,171 requested bytes. In the
[32-writer HTTP comparison](benchmarks/mixed-drives-20261214/README.md#changing-only-block-batching-on-the-http-server)
that case gained 6.9% in median PUT/s. With 64 KiB chunks
there are only two blocks. At that size the gain was about
1%. The [worker traces](benchmarks/mixed-drives-20261214/README.md#where-writes-wait-during-slow-seconds)
show how queue delays and slow syncs can dominate the time
clients spend waiting.

#### In-memory block stores

With 1,000 small in-memory drives, shutdown spent most of its time
dropping unused block buckets. Each bucket checks for readers even if
it has never held a block. The [memory provider](../providers/mount-rs-memory/src/lib.rs)
now allocates pages of 16 buckets on first insert, keeping the same
hash positions and atomic updates. The previous allocation unit was
1,024 buckets.

The [three alternating pairs per mix](benchmarks/mixed-drives-20261214/wal-memory.csv)
used the split filesystem with both providers in memory. The table
shows medians for the earlier allocation and the new one. RSS was
sampled after readback. The equal mix ran 54 cycles and the 75% read
mix ran 36. No trial used SQLite or checked persistence.

| Workload | Ops/s | Overall p99 (ms) | RSS (MiB) | Shutdown (s) |
| --- | ---: | ---: | ---: | ---: |
| Equal mix | 59,341 → 55,229 | 52.7 → 60.7 | 1,887 → 1,486 | 32.17 → 1.22 |
| 75% reads | 79,819 → 79,926 | 15.9 → 15.6 | 1,462 → 1,158 | 20.26 → 0.86 |

The benefit was lower memory use and faster shutdown. In the equal
mix the change in throughput varied from −6.9% to +13.4% by pair.

#### Reproduce the server allocation counts

On Unix, build the opt-in profiler and the load generator. Run
`. ./scripts/cargo-shared-env.sh` from the repository root first
to select this checkout's target directory. The example uses the
CLI entry point and the system allocator. Only the example links
the counters. The following command uses the local journal,
64 KiB blocks, eight paths per drive, a 768 KiB cache and the
same mixed sizes as the throughput comparison.

```sh
. ./scripts/cargo-shared-env.sh
./scripts/cargo-shared build --release --locked -p mount-rs-cli --example http_allocations
./scripts/cargo-shared build --release --locked -p mount-rs-http --example drive_load
ulimit -Sn 16384
unset TOKIO_WORKER_THREADS
python3 -I scripts/bench-http-drives.py --profile-allocations \
  --binary "$CARGO_TARGET_DIR/release/examples/http_allocations" \
  --client "$CARGO_TARGET_DIR/release/examples/drive_load" \
  --clients 1000 --cycles 36 --setup 32 --active-seconds 2 \
  --size 4096,4096,4096,4096,4096,4096,4096,16384,16384,131072 \
  --files 8 --chunk-size 65536 --reads-per-cycle 1 \
  --local-journal --paired-checkpoints --reuse-after-bytes 65536 \
  --journal-max-bytes 2097152 --block-cache 786432 12 \
  --runtime-workers 10 --read-chunk-bytes 131072 \
  --token-files --require-distinct-tokens --require-distinct-sqlite-files \
  --sample-resources --client-times --fresh-checks --timeout 1800
```

For a smaller check use 32 clients and omit `--active-seconds`.
Add `--hot-writers 32` and raise `--journal-max-bytes` to
`67108864` to put extra writers on the first drive.
The result under `server_allocations` covers all timed requests,
including those writers. The mixed throughput calculation stays
separate. The client signals the server over a private Unix socket
after setup, before releasing the clients. It requests the final
sample after both groups finish and before final reads and restart.

- `calls_per_op` includes successful allocations, zeroed allocations
  and reallocations. Each successful reallocation releases its old
  size and requests its new size even if the pointer stays in place.
- `bytes_per_op` measures requested bytes over the interval. The
  initial live count includes allocations still held from setup.
- `peak_live_bytes` is the highest sample including both endpoints.
  The counter requests a sample about every 10 ms. A short spike
  between samples can be missed. Each size bucket's
  `live_at_peak_bytes` comes from that same sample. The sampler
  retries a counter if a writer is still updating its call and
  byte totals. It fails the measurement if it cannot finish a
  snapshot within two seconds of contention. A snapshot still
  reads different threads, sizes and frees at different instants.
  A bucket's live count can briefly go negative.
- `--sample-resources` separately samples process RSS. It includes
  allocator overhead and memory outside Rust. Use the ordinary CLI
  for throughput comparisons because counting changes timing.

To check idle memory, add `--profile-idle-seconds 5` to that
command. Repeat with `--block-cache-idle-seconds 2` as well.
The second measurement starts after the client finishes its
verification and disconnects. `idle_allocations` reports the
start, peak and end of that separate window and process RSS
at the end. It excludes the later server restart. A cache can
free blocks even if resident memory stays high. Leave both
profiling options off for throughput tests.

#### Pause HTTP uploads before committing

The same example can measure the server between upload frames.
From the root, after building `http_allocations` and setting the
descriptor limit as above, run the following command.

```sh
python3 -I scripts/bench-http-uploads.py \
  --binary "$CARGO_TARGET_DIR/release/examples/http_allocations" \
  --clients 1000 --chunk-size 65536
```

Each client has its own temporary journal, token file and connection.
The load generator requests 100 Continue, pauses at 1 byte, 4 KiB,
8 KiB and a full chunk. Every upload stays open while the generator sends
in groups of eight. It checks that the seed file and its tag remain
visible, abandons one upload in four, then sends the last 113 bytes
on the others. It verifies every tag and file and checks cross-drive
denials before and after restart. Use `--buffered` to keep each
replacement in the HTTP buffer until the entire body arrives, or
`--no-cache` to omit the drive's block cache. The default is 32
clients. Use a multiple of four.

The script raises the connection and upload budgets to fit the
cohort. At eight points it reports live requested bytes, including a
breakdown by allocation size, and resident memory in KiB. The
`max_bytes` of each class is inclusive. The final class takes all
allocations above 1 MiB. Counts for a single class can briefly be
negative if the sample sees a free on one thread before it sees the
allocation on another. RSS comes from a separate process sample.
The server can do more work between the two measurements. Compare the same number of
clients, chunk size, cache and upload mode on the same host.

### Storage after deletes

#### In-memory and snapshot drives

The in-memory driver used to subtract an unlinked file from the reported
file and block counts but keep its inode and bytes. SQLite snapshot drives
use that driver too. A deleted file now survives only while an open
handle or another hard link needs it. Closing or dropping the last handle
reclaims the unlinked inode. Overwriting a destination with rename follows
the same rules. An open file with no links is excluded from snapshots.

These [snapshot trials](benchmarks/mixed-drives-20261214/snapshots.csv)
used one SQLite database per client, 1,000 clients and eight paths.
Each cell gives server resident memory in MiB at the end of a fresh
trial, before shutdown. The live file set was always 32.768 MB. Every
database reopened and all contents matched.

| Journal | Cycles per client | Before reclamation | With reclamation | With reclamation and faster encoding |
| --- | ---: | ---: | ---: | ---: |
| Rollback | 8 | 786 | 753 | 726 |
| Rollback | 72 | 1,100 | 744 | 806 |
| Rollback | 120 | 1,383 | 821 | 718 |
| WAL | 8 | 760 | 746 | 764 |
| WAL | 72 | 943 | 787 | 771 |
| WAL | 120 | 1,246 | 736 | 759 |

Encoding runs outside the in-memory filesystem lock, on an owned snapshot.
It groups file bytes into the same compact JSON integer arrays as version 1.
The persisted format and decoder are unchanged.

#### Concurrent snapshot saves

On snapshot drives a close can save the entire namespace, including
read access times. Previously each waiting caller took and saved its
own copy. Each caller now registers after its mutation. The saver
captures the registered count before copying the namespace and confirms
that group only when the store accepts the new version. Later changes
need another save. A cancelled or rejected save cannot release the
waiting callers as successful.

The [paired trials](benchmarks/mixed-drives-20261214/snapshot-writers.csv)
use one SQLite snapshot drive, one path per writer and a fresh process
to check all final files after shutdown. Both builds include inode
reclamation and the faster encoder. The 4 KiB trials issued 256 PUTs
in each of six pairs. The 16 KiB trials issued 128 PUTs in four pairs.
The table isolates save sharing before changing the HTTP close order.

| Writers | Payload | Separate saves (PUT/s) | Shared saves (PUT/s) | Separate p99 (ms) | Shared p99 (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 4 KiB | 2,268 | 2,299 | 0.55 | 0.55 |
| 8 | 4 KiB | 2,088 | 6,999 | 4.43 | 1.53 |
| 32 | 4 KiB | 1,081 | 10,389 | 32.17 | 4.52 |
| 32 | 16 KiB | 346 | 3,991 | 110.02 | 9.71 |

Adding four readers exposed a separate issue. HTTP handed over the final
bytes before closing the file. Each reader could issue another request
while earlier saves were still queued. Without sharing, only 81–85 of
256 PUTs were acknowledged and shutdown failed in all four trials.
The workload stopped before the planned final writes. The final-value checks
therefore do not establish whether an acknowledged write was lost.
Sharing saves completed all 256 PUTs and all 32 restart checks in each
trial. HTTP now withholds the last chunk until close succeeds and bounds
outstanding download handles across disconnected clients.

That guarantee costs read throughput on snapshot drives. In six further
pairs at 4 KiB with four readers and 32 writers, delaying the final chunk
until close took GET throughput from 5,338 to 1,402/s and GET p99 from
2.27 to 3.97 ms. PUT throughput rose from 8,134 to 9,522/s and PUT p99
fell from 5.84 to 4.95 ms. At 16 KiB the corresponding GET rates were
11,824 and 497/s. The earlier timing excluded outstanding saves from
GET completion. With no readers, six pairs of 256 PUTs at 4 KiB took
the separate-save baseline from 1,074 PUTs/s to 10,336 with both fixes.
P99 fell from 32.25 to 4.51 ms. All final files matched after restart.

#### Separate metadata and block databases

Deleting a file made its path disappear immediately and after restart.
**Every immutable block written remained in SQLite.** With 1,000 drives,
the marker and seven surviving 4 KiB files on each drive always accounted
for 32.768 MB of live file data. After the second clean shutdown, the
[storage audit](benchmarks/mixed-drives-20261214/retention.csv) found the
following totals in decimal MB. Main database sizes include both block
and metadata files. The WAL sidecars totalled zero bytes after shutdown.

| Cycles per client | Journal tested | Stored blocks | Block payload (MB) | Main databases (MB) |
| ---: | --- | ---: | ---: | ---: |
| 8 | Rollback and WAL | 17,000 | 69.632 | 167.936 |
| 72 | Rollback and WAL | 81,000 | 331.776 | 471.040 |
| 120 | WAL | 129,000 | 528.384 | 696.320 |
| [960](benchmarks/mixed-drives-20261214/endurance.csv) | WAL | 969,000 | 3,969.024 | 4,632.994 |

In the [960-cycle run](#memory-and-shutdown) the main databases used
4,567.986 MB and WAL sidecars another 1,095.712 MB just before the
first shutdown.

With the different-size workload and 72 cycles, the 1,000 drives held
154.010 MB of live data. After two clean shutdowns both journal modes
retained all 89,100 blocks, with 1,559.347 MB of payload in 1,705.574 MB
of databases. Before shutdown WAL also occupied 1,085.725 MB in sidecars
in the `guardlong` run.

After **216 cycles** of the [file-credential workload](#mixed-traffic-with-separate-credential-files)
the live data still totalled 154.010 MB. The databases retained 247,500
blocks with 4,331.520 MB of payload and occupied 4,572.033 MB.
WAL sidecars accounted for 1,100.780 MB before shutdown and zero
afterwards. The retained block payload continued to grow with writes.

For 4 KiB files each additional 1,000 cycles across the fleet stores
another 4.096 MB of payload. The SQLite provider does not implement
scoped [block reconciliation](../src/storage.rs). Checkpointing the WAL
or compacting the database does not discard those rows. Reclaiming blocks
requires establishing all live references, including open handles,
pending publications, and any other volumes or versions sharing the
store. Do not delete rows based on a listing of one drive.

**Copying a stopped drive.** The [offline example](serve-http-runbook.md#making-a-compact-copy-offline)
targets unversioned single-writer stores whose two SQLite files are
private to that drive. A [1,000-drive WAL trial](benchmarks/mixed-drives-20261214/compact-copy.csv)
ran the mixed-size workload for 72 cycles per drive. The originals
occupied 1,705.574 MB. The copies occupied **243.302 MB (85.7% less)**,
retaining 8,800 blocks and all 154.010 MB of live payload. Four parallel
copy processes took 20.60 seconds in total. That excludes stopping the
service, hashing the originals, restarting and checking the copies.
The server reopened all 1,000 copies. The clients checked all 8,000
surviving files, 1,000 missing paths and 3,000 cross-drive denials.
The original files were unchanged. Both sets remain on disk after
the example runs. This requires space for the copy and downtime.

To reproduce, use the [token-file workload](#mixed-traffic-with-separate-credential-files)
with `--cycles 72 --trials 1 --wal` and
`--check-compact-copy "$CARGO_TARGET_DIR/release/examples/sqlite_compact_copy"`.
Omit `--baseline`, `--require-speedup` and `--active-seconds`.
An independent, offline rollback test copied 1,000 drives sequentially
and rejected all 999 mismatched pairs. That test uses smaller files and
no HTTP clients. See the [trial notes](benchmarks/mixed-drives-20261214/README.md#offline-copies).

### What the benchmark counts

One server and one load generator run on the same machine. Each client has
its own bearer token, drive, persistent HTTP/1.1 connection and one request
in flight at a time. By default each drive uses two local SQLite databases
for metadata and blocks, 16 KiB chunks, the default writer lease and
`synchronous=FULL`. The listener allows 1,024 connections or the total
number of clients and extra writers plus 24, whichever is larger. See the
[capacity guide](serve-http-runbook.md#one-thousand-clients-with-separate-drives)
for socket, file, memory and WAL requirements.

The default cycle issues a 4 KiB PUT, a 4 KiB GET and a DELETE. With eight paths,
each client creates a file in the empty slot, reads an older live file and
removes the oldest one. The order rotates by client and cycle. Each
generation has distinct bytes. IOPS here measures successful HTTP operations
per second across all clients. Each additional verified GET counts as
one operation. Physical storage I/O, including SQLite journal and
checkpoint traffic, will differ.

The [client](../transports/mount-rs-http/examples/drive_load.rs) seeds the
files, runs a warm-up cycle and checks every path before the start barrier.
Latency includes the response body and validation. Throughput covers the
barrier through the last client's last verified response, including payload
generation. Each client does the same amount of work. The
`client_completion` fields measure how long clients take to finish all
their cycles from that common start. There are no client retries. A
wrong status, byte count or payload fails the trial. At the end and
after a fresh process opens the same databases, every surviving file
must match and the deleted path must
be absent. Each client also tries GET, PUT and DELETE against its neighbour's
existing marker before measurement and after restart. All three must return
401. Readiness, startup and shutdown checks are outside the timed interval.

**Isolation across every pair.** In [two 1,000-drive runs](benchmarks/mixed-drives-20261214/isolation.csv),
one on macOS and one on Linux, each client also tried its own token
against every other drive's marker. All 999,000 ordered pairs returned
401 for each of GET, PUT and DELETE before the timed load and again
after restart. That is **5,994,000 denials per host**. The owners read
their own markers back unchanged. Each run also verified 12,000 mixed
requests, 128 extra PUTs from 32 writers on the first drive and all
1,000 drives after restart. Add `--all-pairs` to run the full check.
Its cost grows quadratically and is excluded from the throughput figures.

Separate recovery tests killed the server after a block from an unfinished
overwrite reached SQLite. In each journal mode all 1,000 drives reopened,
the previous marker and all acknowledged changes survived, and all 2,000
database files passed `quick_check`.

In two further runs the server was killed during a burst of 1,000 PUTs.
After the first 250 acknowledgements, one more complete reply arrived
in each trial. All 251 acknowledged files per run matched byte for byte.
Of the 749 writes without a complete reply, one was present and complete
in rollback mode and the rest were absent. WAL left all 749 absent.
All 2,000 databases per test passed SQLite `quick_check`. An earlier
pair left one extra complete file in each mode. Losing a response
leaves the outcome uncertain. Check the stored state before retrying.

The WAL recovery test also ran after 32,000 operations with 75% reads,
separate token files and mixed file sizes. Each drive then received
a 4 KiB PUT to a new file. The client killed the server
after 250 complete replies and received 26 more. All 276 acknowledged
writes matched after restart. Of the remaining files, one was complete
and 723 were absent. All 2,000 databases passed `quick_check`.

[Repeating the 75% read test](benchmarks/mixed-drives-20261214/restart.csv)
with the updated listener gave different
outcomes for requests without a full reply. All 1,000 clients connected
at once during setup. For the final burst the harness opened connections
in groups of up to 32, then submitted a PUT on every connection. It
killed the process after receiving 250 complete replies and counted
any further complete replies already in flight. Both hosts recovered
all acknowledged bytes, and each passed 2,000 database checks.

| Host | Acknowledged and verified | No complete reply, file matched | No complete reply, file absent |
| --- | ---: | ---: | ---: |
| macOS | 251 | 0 | 749 |
| Linux container | 265 | 40 | 695 |

These tests interrupt a process. They do not simulate a storage device
losing power.

With one SQLite snapshot database per drive, single trials of four cycles
on 1,000 drives reached 6,058 operations/s with rollback journals and
6,234 with WAL. All reopened successfully.

### Reproduce the journal comparison

Build the current CLI, client and isolated `BASELINE` in
[Reproduction](#reproduction). The following uses each binary for
its own fresh fleet with a 1,024-connection limit and 30-second
HTTP timeouts. It applies the cache and the HTTP and runtime settings
to both updated profiles. The original keeps its default SQLite,
runtime and HTTP read settings. Both servers share the same client
binary. Leave enough disk space for the slowest profile and use a
private local temporary directory on the filesystem under test. The
longer macOS comparison can use about 6 GiB of temporary storage.
Allow extra space for swap, the build and other applications. The
original opens two databases per drive and used over
2,000 threads. Check the thread and descriptor limits for both the
server and the load generator.

```sh
comparison=$(mktemp -d)
run_journal_comparison() (
  test -d "$comparison" || exit 1
  set -C
  umask 077
  ulimit -Sn 16384 || exit 1
  unset TOKIO_WORKER_THREADS
  python3 -I scripts/bench-http-drives.py \
    --run-log "$comparison/$1.jsonl" \
    --baseline "$BASELINE" --binary "$CARGO_TARGET_DIR/release/mount-rs" \
    --client "$CARGO_TARGET_DIR/release/examples/drive_load" \
    --clients 1000 --cycles "$1" --trials "$2" --active-seconds "$3" \
    --timeout "$4" --setup 32 --files 8 --chunk-size 65536 \
    --size 4096,4096,4096,4096,4096,4096,4096,16384,16384,131072 \
    --reads-per-cycle 1 --local-journal --paired-checkpoints --require-speedup 25 \
    --reuse-after-bytes 262144 --journal-max-bytes 2097152 \
    --runtime-workers 10 --read-chunk-bytes 131072 --block-cache 1048576 16 \
    --token-files --require-distinct-tokens --require-distinct-sqlite-files \
    --fresh-checks --client-times --min-run-interval 21 > "$comparison/$1.json"
)
run_journal_comparison 36 6 2 480
run_journal_comparison 216 3 12 1800
```

These commands run setting A. To reproduce setting C change
`--reuse-after-bytes 262144` to `--reuse-after-bytes 65536`
and `--block-cache 1048576 16` to `--block-cache 786432 12`
in the function. Run the commands with a fresh comparison directory.

The runner returns a nonzero status if a journal run misses 25×
in either the full run or the active interval against its own
original-server measurement. Check the exit status of each invocation.
The `$comparison` directory holds the reports in `36.json` and
`216.json`, including performance misses. The corresponding
`.jsonl` files retain each verified run as it finishes, even if
a later run fails. Use a new results directory for a repeat.
Only the local journal uses paired checkpoints, page reuse and
the 2 MiB block file limit. Omit `--paired-checkpoints` to use
ordinary metadata logging as in the `journalprivate` and
`journalbatch` comparisons. Check `paired_drives` in a journal
result for the number still using fixed regions after the
timed workload. A clean release returns to an ordinary log.
The block file
limit fits the small test namespace. Size it independently for
each real workload. To test append-only storage, omit the line
with `--reuse-after-bytes` and `--journal-max-bytes`. To test the
provider without HTTP tuning or caching, also remove the line with
`--runtime-workers`, `--read-chunk-bytes` and `--block-cache`.

To see aggregate rates, including the time to start the server and
set up all clients, run the following on the completed reports.
Each ratio of medians uses the original defaults for that interval.
The last line of each report also pairs each client with the same
drive index in the original trial. These elapsed times use the
common start of the timed workload and end at the client's final
response. The 25× check above applies to aggregate throughput.

```sh
python3 -I - "$comparison/36.json" "$comparison/216.json" <<'PY'
import json, sys
from pathlib import Path
from statistics import median

def speed(run):
    return run["iops"]

def active(run):
    return run["active_window"]["iops"]

def including_setup(run):
    duration = run["startup_s"] + run["pre_measurement_s"] + run["seconds"]
    return run["operations"] / duration

for path in sys.argv[1:]:
    runs = json.loads(Path(path).read_bytes())["runs"]
    groups = {p: {r["trial"]: r for r in runs if r["profile"] == p}
              for p in ("before", "wal", "journal")}
    before = groups["before"]
    if (not before or len(runs) != 3 * len(before)
            or any(g.keys() != before.keys() for g in groups.values())):
        raise SystemExit("expected one result per profile per trial")
    print(Path(path).name, "ops/s, gain, active gain, gain with setup, p99 ms")
    for profile, group in groups.items():
        def rate(metric):
            return median(metric(r) for r in group.values())
        def gain(metric):
            return rate(metric) / median(metric(r) for r in before.values())
        print(profile, f"{rate(speed):,.0f} {gain(speed):.2f}x {gain(active):.2f}x",
              f"{gain(including_setup):.2f}x", round(rate(lambda r: r["all"]["p99_us"]) / 1000, 2))
    ratios = []
    passed = 0
    for trial, new in groups["journal"].items():
        old = before[trial]
        for key in ("clients", "cycles", "size", "files", "reads_per_cycle"):
            if old[key] != new[key]:
                raise SystemExit(f"unmatched {key} in trial {trial}")
        elapsed = [r["client_elapsed_us"] for r in (old, new)]
        if any(len(v) != new["clients"] or min(v) <= 0 for v in elapsed):
            raise SystemExit("expected one positive completion time per client")
        ratios.extend(a / b for a, b in zip(*elapsed))
        passed += speed(new) / speed(old) >= 25 and active(new) / active(old) >= 25
    print(passed, "of", len(before), "journal pairs passed both checks")
    print(len(ratios), "client pairs,", sum(r >= 25 for r in ratios), "at least 25x,",
          f"median {median(ratios):.2f}x, min {min(ratios):.2f}x")
PY
```

To test recovery separately, omit the baseline and speed requirement
and use one trial with `--crash` or `--crash-burst`. Use only
disposable storage. For a normal shutdown, the optional
`--check-journal-copy "$CARGO_TARGET_DIR/release/examples/sqlite_compact_copy"`
checks the [offline utility](local-journal.md#import-a-stopped-sqlite-drive).
Build it first. With `--wal` this imports the stopped SQLite drives.
With `--local-journal` it compacts them. The runner verifies the
original files stayed unchanged, the new writer fences and every
drive's contents in a third server process.

### Reproduction

The Linux [HTTP CI job](../.github/workflows/ci.yml) runs a shorter
correctness check on 1,000 drives with separate token files, WAL and
three paths per drive. Each client runs four cycles. An additional 32
writers overwrite their own files on the first drive. The local macOS and
Linux runs each verified 12,000 mixed requests, 128 extra PUTs, 6,000
expected denials and all clients' final data after restart. The same
job runs the local journal with paired checkpoints, a 16 KiB reuse
threshold and a 16 MiB
block file limit per drive. It checks correctness without setting a
speed threshold on a shared runner. Use the [journal comparison](#reproduce-the-journal-comparison)
for the 25× target or the [WAL comparison](#original-defaults-versus-wal)
for the earlier 15× check.

Run from the repository root on an otherwise idle host with room for the
database files, journals and sockets. The
[runner](../scripts/bench-http-drives.py) starts fresh loopback listeners,
generates temporary credentials, uses disposable storage and emits one JSON
record per successful run. Build once, then use the same client executable
against both release binaries.

```sh
. ./scripts/cargo-shared-env.sh
./scripts/cargo-shared build --release --locked -p mount-rs-cli
./scripts/cargo-shared build --release --locked -p mount-rs-http --example drive_load
python3 -I scripts/bench-http-drives.py \
  --binary "$CARGO_TARGET_DIR/release/mount-rs" \
  --client "$CARGO_TARGET_DIR/release/examples/drive_load" \
  --clients 1000 --files 8 --cycles 16
```

To compare two builds, set `BASELINE` to a saved earlier release executable.
To build the reference used here, extract the unmodified sources to a
temporary directory and give that build its own Cargo cache. Keep the
load generator from the current checkout for both servers.

```sh
reference=$(mktemp -d)
mkdir "$reference/source"
git archive d472ed845cce85aa1d4822f14adbad86b5656f67 | tar -xf - -C "$reference/source"
(
  cd "$reference/source" || exit 1
  export CARGO_TARGET_DIR="$reference/build"
  ./scripts/cargo-shared build --release --locked -p mount-rs-cli
)
BASELINE="$reference/build/release/mount-rs"
```

The following runs all six orderings of the earlier server, the new server
and the new server with WAL. Each run starts with fresh databases. The
JSON reports per-run results, ratios of median IOPS, and how many paired
runs reached 5×. With `--existing-wal` in place of `--wal`, both builds
use WAL from the start and the two profiles alternate order.

```sh
python3 -I scripts/bench-http-drives.py \
  --baseline "$BASELINE" --binary "$CARGO_TARGET_DIR/release/mount-rs" \
  --client "$CARGO_TARGET_DIR/release/examples/drive_load" \
  --clients 1000 --files 8 --cycles 16 --trials 6 --wal
```

- Add `--require-speedup 15` to fail if **any** pair for the selected
  profile misses 15×. The report includes the target and the count
  of pairs meeting it alongside the ratio of medians. Use
  `--require-speedup 5` for the earlier goal. This checks the cached server if requested, the
  updated WAL profile with `--wal`, or the updated defaults otherwise,
  each against the original server.
  When measuring an active window, both the window and the entire run
  must pass. A zero baseline cannot qualify. The JSON is still written
  on a performance miss. Run `python3 -I scripts/test-bench-http-drives.py`
  for offline checks of the calculations.
- For the [three-second check](#keeping-all-1000-drives-active), use
  `--clients 1000 --files 8 --cycles 36 --trials 6 --wal --chunk-size 65536`
  with `--client-times --fresh-checks --active-seconds 3 --timeout 1800 --require-speedup 5`.
- Add `--token-files` to use distinct private files for the server's
  bearer tokens, as in the [deployment example](serve-http-runbook.md#generate-a-1000-drive-http-configuration).
  The runner creates them inside the temporary directory, starts both
  builds with the same credential source and supplies the generated
  environment variables only to the client. Add `--require-distinct-tokens`
  to have the updated server reject accidental sharing on startup or
  reload. Add `--require-distinct-sqlite-files` to check database and
  sidecar paths on startup, including overlap with token files. The
  original build still receives distinct credentials and paths.
- To test [startup concurrency](#opening-1000-sqlite-drives) on the
  updated server, use `--require-distinct-sqlite-files` with
  `--sqlite-open-parallelism 2` or `4`. Compare `startup_s`,
  `restart.startup_s` and both `shutdown_s` values. This leaves the
  request mix, steady-state SQLite workers and `--setup` unchanged.
- Repeat with `--clients 32 --cycles 256` or `--clients 256 --cycles 32`.
  Keep `--files 8` for the mixed workload. With `--files 1`, each cycle
  writes, reads and deletes the same path in order.
- Use `--reads-per-cycle 6 --files 8` for 75% reads. Each cycle has
  one PUT, one DELETE and six GETs of distinct surviving files. The first
  three requests rotate through the usual mix. The extra reads follow
  them. For multiple reads, allow two more paths than the number of
  reads so the PUT and DELETE each have a separate target.
- Use `--block-cache 1048576 16` for a cache of up to 1 MiB and
  16 blocks per split store. With `--baseline`, the three profiles are
  the original, updated without cache, and updated with cache. Both
  updated profiles use the selected journal setting. Use
  `--existing-wal` to put all three on WAL.
- Use `--size 131072 --files 3` for 128 KiB files on three paths. Use
  `--size 4096,4096,4096,4096,4096,4096,4096,16384,16384,131072`
  with `--chunk-size 65536 --fresh-checks --client-times` for the
  variable-size comparison. Each drive uses the same payload length
  throughout. The sequence repeats every ten drives. The benchmark
  defaults to 16 KiB chunks. The CLI default is 64 KiB.
- Add `--range-bytes 4096` to check 4 KiB ranges from the beginning,
  middle and end of those files. Timed GETs must return 206 with the
  expected `Content-Range` and bytes. Warm-up and both verification
  passes still read whole files.
- Add `--active-seconds 20 --cycles 216 --timeout 1800 --fresh-checks`
  to the 1,000-drive comparison to count verified responses delivered
  within the first 20 seconds. The runner rejects a window if any mixed
  client finished its workload by then. Increase the cycles if needed.
  The trial continues through the last reply and still reports full
  latency distributions. It records completed operations per drive
  within the window.
- Use `--existing-wal` to prepare fresh databases in WAL mode before either
  binary starts. Use `--wal` to opt in through the new server setting.
  Both leave SQLite's full synchronous durability in effect.
- Use `--workers N` to vary the SQLite worker limit on the new build.
  Use `--runtime-workers N` to set `TOKIO_WORKER_THREADS` for that
  server alone. The client and baseline inherit their original settings.
  Use `--read-chunk-bytes N` to set the new server's HTTP read limit
  independently of the storage chunk size.
  Use `--snapshot` for one snapshot database per drive.
- Use `--min-run-interval 21` for repeated 1,000-drive runs on a host
  with a limited range of ephemeral ports. This spaces the starts of
  successive runs by at least 21 seconds, counting the time already
  spent on the previous run. No delay is added between requests or
  before reopening the databases for verification.
- Add `--setup 1000` with 1,000 clients to exercise a simultaneous
  connection burst. By default at most 32 clients set up at once. Every
  connected client participates in the timed phase in both cases.
- Add `--all-pairs` for an exhaustive isolation check. For each of the
  other drives every client tries GET, PUT and DELETE on an existing
  marker. Each request must return 401. Every owner then reads back
  its original marker. At 1,000 clients this requires 2,997,000 denials
  before timing and another 2,997,000 after restart. Allow additional
  time in `--timeout` for these checks. They do not count towards IOPS.
- Add `--hot-writers 32` to run an extra 32 persistent connections on
  drive zero. Each overwrites its own 128 KiB file as many times as
  there are cycles, starting at the same barrier as the mixed clients.
  `iops` and `seconds` still measure only the mixed clients. The
  `hot_drive` object reports the writer group's separate rate, duration
  and latency, plus the time taken by drive zero's mixed client. Either
  group can finish first. Every writer's final file is checked before
  shutdown and after reopen.
- With `--hot-writers 32 --wal`, add `--hot-block-page-bytes 16384`
  to change only drive zero's SQLite block layout. The benchmark
  checks the actual page size and WAL mode on disk after restart.
  With `--baseline`, it compares the original defaults, updated WAL and
  updated WAL with the chosen layout. If also comparing block caches,
  both updated profiles hold that layout fixed. The speedup check uses
  the profile with all requested settings.
- With `--fresh-checks`, each socket used to seed files closes after
  the file checks. The client opens a new socket to read its marker,
  check access to the neighbouring drive and run the timed workload.
  Final readback uses fresh sockets too. This keeps slow setup or a
  late finisher from leaving an earlier client's connection idle beyond
  the server timeout. No timed operation reconnects or retries. The
  `setup_s` field covers the initial file checks. `pre_measurement_s`
  also includes opening the fresh sockets, checking access and preparing
  any additional writers. Use `--client-times` to retain each client's
  elapsed microseconds in drive index order.
- For long comparisons use `--run-log trials.jsonl`. The runner creates
  a new file, refuses to overwrite an existing one and flushes a line
  after each verified run. If a later run fails, the earlier records
  remain available. Only a complete comparison produces a summary.
- Use `--storage-audit` on a normal run to count stored block rows or
  snapshots and their payload bytes after the second shutdown. The
  comparison counts the marker, initial files and warm-up as well as the
  timed writes.
- On Unix, [build the compact copy example](serve-http-runbook.md#making-a-compact-copy-offline).
  Add `--check-compact-copy "$CARGO_TARGET_DIR/release/examples/sqlite_compact_copy"`
  to include a storage audit, make a fresh copy of each stopped split
  store and run another restart check using those copies. This step
  verifies that SHA-256 hashes of the original files are unchanged
  and compares the copied block payload with the live files, allowing
  for sparse chunks of zeros.
  These checks run outside the throughput measurement.
- For a separate capacity check, add `--wal --sample-resources` to the
  single-build command and increase `--cycles` to 400. This samples
  process memory, threads and open
  descriptors about once a second during client setup, load and verification.
  It also checks the identity, fence and expiry of every split-store writer
  before and after the workload and counts renewed leases. Sampling can
  affect throughput and miss brief peaks. It uses `/proc` on Linux and
  `lsof` on macOS for the file count.
- On POSIX hosts, `--crash` kills only the temporary split-store server,
  partway through a streamed overwrite of an acknowledged marker. The
  runner first observes a new block through an independent SQLite connection.
  It waits for the 30-second test lease to expire, reopens and checks the old
  marker and all work paths, then runs SQLite `quick_check` on both files of
  every drive. This exercises process loss. Power loss and device failures
  require testing on the target storage.
- Use `--crash-burst` in place of `--crash` for concurrent writes. After
  the timed test the runner issues an additional 4 KiB PUT on every drive.
  It kills its server after a quarter of the replies and reads any complete
  replies still buffered. Each acknowledged write must survive. With no
  reply the new file can be absent or complete. A partial file fails the
  test. These additional PUTs do not count toward the reported throughput.

## QUIC clients with separate drives

The [QUIC load test](../crates/mount-rs-service/tests/quic_drives.rs)
uses a single loopback server, one TLS session per client, a shared
SQLite catalog and two independent SQLite databases per drive. The client
uses the wire protocol directly. With signing enabled the server verifies
an ES256 token for every identity through the production authenticator.
The test provides the issuer's public key locally. There is no external
discovery, native mount or physical network in this measurement.

Before timing, every client writes and reads its own marker. Each attempts
to stat and unlink a neighbour's marker while renewing its own signed
credential. Both cross-drive requests must return `EACCES`. A timed cycle
opens a file, writes 4 KiB, reads and verifies the bytes, closes the
handle and unlinks the file. Count **three data operations** for five
RPCs. The rate includes open and close time. The latency distribution
covers only the three data RPCs. After closing the service, the test
reopens every database pair independently and verifies both the marker
and the deletion. QUIC and HTTP use different workloads.

**1,000 separate sessions and drives in one partition.** Four alternating
pairs per API used signed credentials, full drive definitions, simultaneous
setup (`MOUNT_RS_QUIC_SETUP=1000`) and 16 cycles per client. These are
medians from the [wire protocol](benchmarks/mixed-drives-20261214/quic-runs.csv)
(`qfast`) and [file client](benchmarks/mixed-drives-20261214/remote-clients.csv)
(`sdkfast`). Each row covers four runs of 48,000 operations. All 16,000
reopened drives passed validation.

| API | SQLite journal | Ops/s | p99 (ms) | Write p99 (ms) | Read p99 (ms) | Unlink p99 (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Explicit handles | Rollback | 5,930 | 217 | 227 | 206 | 168 |
| Explicit handles | WAL | 12,151 | 110 | 119 | 109 | 51.3 |
| File client | Rollback | 7,484 | 232 | 243 | 220 | 212 |
| File client | WAL | 15,321 | 102 | 107 | 102 | 73.9 |

The explicit-handle test issued 80,000 timed RPCs per run. The file
client used 48,000. Its latencies cover complete file operations.
The original service could not finish this workload at 1,000 clients,
so these rates establish capacity on this host without a speedup claim.

Three additional checks on the `journalhandover` source still used
SQLite for QUIC. The `hand-quic` rows in the two tables above each
cover **one** run. The explicit-handle test used rollback journals
and a setup width of 32. It reached 2,524 ops/s with p99 of 1,438 ms.
The file client used WAL and simultaneous setup. It reached 11,792
ops/s with p99 of 144 ms in one partition and 10,683 ops/s with p99
of 175 ms in 1,000 partitions. The audit checks verified 186,000
allowed operations, 6,000 denials and 1,000 rejected sign-ins.
All 3,000 reopened drives passed. The HTTP journal results do
not predict QUIC throughput.

Run the ignored test with sufficient descriptor limits and room for its
temporary files. The service emits a JSON audit record per operation.
Direct stderr to a local file to avoid measuring terminal rendering.

```sh
MOUNT_RS_REMOTE_SATURATION_CONNECTION_LIMIT=1024 \
MOUNT_RS_QUIC_DRIVES=1000 MOUNT_RS_QUIC_SIGNED=1 \
MOUNT_RS_QUIC_CYCLES=16 MOUNT_RS_QUIC_SQLITE=pooled \
  ./scripts/cargo-shared test --quiet --release --locked -p mount-rs-service \
  --test quic_drives -- --exact mixed_sqlite_drives --ignored --nocapture \
  >quic-drives.out 2>quic-drives.log
python3 scripts/verify-quic-drives.py quic-drives.out quic-drives.log
```

The default setup width is 32. Set `MOUNT_RS_QUIC_SETUP` to change it.
Set `MOUNT_RS_QUIC_BYTES` to vary the timed read and write size from
one byte to 1 MiB. The marker stays at 4 KiB. Budget space for a
distinct immutable payload per drive and cycle.
Each client has its own UDP socket by default, like the remote mount
client. Set `MOUNT_RS_QUIC_ENDPOINTS=1` to share a single UDP socket
for all clients. Socket setup precedes the measured connection phase.
All clients start timed work together unless `MOUNT_RS_QUIC_ACTIVE`
limits the number of concurrent cycles. The rate includes waiting for
this client-side limit, while RPC latencies exclude it. By default the
same limit applies during the initial cross-drive checks and credential
renewals. Use `MOUNT_RS_QUIC_ISOLATION` to pace that phase independently.
Use `dedicated`
for per-database workers or `wal` for pooled workers with WAL. Omitting
`MOUNT_RS_QUIC_SIGNED` selects synthetic identities and compact test
definitions and skips renewal. For a diagnostic run,
add `--features resource-profiling` to the Cargo arguments and set
`MOUNT_RS_PROFILE_IO=1`. In
`service.data_admission_wait` and `service.control_admission_wait`,
`calls` counts waits for a global slot and `units` counts timeouts.
Durations overlap between clients and include scheduling delays.

### Mount client file operations

The [remote client test](../crates/mount-rs-remote-client/tests/sqlite_clients.rs)
uses the same service fixture with the production `RemoteConnection`,
`RemoteFsDriver` and the core `Loopback` file API. Each client uses a
separate UDP socket and credential file. A replacement token forces
renewal before the first file operation. The test checks exactly two
authentications per identity, two denied neighbour operations, marker
contents, each read and the final deletion on every drive after reopen.

A cycle writes a 4 KiB file, reads it to EOF and unlinks it. This counts
as **three file operations** throughout. The original client needs eight
round trips, including two opens, two closes and a second read to confirm
EOF. The [small-file capability](remote-drives.md#small-files-over-quic)
reduces that to three. A read that needs more data keeps the same handle.
Larger writes and older servers retain the handle protocol. These
measurements exclude native kernel mounts and issuer discovery.

**Compared with the clean revision.** Simultaneous sign-ins on the
original version failed even at 32 clients. Limiting initial setup to
two at a time allowed the following comparisons. Once connected, all
clients ran together. Each row gives medians over six orderings, with
64 cycles per client at 16 and 32 drives and 32 cycles at 64 drives.

| Clients | Clean file ops/s | Updated ops/s | Updated WAL ops/s | p99 in ms, clean / updated / WAL |
| ---: | ---: | ---: | ---: | ---: |
| 16 | 4,080 | 8,206 | 13,743 | 9.63 / 4.31 / 2.63 |
| 32 | 3,975 | 8,164 | 14,582 | 21.10 / 8.78 / 4.39 |
| 64 | 3,478 | 7,998 | 14,806 | 57.96 / 19.91 / 9.32 |

At 128 clients the original client encountered a write error. At 256
and 1,000 it lost the exchange during the cross-drive checks. The
[incomplete trials](benchmarks/mixed-drives-20261214/remote-incomplete.csv)
give the first failure at each setup width. There is **no clean
1,000-client rate** for this workload.

**Small-file comparison on the updated pool.** Both sides now handle
simultaneous sign-in. Four alternating pairs per setting compare the
earlier eight-request implementation with the new three-request path.
The 32-client runs used 64 cycles, the 1,000-client runs used 16. Each
client started setup at the same time as its peers.

| Clients | Journal | Earlier file ops/s | Updated file ops/s | Gain | p99 in ms, earlier / updated |
| ---: | --- | ---: | ---: | ---: | ---: |
| 32 | Rollback | 5,963 | 8,442 | 1.42× | 12.56 / 8.34 |
| 32 | WAL | 8,942 | 15,388 | 1.72× | 6.21 / 4.20 |
| 1,000 | Rollback | 5,002 | 6,365 | 1.27× | 461 / 725 |
| 1,000 | WAL | 8,468 | 14,952 | 1.77× | 193 / 106 |

At 1,000 clients the rollback profile was faster in three pairs but
the last two trials had responses over 1.4 seconds. WAL won all four
throughput comparisons. Its median p99 fell from 180 to 106 ms on reads
and 198 to 113 ms on writes. Unlink p99 rose from 56 to 78 ms. See
the [individual runs](benchmarks/mixed-drives-20261214/remote-clients.csv)
for all three operations and the SHA-256 digest of each audit log.

#### Identical drive names in separate partitions

Each of 1,000 clients had a separate partition, a drive called `home`,
and paths `/marker` and `/work`. Each identity first attempted to sign in
to its neighbour's partition. Only its own partition admitted that
identity. All 1,000 clients then started setup together, renewed their
credentials, wrote distinct bytes and checked access boundaries.
The [file-client trials](benchmarks/mixed-drives-20261214/remote-clients.csv)
label this layout `sdkhome`.

| SQLite journal | Median file ops/s | Median setup (s) | p99 (ms) | Write p99 (ms) | Read p99 (ms) | Unlink p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Rollback | 7,638 | 6.21 | 225 | 239 | 216 | 202 |
| WAL | 15,050 | 6.92 | 102 | 108 | 103 | 72.5 |

Four alternating pairs completed 384,000 timed file operations. Each
run used 16 cycles per client. The server rejected 8,000 cross-partition
logins and 16,000 unauthorized requests across the eight trials. All
8,000 drive reopens retained the correct marker and no work file.
The longest timed operation took 304 ms in rollback mode and 165 ms
in WAL mode. The server and clients ran on the same host. Setup includes
the signed session, renewal and marker checks, and precedes timed I/O.

#### Reproduce the file-client test

```sh
MOUNT_RS_REMOTE_SATURATION_CONNECTION_LIMIT=1024 \
MOUNT_RS_QUIC_DRIVES=1000 MOUNT_RS_QUIC_SETUP=1000 \
MOUNT_RS_QUIC_CYCLES=16 MOUNT_RS_QUIC_SQLITE=wal \
  ./scripts/cargo-shared test --quiet --release --locked -p mount-rs-remote-client \
  --test sqlite_clients -- --exact mixed_remote_clients --ignored --nocapture \
  >remote-clients.out 2>remote-clients.log
python3 scripts/verify-quic-drives.py remote-clients.out remote-clients.log
```

To exercise one partition per client with the same drive name in
every partition, add `MOUNT_RS_QUIC_SEPARATE_PARTITIONS=1` to the
remote client command. Each signed identity first attempts to sign in
to another client's partition. These checks run up to 32 at a time
before the measured setup phase.

The [verifier](../scripts/verify-quic-drives.py) expects one test per
output file and one JSON audit event per stderr line. For separate
partitions it also expects one `remote authentication denied` line per
client. Build diagnostics or other output on stderr will fail validation.
Run the test again after fixing the diagnostics. Keep the full logs private.

### QUIC server startup

The [CLI trials](benchmarks/mixed-drives-20261214/quic-startup.csv)
ran `catalog-apply`, started `serve-remote` twice and checked the
leases for 1,000 SQLite split drives. Each row is a single measurement
from launch to the listening message, before connecting clients. Counts
are samples at first readiness. The original server used absolute storage
paths. The new one used paths relative to the catalog document in a
subdirectory. Both the metadata and block databases had to appear there.

| Server | Partitions | Threads | Descriptors | RSS (MiB) | First start (s) | Restart (s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Clean | 10 | 2,020 | 2,027 | 507 | 4.53 | 1.00 |
| Updated defaults | 10 | 21 | 2,013 | 436 | 3.77 | 0.88 |
| Updated with WAL | 10 | 21 | 6,013 | 500 | 3.12 | 1.13 |
| Updated defaults | 1,000 | 21 | 2,013 | 437 | 3.71 | 0.86 |
| Updated with WAL | 1,000 | 21 | 6,013 | 501 | 3.18 | 1.14 |

With 1,000 partitions, each partition used the same drive ID, `home`.
The server shut down cleanly after each start. Both databases for every
drive passed SQLite `quick_check` and the journal check after the second
shutdown. For configurations published by an older CLI, check the stored
block paths before upgrading. See the [catalog path guidance](remote-drives.md#serving-1000-separate-drives).

### QUIC diagnostics

The unmodified service [failed before a complete measurement](benchmarks/mixed-drives-20261214/quic-incomplete.csv)
with 1,000 simultaneous sign-ins. Staggering sign-in let all 1,000
connect, but a concurrent renewal lost its response. All four trials
with eight clients at a time in each phase also failed during renewal.
Using four clients for setup and two for the isolation and renewal
checks allowed the full load to start. At 1,000 simultaneous cycles the
first reported error was a lost stream during open. The updated service
completed this four-cycle trial at 5,623 operations/s. There is no
valid throughput ratio for the failed baseline.

With 1,000 sessions connected and **eight active cycles** at a time,
both servers completed four paired trials of eight cycles per client.
Setup width was four and isolation width two on both. Median throughput
rose from 3,794 to 5,825 operations/s and data p99 fell from 3.44 to
2.21 ms. Setup and marker operations took 8.93 seconds on the clean
revision and 0.74 seconds on the updated service. Cross-drive denials
and renewal took 15.27 and 0.33 seconds. These phases were untimed for
throughput. Both servers used rollback journals.

With **32 active cycles** and otherwise the same setup, three paired
trials improved from 2,863 to 3,371 operations/s. Read p99 fell from
7.88 to 1.09 ms but write p99 rose from 68 to 138 ms. Overall p99
rose from 27.1 to 46.7 ms. In a separate three-trial repeat on the
updated build, dedicated workers reached 3,737 operations/s at 16.8 ms
p99 and shared workers reached 6,272 at 9.2 ms. Shared workers with
WAL reached 12,431 at 4.6 ms. The rollback timings varied substantially
between series. The repeat isolates worker and journal settings within
the updated build and cannot replace the paired comparison.

Using one UDP socket per client reduced the long waits seen with a
single load-generator socket. The following nine trials used the same
release test executable, signed identities, full definitions, 1,000
simultaneously connecting clients and 48 cycles per client. The order
rotated. Each row gives medians across three trials of 144,000 operations.

| Journal | Client sockets | Operations/s | p50 (ms) | p99 (ms) | Read p99 (ms) | Write p99 (ms) | Unlink p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Rollback | 1,000 | 4,850 | 104 | 981 | 785 | 1,025 | 964 |
| WAL | 1,000 | 12,307 | 50 | 87 | 90 | 98 | 58 |
| WAL | 1 | 11,477 | 37 | 412 | 565 | 140 | 146 |

Rollback p99 ranged from 198 to 1,412 ms. With WAL, independent sockets
improved the tail while increasing median latency. Even with 1,000
sockets the clients share a process, CPU and loopback interface.
Two separate instrumented runs with 1,000 sockets, setup width 32 and
16 cycles counted 76,704 waits for data slots with rollback and 26,526
with WAL. Neither reported a slot timeout or client-side packet loss.

The [individual trials](benchmarks/mixed-drives-20261214/quic-runs.csv)
distinguish the earlier load generator with one UDP socket shared by all
clients. In six signed runs with 1,000 simultaneous connections, full
definitions and 48 cycles each, median throughput was 6,063 operations/s
with rollback journals and 11,539 with WAL. Median p99 was 203 and 382 ms,
respectively. The slowest rollback run reached a p99 of 1,081 ms. WAL
read p99 was 524 ms, compared with 141 ms for writes. Audit validation
matched the request ID, drive, operation and grant or denial for 1,464,000
permitted requests and 12,000 denied requests, including setup. All 6,000
sessions renewed and all drives reopened.

Two shared-socket runs with 16 cycles and setup width 32 recorded 79,570
data slot waits with rollback journals and 2,646 with WAL across 80,000
timed RPCs each. Neither had an admission timeout. Earlier, a one-second
queue budget had timed out 22 times during a failed run. The server
now allows up to five seconds for an operation slot and keeps separate
capacity for renewal. A server configured for immediate rejection still
rejects excess work.

With synthetic authentication and compact definitions, an early
fail-fast build lost a stream at 32 clients. For a paired comparison,
1,000 clients stayed connected with only eight cycles permitted at
once. In four alternating pairs of eight cycles per client the median
rose from 4,174 to 6,054 operations/s and p99 fell from 3.01 to 2.10 ms.
This compares an intermediate server and the integrated server at low
concurrency. It cannot establish a speedup at 1,000 active clients.

The following experiments used signed identities with compact catalog
entries, 1,000 active clients, 16 cycles each, 32 concurrent setup tasks,
profiling and per-RPC audit output. Each run made 80,000 timed RPCs.

- **Publication.** Each open for writing could wait for a second SQLite
  flush even when all previous block puts had committed. Removing those
  16,000 extra flushes with the rollback journal reduced median p99
  from 1,667 to 1,147 ms in four alternating pairs. The fourth pair went
  the other way. Throughput was similar at 2,611 and 2,574 operations/s.
  Explicit sync and writeback drain still require their own barriers.
- **UDP receive buffer.** A listener can request a larger receive
  buffer as connection capacity grows. In three WAL trials with the flush
  fix, clients reported 1,197, 0 and 220 packets lost during measurement.
  With the buffer request they reported zero in each run. The kernel
  can cap or reject the requested size. This is a loopback observation.
- **Catalog reads.** Eight SQLite readers fetched 80,000 complete
  documents, 15.81 GB of logical query results. Sharing one query among
  calls already queued on each reader saved only 2% in four paired trials.
  A single owner per open Unix catalog can combine more pending calls and
  avoids competing with itself on updates. In three rotating WAL trials
  per configuration, the median fell to 46,932 queries or 9.27 GB.
  Throughput rose from 10,025 to 11,602 operations/s and p99 fell from
  415 to 402 ms. With two owners the median was 11,345 operations/s.
  [Freshness tests](zero-allocation-metadata.md) cover a request arriving
  during a read, a failed read and an intervening update. There is no
  cache of a client's authorization decision.

### Large QUIC reads

A prototype passed the existing read buffer to Quinn with a separate
header. It charged both allocations to the transfer budget until the last
slice of each was released. At 1,000 clients with rollback journals and
128 KiB files, throughput rose 11% and three of four pairs improved.
With WAL and the same files, throughput fell 3.4%. At 32 clients with
1 MiB files, read p99 increased 7.5%. The server keeps the single
response buffer.

Each entry compares the original framing with the prototype on the same
pooled build. These are the medians of four alternating pairs on
[signed connections](benchmarks/mixed-drives-20261214/quic-runs.csv)
with one UDP socket per drive, simultaneous setup and no limit on the
number of clients starting cycles together. Latencies are in milliseconds.
Each 1 MiB cycle transfers 2 MiB of payload and counts three operations.

| File size | Clients | Journal | Operations/s | Read p99 | Overall p99 |
| --- | ---: | --- | ---: | ---: | ---: |
| 4 KiB | 32 | WAL | 11,957 → 11,821 | 2.25 → 2.32 | 4.21 → 4.22 |
| 4 KiB | 1,000 | WAL | 11,560 → 11,674 | 112 → 104 | 113 → 106 |
| 128 KiB | 32 | WAL | 1,484 → 1,485 | 30.3 → 30.5 | 31.4 → 31.9 |
| 128 KiB | 256 | WAL | 1,392 → 1,394 | 263 → 270 | 295 → 308 |
| 128 KiB | 1,000 | WAL | 1,270 → 1,227 | 1,237 → 1,252 | 1,452 → 1,363 |
| 128 KiB | 1,000 | Rollback | 1,094 → 1,215 | 1,374 → 1,354 | 1,402 → 1,351 |
| 1 MiB | 32 | WAL | 200 → 199 | 287 → 308 | 299 → 302 |
| 1 MiB | 128 | WAL | 193 → 194 | 1,352 → 1,351 | 1,688 → 1,708 |

## Next measurements, in order

1. **Long write stalls.** Block storage still dominates the slowest requests.
   Correlate outlying transaction times with device-level flush latency on
   the target host. Repeat on slow and remote storage with the production
   mix of request sizes before changing the upload budget or admission policy.
2. **Cold reads across multiple blocks.** Repeat the delayed-provider
   measurements against a real object store. Check throttling, retries,
   total bytes and the slowest readers at several block sizes with
   concurrent reads from separate drives.
3. **Transfer failures after headers.** Correlate the new
   `mount_rs_http_downloads_total` counter and `download` log field with
   upstream byte counts at a real proxy. A peer may disconnect after the
   server hands off the full body. Keep the original HTTP status and
   classify transfer failures separately in the [HTTP indicators](serve-http-slo.md).
4. **QUIC authorisation and transfer costs.** Vary the number of grants per
   drive and audit sink speed. Compare those costs with reading the full
   authoritative catalog on every request. Keep revocation effective on
   the next request. Profile packet processing and CPU use for large
   transfers before changing framing or increasing transfer budgets.
