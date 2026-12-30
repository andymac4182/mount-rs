# Database hosting on writable branches

These runs exercise a single writable client with the branch coordinator
as the authority. Linux FUSE with SQLite on one host per writable branch
is the first deployment to qualify. Keep other engines on their tested
configurations. See the [deployment and recovery guide](../../branch-hosting.md)
for setup, ownership transfer, application fencing and recovery after an
ambiguous write.

Use these observations to choose a configuration for a trial on the
intended infrastructure. All systems here share one physical host.
Power loss and failover between independent sites remain untested.

[Write performance](#single-row-sqlite-commits) ·
[Copy on write](#how-much-a-small-edit-copies) ·
[Distributed cache](#when-the-cache-helped) ·
[Recovery](#what-survived-interruption) ·
[Engine checks](#other-engines-and-the-distributed-cache) ·
[Reproduction](#reproduce-and-check)

## Deployment decision

Use a single database host per writable branch, with a short path to
both services. For the first deployment use a private FUSE mount with
`database:true`, a 16 KiB repository block policy, local SQLite locks
and normal durability settings. Keep SQLite's hot pages in memory when
possible. Measure the effect of smaller repository blocks and larger
SQLite caches before setting limits.

Budget for the slowest commits and for lease expiry during failover.
Plan for a cold local and peer cache. Keep the catalog and its backup
on reliable storage and fence the old application before routing queries
to the new owner. These tests do not qualify simultaneous writers on two
kernels, automatic promotion of a second catalog, or loss of the storage
host and its backups.

### Single-row SQLite commits

The [balanced runs](balanced.csv) gave the highest mounted throughput to
the direct path in both journal modes. The two gateway modes were close
and the order changed with the journal. The direct path still has the
client, network, branch metadata and storage barriers. The native rate
shows the gap to writing directly on local ext4.

| Journal | Path | Transactions/s | Observed range (transactions/s) | COMMIT p50 / p95 / p99 (ms) |
| --- | --- | ---: | ---: | ---: |
| DELETE | Native ext4 | 547.6 | 88.7–774.3 | 1.61 / 2.45 / 3.20 |
| DELETE | Direct | 19.8 | 5.9–24.3 | 17.7 / 34.4 / 58.1 |
| DELETE | Deferred gateway | 14.8 | 2.6–19.9 | 25.0 / 40.5 / 64.2 |
| DELETE | Buffered gateway | 16.0 | 10.6–24.0 | 50.3 / 80.7 / 96.8 |
| WAL | Native ext4 | 1,373.1 | 189.2–2,128.3 | 0.65 / 1.08 / 1.67 |
| WAL | Direct | 31.8 | 5.5–46.7 | 27.9 / 47.3 / 73.2 |
| WAL | Deferred gateway | 26.5 | 12.7–32.8 | 35.1 / 58.5 / 92.7 |
| WAL | Buffered gateway | 25.3 | 13.0–46.6 | 34.5 / 66.4 / 82.0 |

Each configuration ran eight times with synchronous FULL and 64 inserts
of 4 KiB each. Rates include the whole transaction. The last column
measures COMMIT only. DELETE with EXTRA had separate recovery and
contention tests. The [broader comparison](summary.csv) includes eager,
uncached and local journal paths with three repetitions. The wide range
even on native ext4 makes small timing differences inconclusive.

Eight rows per buffered transaction gave 8.73 DELETE and 6.54 WAL
transactions/s, or 69.8 and 52.3 rows/s. This changes the acknowledgment
unit. Each of the eight transactions carried 32 KiB and all eight rows
became visible together. Only batch work that can share a commit.

### How much a small edit copies

Choose the block policy before populating the branch. For this workload,
16 KiB was close to 4 KiB in throughput with smaller metadata deltas.
4 KiB transferred the fewest payload bytes. Large blocks made small
overwrites expensive. The 1 MiB default submitted 43.6 times the bytes
of 16 KiB with about a third of its throughput.

| Fixed block size | Transactions/s | COMMIT p99 (ms) | Payload uploaded (MiB) | Delta bytes |
| --- | ---: | ---: | ---: | ---: |
| 4 KiB | 24.99 | 97 | 1.81 | 96,048 |
| 16 KiB | 24.16 | 112 | 5.83 | 70,531 |
| 64 KiB | 23.02 | 90 | 21.52 | 63,671 |
| 1 MiB | 7.94 | 453 | 254.52 | 63,159 |

Each run inserted 64 rows of 4 KiB each with WAL FULL. SQLite writes
more bytes than its application payload. Replacing part of an immutable
block also requires unaffected bytes in that block. The table includes
initialization, checkpoint and close traffic on the measured gateway.
It does not measure physical disk writes. Smaller blocks can exhaust the
64 MiB encoded namespace limit sooner on a densely populated database.

### SQLite's own page cache

The pressure test repeatedly changed 67 records and undid a full-table
deletion every eleventh transaction. With the same 16 KiB repository
blocks and buffered gateway, increasing the SQLite cache reduced writes
by 41% and logical upload bytes by 43%. The data sync count changed from
313 to 311. All six runs recovered the exact history on two new mounts.

| SQLite pages | Verified transactions/s | COMMIT p50 / p95 / p99 (ms) | File writes | Payload uploaded (MiB) |
| ---: | ---: | ---: | ---: | ---: |
| 24 | 1.89 | 120 / 2,941 / 6,955 | 23,224 | 326.63 |
| 512 | 2.58 | 160 / 1,746 / 3,409 | 13,649 | 187.72 |

The larger cache improved the median of the p99s, while p50 increased.
Its individual p99 values ranged from 1.33 to 5.68 seconds. The
[page-cache runs](page-cache.csv) give a stronger signal about the volume
of writes than about precise latency. Keep a separate latency budget for
large transactions and repeated rollbacks.

### Contending SQLite writers

Keep a single write queue when the application can do so. With the same
64 commits and an auditing reader, four writers on one kernel mount
delivered about the same overall rate as one. The slowest lock attempts
took seconds.

| Journal | Writers | Transactions/s | BEGIN p99 (ms) | COMMIT p99 (ms) | Whole transaction p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| DELETE EXTRA | 1 | 9.77 | 4.71 | 221 | 241 |
| DELETE EXTRA | 4 | 9.69 | 4,933 | 151 | 5,097 |
| WAL FULL | 1 | 17.97 | 0.10 | 104 | 104 |
| WAL FULL | 4 | 17.76 | 2,560 | 111 | 2,627 |

The longest observed BEGIN in one DELETE trial took 10.16 seconds.
The reader needed one to three retries in each of the six DELETE trials
and none in the six WAL trials. In every trial the reader saw consistent
intermediate snapshots, the complete 64-row ledger and no partial updates.
Two new owners checked all payloads after killing the original processes,
including after VACUUM. The [writer data](writers.csv) count retries
separately from time spent inside SQLite's busy handler.

### Where to place services

Keep both network links short. In the [placement trials](placement.csv)
32 single-row transactions went through the same buffered gateway with
the cache enabled. Inserting 2 ms each way on the client link more than
halved DELETE throughput. WAL also paid a substantial cost on either link.

| Extra 4 ms round trip | DELETE transactions/s | DELETE COMMIT p99 (ms) | WAL transactions/s | WAL COMMIT p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| None | 15.19 | 86 | 28.74 | 53 |
| Client to gateway | 4.63 | 232 | 15.55 | 101 |
| Gateway to coordinator | 5.33 | 287 | 17.52 | 105 |

DELETE issued 431 file writes and 102 data syncs per run. WAL issued
369 writes and 40 data syncs. With the client link delayed, coordinator
traffic also increased, from 237 to 498 requests for WAL. A nearby peer
can supply immutable bytes. Every successful durable commit still has to
reach the coordinator.

### When the cache helped

Four readers requested different blocks in a 4 MiB sample. Each figure
below compares the same pass at the same concurrency. The delay column
is the extra round trip between gateway and coordinator. The cache peer
remained nearby.

| Extra round trip | Source | Uncached reads/s | Cached reads/s | Uncached p99 (ms) | Cached p99 (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| None | Peer on first pass | 3,766 | 3,776 | 1.833 | 3.208 |
| None | Local after remount | 3,864 | 9,066 | 1.589 | 0.737 |
| 4 ms | Peer on first pass | 544 | 2,770 | 17.928 | 4.776 |
| 4 ms | Local after remount | 560 | 5,179 | 10.947 | 1.948 |

Without added delay, the peer matched uncached throughput with a slower
p99. The warm local cache delivered 2.35 times the uncached rate. With
added delay the two ratios were 5.09 and 9.25. At one reader with the
same delay the peer served 1,560 reads/s against 109 uncached on the first
pass. All twelve cached trials recorded 256 peer hits, 256 local hits,
zero backing fetches and zero cache errors. The separate startup probe
read one block from the authority per gateway. These observations cover
a fully primed working set that fits in memory. Cold bytes, evictions,
writes and ownership checks can still reach the authority.

### Changes to sync and close

On the link with 4 ms of added round trip time the build preceding the
combined sync needed 193 coordinator requests for 64 clean fsyncs.
The candidate needed 64. Median latency fell from 21.16 to 6.70 ms and
p99 from 31.41 to 14.42 ms. Without injected delay the medians were
1.29 and 0.74 ms. Eliminating the implicit flush after eligible read-only
opens removed 128 syncs over 128 open/read/close cycles. With delay,
throughput on that path went from 37.5 cycles/s before the close change
to 2,126 on the candidate. Explicit file and data syncs, writable close
and the cold reopen were verified separately.

| Journal and path | Added round trip | Requests before / after | Transactions/s before / after | COMMIT p99 before / after (ms) |
| --- | ---: | ---: | ---: | ---: |
| DELETE deferred | None | 2,337 / 1,801 | 9.20 / 8.86 | 95 / 144 |
| WAL buffered | None | 787 / 398 | 23.99 / 19.44 | 98 / 124 |
| DELETE buffered | 4 ms | 1,188 / 670 | 3.27 / 4.58 | 446 / 375 |
| WAL buffered | 4 ms | 452 / 246 | 8.92 / 14.53 | 269 / 104 |

The [paired trials](comparison.csv) used the early build for the first
two rows and the build preceding combined sync for the last two. Each
row compares the same workload with the candidate. The candidate
consistently issued fewer requests. It also had lower throughput and
higher tail latency on the two undelayed rows. The delayed trials show
where avoiding round trips helped. The machine was shared and time
varied even between repeats of one configuration.

## What survived interruption

The [46 mounted cases](qualification.jsonl) used the real `mount-remote`
client, `serve-remote` gateways and repository service. Each case is
bound to the release executable for its kernel. Some failure tests ran
concurrently with other tests and compilation. Use the separate timed
trials for performance comparisons.

| Exercise | Observation |
| --- | --- |
| Eight simultaneous acquisition rounds across packed and SQLite backing | Exactly one gateway and one client won each round. After killing the second winner, both new contenders were refused in 18 rounds on each backing. Takeover took 30.075 s and 30.282 s respectively. |
| 100 immediate remounts, including 50 SIGTERM stops | A cold owner saw all 102 commits, including writes around a client crash. Another eight delayed mounts completed all eight handle closes and session releases. A deliberately lost final reply caused an unconfirmed exit and one server release. |
| Two-way loss and reply-only loss to the coordinator | New mounts became available after 30.817 s and 30.852 s respectively and accepted writes. The old client could not commit. Each gateway reported `ESTALE`. |
| Pause the coordinator for seven seconds | COMMIT blocked. Seven reports exposed the pause. Confirmed lease renewals advanced again after resumption. |
| Full 8 MiB backing volume | Both WAL and rollback-journal COMMIT failed. A successor verified the catalog, blocks and database, then committed and reopened. |
| Restore a packed checkpoint | The source and clone retained their separate histories up to the checkpoint. Later transactions were absent. A worker configured with the old identity was refused. |
| macOS NFS to Linux FUSE and back | The clean handoff got 33 peer hits with zero backing fetches on Linux. After killing the Linux gateway and client the Mac took over in 29.248 s. Cold reads returned source IDs 1, 3, 4 and clone IDs 1, 2. |

Takeover times measure the test's retry loop with a 30-second writer lease.
The application also has to detect failure, fence the old serving process,
recover the engine and verify state before resuming traffic. The lease
prevents a stale publication. A disconnected kernel can still serve an
old cached read.

### SQLite recovery points

Linux SQLite 3.40.1 ran rollback journal with FULL and EXTRA and WAL with
FULL. The SQLite tests include real process locks, a pinned WAL reader,
a rejected snapshot upgrade, online backup, competing writers, disk
exhaustion, process kills, a journal replay on the catalog host and
cold checks of both branches. Two tests looked directly at the published
files **before** SQLite opened them on the replacement host.

- In `hot-journal-delete` the gateway had published all 48 modified
  records in the database and the rollback journal held all 48 originals.
  Killing the stack before journal removal left the transaction
  uncommitted. SQLite restored the original contents.
- In `partial-checkpoint-wal` an acknowledged transaction had reached
  the WAL. A crash during a truncating checkpoint left four modified
  records and 44 originals in the main file. The WAL held all 48
  modified records. SQLite returned the complete committed version.

Both cases ran integrity checks, made a new commit and verified it on a
second cache-free mount. Separately, losing the reply to a completed
rollback journal unlink or WAL data sync left the original caller waiting.
Both cold owners saw the transfer exactly once. An error reaching a caller
can therefore leave a committed transaction. Use durable operation IDs.

### Other engines and the distributed cache

Each engine seeded the source, ran transactions, changed its clone and
verified both histories with fresh owners. The table uses the first
cached read of the source on the second Linux gateway. Hit counts are
whole-block requests from different workloads. Use these counts to see
where each engine read its data.

| Engine | Checks on the actual mount | Peer hits | Local hits | Backing fetches |
| --- | --- | ---: | ---: | ---: |
| SQLite 3.40.1, DELETE EXTRA | Process recovery, constraints, integrity and exact contents | 18 | 76 | 0 |
| SQLite 3.40.1, WAL FULL | Process recovery, WAL recovery, integrity and exact contents | 11 | 83 | 0 |
| PGlite 0.5.8 | Killed before and after commit, host WAL syncs, heap and index checks | 148 | 47 | 0 |
| PostgreSQL 15.20 | Three crash recoveries across seed and timing, amcheck and offline page checksums | 685 | 1,764 | 0 |
| Oracle MySQL 8.4.13 | InnoDB crash recovery, durable log and binlog settings, offline tablespace checksums | 1,995 | 1,850 | 5 |

PGlite used Node 22.24.0 with the [explicit host sync adapter](../../../tests/pglite/BRANCH-HOSTING.md).
This qualification excludes the package defaults. The three non-SQLite
engine tests killed database processes with the mount and storage still
running. Only SQLite exercised simultaneous loss of the application,
mount client, gateway and coordinator. On macOS SQLite 3.53.4 passed DELETE
EXTRA on private NFS. SQLite declined WAL and PostgreSQL initialization
encountered extra filesystem metadata there. Exclude those combinations.

Each cache had a 32 MiB RAM budget and 128 MiB disk budget. Optional
maintenance work was dropped under load. For example, the second MySQL
gateway reported 73 drops, five backing fetches and no cache errors. Size
the backing store for a cold cache. The separate Redis 7.0.15 directory
exercise saw eight peer hits, eight backing reads when Redis was stopped
and the peer paused, then eight peer hits after restart. A commit made
during the outage survived a cold reopen. Corrupt local and peer disk
copies were discarded and fetched again. During a separate peer stall,
one of 20 reads took at least 450 ms. All 20 used the backing store and
returned the expected bytes.

### Longer SQLite failure workloads

Every eleventh transaction deleted an entire table inside a savepoint
and undid that deletion. Every 23rd iteration also rolled back a separate
transaction. All three runs retained and checked the contents of an
unlinked file after reuse of its path. Two new owners recovered the
exact ledger and checked a subsequent commit without caches.

| Workload and SQLite pages | Commits | Full rollbacks | Savepoint rollbacks | COMMIT p50 / p95 / p99 (ms) | Upload bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| WAL FULL, SQLite backing, 24 | 2,048 | 89 | 186 | 96 / 2,098 / 5,750 | 3,056,642,628 |
| WAL FULL, SQLite backing, 512 | 2,048 | 89 | 186 | 86 / 924 / 2,053 | 1,793,337,156 |
| DELETE EXTRA, packed backing, 24 | 512 | 22 | 46 | 45 / 120 / 181 | 529,736,696 |

The WAL runs included 128 checkpoints each. The 24-page run took
932 seconds with other tests and builds in progress. Its gateway
observed 206,902 file writes. The 512-page run took 438 seconds later
on the shared machine with 123,865 file writes. Both recovered 2,049
entries after a new commit. Different machine loads affected the timing.
Use the [repeated 256-commit runs](page-cache.csv) to compare cache sizes.

The 512-page run also recorded COMMIT latency by transaction type.
The 186 transactions that undid a full-table deletion accounted for
9.1% of commits and 55.1% of all time inside COMMIT. Their median was
975 ms and p99 was 3,860 ms. For the 1,781 ordinary transactions these
were 79 and 432 ms. The other 81 transactions immediately followed a
separate rollback and took 82 and 637 ms respectively. A transaction
meeting both conditions is counted in the savepoint group. These groups
describe the observed workload. Test large savepoints and rollbacks with
the application's actual write volume before setting a latency target.

## Other checks on the candidate

These are separate runs. Some repeat tests from the workspace, so the
counts should stay separate.

- `./scripts/cargo-shared test --workspace --all-targets --locked --no-fail-fast`
  on macOS passed 3,457 tests with 235 opt-in tests ignored. Workspace
  doc tests, formatting, lockfile checks and strict Clippy also passed.
  The 11 affected Linux packages passed strict Clippy for ARM64.
  The lock inventory accounted for all 108 fields.
- On Linux, 155 FUSE tests passed including five kernel-mount tests. The
  dedicated native SQLite run passed seven tests across shared directory
  checkout, exclusive writeback, backend faults and service restart.
  Its first run used the container's default temporary directory.
  The shared provider refused OverlayFS before mounting. Setting
  `TMPDIR` to a private ext4 directory allowed the complete run to pass
  with all storage checks enabled. See [shared directory setup](../../native-shared-sqlite-qualification.md)
  and [exclusive mounts](../../native-exclusive-sqlite-qualification.md).
- The [SQLite provider matrix](../../../tests/sqlite_matrix/README.md)
  passed all eight cases. The separate native macOS NFS test accepted
  DELETE, TRUNCATE and PERSIST but returned DELETE for a WAL request.
  The branch handoff here used DELETE with EXTRA on the Mac.
- Four [cache directory tests](../../../scripts/test-cache-redis.py),
  including authenticated TLS, and 42 opt-in Redis cluster and CLI tests
  passed with isolated Redis 8.10.3 instances. The cluster tests covered
  forwarding, lease loss and owner replacement. They exercise the existing
  Redis routing layer. The branch coordinator uses its own repository
  catalog for writer authority. The [restart test](../../../scripts/test-redis-restart.sh)
  separately verified route recovery with an empty Redis 8.4.0 server on the
  original port. It retained the owner fence and data from an open handle.
  After finding an anonymous volume left by the original fixture, we
  updated its teardown and verified both the result and removal of the
  second container and volume.
- All 30 Python fixture and reporting tests passed. The mounted matrix
  separately checked the Linux and Mac executables by SHA-256.

On a Linux host prepared as described in the
[test guide](../../../tests/branch_hosting/README.md), the extra native
database checks can be run from the project root with a local ext4
`TMPDIR` and access to FUSE.

```sh
./scripts/cargo-shared build --locked -p mount-rs-core --example sqlite_mount_service
MOUNT_RS_RUN_NATIVE_FUSE=1 ./scripts/cargo-shared test --locked -p mount-rs-core \
  --test native_exclusive_sqlite --test native_shared_sqlite \
  --test sqlite_backend_faults --test sqlite_service_crash --no-fail-fast -- \
  --include-ignored --test-threads=1 --skip native_shared_service_child --nocapture
```

## Test setup

All runs used a shared Apple M1 Pro with 10 cores, 16 GiB of memory and
macOS 27.0 (Darwin 27.0.0). The Linux guest ran Debian 12.15 on
7.0.14-linuxkit with 10 virtual CPUs, 3.82 GiB of visible memory,
FUSE 3.14.0 and a private ext4 volume. Both binaries were ARM64 release
builds of `mount-rs-cli` with Rust 1.95.0, the locked workspace and the
default features. The Linux build used Zig 0.14.1 as the cross linker.
The servers used `TOKIO_WORKER_THREADS=2`. The tests used private
unprivileged accounts and per-run certificates, catalogs, caches and
repositories.

For the Linux workload the kernel, clients, gateways, peer cache,
coordinator and storage shared a VM. The handoff tests also exercised a
Linux FUSE client and gateway communicating with the Mac and taking over
from its NFS client. This put two kernels on the path. It did not isolate
power, physical storage or site failures. The pressure tests used newly
mounted 8 MiB tmpfs volumes. The service outage tests killed processes or
interrupted QUIC traffic while the underlying storage stayed powered.

The timed trials ran serially, separately from this task's compiler and
failure workloads. Other users of the machine could still affect timings.
The balanced comparison reports medians across eight runs. Other tables
report medians across three independent runs for throughput and each
latency percentile. In each trial the percentile is the
nearest-rank observation. With 64 commits, p99 is the slowest commit.
There is too little data to predict tail latency for a production fleet.
Use the same gates on the intended storage, kernels and network before
choosing a transaction budget.

### Reading the data

- [The main table](summary.csv) combines [DELETE and reads](delete.jsonl),
  [WAL](wal.jsonl), [grouped DELETE](grouped-delete.jsonl) and
  [grouped WAL](grouped-wal.jsonl). Each trial starts with a fresh
  repository. The SQLite rows use synchronous FULL, one writer, 4 KiB
  payloads and a fixed 16 KiB repository policy. A transaction includes
  either one row or eight rows. The transaction rate counts the entire
  timed loop. The latency columns measure COMMIT only. The final
  checkpoint and uncached verification are outside the timing window.
- `native` runs SQLite directly on the guest's ext4 volume. `catalog`
  uses a deferred writer and the mounted remote client on the repository
  service. `journal` adds a local writeback journal there. The other four
  modes put a remote worker between the mount and repository. `uncached`
  defers metadata with caching disabled. `eager` publishes each write,
  `deferred` waits for a barrier to publish pending metadata and `buffered`
  also queues uploads in memory. The last three include an authenticated
  cache peer. Each mounted mode reopens with a fresh coordinator and an
  uncached gateway to verify every row.
- The [balanced comparison](balanced.csv) runs eight configurations
  [in eight different orders](balanced.jsonl) to reduce the effects of
  host activity. Each configuration appears exactly once per round and
  once in each position. Within rounds, each follows every other one
  once. Each run starts from scratch with the same 64 single-row 4 KiB
  inserts and full syncs. This controls order without removing machine
  noise. Use this table for comparisons of the four included paths.
- The [delay table](delayed-summary.csv) uses a [separate run](delayed.jsonl)
  with 2 ms added to each direction between the measured worker and
  coordinator. The mount and cache peer stay nearby. This adds at least
  4 ms per round trip plus scheduling and relay overhead. It models remote
  storage on this specific test setup.
- The [placement table](placement.csv) compares [18 trials](placement.jsonl)
  with the same 32 single-row transactions, worker queue and peer cache.
  Each direction on one link gets an extra 2 ms, or both links run with no
  injected delay. The three orders put each placement first once. Counts
  include preparation and teardown of the measured gateway.
- Each random read trial checks 256 distinct 16 KiB blocks in a seeded
  order with one or four readers. A separate server warms a fork before
  timing. Each measured client reads the entire 4 MiB sample, unmounts,
  then reads again through a fresh kernel mount. Compare the first pass
  with uncached first and the remount with uncached remount. Worker
  counters include a separate authority probe on startup. Cache counters
  exclude it.
- [Contending writers](writers.jsonl) keep an auditing reader active.
  One writer inserts 64 payloads or four insert 16 each. The [table](writers.csv)
  separates BEGIN with lock waits, COMMIT and whole transactions.
  Unlike the main comparison, rollback journal here uses EXTRA. WAL uses
  FULL with a passive checkpoint every four entries.
- [Block sizes](block-policy.jsonl) use the same 64 single-row WAL
  transactions with buffered writes at each fixed size. The [table](block-policy.csv)
  counts worker payload bytes submitted over the lifetime of the
  measured gateway, including setup, checkpoint and close. These are
  logical uploads before wire encoding and storage deduplication.
- [SQLite page caches](page-cache.jsonl) compare 24 and 512 pages for
  256 WAL transactions with the same 67 changing keys, full rollbacks,
  savepoint rollbacks, checkpoints and integrity checks. The
  [rate](page-cache.csv) includes those checks. Each run also verifies
  the database twice after a change of owner with caches disabled.

### What changed during qualification

One of the rapid remounts failed even though SQLite had committed.
Adding 15 ms in each direction on the client link made the problem
reproducible after a single read or write. Linux can finish close before
the FUSE daemon has finished the background release. Cancelling that
release abandoned the remote close and ended the connection before the
client could request its final session drain. The FUSE pump now lets an
admitted release finish within the teardown budget. A stuck close still
times out. The session gate counts successful releases on the gateway and
separately drops the reply to a completed release. The latter must leave
the client reporting an unconfirmed result with exactly one release.

A second failure surfaced when two gateways saw an idle branch at the
same time after lease expiry. The loser of the transactional update
could receive `EAGAIN`, while a later contender received `EBUSY`. The
coordinator now reports `EBUSY` for either writer conflict. Exhausting
the fencing counter returns `EOVERFLOW`. A failed revision comparison
during publication retains its own error. The two admission races in the
suite synchronize the first datagrams on both links, check exactly one
winner, kill a winning gateway, check that both contenders are refused
during the outstanding lease and require a successful cold reopen.

In the first writer comparison the auditing reader exhausted a
1.5-second busy timeout on its first SELECT in a read transaction.
This stopped the trial. Two new gateways fetched the original repository
without caches. Both read the exact payloads for all 64 commits and passed
integrity and foreign-key checks. The test now rolls back and restarts
the complete read transaction on `SQLITE_BUSY` with a 30-second retry
budget. It counts read and writer waits separately, requires a consistent
intermediate snapshot and still fails on errors during writes or COMMIT.
The full writer comparison and both release cases were rerun. A
separate gate deliberately holds an exclusive writer until the reader
reports a busy error and starts retrying. It checks both rollback and
commit, then opens the exact result on two new owners.

### Matched controls

The [software comparison](comparison.csv) uses [alternating runs](comparison.jsonl).
The control names refer to intermediate development executables, identified
by SHA-256 in the manifest. The intermediate builds came from local edits. No
separate release tags identify them. Each comparison includes multiple
development changes. Use the request counts to identify work removed from
the measured path. Timing differences also include other code and
machine load.

- Without an injected delay, the early build and candidate each ran
  64 transactions per trial with DELETE deferred and WAL buffered.
- With 2 ms delay each way, the build preceding the combined barrier and
  the candidate ran 32 transactions per trial with buffered writes in
  each journal mode. Both comparisons used A, B, B, A, A, B order.
- The [read and sync trials](close-and-sync.jsonl) used three builds.
  A predates the read-only close optimization. B includes that optimization
  and predates the combined barrier. C is the candidate. Trial order was
  A, B, C, C, B, A, B, C, A, each at zero and 2 ms one-way catalog delay.
  A used `read_close.py --expect-read-flush`. Each [sample](close-and-sync.csv)
  covers 128 open/read/close cycles and 64 separate clean fsyncs.
  The harness also checks explicit fsync, fdatasync and a writable close,
  then reads the data through a fresh mount.

### Reproduce and check

Follow the [mounted test instructions](../../../tests/branch_hosting/README.md)
for tool versions, host prerequisites, the complete matrix, raw output,
comparison commands and safe cleanup. The [qualification file](qualification.jsonl)
retains one successful record per case, stripped of private work paths.
The [build manifest](builds.json) records the executable hashes and a
source identifier. The builds included the working changes over
`release_build_base`. The intervening updates through `base` changed CI
and unrelated benchmark documentation. The Rust input hash stayed
unchanged. At `source_commit`, reproduce that hash
with `git ls-files -s -- '*.rs' '*.toml' Cargo.lock | shasum -a 256`.
It covers the index entries, including file modes and names. It does not
identify the host toolchain or external services.

Run `python3 -B docs/benchmarks/branch-hosting-20261230/verify.py` from the
project root to check the saved observations against the recorded hashes
and recompute all nine CSV tables. This is an offline consistency check.
Use `qualify.py --check` with both actual executables after a new run.
The records omit private signing material, run paths and per-request logs.
