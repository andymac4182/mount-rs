# Qualifying branch hosting

Run these gates on disposable storage as an **unprivileged** user.
Read the [deployment and recovery guide](../../docs/branch-hosting.md)
first. Every mounted trial starts real services and passes its own signed
workload credentials through the QUIC client. A missing mount, failed
commit, unexpected owner, bad checksum or unsuccessful clean drain should
fail the gate. A passing test on the local filesystem alone is insufficient.

## Prepare a host

Use Linux with access to `/dev/fuse`, FUSE 3 including `fusermount3`, a
working unprivileged mount and permission to unmount disconnected FUSE
filesystems. Containers need the FUSE device and mount capability. Keep
such containers isolated. Use Python 3.11 or later with sqlite3, OpenSSL,
and enough free local storage for fresh repositories, caches and history
per trial. Avoid network shares for the work directory. Commands below
use Bash and run from the project root.

```bash
set -euo pipefail
umask 077
./scripts/cargo-shared build --release --locked -p mount-rs-cli --bin mount-rs
. scripts/cargo-shared-env.sh
bin="$CARGO_TARGET_DIR/release/mount-rs"
work=$(mktemp -d)
tests=tests/branch_hosting
common=(--binary "$bin" --work-dir "$work")
mount_args=("${common[@]}" --transport fuse)
export TOKIO_WORKER_THREADS=2
python3 -B -m unittest discover -s "$tests"
```

Trials print JSON lines with their private working directory or measurements.
Keep stderr, the binary hash, source revision and trial configuration. Each
run allocates new endpoints and storage. The work directory contains
ephemeral private keys and tokens. Keep it private and never publish it.
After an interruption, check for surviving engines, clients, gateways and
mounts. Unmount before removing test files. A recursive cleanup through a
live mount can destroy the very data being investigated.

## Run the complete release matrix

Use the same source revision on both platforms. Keep each operating
system's results and binary until the final check. The runner lists
the exact arguments for every case with `--list`. It prints one JSON
record per successful case to stdout. The raw records, keys, mounts
and service logs stay in the private work directory. Inspect results
before sharing. A partial file from an interrupted run fails the check.

On Linux, use the setup above and the database tools described under
[Other engines](#other-engines). Use a FUSE kernel supporting protocol
7.35 or later for the close optimization. The directory restart test
requires `redis-server` and `redis-cli` on PATH. It starts its own isolated
password-protected loopback server, never a shared instance. Run the two disk-full cases
separately on **different fresh tmpfs mounts** prepared as described
[below](#sqlite). The runner never creates or unmounts those tmpfs mounts.

```bash
python3 -B "$tests/qualify.py" "${common[@]}" --suite sqlite > "$work/sqlite.jsonl"
python3 -B "$tests/qualify.py" "${common[@]}" --suite engines \
  --pg-bin "$PG_BIN" --mysql-bin "$MYSQL_BIN" > "$work/engines.jsonl"
python3 -B "$tests/qualify.py" "${common[@]}" --case capacity-wal \
  --scratch-tmpfs "$WAL_SCRATCH" > "$work/quota-wal.jsonl"
python3 -B "$tests/qualify.py" "${common[@]}" --case capacity-delete \
  --scratch-tmpfs "$DELETE_SCRATCH" > "$work/quota-delete.jsonl"
```

On macOS, prepare the local binary and the [guest image](#cross-kernel-handoff).
Point `LINUX_BIN` at the tested Linux executable. Copy the four Linux JSONL
files to a private directory named by `LINUX_RESULTS`. The final check
requires every case once, a successful exit record, matching executables
and the expected database phases and integrity checks. It also checks the
reported observations for each fault, including failed commits, dropped
traffic, takeover, recovery state and the cold reads where applicable.
Keep the private original logs for incident analysis. Saved JSON is a test
record and does not authenticate its producer.

```bash
python3 -B "$tests/qualify.py" "${common[@]}" --suite mac \
  --linux-binary "$LINUX_BIN" --linux-image "$LINUX_IMAGE" > "$work/mac.jsonl"
python3 -B "$tests/qualify.py" --linux-binary "$LINUX_BIN" --mac-binary "$bin" \
  --check "$work/mac.jsonl" "$LINUX_RESULTS"/{sqlite,engines,quota-wal,quota-delete}.jsonl
```

Use `--case` more than once to select independent tests on one host.
Exclude superseded or partial results when repeating trials. Record
failures and the reason for each rerun alongside the passing evidence.

## SQLite

```bash
for journal in DELETE WAL; do
  python3 -B "$tests/run.py" "${mount_args[@]}" --engine sqlite \
    --journal "$journal" --buffered --bench --transactions 48
  python3 -B "$tests/concurrency.py" "${mount_args[@]}" \
    --journal "$journal" --buffered
  python3 -B "$tests/lost_ack.py" "${common[@]}" --journal "$journal"
  for when in precommit postcommit; do
    python3 -B "$tests/crash.py" "${common[@]}" --journal "$journal" \
      --when "$when" --buffered
  done
done
python3 -B "$tests/run.py" "${mount_args[@]}" --engine sqlite \
  --journal DELETE --synchronous EXTRA --deferred --bench --transactions 48
for when in precommit postcommit; do
  python3 -B "$tests/crash.py" "${common[@]}" --journal DELETE \
    --synchronous EXTRA --when "$when" --buffered --packed
done
python3 -B "$tests/interrupted.py" "${common[@]}" --journal DELETE
python3 -B "$tests/interrupted.py" "${common[@]}" --journal WAL --packed
python3 -B "$tests/faults.py" "${mount_args[@]}" --buffered --live --churn 1100
python3 -B "$tests/partition.py" "${common[@]}" --loss both
python3 -B "$tests/partition.py" "${common[@]}" --loss replies --packed
python3 -B "$tests/read_close.py" "${common[@]}" --catalog-delay-ms 2
python3 -B "$tests/stall.py" "${common[@]}" --packed
python3 -B "$tests/sessions.py" "${common[@]}"
python3 -B "$tests/directory.py" "${common[@]}"
python3 -B "$tests/race.py" "${common[@]}"
python3 -B "$tests/race.py" "${common[@]}" --packed
python3 -B "$tests/snapshot.py" "${common[@]}" --packed
python3 -B "$tests/credentials.py" "${mount_args[@]}"
python3 -B "$tests/cache_recovery.py" "${mount_args[@]}"
python3 -B "$tests/peer_outage.py" "${common[@]}"
python3 -B "$tests/restore.py" "${mount_args[@]}"
python3 -B "$tests/restore.py" "${mount_args[@]}" --live --wal
python3 -B "$tests/journal.py" "${common[@]}"
python3 -B "$tests/journal.py" "${common[@]}" --packed
python3 -B "$tests/soak.py" "${common[@]}" --journal WAL --buffered --transactions 2048
python3 -B "$tests/soak.py" "${common[@]}" --journal WAL --buffered --transactions 2048 --cache-pages 512 --profile-commits
python3 -B "$tests/soak.py" "${common[@]}" --journal DELETE --buffered --packed --transactions 512
python3 -B "$tests/busy.py" "${common[@]}" --buffered
```

- `run.py` seeds the database on the east worker, closes it, forks the
  published head, restarts the catalog, modifies the clone and verifies
  the untouched source on the west worker. With caches enabled it requires
  peer hits on west. It then opens both heads with new gateways and no
  caches, requiring reads from the backing store. The SQLite gate checks
  journal and synchronous settings, lock conflicts, rollback, crash recovery,
  constraints and database integrity. It verifies each benchmark row on
  both cold mounts. The default is FULL. Run EXTRA separately for DELETE.
- `busy.py` holds a DELETE writer's exclusive lock until an independent
  reader has observed `SQLITE_BUSY`, discarded its first snapshot and
  started a bounded retry. The reader must see zero events after rollback
  and one after commit. Two fresh owners check the exact committed event.
- `concurrency.py` runs contending writers and a reader on the same
  kernel mount. It checks the complete commit set after killing the clients,
  vacuuming and handing over the writer. Compare `--writers 1 --transactions 64`
  with `--writers 4 --transactions 16` at the same journal and buffering
  settings. Both runs insert the same 64 payloads. BEGIN timing includes
  waiting and retries for SQLite locks. Transaction time runs through
  COMMIT. Throughput also includes passive WAL checkpoints every four
  entries, reported separately. If the auditing reader sees `SQLITE_BUSY`
  during SELECT, it rolls back that read transaction and retries both
  queries within a 30-second retry budget. The report counts these retries
  separately from writer lock retries. The release and performance gates
  require a successful snapshot between the first and last commit.
  A write or COMMIT error still fails the workload.
- `soak.py` reuses 67 slots with variable-size payloads and checks every
  committed ledger entry. It rolls back whole transactions and savepoints,
  repeatedly restarts or truncates WAL and holds an unlinked file open
  through replacement. An independent query checks the live values, indexes
  and foreign keys every 256 commits. Two fresh owners verify both tables
  without caches and check a new commit. The two long WAL cases use 24 and
  512 SQLite pages with the same rollback schedule. The smaller cache
  deliberately forces spills. The larger case uses `--profile-commits`
  to separate ordinary commits, commits containing a rolled-back
  savepoint and commits following a separate rollback. A transaction
  matching both schedules counts only in the savepoint group. The
  report uses the existing COMMIT samples after the timing loop.
  Allow several GiB of scratch storage per run, including discarded
  changes and revisions.
- `snapshot.py` pins a WAL reader in a separate process. A concurrent commit
  must prevent a truncating checkpoint until the reader leaves its snapshot.
  The reader takes an online SQLite backup and must receive
  `SQLITE_BUSY_SNAPSHOT` on a write attempt. Two uncached owners then check
  both databases and commit a change to the backup in isolation.
- `crash.py` forces dirty pages to disk, stops the database and the
  entire userspace storage stack before or after commit, waits for takeover
  and checks exact transaction contents again after another cold start.
- `lost_ack.py` drops replies from the gateway to the client as soon as
  the gateway logs the final successful operation (DELETE journal unlink
  with EXTRA or WAL data sync with FULL). It kills the writer and serving
  stack while COMMIT is waiting. Two uncached owners must see both sides
  of the transfer exactly once. This demonstrates an ambiguous commit.
- `interrupted.py` stops the storage stack at an intermediate operation.
  For DELETE with EXTRA and buffered publication, the third data sync is
  expected to publish the main database before removing the rollback
  journal. For WAL with FULL and eager publication, the fourth write
  during a truncating checkpoint should leave a mixture of old and new
  pages. Before allowing SQL recovery, the test looks for 48 distinct
  payloads in each file and verifies the expected mix. A different SQLite
  build can issue a different sequence. If the test misses the required
  state, inspect its trace before adapting the trigger. Two fresh uncached
  owners must see the exact recovered version and a subsequent commit.
- `read_close.py` checks 128 read-only opens and verifies the counts of
  implicit flush, fsync, fdatasync and writable-close calls in the real
  server log. It checks publication before unmount and again after a
  cache-free restart. The two release cases each issue 64 additional
  clean fsyncs. The server must see each one and the coordinator must
  serve 64 to 95 worker calls including renewals. This is a traffic
  regression check on the specified link. For a control build or FUSE before 7.35, pass
  `--expect-read-flush`. Use the same catalog delay for both measurements.
- `faults.py` checks exclusive admission, open files through descriptor
  churn, rename and unlink, and recovery after coordinator loss.
  With `--live`, a suspended owner resumes with a dirty SQLite transaction
  while its successor owns the lease. The stale commit must fail and a
  further cold open must see the successor's commits alone.
- `partition.py` keeps the old owner running. A test link drops all
  traffic between that gateway and the coordinator during commit, or
  drops replies alone during lease renewal. Both cases require busy
  rejection before takeover, denial of the old transaction, successful
  writes on the new owner and a fresh reopen with no cache.
- `stall.py` suspends just the coordinator for seven seconds. An
  operation started after the cached lease window must wait until the
  coordinator returns, then commit and survive a change of owner. Live
  worker reports must keep counting the unanswered renewal separately,
  then show a newly confirmed renewal and a publication. Both long
  partitions must report the failed owner before the old server stops.
- `race.py` holds the first datagram from each of two contenders until both
  are ready. Exactly one gateway must get the lease. Two separate clients
  then race for that gateway. Verify one mount, one busy rejection and
  a newly committed SQLite row on the authority. Repeat after clean stops
  and a killed gateway. While its lease is outstanding neither new
  contender can serve. After expiry one must win and recover every commit.
  Check both SQLite and packed backing with a final cold reopen.
- `sessions.py` alternates SIGTERM and SIGINT over ten clean client
  sessions by default. The release suite uses 100 immediate remounts.
  Eight more clients shut down immediately
  after a read or write with 15 ms of delay in each direction between client
  and gateway. Every handle close and session release must reach the gateway
  exactly once. A separate client loses the already completed release
  reply and must exit unsuccessfully without retrying. The test requires
  32 successive competing gateways (40 in the release suite) to exit
  with `EBUSY` within 15 seconds each. It then kills only
  the client at COMMIT and checks that the gateway retires the lost session
  and admits a new one.
- `credentials.py` rotates short-lived credentials on both links during
  idle time and verifies that a subject change cannot take over the session.
- `cache_recovery.py` changes bytes in two stopped, private disk caches.
  It verifies the complete SQLite image, local and peer fallback, a single
  integrity event per damaged cache and a new commit on an uncached reopen.
- `directory.py` forces actual lookups through a private Redis directory,
  checks live advertisements and reads from a primed sibling. It stops
  Redis and pauses the sibling to require eight backing reads. The writer
  commits while Redis is down. After restart, the test waits out peer
  retry delay, checks refreshed advertisements and new directory lookups,
  and requires peer hits and an uncached reopen with both transactions.
- `peer_outage.py` suspends an already connected peer for 20 fresh
  reads. At most three may take 450 ms or longer on the test host. Each
  must retrieve correct bytes, and the peer must serve the next new block
  after recovery. Use a host where backing reads are faster than this limit.
- With `--live`, `restore.py` captures a packed checkpoint while two
  branches have active writer leases. It verifies that subsequent
  acknowledged commits are excluded, that a worker scoped to the lost
  repository is rejected and that both recovered branches can commit
  and reopen with caches disabled. The Linux `--wal` variant verifies
  the published WAL bytes before letting SQLite recover the database.
- `restore.py` without `--live` requires an idle writer, saves a packed
  checkpoint with two database histories, makes later edits and retires
  the original catalog. It requires a new repository identity, rejects a
  stale worker and verifies the recovery point and new writes on both
  branches, with the previous disk caches and then with caches disabled.
- `journal.py` interrupts a local journal owner with unpublished data.
  An unrelated journal must be refused and the original journal must replay.
  This is separate from SQLite's own rollback journal.

Exercise the default eager publication path by omitting `--buffered` or
select deferred metadata with `--deferred`. Use `--packed` for packed
backing, `--uncached` on `run.py` for a worker without the cache, and
`--block-bytes` to test another fixed block policy in a fresh repository.

For a disk-full drill, provision a **new, empty, private** 8 MiB Linux
tmpfs mount owned by the test account. Set `scratch` to its mountpoint.
The harness checks its type, owner, size and emptiness before writing.
Run once per empty mount and unmount it after collecting the result.
Never supply a shared mount. Keep the work directory outside the tmpfs.

```bash
python3 -B "$tests/capacity.py" "${common[@]}" --scratch-tmpfs "$scratch" \
  --journal WAL --buffered
```

Repeat for DELETE. An acknowledged commit under exhausted storage fails the
gate. The next owner checks the catalog, blocks and user database, commits a
new transaction and verifies it again.

## Other engines

Install PostgreSQL with matching `pg_amcheck`, `pg_checksums` and amcheck,
Oracle MySQL 8.4 with matching client tools and `innochecksum`, and Node.js
22 with the pinned PGlite package. Set `PG_BIN` and `MYSQL_BIN` to the
respective binary directories. These tests create their own isolated
clusters and sockets. Do not use existing data directories.

```bash
pnpm --dir tests/pglite install --frozen-lockfile
for engine in pglite postgres mysql; do
  extra=()
  case "$engine" in
    postgres) extra=(--bin-dir "$PG_BIN") ;;
    mysql) extra=(--bin-dir "$MYSQL_BIN") ;;
  esac
  python3 -B "$tests/run.py" "${mount_args[@]}" --engine "$engine" \
    --bench --buffered --timeout 3600 "${extra[@]}"
done
```

Each engine has its own transaction rollback, crash, recovery, fork and
verification workload. PostgreSQL checks heap, indexes and offline page
checksums. MySQL checks InnoDB data and offline tablespace checksums.
[PGlite](../pglite/BRANCH-HOSTING.md) checks WAL syncs in a specific
NodeFS adapter as well as heap and indexes. Keep that adapter with the
tested PGlite release.

## Cross-kernel handoff

On macOS, use `--transport nfs` with `run.py --engine sqlite --journal DELETE`
for the private hard-mount profile. For the cross-kernel gate, supply a
matching Linux build and a locally available Debian-compatible Docker
Desktop image with Python, sqlite3, FUSE 3 and user management tools.
Docker must support `host.docker.internal`, a loopback UDP mapping and
`/dev/fuse` with SYS_ADMIN in a temporary container.

```bash
python3 -B "$tests/cross_host.py" "${common[@]}" \
  --linux-binary "$LINUX_BIN" --linux-image "$LINUX_IMAGE"
python3 -B "$tests/cross_host.py" "${common[@]}" --crash \
  --linux-binary "$LINUX_BIN" --linux-image "$LINUX_IMAGE"
python3 -B "$tests/cross_host.py" "${common[@]}" --crash \
  --linux-binary "$LINUX_BIN" --linux-image "$LINUX_IMAGE" \
  --lease-seconds 12 --max-handoff-seconds 30
python3 -B "$tests/coordinator_cross_kernel.py" "${common[@]}" \
  --linux-binary "$LINUX_BIN" --linux-image "$LINUX_IMAGE" \
  --lease-seconds 12 --max-recovery-seconds 30
```

The guest gets a separate cache, TLS identity and credentials. It must
read a known payload and commit to the database before returning ownership
to the Mac. The second run kills the Linux gateway and client at COMMIT,
before the SQLite handle closes. It requires rejection on the Mac while
the guest lease is live and recovery after expiry. This exercises two
kernels on one physical machine. Qualify
independent machines and actual storage failure domains separately.

The short-lease gateway variant measures a conservative upper bound from
before guest setup through the first acknowledged commit after takeover.
The coordinator variant kills the Mac coordinator, copies its fenced
packed backing and catalog to the Linux guest, and switches a stable UDP
route. It times through a new SQLite commit via the Linux coordinator
and checks a cold reopen without caches. The copy models a volume move
after fencing. It does not measure CSI detach, reattachment or storage
failure across physical nodes.

Measured time from coordinator kill to the first acknowledged commit
on a fresh mount, using packed backing on one Apple host with a Linux
Docker Desktop guest.

| Coordinator placement | 30-second lease | 12-second lease |
| --- | --- | --- |
| macOS process replacement | 30.11 s, 30.21 s | 11.96 s, 12.21 s |
| macOS to Linux after fenced file transfer | 30.84 s | 11.98 s, 11.99 s |

Each measured run advanced the writer fence from 1 to 2 and recovered
both acknowledged rows on a cache-free mount. The macOS process runs
also checked that another coordinator was rejected and takeover was
denied while the previous lease was outstanding. The separate Linux FUSE
gateway crash drill reached the first acknowledged commit on the Mac
within 13.54 seconds, including guest setup.

## Automatic coordinator replacement

Run this gate separately from the release matrix. It supervises the
coordinator and gateway on fixed UDP endpoints, starts a second
coordinator on another port and requires the volume lock to reject it.
It kills the coordinator process, requires an automatic replacement and
checks that the gateway exits on terminal failure and starts with a
higher writer fence. Two mounts check acknowledged SQLite rows. The last
one reads through a separate gateway with the cache disabled.

```bash
python3 -B "$tests/coordinator_failover.py" "${mount_args[@]}"
python3 -B "$tests/coordinator_failover.py" "${mount_args[@]}" --packed
python3 -B "$tests/coordinator_failover.py" "${mount_args[@]}" --packed --lease-seconds 12 --max-recovery-seconds 30
python3 -B "$tests/coordinator_failover.py" "${mount_args[@]}" --packed \
  --pending-standby --lease-seconds 12 --max-recovery-seconds 30
```

The four local drills passed on Linux FUSE 7.0.14 and macOS NFS 27.0.0,
using both SQLite and packed backing. The replacement started listening
within 0.62 seconds, and the gateway became writable after 30.09 to
30.32 seconds from the coordinator kill. All four replacement gateways
advanced the writer fence from 1 to 2 after refusing takeover during
the outstanding lease. Every cold reopen found both commits.
The optional deadline measures from coordinator failure through an
acknowledged SQLite commit on a fresh mount. It fails the trial if that
time reaches the deadline, even when the gateway became ready earlier.

With `--pending-standby`, a separate supervisor attempts to start the
second coordinator before the primary fails. Both copies use the same
local repository and UDP endpoint. The test pauses the primary and
requires the standby to reject startup at the volume lock before trying
to bind. After the primary is killed, the supervisor retries and the
standby binds the same UDP endpoint. There is no catalog copy or restore.

Three local macOS NFS trials reached the first acknowledged SQLite
commit in 12.14–12.23 seconds. Three Linux FUSE trials reached it in
12.36–12.57 seconds. Both series used the 12-second lease and packed
backing. The standby rejected premature takeover in all six trials,
advanced the writer fence from 1 to 2 and recovered both rows on a
cache-free mount.

Use `--transport nfs` on macOS. This drill uses one physical host and
the same persistent directory after restart. See the
[CSI deployment guide](../../deploy/branch-coordinator/README.md) for
the node-loss and storage fencing check.

To measure the effect of prewarming, run the drill twice with the same binary,
transport, and lease, using `--packed --cache-trial cold` and
`--packed --cache-trial warm`. These trials start a separate takeover gateway
with its own disk cache. The warm trial seeds it from the pinned published
SQLite image before starting the failure clock. The JSON report includes
warmup duration, cache counters, and time to the first durable commit. Both
trials enforce fencing and verify that both commits survive a cache-free reopen.

## Compare performance

### Git and database qualification over NBD

Pass `--block-map` to `block_workspace.py` to qualify the demand-paged
Linux block map. The gate checks backing bytes on a cold mount, Git
integrity, file and directory sync, SQLite recovery in both journal modes,
and isolation after staging a segment without publishing its root.

On a disposable Linux system with a dedicated idle NBD device, run these
fixtures as root in private mount and network namespaces with loopback enabled.
Set `$device` to the idle device, such as `/dev/nbd0`.

```bash
python3 -B "$tests/block_workspace.py" --binary "$bin" --work-dir "$work" \
  --device "$device" --files 2048 --trials 12 --git-operations --max-git-ratio 1.05
python3 -B "$tests/block_databases.py" --binary "$bin" --work-dir "$work" \
  --device "$device" --database-user "$dbuser" --engine sqlite --journal WAL
```

Use a native ext4 work directory for a matched filesystem comparison. The Git
gate uses the same Git configuration and durability settings on both sides.
It enforces the threshold for each command and checks
the committed bytes after cold reopen. Run a larger tree with `--files 16384`.

The database gate starts the engine as an unprivileged user. Its UID must
be able to traverse the fixture and work directory paths. It tests process
crash recovery, rejects a competing writer, mutates a fork, checks peer cache reads during handoff, and
verifies both branches after a coordinator restart and cache-free reopens. Repeat
with `--journal DELETE --synchronous EXTRA` for SQLite, `--engine pglite
--pglite PATH` for the pinned PGlite fixture, and `--engine postgres` or
`--engine mysql` with the matching `--bin-dir`. PGlite uses the fixture's
NodeFS fsync integration.

### Git performance

Run Git against a real branch mount and a local control on the same host.
The runner creates a deterministic repository, alternates control and mount
order, verifies identical commits, and reports per-operation timings and
medians in milliseconds alongside mount-to-local ratios. After timing, it
verifies every mounted commit again through a fresh gateway with caching disabled.

```bash
python3 -B "$tests/git_performance.py" --binary "$bin" --work-dir "$work" \
  --transport nfs --files 256 --trials 3
```

Use `--transport fuse` for a Linux FUSE deployment. For a dense source tree,
try `--files 10000 --command-timeout 1800`. Use `--checkout-workers 4` to
measure parallel checkout with the same worker count on both sides. The
first status follows checkout and can use cached data.
The runner excludes mount startup and leaves cache state available between
trials. On macOS NFS, it counts untracked AppleDouble sidecars in timed
status output and reports them separately. Private native macOS NFSv3
mounts omit validated metadata sidecars from Git ref directory listings
and keep them available to the OS by name. Use `--ref-format reftable` to
measure that backend as a separate case.
Tracked changes, other unexpected untracked files and Git integrity errors
fail the run. Record host load and cache state when comparing runs.

For the native APFS worktree with explicit publication, run:

```bash
python3 -B "$tests/git_native_workspace.py" --binary "$bin" --work-dir "$work" \
  --files 2048 --trials 12
```

Repeat with `--files 16384`. The test alternates the order within each
command pair and checks the 5% median paired bound for each Git command.
It verifies all paired worktree contents, publishes the final worktree
with its publication time reported separately, and checks active-writer
fencing, stale publication, lost replies, and cold remote fork recovery.

Run `git_apfs_cache.py --binary "$bin" --work-dir "$work"` on macOS to
check that concurrent forks at the same published revision hydrate once,
then use isolated APFS clones. The fixture also checks publish and reopen,
cache misses for new revisions, and hard-link-preserving fallback.

Run `git_workspace_handoff.py --binary "$bin" --work-dir "$work"` on macOS
to qualify coordinator-backed native workspaces. It runs two separately
authenticated clients against a loopback coordinator and checks interrupted
upload across a coordinator restart, writer fencing, lost publish replies,
staging grants, stale checkout rejection, a round-trip cold fork, and
coordinator authorization for warm APFS cache hits. It also checks that a
small edit to a repository with packed history publishes mostly existing
ranges, a new revision downloads fewer
bytes from a populated cache, a damaged cache chunk is repaired, and an
interrupted reuse operation leaves the published head unchanged. The fixture
checks out and publishes through the legacy protocol path as well.

Use `--workspace` to benchmark the buffered Linux FUSE profile. The runner
also checks that ordinary closes skip sync requests and that explicit file and
directory syncs publish changes. It checks positional write batching, cross-
descriptor reads, append, truncate, hard links, rename, and cold reopen.
Use `--workspace --no-client-cache` for a control with metadata caching disabled and
`--workspace --client-writeback` to exercise kernel write batching.
Use `--native-worktree` for a separate comparison that
puts both worktrees on the local filesystem and one bare Git origin on
mount-rs. This measures clone and durable push separately from native worktree
commands and verifies pushed refs after a cache-free reopen. The report
includes both the median paired ratio and the ratio of the two medians.

To use the native worktree layout with an existing private branch mount on
Linux, initialize a bare origin on the mount and clone it to a local path.

```sh
git init --bare --initial-branch=main /path/to/mount/origin.git
git -C /path/to/mount/origin.git config receive.unpackLimit 1
git -C /path/to/mount/origin.git config core.fsync committed
git clone --no-local /path/to/mount/origin.git /path/to/local/checkout
```

### SQLite and read workloads

```bash
python3 -B "$tests/benchmark.py" "${mount_args[@]}" --journal DELETE \
  --repeat 3 --transactions 64 --blocks 256 --readers 1 4 > "$work/delete.jsonl"
python3 -B "$tests/benchmark.py" "${mount_args[@]}" --journal WAL --test sqlite \
  --repeat 3 --transactions 64 > "$work/wal.jsonl"
python3 -B "$tests/summarize.py" "$work/delete.jsonl" "$work/wal.jsonl"
python3 -B "$tests/benchmark.py" "${mount_args[@]}" --test read \
  --catalog-delay-ms 2 --repeat 3 --blocks 256 --readers 1 4 > "$work/delayed.jsonl"
python3 -B "$tests/summarize.py" "$work/delayed.jsonl"
```

Use an otherwise idle host. Alternate the trial order, keep block size,
journal mode, payload and concurrency fixed per comparison, and check the
final pass record. Report transaction rate and per-run commit latency
percentiles together. The CSV reports the median throughput and median of
each per-run percentile. SQLite timings measure COMMIT and its rate counts
whole transactions. The native control has no branch block size, reported
as zero. Read measurements separate a fresh mount with a
primed sibling from a remount on the same gateway. Counters establish
where the data came from. Local and peer caches are optional accelerators.
Recovery must also pass with empty caches.

A busy host can bias modes measured in a fixed order. To repeat the most
important SQLite comparisons, run the following separately.

```bash
python3 -B "$tests/balanced.py" "${common[@]}" > "$work/balanced.jsonl"
python3 -B "$tests/summarize.py" "$work/balanced.jsonl" > "$work/balanced.csv"
```

Each round runs native ext4 or the host filesystem, a direct catalog writer,
a deferred gateway and a buffered gateway in both WAL and DELETE mode.
Every configuration occupies each position once over eight rounds. Within
rounds, every configuration follows each other configuration once. The
summary rejects an incomplete or reordered run. Use the per-run data to
check variability even when the median improves.

The `--catalog-delay-ms` delay applies in each direction between the measured
gateway and the catalog. The client and peer stay nearby. To measure the
effect of moving the mount client farther from the gateway, use
`--client-delay-ms` instead. Each measured mount gets a fresh relay and
the verification mount connects directly. The relay queues
opaque datagrams by due time so one large block can have many packets in
flight. Expect at least 4 ms of additional round trip time with the example
above, plus scheduling and forwarding overhead. This simulates distance to
storage. It does not reproduce a specific WAN. Summarize each delay separately.

To measure the cost of each durability barrier, repeat the SQLite gate
with `--transactions 8 --rows-per-transaction 8`. This keeps the total
at 64 rows of 4 KiB each. Compare rows per second, report the new commit
latency and retain the check of every row after the uncached reopen. A
group is one atomic unit. Only use grouping when the application can wait
for that whole transaction to commit before acknowledging any of its rows.

### Test SQLite dirty-page spilling

Keep the same mount profile, block size, journal mode, SQLite cache size
and transaction count. Run the two spill settings in alternating order.
The test classifies COMMIT latency and verifies every row, including
after two cold reopens. With spill disabled, a dirty transaction can
use more memory than the configured page-cache target. Keep the largest
transaction bounded and measure peak process memory in the deployment.

```bash
for spill in on off off on on off; do
  spill_args=()
  if [[ "$spill" == off ]]; then spill_args=(--no-cache-spill); fi
  python3 -B "$tests/soak.py" "${common[@]}" --journal WAL --buffered \
    --transactions 128 --cache-pages 24 --profile-commits "${spill_args[@]}"
done > "$work/cache-spill.jsonl"
```

On the Linux 7.0.14 FUSE guest with SQLite 3.40.1, 16 KiB repository
blocks and an ARM64 debug build, the command above produced these
medians across three runs per setting. Each run completed 128 WAL FULL
commits, five rollbacks, eleven savepoint rollbacks and eight checkpoints.
The rate includes those operations. The COMMIT percentiles are calculated
per run before taking the median across repeats.

| SQLite cache spill | Transactions/s | COMMIT p50 / p95 / p99 (ms) | Gateway file writes | Logical upload bytes | Peak process RSS (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| On | 1.81 | 161 / 2,488 / 5,404 | 9,609 | 139,195,684 | 20.6 |
| Off | 3.85 | 129 / 1,306 / 1,881 | 6,381 | 87,636,244 | 20.6 |

All runs recovered the exact ledger twice and verified a new commit.
The per-run p99 ranged from 2.94 to 5.77 seconds with spill enabled and
1.46 to 3.29 seconds with it disabled. These numbers isolate the SQLite setting on one binary. They do not
measure the benefit of skipping identical fixed-block writes. The guest
and both services shared one physical machine.

### Test the block policy, page cache and lock waits

Run these variations on Linux with the same release binary and the
`common` and `mount_args` arrays above. Keep the tests serial. The orders
below vary which configuration runs first. The work directory must have
space for every trial and its immutable history.

```bash
for bytes in 4096 16384 65536 1048576 1048576 65536 16384 4096 16384 65536 1048576 4096; do
  python3 -B "$tests/benchmark.py" "${mount_args[@]}" --journal WAL --test sqlite \
    --repeat 1 --transactions 64 --modes buffered --block-bytes "$bytes"
done > "$work/block-policy.jsonl"

for pages in 24 512 512 24 24 512; do
  python3 -B "$tests/soak.py" "${common[@]}" --journal WAL --buffered \
    --transactions 256 --cache-pages "$pages"
done > "$work/page-cache.jsonl"

for journal in WAL DELETE; do
  for writers in 1 4 4 1 1 4; do
    python3 -B "$tests/concurrency.py" "${mount_args[@]}" --journal "$journal" \
      --writers "$writers" --transactions "$((64 / writers))" --buffered
  done
done > "$work/writers.jsonl"

for hop in near client catalog catalog near client client catalog near; do
  delay=()
  if [[ "$hop" != near ]]; then delay=("--$hop-delay-ms" 2); fi
  for journal in WAL DELETE; do
    python3 -B "$tests/benchmark.py" "${mount_args[@]}" --journal "$journal" --test sqlite \
      --repeat 1 --transactions 32 --modes buffered "${delay[@]}"
  done
done > "$work/placement.jsonl"

for series in block-policy page-cache writers placement; do
  python3 -B "$tests/series.py" "$series" "$work/$series.jsonl" > "$work/$series.csv"
done
```

The first series varies the size of an immutable repository block.
The second varies how many SQLite pages fit in the engine's page cache
while rolling back changes that touch many keys. A smaller SQLite cache
can spill dirty pages before an application rolls back a savepoint.
Both settings are independent of the gateway's RAM, disk and peer caches.
For contention, record the time spent acquiring the write lock, the time
spent in COMMIT and the complete transaction time. Look for a long wait
on one connection even when the aggregate transaction rate is high.
The placement comparison rotates the same 2 ms one-way delay between the
two links, with an undelayed control in each round.

The series reader expects the workloads above with three completed runs
per group. It rejects mixed kernels, SQLite versions, builds or storage
settings within the same series. The `comparison` and `close-and-sync`
reports allow different builds and group them by executable SHA-256.

For a version comparison, run the same workload and inputs six times
using executables in A, B, B, A, A, B order. Identify each by its SHA-256.
Use `--catalog-delay-ms 2` on both sides of a comparison and keep the same
local network path to the cache peer. Compare the same journal, sync mode,
transactions per run, payload, block size and concurrency. Use the
[measured results and archived checks](../../docs/benchmarks/branch-hosting-20261230/README.md)
as an example of a complete run.
