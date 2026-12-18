# Local journals for private drives

Use `storage.local_journal` for a drive served by **one process on one
Unix host**. A single server can serve many drives and many clients can
write to the same drive. Each drive has its own directory, journal, block
file and writer lease. Requests to separate drives can make progress
independently. The server shares a bounded set of storage workers across
those drives.

This is an opt-in storage format. Existing configurations keep their
SQLite settings. Enabling `sqlite_wal` only affects SQLite. Pointing a
drive at an absent journal directory creates an **empty** drive unless
you [require a matching volume ID](#check-drive-identities-at-startup).
To keep an existing SQLite drive's data, [import a stopped copy](#import-a-stopped-sqlite-drive).

## Requirements and limits

* Use a trusted local filesystem with file locks, atomic rename and
  working file and directory fsync. Keep each volume, its parent and its
  backups private. Never move a directory or modify its files while open.
  Keep tokens and cache roots outside the volume. Exclude other writers,
  backup restores and external file rotation during service.
* Keep a journal outside every HTTP `host` root, including roots for
  other clients. A host drive serves native files under its root.
  The server checks the configured directories before opening drives
  and after creation. It rejects overlapping journal, host, local
  block and disk cache roots, and database or token paths inside a
  journal. Keep token files outside every exported host root too.
  A server with local journals checks this at startup and rejects
  replacement tokens resolving under a host root or inside a journal.
  These checks include resolved symbolic links. They do
  not monitor later mount changes or arbitrary links inside an
  exported directory. Keep the underlying directories private.
* The service user must own the volume directory and both files. The
  server creates them with modes 0700 and 0600 under an existing parent.
  It rejects symlinks at the volume or file name, hard-linked files,
  group or other permissions, and pre-existing empty or partial volumes.
  Keep each parent path and drive mapping stable.
* One mount holds the block file lock across checkpoints until both
  stores and outstanding jobs release the volume. A second mount cannot
  share it. Omit `ownership_mode`, `concurrent_writes`, `inode_updates`
  and `checkout_path`. The CLI's explicit `"exclusive"` mode selects
  deferred writes and is incompatible with this provider. Shared
  multi-server ownership, cluster failover and versioned snapshots need
  other providers.
* The server waits for POSIX fsync on each durable change. On macOS this
  is the same barrier as SQLite FULL with fullfsync disabled. It does
  not issue F_FULLFSYNC. The recovery tests cover process termination.
  They do not establish survival of power loss, failed media or a
  filesystem that ignores syncs.
* Each block is at most 16 MiB. The metadata log has a 128 MiB encoded
  limit per drive with 64 KiB reserved for lease changes. Keep room for
  a second copy during a checkpoint. The namespace is held in memory.
  A drive with millions of entries or heavily fragmented files can
  exhaust the metadata budget even with room left for data.
* **A delete never shrinks the block file.** The default journal appends
  every new block. Failed and cancelled writes can leave unreachable blocks
  too. For recurring writes [enable page reuse](#reuse-pages-after-deletes).
  Monitor free space and the sizes of both files. To release disk space to
  other applications, plan [offline compaction](#compact-a-stopped-journal).
  Each block limit bounds one drive's file. It reserves no disk space
  or CPU time for another drive.

## Configure the server

The following generates a new `journal-fleet.json` for 1,000 clients.
For a smaller fleet change `count`. This only writes configuration. The
service needs an existing data parent and one [private token file per
client](serve-http-runbook.md#provisioning). Keep the same ID, token and
directory together when changing the fleet.

```sh
python3 -I - <<'PY'
import json
from pathlib import Path

count = 1000
drives = []
for i in range(count):
    name = f"drive-{i:04}"
    storage = {
        "local_journal": {
            "directory": f"/var/lib/mount-rs/{name}",
            "reuse_after_bytes": 262144,
            "paired_checkpoints": True,
        },
        "chunk_size_bytes": 65536,
        "owner": name,
        "block_cache": {"max_bytes": 1048576, "max_entries": 16},
    }
    drives.append({
        "id": name,
        "token": {"file": f"/etc/mount-rs/tokens/{name}"},
        "driver": {"kind": "splitstore", "storage": storage},
    })
http = {
    "host": "127.0.0.1", "port": 8080,
    "max_connections": 1024, "read_chunk_bytes": 131072,
    "request_timeout_ms": 30000, "drain_timeout_ms": 30000,
    "require_distinct_tokens": True, "require_distinct_sqlite_files": True,
    "drives": drives,
}
with Path("journal-fleet.json").open("x") as output:
    json.dump({"version": 1, "http": http}, output, indent=2)
PY
mount-rs validate-config --config journal-fleet.json
```

Validation checks the configuration and rejects duplicate directory
names and duplicate expected volume IDs. It does not open storage.
Startup also opens and locks each volume. The SQLite path guard applies
only to any SQLite drives on the server. The journal's file and lock
checks always apply. Check the configured parent mount before starting
the server, especially after restoring storage. An absent mount with an
empty parent can otherwise appear to be new storage.

When the data parent, token files and descriptor budget are ready,
start the server with `mount-rs serve-http --config journal-fleet.json`.
The [HTTP runbook](serve-http-runbook.md#one-thousand-clients-with-separate-drives)
covers proxy pools, staggered connection setup, token rotation and
shutdown. Keep the proxy's upstream connections within the server limit.
A client using more than one connection needs more than one slot. The
benchmark uses one connection per client during timing. To serve 1,000
such clients plus 32 independent writers you need at least 1,032 slots.
The tests with 32 extra writers set `max_connections` to 1,056. Allow extra
slots for probes and overlapping reconnects in your own deployment.

* Budget three open descriptors per volume, one per active socket, and
  headroom for checkpoints, token reloads, listeners, logs and temporary
  files. Check the actual process limits. The macOS tests used a soft
  descriptor limit of 16,384.
* The 1 MiB cache limit is per drive. Across 1,000 drives that permits
  up to 1,000 MiB of cached payload, plus metadata, indexes, buffers and
  other overhead. Remove `block_cache` to disable the optional RAM cache.
  Server reads from the pack verify the SHA-256 digest in the block ID.
  Cache hits reuse already loaded data. Set `verify_backing_blocks` in
  `storage` to verify referenced extents against the backing store at open.
* Test memory use over the expected uptime. In [two six-minute runs](benchmarks/mixed-drives-20261214/README.md#resource-use-over-multiple-renewals)
  with 1,000 drives, sampled server memory peaked near 1.2 GiB with
  either the example cache or no block cache. At ten seconds the
  uncached process had used only 316 MiB. Larger files, more live
  paths, long transfers and more active clients can raise the cost.
* The tested ten-core macOS configuration used
  `TOKIO_WORKER_THREADS=10`. Tune this on the deployment host.
  Each process starts with four read workers and four block writers.
  Metadata uses four workers on macOS and five on other systems.
  On Linux a sustained queue of at least 16 jobs lets the block
  and metadata pools grow independently, up to 16 block writers
  and 28 metadata workers. The first worker in each pool can add
  one worker after each completed job. Existing workers continue
  if a thread cannot start. The pools keep these workers until the
  last journal using the pools closes.
  Budget up to one more worker in each of the two write pools under
  load. All writers share the same limit of 128 MiB of block payload
  pages, with at most 32 MiB per drive. HTTP request buffers and
  caller-owned data are additional.
* A drive can have many writers waiting on one sync. When a storage
  queue has at least 16 pending jobs, a worker can take a
  [group of writes](benchmarks/mixed-drives-20261214/README.md#scheduling-grouped-writes-under-load)
  or its follow-up work separately. A group of four or more blocks
  makes up to 32 subsequent block or metadata jobs on that drive
  eligible. Each extra worker has room for one waiting job. If it
  is unavailable the regular workers handle the job. A lone write
  can start immediately. Both paths keep the same sync requirements.
* To cap a pack add `"block_max_bytes": 1073741824` inside
  `local_journal` for a 1 GiB ceiling. The minimum is 8,192 bytes.
  Account for the 4 KiB header and round each stored block up to 4 KiB.
  A multi-block PUT can consume some space before another block hits the
  limit. Tightening the cap leaves existing bytes in place.

Rust callers can construct the pair with
`SplitOptions::local_journal(directory, owner, 65536, None)` and use
`Filesystem::split`. Use `Filesystem::split_with_runtime` to supply
`SplitRuntimeOptions` including a cache and the serving lease duration.
Call shutdown before dropping the filesystem. The base SDK split options
use a 30-second writer lease. The HTTP owner-serving policy defaults to
240 seconds. Set `lease_ttl_ms` explicitly if required.

### Smaller cache for 1,000 drives

The configuration above uses a 1 MiB cache with at most 16 entries
and requests page reuse after 256 KiB per drive. To run the
[second configuration](benchmarks/mixed-drives-20261214/README.md#rechecking-the-smaller-cache-against-the-original),
set `reuse_after_bytes` to `65536`, `block_cache.max_bytes` to
`786432` and `block_cache.max_entries` to `12`. Keep the same
64 KiB chunk size, 128 KiB HTTP reads and paired checkpoints.

This lowers the combined limit for cached payloads from 1,000
to 750 MiB. For the eight-path test, earlier reuse also reduced
the total size of the block files from 418 to 238 MiB. The server
needs additional memory for the namespace, buffers and other work.
Check actual memory use and file growth with your workload.

## Paired checkpoints for small drives

The example opts into `storage.local_journal.paired_checkpoints`.
Omitting the field or setting it to `false` keeps ordinary logging.
This option addresses metadata writes on busy drives with a small
namespace. [Block page reuse](#reuse-pages-after-deletes) is a
separate control. In the Rust SDK, use
`SplitOptions::local_journal(dir, owner, 65536, None).with_paired_checkpoints()?`.

With the option enabled, the server can keep the active
`metadata.log` at **56 KiB per drive** (54.7 MiB for 1,000
drives). It uses two 28 KiB regions. Each holds a 16 KiB
checkpoint and up to three 4 KiB changes. The next checkpoint
goes in the other region. Lease updates count as changes.
Every write still waits for fsync. The file length stays fixed
as long as the records fit.

These sizes include headers, checksums and padding. File data
stays in `blocks.pack`. Many files, long names, large directory
edits and many extents can push a record over its limit. When a
record no longer fits, the server switches that drive to ordinary
logging for the rest of the mount. It installs a synced checkpoint
before replacing an active pair. Allow enough space for normal
logging and an additional checkpoint. A later mount can try the
smaller format again.

The active format starts with `MRPAIR01`. On a clean lease release
the server writes a conventional `MRMETA01` checkpoint. After an
interruption, use a version that understands paired checkpoints
for recovery, even if the option is now off. **Before downgrading**,
stop writers, let the updated server release the lease cleanly
and verify the cold copy. An older reader cannot recover an
active pair.

When the OS reports a write error partway through a record, the
server still holds the previous committed state in memory. Before
releasing the volume, it tries to install that state as a synced
ordinary checkpoint. The request fails and the drive needs a restart
even if the repair succeeds. Recovery needs enough space for the
checkpoint. A process that dies during a write cannot perform this
repair. A failed fsync leaves the outcome uncertain.

Recovery checks the size and identity of the file, the checksum
of every record, the order of the records and their writer leases.
It rebuilds the latest checkpoint and its subsequent changes.
Damage to either region stops recovery. The previous checkpoint
can reference pages that have already been reused. Retain both
files and follow the [restore procedure](#back-up-and-restore-a-journal).

## Concurrent HTTP replacements

On a write-through journal without `block_max_bytes`, up to four
buffered, unconditional PUTs can prepare replacements for one path
together. Each successful reply carries the ETag for its own
publication. Another version can already be visible when the reply
arrives. Read the current tag and use `If-Match` to avoid replacing a
version you have not read.

Each in-flight replacement needs room for its blocks. At 128 KiB per
file, four complete replacements can occupy 512 KiB in addition to
the old version, pinned blocks and the journal header. Allow for page
rounding on smaller writes. The upload budget, block queue limits
and available disk space still apply.

Setting a pack limit, even a large one, keeps HTTP publication
serial on each path. This allows a pack with room for one replacement
to reclaim pages between writes. Conditional PUTs, staged uploads
and DELETEs always have exclusive access to the path while they
publish. Other names for the same inode can have separate gates.
See the [32-writer tests](benchmarks/mixed-drives-20261214/allocation-checks.md#letting-writers-prepare-replacements-of-the-same-file-together)
for the effects on reads, writes and space pressure.

## Reuse pages after deletes

At 35,000 operations/s with equal PUTs, GETs and DELETEs and a mean
PUT size of 19,251 bytes, an append-only pack would grow by about
**809 GB an hour** across the fleet. That estimate excludes setup,
retries, padding and metadata. The workload can leave just 154 MB
of live files. Size the disk for the churn as well as the live set.

The example enables `reuse_after_bytes` for each drive. A value of
262144 requests a scan after 256 KiB of page allocations on that drive.
The minimum is 4096. The driver also requests a scan after 1,024
allocations or a block capacity error. It combines pending requests.
Omit the setting for append-only allocation. Either mode can reopen
the same format after a clean stop.

The exclusive owner drains current operations on this drive. It
checks its lease and revision against the journal, then accounts for
the current namespace, open unlinked files, pinned downloads and
unfinished streams. Even a one-byte extent protects the entire
underlying block. Only pages outside those ranges can be reused.
The free list is held in memory and rebuilt from the recovered
namespace on open. Every successful write still passes the block
sync barrier before publication, even at an old file offset. Losing a
response during a write can leave either complete version visible.

Keep room for all live blocks, temporary files, outstanding writes and
at least one scan interval. Fragmentation can prevent a contiguous
allocation even when the sum of the holes is larger. A download still
reading the previous revision may keep two versions live even before
a writer starts the next replacement.

With reuse enabled, a buffered whole-file write that runs out of block
space during preparation can wait for one scan and prepare the blocks
once more. It releases its writer and lifecycle guards before waiting.
The queue holds up to 32 requests per drive and is allocated on the
first such failure. A full queue, an unsuccessful scan or persistent
pressure can still produce HTTP 507. This retry does not cover streamed
writes, block flush errors, publication or metadata flush errors.
See the [concurrent replacement tests](benchmarks/mixed-drives-20261214/allocation-checks.md#reclaiming-pages-during-overlapping-reads-and-writes).

Before a scan with a queued retry, the worker checks up to 32 pinned
downloads. If it sees an older version, it gives the reader a chance
to finish before pausing reads. It sets a single 1 ms timer for that
scan. A close can end the wait early. Scheduling and the scan itself
can add more time. The scan still protects all versions in use. A
slow reader can keep the drive full past the deadline. See the
[two-version pack tests](benchmarks/mixed-drives-20261214/allocation-checks.md#when-an-old-reader-holds-the-last-free-pages).

A host file-size limit or exhausted metadata budget also maps to 507.
Check readiness before retrying. A pack limit reached before I/O leaves
the owner healthy. An interrupted storage write can instead fail the
drive closed. Verify the file state and available space after recovery.

A scan briefly holds up requests to that drive. Large namespaces
cost extra scan time and RAM for live block IDs. Increase the threshold
to scan less frequently.

Rust callers can pass
`SplitOptions::local_journal(dir, owner, 65536, None).with_journal_reuse(262144)?`.
Page reuse requires a Tokio runtime and exclusive ownership with
synchronous publication. The built-in RAM and disk caches can use
the block identity and digest to distinguish reused pages. An external
block decorator might retain references the filesystem cannot see and
is incompatible with this option.

## Check drive identities at startup

A path alone cannot tell the server whether a restored directory belongs
to this client. Once each client has a known, trusted volume, set
`local_journal.expected_volume_id` to that volume's 32 hexadecimal digits.
Startup will reject a missing directory or a different volume **before
recovering that volume's log or acquiring a lease**. The check covers
that drive. A server using only local journals opens up to eight drives
at once. Other drives in the same batch can open and create files
even if one drive fails. The server waits for all opens in the batch
and shuts down successfully opened drives on failure. The listener
only starts after all drives have opened successfully.

For a new fleet, provision it in a trusted location, verify the client
assignments and stop the server cleanly. Keep an independent record of
the mapping. For one stopped drive, read the ID as follows.

```sh
. ./scripts/cargo-shared-env.sh
./scripts/cargo-shared build --release --locked -p mount-rs-core --example sqlite_compact_copy
"$CARGO_TARGET_DIR/release/examples/sqlite_compact_copy" --journal-id \
  /var/lib/mount-rs/drive-0000
```

To record the IDs in a new configuration beside the example above,
run this once with the drives stopped. It checks any existing IDs and
refuses to overwrite the output.

```sh
python3 -I - "$CARGO_TARGET_DIR/release/examples/sqlite_compact_copy" <<'PY'
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import json, os, subprocess, sys

tool = sys.argv[1]
config = json.loads(Path("journal-fleet.json").read_bytes())
drives = config["http"]["drives"]

def identify(drive):
    journal = drive["driver"]["storage"]["local_journal"]
    report = subprocess.check_output([tool, "--journal-id", journal["directory"]])
    actual = json.loads(report)["volume_id"]
    if journal.get("expected_volume_id", actual).lower() != actual:
        raise SystemExit(f"Unexpected volume for {drive['id']}")
    return actual

with ThreadPoolExecutor(max_workers=4) as workers:
    identities = list(workers.map(identify, drives))
if len(set(identities)) != len(drives):
    raise SystemExit("Two drives have the same volume ID")
for drive, identity in zip(drives, identities, strict=True):
    drive["driver"]["storage"]["local_journal"]["expected_volume_id"] = identity

os.umask(0o077)
with open("journal-enrolled.json", "x") as output:
    json.dump(config, output, indent=2)
PY
mount-rs validate-config --config journal-enrolled.json
```

Review each ID, path and client assignment before switching to the new
configuration. Keep the IDs in place on normal restarts. A failed match
is a reason to verify the storage mount or backup. Recreating the
configuration from the unexpected drive can assign its files to the
wrong client. An ID checks the volume pairing. It cannot distinguish
two backups of the same volume or detect a rollback to an old backup.
The writer lease and file lock do not coordinate separate copies either.

The SDK equivalent is `SplitOptions::existing_local_journal` with the
same ID as 16 bytes. The [cold copy](#verification-and-cutover) commands
below deliberately assign a fresh ID. Update the expected ID from the
verified copy report when switching to it.

## Publication and recovery

The [block store](../providers/mount-rs-journal/src/blocks.rs) writes
immutable blocks to `blocks.pack`. Concurrent puts on a drive can share
one sync. Other drives and reads use independent work queues. A reference
contains a random volume identity, offset, length and digest. A successful
put has passed its barrier before the filesystem can publish a reference.

The [metadata store](../providers/mount-rs-journal/src/metadata.rs) checks
the writer's identity, fence, expiry and expected namespace revision.
A worker holds the per-drive publication lock until the write has a
definite outcome, even if the caller disconnects. The ordinary
[log](../providers/mount-rs-journal/src/log.rs)
starts with a checkpoint and appends lease records or changes to the
affected inodes. Each frame carries the volume identity, position, length
and checksum. The server periodically replaces the log with a synced
checkpoint using an atomic rename followed by directory sync. An
interrupted checkpoint can leave a private scratch file. Recovery only
uses `metadata.log` and `blocks.pack`.

Once the ordinary log reaches 1 MiB or three times the last checkpoint size,
whichever is larger, the next update takes a checkpoint. A single
update can take the log past this threshold. The 128 MiB hard limit
still applies. A clean shutdown can checkpoint sooner to shorten
the next restart. Each publication still waits for its storage barrier.

FUSE flushes a durable file on close, even for a read-only handle. When
the journal has a trusted exclusive lease, the server can check that
lease during the metadata flush without appending a renewal. It flushes
blocks first, verifies the holder, fence and exact expiry under the
metadata lock, checks the volume files, syncs the log and checks expiry
again. This leaves the renewal deadline unchanged. A stale token or an
unfinished renewal goes through normal lease recovery. A failed metadata
barrier stops service on that volume.

For a live exclusive writer with writeback off, the journal can run
both syncs on one metadata worker. It checks that the block handle is
the exact open instance owned by this volume and checks the lease
before the first sync, between the syncs and after the last one. An
error in either barrier stops service on the volume. A different block
handle or a wrapper with extra flush work keeps the separate jobs. SDK
telemetry and I/O profiling retain separate events when enabled.
See the [handle measurements](benchmark-prism.md#keeping-both-syncs-on-one-worker).

The owner heartbeat checks the configured directory and both open files
even on an idle drive. It detects removal, replacement, extra hard links
and loss of required privacy. It checks file lengths and identities.
It does not reread every data block. Under the default HTTP policy the
heartbeat runs every 30 seconds. A failed renewal makes `/readyz` report
503. Other healthy drives can continue to answer. Restore the original
storage and restart the server after resolving a failure. Keep external
modifications blocked even between checks.

After an unclean stop, wait out the previous lease before reopening.
A competing process holding the file lock must release it too. Reopening
checks both headers, replays the log, validates the namespace and checks
that all referenced block ranges fit. Only the ordinary log can
truncate a short final append after a complete valid prefix.
A complete bad frame or missing
checkpoint prevents startup. Never remove a file or edit lease records to
force a start. Keep the original pair together and restore a verified
cold backup if recovery fails. A client that lost its response should
read the affected path before retrying a write.

If a client disconnects after submitting a change, the server keeps
waiting for the result within the original deadline. A drive that
cannot resolve a metadata publication by that deadline fails closed.
Check `/readyz`, stop the failed owner and verify the recovered files
before retrying. The chunked filesystem stages a streamed upload
through a symbolic link and publishes the target at commit. See the
[HTTP upload guarantees](../transports/mount-rs-http/README.md#writing-with-put).

## Back up and restore a journal

Stop the owner cleanly. Back up the **entire directory at one point
in time** and save its drive ID and volume ID alongside the backup.
Keep the credentials separately. Page reuse can change earlier parts
of `blocks.pack` without changing the file size. An incremental backup
must include changed pages at all offsets. Copying only the tail or
pairing files from different backups can lose data.

Restore to a private, unpublished location. Check the expected volume ID
against the saved record and set `"verify_backing_blocks": true` in the
drive's `storage` object for the recovery open. This reads the referenced
blocks from storage and verifies their checksums before the service
starts accepting requests. It can take much longer than an ordinary
open. An ID match alone cannot detect a mix of two backups of the same
volume. Even full block checks cannot establish which consistent
backup is newest. Confirm the revision and expected contents before
returning the drive to service.

## Import a stopped SQLite drive

Use this for a clean single-owner SQLite split store with a dedicated
metadata database and a dedicated block database. The example checks
for version history, pins, concurrent authority, live owners, sidecars
and schema changes. A snapshot database or a versioned drive needs a
different migration. The reader validates SQLite structure and compares
all copied blocks with their source bytes. It cannot identify pre-existing
corruption of the correct length in an unchecksummed SQLite payload.

1. Stop every process using the drive. Take a consistent cold backup of
   both files. Follow the [SQLite copy requirements](serve-http-runbook.md#making-a-compact-copy-offline).
   Leave sidecars intact if the database needs recovery. The copy utility
   rejects WAL and shared memory files and nonempty rollback journals.
2. As the service user, build the example and supply the matching pair
   and a new directory under an existing, private parent.

   ```sh
   . ./scripts/cargo-shared-env.sh
   ./scripts/cargo-shared build --release --locked -p mount-rs-core --example sqlite_compact_copy
   "$CARGO_TARGET_DIR/release/examples/sqlite_compact_copy" --to-journal \
     /var/lib/mount-rs/drive-0000-meta.db \
     /var/lib/mount-rs/drive-0000-blocks.db \
     /var/lib/mount-rs/import-0000
   ```

3. Require exit code zero and the JSON report with the new `volume_id`,
   block count, payload bytes, metadata revision and fence. Do not use a partial
   export. Existing output directories are rejected. Keep the source
   stopped and follow [verification and cutover](#verification-and-cutover).

## Compact a stopped journal

Stop the service cleanly and back up the complete volume. Use the same
example binary. Supply the current directory and a new output directory
outside it. Allow room for both copies at once.

```sh
. ./scripts/cargo-shared-env.sh
"$CARGO_TARGET_DIR/release/examples/sqlite_compact_copy" --compact-journal \
  /var/lib/mount-rs/drive-0000 /var/lib/mount-rs/compact-0000
```

The [copy routine](../providers/mount-rs-journal/src/offline.rs) holds
the source volume lock and reads the source without modifying it. A
remaining writer lease or a torn tail requires a normal reopen and clean
shutdown first. Only blocks referenced by the current namespace are
copied. Each distinct block is copied whole, including bytes outside
partial extents. A new pack can therefore be larger than the sum of
file sizes. Require the same success checks as for an import.

## Verification and cutover

Both modes stage a new volume and reread the namespace and every live
block before exposing `NEW_DIRECTORY/drive`. The copy has a fresh volume
identity and new block IDs. It preserves the revision and last fence,
inode numbers, hard links, sparse extents and attributes. It does not
copy the HTTP configuration or credentials.

Point the same drive ID and token at the new **drive subdirectory**.
Set `expected_volume_id` to the `volume_id` in the verified output.
Replace the two SQLite provider objects with `local_journal` for an
import. Remove any drive-specific SQLite overrides. Keep the original
chunk size and review cache scopes and limits. Validate the new
configuration, restart with client traffic paused and verify expected
files and permissions. Retain the old backup until readback succeeds.
The example never switches a live server. Returning to the old directory
after new writes would discard those changes.
