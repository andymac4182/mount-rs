# Hosting a database on a writable branch

Use one writable branch per database environment. The first deployment to
qualify is a private Linux FUSE mount with all the SQLite processes on that
one client. A second host can take ownership after a clean stop or a fenced
failure. Independent clones can run at the same time. Never expose two
writable mounts of one database, share the WAL between kernels or merge
divergent database files. Reconcile database changes through SQL or a
database-native backup.

## How a commit reaches storage

```text
database processes on one host
  kernel mount -> mount-remote client
                  | authenticated QUIC, private session
                  v
           serve-remote gateway, one branch checkout
              |  RAM / disk / authenticated peer blocks
              |  optional bounded upload queue
              | authenticated QUIC, leased worker
              v
           serve-remote coordinator
              |  local branch catalog, revisions, leases, writer fences
              +  immutable SQLite blocks or packed payloads
```

The client can also mount a writer on the coordinator directly. This removes
one network hop. In either arrangement the coordinator is a single authority.
Its local SQLite files, locks and any local journal must stay on the original
storage host. Do not share those directories over NFS or start an independent
authority from a copy while the first one can serve requests. Recovery of
a lost catalog requires an externally retained backup. Worker failover
cannot recreate a lost catalog.

The [branch repository](branches.md) is a versioned file and directory
namespace. Files map byte ranges to immutable chunks. A fork copies a head
reference. A random overwrite changes the affected chunks, extent references
and metadata pages. The gateway loads a namespace once and sends bounded
[deltas](../crates/mount-rs-remote-protocol/src/branch_delta.rs) for subsequent
publications. A delta carries the expected revision. The coordinator admits
only references from the opened head or this session's verified uploads,
keeps a retention pin and checks branch ID, owner, fencing generation,
expiry and revision when it advances the head. A stale owner cannot publish.

An interrupted reply can still mean a commit succeeded. Assign a unique
operation ID and save it alongside the effect in the same database
transaction. After an ambiguous result, stop the old client, wait for
exclusive ownership and query that ID on the recovered database. Return
the recorded result if present. Retry only a confirmed missing operation
using the same ID. Coordinate any effects outside the database separately.

The default lease is 30 seconds. In a gateway's `branch_workers` entry,
`lease_seconds` accepts 10 to 120 seconds. A shorter lease reduces the
wait after a failure and the timeout for a delayed renewal. Configure all
gateways before the outage. An existing lease retains its expiration.
The hosting profile renews in the background
with a two-second local trust window. Local wall time and elapsed time
bound cached decisions. A remote worker can wait up to half the lease
for a heartbeat reply. A slow response never restarts the trust window
from its arrival. A publication or successful sync still needs the
authority. Keep clocks synchronized and monitor large jumps, CPU starvation,
storage stalls and credential expiry. Takeover time includes the remaining
lease, service startup, mount and engine recovery. It has no fixed upper
bound during an outage.

| Writer configuration | What a returned ordinary write means | Recovery after a crash |
| --- | --- | --- |
| Default | Payload and fenced namespace publication complete on the server | Reopen the published head |
| `"deferred":true` | Durable payload, metadata may still be private to the writer | Recover from the last published head |
| `"writeback":{…}` | Bounded memory queue, possibly no upload yet | Unsynced edits can disappear |
| Local writer with `"journal":"/private/path"` | Local journal holds the pending state until publication | Reopen on the catalog host with the same journal and scope |

A successful file sync drains the covered payloads before publishing references.
The database profile also flushes namespace changes, including rename and
rollback journal deletion. A queue budget can apply backpressure. Sync and
a full budget interrupt the batching delay. Keep the database's normal sync,
WAL, checksums and crash recovery enabled. Keep application data, WAL,
journals and related tablespaces together under the same mount.

On Linux, a plain read-only open can avoid a redundant close-time flush
when both sides advertise an exclusive, clean read path without atime
updates. This requires FUSE 7.35 or later, durable writes, local locking
and kernel writeback cache disabled. A close still releases the handle.
Writable opens, file creation and explicit syncs keep their barriers.
This also applies to explicit syncs on read-only descriptors.
Linux can return from close before FUSE has finished releasing the handle.
During unmount, mount-rs gives an outstanding release or replacement pin
close a bounded chance to finish before tearing down the session. If the
gateway cannot acknowledge the final drain, inspect the owner and head
before handoff, even when every database file closed successfully.

A queued upload carries the expected backing identity. The coordinator
checks it before writing each batch. A sync can combine the block flush,
backing check and writer check in one request. The gateway accepts that
completion only on the same connection and for the same owner, generation
and expiration. A changed token needs a new check. A dirty namespace
still needs its own fenced publication. No completion is reused for a
later sync.

The cache holds immutable bytes and never supplies lease ownership, a
namespace or a durability receipt. Each gateway uses a separate disk cache.
Sharing requires the same cluster, partition, repository and verified backing
identity. A cache miss can use a peer and then the backing store. A bad digest
is unusable. Failed peer dials and stalled streams have a short retry delay.
Queue pressure may drop optional copies. Restrict every cache peer and its
storage to the same trust domain as the data it can serve.

### Private Linux workspace profile

For source trees that can batch publication, set `"workspace":true` on the
gateway's `branch_workers` entry and configure its bounded `writeback` queue.
On the client set `"workspace":true` and `"transport":"fuse"`. The server
and client must both select workspace mode. It retains one exclusive mount
session and the coordinator's writer fence.

Workspace mode stages ordinary mutations for periodic publication.
Explicit file and directory syncs still publish through the same
durability barriers, and a clean unmount drains the workspace. A crash can
lose ordinary changes since the last publication. Use the database profile
for engines that depend on a successful namespace operation as a commit point.

The workspace client caches nofollow attributes for up to ten seconds. Use
`"client_cache":false` in the mount configuration to disable this cache.
Set `"client_writeback":true` to let Linux combine small writes to the same
file into fewer requests. The client flushes dirty pages before a clean
unmount. For workloads that create many small files, benchmark that option
against the default write-through client.

For Git, keeping the working tree on the host and storing a packed bare
origin on mount-rs moves the per-file checkout and status work onto the
native filesystem. Clone and push still cross the mount. The
[Git runner](../tests/branch_hosting/README.md#git-performance) measures both layouts.

## Configure the two services

Use the same build on the coordinator, gateways and clients. Start with
[Remote Drives](remote-drives.md) for TLS, issuer policies, grants and the
`catalog-apply` command. Each service has its own access catalog, separate
from the repository's revision catalog. Keep private keys, token files,
caches, runtime directories and logs outside exported paths. Run as a
dedicated unprivileged account. Pin the expected server name and a trusted
CA. The example values below are placeholders.

1. On the coordinator, initialize a new repository once and record its
   identity. For SQLite, start with 16 KiB blocks and test 4 KiB with the
   expected database size and workload. The CLI default of 1 MiB produced
   much more upload traffic in the [small-write trials](benchmarks/branch-hosting-20261230/block-policy.csv).
   Smaller blocks create more extents, so check the namespace limit below.
   Reopening preserves the stored policy. This choice is independent of
   the database engine's own page size.

   ```sh
   umask 077
   mount-rs branch --repo /srv/db/repository init --block-bytes 16384
   mount-rs branch --repo /srv/db/repository status main
   ```

2. Substitute `repository_id`, `authority` and the numeric `head.id` from
   that output for `REPO`, `AUTHORITY` and `1`. Use the exact name and
   incarnation. For partition `hosting`, place these entries in the
   coordinator access catalog's `partitions.hosting.drives` object.

   ```json
   {
     "admin": {"driver":{"kind":"branch_control","repository":"REPO"}},
     "main": {"driver":{"kind":"branch","repository":"REPO","name":"main","id":1}},
     "worker-main": {"driver":{"kind":"branch_worker","repository":"REPO","name":"main","id":1}}
   }
   ```

   Grant the operator write on `admin` and the required source or target
   permissions on `main`. Grant the gateway identity write only on
   `worker-main`. Treat worker access as trusted storage access. Clients
   must never receive a worker credential. The gateway's access catalog has
   a Drive named `data` with the same `branch` driver as `main`. Grant the
   database workload write only on `data`. A separate read-only service
   should use a pinned view of a closed, published snapshot.

3. Add the following field to the coordinator's `serve-remote` configuration.

   ```json
   {
     "branch_repositories": [{
       "partition":"hosting", "repository":"REPO", "path":"/srv/db/repository",
       "backing":{"kind":"sqlite"}, "writers":{}, "views":[]
     }]
   }
   ```

   Use `{"kind":"packed","path":"/srv/db/packs"}` for an existing repository
   created with `--packed-dir`. For packed S3 the fields are `kind` set to
   `packed_s3`, `bucket`, `region` and `prefix`. Verify the actual store's
   behavior before deploying. For a direct local writer use
   `"writers":{"main":{"journal":"/srv/db/journal"}}` or
   `"writers":{"main":{"deferred":true}}` and omit the gateway for this
   branch. A view is selected by adding its Drive ID to `views`.

4. Add the following field to the gateway's `serve-remote` configuration.
   Point the source at the coordinator. The worker connection is dedicated
   to this branch and pins the repository, authority and incarnation.

   ```json
   {
     "branch_worker_report_seconds":5,
     "branch_workers": [{
       "partition":"hosting", "drive":"data", "authority":"AUTHORITY",
       "deferred":true,
       "source":{
         "endpoint":"192.0.2.10:4433", "server_name":"catalog.example.com",
         "ca_certificate":"ca.pem", "partition":"hosting", "drive":"worker-main",
         "credentials":{"file":"worker.jwt"}
       }
     }]
   }
   ```

   The optional field
   `"writeback":{"max_dirty_bytes":16777216,"upload_concurrency":2,"coalesce_ms":1,"publication_interval_ms":1000}`
   selects memory buffering on the worker. It implies deferred publication.
   Only a local writer accepts a journal path. Size the budget for the largest
   expected chunk plus accounting overhead and for concurrent workloads.

5. Apply both access catalogs before starting either service. Use a fresh
   revision check for updates. Start the coordinator first, then one gateway
   for the branch, then the client. In separate service processes run
   `mount-rs serve-remote --config server.json` with each service's own file.
   The client configuration below targets the gateway.

   ```json
   {
     "version":1, "database":true, "transport":"fuse",
     "driver":{
       "kind":"remote", "endpoint":"192.0.2.20:4433",
       "server_name":"east.example.com", "ca_certificate":"ca.pem",
       "partition":"hosting", "credentials":{"file":"client.jwt"},
       "mounts":[{"drive":"data","mountpoint":"/srv/private/db"}]
     }
   }
   ```

   Run `mount-rs mount-remote --config client.json`. Verify the kernel mount
   and expected database identity before starting the engine. Require a
   private writable client with `database:true`. The client and server check
   that the Drive actually provides an exclusive session. A second client,
   including another socket with the same credentials, cannot join it.
   A single connection may claim several different exclusive Drives and
   releases them together. The mount supervisor must prevent the engine
   from falling back to an empty local directory after a failed mount.

## Cache and credentials

Add a `cache` object at the top level of each participating gateway's server
configuration. For example, the east gateway can contact west as follows.

```json
{
  "cluster":"db-pool", "node_id":"east",
  "peer_listen":"192.0.2.20:4434", "discovery":"peer-query",
  "disk_path":"/srv/cache/east", "ram_bytes":33554432, "disk_bytes":134217728,
  "max_entries":32768, "max_blob_bytes":4194304,
  "ca_certificate":"peer-ca.pem", "certificate":"east-peer.pem",
  "private_key":"east-peer.key",
  "peers":[{
    "id":"west", "address":"192.0.2.30:4434", "server_name":"west.example.com",
    "certificate_sha256":"REPLACE_WITH_SHA256_OF_WEST_DER_LEAF", "partitions":["hosting"]
  }]
}
```

Mirror the configuration on west using its own identity, address, files and
cache directory. Generate each pin from the remote peer's DER certificate,
for example with `openssl x509 -in west-peer.pem -outform DER | openssl dgst -sha256`.
Use distinct TLS identities for serving clients and participating in the
cache. Both endpoints need UDP connectivity. Bind cache listeners only on the
intended interface. The directory and RAM budgets are per cache instance.
Size `peer_transfer_bytes` for bidirectional concurrent transfers as well.

### Warm a standby cache

On a host that can open the repository and its packed backing, prefetch
selected files from a published revision into a stopped standby's dedicated
cache directory. This opens a pinned read view and does not take the
database writer lease. Use the standby's configured cluster, partition,
and cache budgets. The catalog supplies the repository and backing IDs.

```sh
mount-rs branch --repo /srv/catalog --packed-dir /srv/packs \
  --cache-dir /srv/cache/standby --cache-cluster db-pool \
  --cache-partition hosting prefetch @42 /database.sqlite
```

The result reports the revision, backing reads, and disk residency. Use
`cache-status` with the same repository, backing, and cache directory
to inspect the offline cache, and `cache-trim` to evict its cached data
across all scopes. These commands require exclusive access to the cache
directory. Prewarming by this method requires access to the original
catalog and backing, so for a remote standby without that access use a
connected cache peer.

For sequential copies from a pinned branch view, `branch cat` on the same
packed cache can opt in with `--cache-read-ahead-bytes`. The configured
window starts speculative reads after two adjacent reads and cancels them
on a seek. The ordinary route stays demand-driven.

Configure a peer-only server with a private cache directory and a
`branch_cache_standbys` entry containing `partition`, `repository`,
`name`, `branch_id`, `authority`, and `source`. Use the same `source`
endpoint format as a branch worker. The endpoint must describe the bound
branch and backing successfully at startup. This process only registers the
immutable cache scope. It can receive blocks while the active gateway owns
the writer lease. Stop the peer-only server before the replacement gateway
opens its private cache directory. Both must use matching cache budgets and
scope. The [standby cache drill](../tests/branch_hosting/cache_standby.py)
checks that a gateway can transfer a selected path into this cache with no
kernel mount, and that a new process can read the cached blocks.

Set `prefer_placement: true` on the intended cache peer to prioritize it
for optional copies. Set `prefer_reads: true` on a nearby peer to try it
before discovery, within the existing request budget. Configured
preferences only apply to the peer's authorized partitions. The optional
`remote_copies` setting caps remote placements at zero, one, or two.
Placement stays best-effort and requires the destination to be serving
the same verified cache scope.

On a gateway, a branch worker can also set
`"cache_warmup":{"paths":["/database.sqlite","/database.sqlite-wal"],"bytes_per_path":1048576,"timeout_ms":1000}`.
After acquiring the writer lease, the gateway reads the requested file
prefixes before accepting mounts and emits a `branch_cache_warmup` event
with elapsed time, bytes, or an error code. Absent sidecar files are
skipped. Keep the deadline inside your failover budget.

Redis is optional. To use it for cache discovery, retain the configured
peer list, set `"discovery":"directory"` and add these fields inside the
gateway's cache configuration. Use a dedicated namespace per pool and a
protected password file. Remote Redis endpoints require TLS.

```json
{
  "peer_query_limit": 3,
  "redis": {
    "address": "192.0.2.40:6380", "namespace": "db-pool", "ttl_ms": 30000,
    "username": "cache", "password_file": "/run/secrets/cache-password",
    "tls": {"server_name": "cache.example.com", "ca_certificate": "redis-ca.pem"}
  }
}
```

The directory holds temporary advertisements of cached blocks. The
coordinator still grants the branch lease and confirms durable writes.
Lookups can bypass Redis when the fixed peer list already covers every
candidate. If the directory loses its entries, clients can still use the
configured peers or the backing store. Allow peer retries and renewed
advertisements before expecting the previous hit rate. During an outage,
monitor backing load and dropped maintenance work separately from failed
commits. Test directory restart with the
[isolated Redis gate](../tests/branch_hosting/directory.py).

Rotate token files by atomic replacement before expiry. Renewal must retain
the same workload identity. For disconnected deployments the service can
take a `pinned_jwks` map from exact issuer URLs to local public JWKS files.
Pinning replaces discovery for that service. Stage new verification keys
before rotating the issuer and plan a controlled service restart to reload
them. Keep the normal issuer policy, audience, algorithms and exact workload
claims in the access catalog. Treat any catalog revision change as a
maintenance event for mounted writers. Existing sessions cannot migrate to
new grants or incarnations. Never log raw credentials or distribute the
test signer.

To monitor a live gateway, set `branch_worker_report_seconds` to an
integer between 1 and 65535 on the service. Omit it to disable periodic
reports. Every interval each remote worker emits a JSON line on stderr
with event `branch_worker_report`, partition, Drive and process-local
counters. Collect stderr continuously and alert on missing samples.

- `activity.renewals` counts attempts. `activity.confirmed_renewals` counts
  successful replies for the same owner and fencing generation. Look for
  sustained gaps or no new confirmations across several heartbeats. A
  renewal can be in flight while other fields are sampled.
- `driver_error` indicates a known filesystem failure. Stop serving that
  instance, investigate the failed owner and recover before returning it
  to service. A null value does not prove ownership. The report never
  renews a lease, flushes data or supplies a readiness check.
- `writeback` shows the upload queue's bytes, blocks, pressure waits,
  retries and error code when configured. An empty queue can still have
  an unpublished namespace. Only a successful barrier establishes durability.
- `last_acknowledged_revision` records the latest coordinator reply this
  worker observed. `pending_namespace` describes local dirty metadata
  and is null when the worker cannot inspect its state. Queue totals
  distinguish pending bytes from completed uploads.
- `cache` shows the per-Drive counters when enabled. The
  `disk_integrity_failures` count covers the whole local cache and is
  repeated for every worker. Do not sum it across Drives.

A gateway logs aggregate `branch_worker` activity and `blob_cache` counters
on orderly shutdown. Inspect `drained`, `error` and `failed_at` together.
On a successful drain, `receipt` identifies the repository, branch incarnation,
published revision and released writer fence. The receipt is for that completed
writer session. A replacement can advance the head immediately after release.
If the worker is unhealthy, returning the lease cannot certify a clean
drain. Check failed grants, lost leases, barrier failures, cache errors, backing
requests, peer hits and dropped
maintenance work. Drops mean optional fill or placement work could not be
queued. They do not mean a durable commit was dropped. The separate
`blob_cache_disk` record counts discarded disk entries with mismatched size,
checksum or block identity once per local cache across all Drives. Inspect
the affected cache storage on any increase, including a mismatch found
while serving a peer. Ordinary evictions and missing files are excluded.
The `blob_cache_peer_close` event means the cache endpoint took over a second
to retire. A losing candidate can report a busy writer without waiting out
an entire QUIC idle timeout. The worker's durability and release barriers
still run independently. Monitor transaction latency at the application and
alert on I/O errors and journal growth.
Allow space for immutable history, temporary receipt indexes, database
migration, checkpoints, WAL, queued payloads and backups.

For local operator access, set `branch_worker_status_directory` to an
existing private directory dedicated to the gateway. Run
`mount-rs branch-worker-status --config gateway.json` to read an atomic
snapshot of the current workers, including upload counters and the last
acknowledged revision. With a status directory, the default report interval
is one second. The command rejects stale running samples and detects an
owner that exited without writing a final report. Stop the gateway cleanly
and rerun the command to read the final receipt. Archive that output before
another gateway starts with the same directory.

## Mount on the workspace worker host

For a private Linux workspace, set `local_mountpoint` on its
`branch_workers` entry in the `serve-remote` configuration. Keep
`workspace: true` and the worker's bounded `writeback` settings.
Create an empty mount directory owned by the service user. Relative paths
resolve from the configuration file.

Applications on that host use the FUSE mount directly. The worker still
uses the configured coordinator and distributed cache. File and directory
syncs publish through the same worker barriers. The gateway exposes no
file RPCs for this Drive while the local mount is configured.

Stop `serve-remote` with SIGINT and wait for a successful drain before
starting another worker on the branch. The service unmounts the workspace
before releasing the writer lease.

### Use a native macOS Git workspace

Use `scripts/mount-rs-native-workspace` with Python 3.12 or newer on a Mac
with access to the branch catalog and its storage. Initialize a dedicated
empty branch first and choose a workspace path on native APFS. Git runs in
the workspace's `tree/` directory, and local writes have APFS durability.

```sh
scripts/mount-rs-native-workspace --repo "$HOME/branch-repo" checkout main "$HOME/workspace"
git -C "$HOME/workspace/tree" status
scripts/mount-rs-native-workspace --repo "$HOME/branch-repo" publish "$HOME/workspace"
```

Supply `--packed-dir` for a packed repository. Stop writes and background Git maintenance during
publication. A successful publish advances the branch by one revision using
the checked-out branch ID and revision. A live branch worker or a newer head
prevents publication and keeps the local copy intact. Retry a failed publish
with the same directory to resume its staged checkpoint. Forks and handoffs
read the most recent published checkpoint.

The branch stores one workspace archive with regular files, directories,
executable permissions, and links within the tree. Use Git to merge code
inside it. The helper is for self-contained Git worktrees and does not capture active
database state or extended attributes.

#### Fork from an APFS cache

Pass `--cache-dir` to `checkout` to reuse published revisions. Use a
private cache directory on the same APFS volume as the workspace.

```sh
scripts/mount-rs-native-workspace --repo "$HOME/branch-repo" checkout feature "$HOME/feature" \
  --cache-dir "$HOME/Library/Caches/mount-rs-workspaces"
```

The first checkout materializes the checkpoint into the cache. Subsequent
checkouts of forks at that revision use APFS copy-on-write clones. Each
workspace gets independent files and Git metadata. The coordinator still
authorizes the requested Drive before a remote checkout looks in the cache.

Cross-volume checkouts, volumes without cloning, and checkpoints with
hard links or external Git metadata indirection use the ordinary archive
checkout path. The cache is disposable and stores published versions.
Remove the cache directory when no checkouts are running to reclaim space.

#### Publish through a coordinator

Configure the target and a separate staging branch as branch Drives. Fork
the staging branch from the target or its lineage and reserve it for
workspace archives. Give each publishing client its own staging Drive,
write grants on its target and staging Drives, and a read grant on the
coordinator's control Drive. Readers need a read grant on the target and
the control Drive.

Use a `branch-remote` connection config containing `"json_lines": true`
alongside `version` and the authenticated `source` endpoint. In remote
mode the checkout argument is the catalog Drive ID.

```sh
scripts/mount-rs-native-workspace --remote-config coordinator.json checkout project "$HOME/workspace"
scripts/mount-rs-native-workspace --remote-config coordinator.json --stage-drive mac-stage publish "$HOME/workspace"
```

The helper publishes checkpoints up to 512 MiB. A current coordinator
advertises incremental transfer. The helper adds an index of hashed archive
ranges, grouping small files and aligning large files separately so ranges can
be reused when earlier entries shift. On a later publish, it uploads the new
ranges and asks the coordinator to verify and append references to matching
ranges from the exact checked-out revision. The JSON result reports
`uploaded_bytes` and `reused_bytes` for the staged checkpoint. The first
publish, an unindexed source, or an older coordinator uses a full upload.
Git repacks and changes to loose-object timestamps can increase the upload
size because the corresponding archive ranges change.

Checkouts with `--cache-dir` also keep verified archive chunks across
revisions. A different revision fetches its index and any missing or damaged
chunks. A cold Mac downloads the checkpoint data. The same-revision APFS
clone remains the fastest path. The cache directory is disposable. It can
contain both extracted trees and cached archive chunks, so allow local
space for both. Publication still assembles a full
local tar archive and the branch still stores one checkpoint file.

The coordinator checks the target and staging branch incarnations and
installs the staged archive at the checked-out revision. A partial upload
affects only the staging branch. Retry with the same workspace and stage
after an interruption. Publication requires the target writer lease to be
idle. After a successful publish, use the ordinary coordinator fork to hand
the checkpoint to another client.

### Mount an ext4 block workspace

Set `local_block_device` alongside `local_mountpoint` to opt in to a Linux
NBD-backed ext4 workspace. Reserve an unused `/dev/nbdN` for this worker and
load the kernel NBD module. The service needs permission to attach the block
device and mount ext4. Use a dedicated branch and a trusted ext4 image with a
4 KiB block size. In journal mode, the worker keeps the reconstructed volume
in memory and limits the image to 256 MiB.

Prepare the branch before starting the worker. This example uses a 96 MiB
image with a 32 MiB ext4 journal.

```sh
truncate -s 96M workspace.ext4
mkfs.ext4 -F -b 4096 -g 4096 -O ^flex_bg -J size=32 -E lazy_itable_init=0,lazy_journal_init=0 workspace.ext4
mount-rs branch --repo /srv/branches put workspace /.mount-rs-volume-base < workspace.ext4
mount-rs branch --repo /srv/branches mkdir workspace /.mount-rs-volume-log
```

The worker mounts the volume before announcing readiness. Kernel flushes
publish ordered journal records through the existing branch lease and
writeback barriers. A fork or snapshot captures the last published state.
Open a writable fork as another block workspace to recover it. The catalog
stores a block image and its journal records, so file-level branch merge
cannot resolve changes inside the ext4 filesystem. Preserve the base and
journal files together when migrating the volume. Journal records accumulate
until a fresh base image is prepared in a separate branch.

New block workspaces use compact journal writes by default. Records up to
96 KiB can be stored inline, with a 4 MiB total limit per volume. Records
outside those limits use ordinary extent files. Reopening an extent-only
journal continues writing ordinary extents.

For a mixed-version rollout, set `MOUNT_RS_EXPERIMENT_INLINE_JOURNAL=0`
on the worker before the first write to a new workspace that an earlier
worker may also open. Earlier workers reject inline records. After every
worker can replay inline journals, the setting can be removed for new
workspaces. To enable compact writes on an existing extent-only workspace,
set `MOUNT_RS_EXPERIMENT_INLINE_JOURNAL=1`. Turning it off controls future
writes. Existing inline records still require a compatible reader.

Block workspace workers also use the larger initial send window by default
when the coordinator connection is on loopback.

#### Demand-paged copy-on-write block map

Set `"local_block_map": true` on a Linux branch worker with
`local_block_device` to initialize the map on a volume with an empty
`/.mount-rs-volume-log`. Workers automatically reopen an existing block
map, including writable forks. Existing sector-journal volumes keep
their original format. To switch one of those volumes, prepare a new
branch using a consistent ext4 image and an empty journal. Older workers
reject mapped volumes.

The base image stays immutable. The small root binds its identity and
points to map pages. On a cold mount the worker reads the root, then
fetches base windows or mapped sectors on demand. The worker warms a
bounded set of ext4 metadata ranges to reduce later Git reads. A flush
stages changed sectors and only the map pages that reference them.
Compressible sectors are stored independently so a read can fetch and
decode only the sectors it needs. The existing fenced sync barrier
publishes the new root. A staged segment stays
invisible until a published root references it. A fork shares the root,
base and segment references from its published revision.

On 64-bit Linux, mapped volumes can have a logical size of up to 10 TiB.
Volumes above 256 MiB use a sparse radix tree. Its root fits in 4 KiB,
with up to four additional map pages per cold lookup. Both the base data
window and the map-page cache have fixed limits. Under write pressure, the
worker publishes pending data before accepting more than 32 MiB of dirty
sectors. Regular kernel flushes still wait for the fenced publication.

To seed a large volume, prepare a quiescent sparse ext4 image on a Linux
filesystem that reports data and hole ranges. Use the branch repository's
fixed-size chunker. The importer copies allocated ranges and represents holes
as logical zeros. For example, run this in place of the stdin-based import:

```sh
mount-rs branch --repo /srv/branches put workspace /.mount-rs-volume-base --sparse-file workspace.ext4
```

The 10 TiB limit is the logical device size. The populated base and segments
still count toward the repository's namespace metadata and storage budgets.
For maps up to 256 MiB, the worker periodically removes fully superseded
segments from the live branch. Large maps retain their segments to avoid a
whole-index walk during flush. Retained revisions and forks preserve their
own references. Use Git or an application-aware tool to merge files inside ext4.

The [large block map fixture](../tests/branch_hosting/block_map_large.py)
checks 10 TiB sparse import, reads and writes at the end of the device,
cold fork reopen, and backing read budgets. It requires Linux root access
and a dedicated, idle NBD device.

The [block workspace fixture](../tests/branch_hosting/block_workspace.py)
checks cold forks and fsync on a disposable Linux host. Add `--block-map`
to test lazy startup, an abandoned segment, and fork isolation. It uses the
image layout above and measures Git operations separately from setup and explicit
sync. Run it with `--git-operations --max-git-ratio 1.05` to enforce the
5% median paired Git gate. Use `--files 2048` and `--files 16384` in
separate runs. The fixture alternates which filesystem runs first.

The fixture also reopens a fork taken with a live SQLite WAL in
`synchronous=FULL` mode and a SQLite DELETE journal in `synchronous=EXTRA`
mode. In DELETE mode, `EXTRA` syncs the directory after unlinking the
rollback journal, which makes the commit recoverable from the published
block state. [SQLite synchronous modes](https://www.sqlite.org/pragma.html#pragma_synchronous)

## Automatic coordinator replacement

The [single-coordinator Kubernetes deployment](../deploy/branch-coordinator/README.md)
reopens the same catalog on an exclusively attached, storage-fenced
volume after the coordinator pod fails. It retains the repository ID,
published revisions and writer fences. Enable `exclusive_coordinator`
on each repository and `exit_on_branch_worker_failure` on supervised
gateways. For loss of the catalog volume, keep off-host checkpoints.

## Fork and handoff

For a clean handoff, stop new work, checkpoint and close the engine, then
stop `mount-remote` with SIGINT. Wait for a successful exit. A database
client asks the gateway to close handles, sync and release every claim on
its connection. The gateway can then accept a replacement client. To move
the gateway too, stop `serve-remote` there with SIGINT and wait for a
successful drain. Only then start the replacement. A live gateway owns its
worker lease even while the client is unmounted.

To create a clone, stop the source database and publish all outstanding
edits first. Run the control client with the operator credential and the
coordinator endpoint. Its configuration contains `"version":1` and a
`source` like the gateway's, with `drive` set to `admin`.

```sh
printf '%s\n' '{"action":"status","drive":"main"}' |
  mount-rs branch-remote --config operator.json
printf '%s\n' '{"action":"fork","control":"admin","source":"main","name":"experiment"}' |
  mount-rs branch-remote --config operator.json
```

Provision separate Drive entries and grants with the clone's returned
incarnation ID. Apply and restart the affected services to bind the new
definitions. A fork observes the last published revision. A control
`sync` with `checkout_flushed:false` cannot drain another process's buffers.
For code and other mergeable files use the reviewed landing flow in
[the branch guide](branches.md#serving-agent-workspaces). Keep live databases
out of that flow.

### Recover a failed owner

1. Fence the old application and stop routing traffic to it. A kernel can
   retain old cached reads. A storage lease alone cannot stop an old process
   from answering a query or acting on stale state.
2. Preserve the repository, journal and logs. Check the same backing and
   incarnation with `branch --repo … status main` on the authority. Stop if
   a journal is reserved. Reattach its exact path on the original owner
   and allow replay before moving the writer. Never erase a reservation to
   force a handoff.
3. Retry only an explicit `EBUSY` acquisition after the prior lease expires.
   Simultaneous contenders can both observe an idle branch, but the
   transaction granting the lease admits one. Its fencing counter never
   wraps. `EOVERFLOW` at acquisition needs operator investigation.
   A drain timeout, storage error, unknown publication or a quarantined
   session requires inspection and a clean reopen. A previously stopped
   worker must use a new connection and lease. Do not replay client writes
   or assume that a failed response means rollback.
4. Check the mount, branch ID, application identity and last acknowledged
   transaction. Allow database-native recovery with the complete journal
   and WAL. Run integrity checks on the recovered state before routing
   traffic. Test a new transaction and confirm it on a cold reopen.
5. For loss of the catalog host, isolate every old authority before restoring
   [a consistent catalog checkpoint and matching backing](branch-checkpoints.md).
   Schedule off-host receipts with `branch sync --remote --live` to
   capture published packed state while applications stay mounted. Each
   receipt excludes later publications and unsynced writes. Run a restore
   drill and record the accepted recovery point before rollout.

## Limits and engine qualification

The worker protocol supports SHA-256 blocks up to 4 MiB and up to 256 blocks
per upload within that byte limit. A current worker and coordinator stream
namespace snapshots in bounded 1 MiB pages, with a 512 MiB encoded snapshot
ceiling. Older peers use the original segmented snapshot transfer with a
64 MiB ceiling. Upgrade backup gateways before growing a branch past 64 MiB
of encoded namespace metadata so they can reopen the branch after failover.
Individual namespace deltas remain limited to 64 MiB encoded
before base64. A worker still materializes the complete namespace before the
mount is ready. Metadata and extent counts can
reach that limit long before the payload fills a disk. Measure representative
file counts and update patterns. Do not assume a large sparse file and a
densely fragmented one have similar metadata cost.

- **SQLite** uses local kernel locking on one mount. Test both rollback
  journal and WAL on Linux. Keep every WAL participant on the same client
  and mount. [SQLite's WAL documentation](https://www.sqlite.org/wal.html)
  warns against network filesystems. Success on the specific FUSE test
  does not establish general WAL compatibility or support for WAL across
  machines. Prefer DELETE with [synchronous EXTRA](https://www.sqlite.org/pragma.html#pragma_synchronous)
  when qualifying the rollback journal. Check the returned journal mode.
  Use FULL for the WAL gate. Never copy a live database file alone.
  Size SQLite's own page cache for the active working set separately
  from the gateway cache. A tiny page cache can force dirty pages through
  the mount even when the application rolls back a savepoint.
  For bounded transactions that repeatedly roll back large savepoints,
  compare the default with `PRAGMA cache_spill=OFF` on each application
  connection. Keep FULL or EXTRA sync as appropriate for the journal mode.
  Disabling spill can hold more dirty pages in memory until commit.
  Measure peak memory and commit tails with the largest real transaction.
  See [the matched spill trials](../tests/branch_hosting/README.md#test-sqlite-dirty-page-spilling).
  Prefer a single write queue for a busy database. Use a bounded lock wait
  and measure time spent in `BEGIN IMMEDIATE` as well as COMMIT.
  A rollback-journal writer can also block a reader. On `SQLITE_BUSY`
  during a read, end the read transaction and restart the whole snapshot
  within the application's deadline. Avoid retrying only the last query
  when earlier results came from a different snapshot. Treat lost commit
  acknowledgments and storage failures through the recovery procedure above.
- **PGlite** requires the [tested NodeFS adapter](../tests/pglite/BRANCH-HOSTING.md).
  The pinned runtime's defaults do not provide the host WAL sync tested here.
  Qualify changes to the WASM runtime or adapter before upgrading.
- **PostgreSQL** and **MySQL** use a single engine instance per data directory.
  Keep PostgreSQL checksums, fsync, synchronous commit and full-page writes
  enabled. Keep InnoDB doublewrite, durable log flushing and binlog sync
  enabled. Verify with the engine's native tools. Run the server gates on
  Linux FUSE. PostgreSQL specifies [hard NFS mounts](https://www.postgresql.org/docs/15/creating-cluster.html#CREATING-CLUSTER-NFS)
  and MySQL describes [NFS storage risks](https://dev.mysql.com/doc/refman/8.4/en/disk-issues.html).
- **macOS** uses the private NFS profile with hard mounts and local locking.
  The rollback-journal gate and cross-kernel handoff are the relevant checks.
  On the test Mac SQLite declined WAL and PostgreSQL initialization
  encountered extra filesystem metadata files. Do not promote those paths.

The [mounted test instructions](../tests/branch_hosting/README.md) include
failure injection, native checks and performance comparisons. See the
[measured results and test boundaries](benchmarks/branch-hosting-20261230/README.md)
for the tested hosts and builds. A successful
process-kill test leaves the kernel and storage hardware powered. It cannot
certify a disk controller's flush guarantees, loss of power, an isolated
network partition or a second physical site. Test those conditions on
disposable copies with the destination hardware, software versions, network,
backup policy and workload before production rollout.
