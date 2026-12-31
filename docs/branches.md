# Writable branches, immutable views and storage recovery

A repository is a private directory on one Unix host. Each branch points at a
published revision. A fork inserts a head that references the same revision,
with an independent writer lease and inode allocation range. It does not
enumerate the namespace or transfer file bytes. Open a checkout for edits or
a pinned view for consistent reads. Different workers can edit different
branches at the same time.

Use a local filesystem with SQLite locking, advisory file locks, atomic rename
and working file and directory sync. Keep the entire repository, journal
directories and local object prefixes outside exported paths. Never operate on
a live copy of an individual DB file, replace files under a live repository, or
share its private SQLite payload file with another catalog.

For a Rust example, see the [branch crate quick start](../filesystems/mount-rs-branches/README.md).
It edits one worker branch and checks both revision IDs before publication.

## Try it without a mount

Run these commands from the workspace root, or use the installed CLI directly.

```sh
root="$(mktemp -d)"
branches() {
    ./scripts/cargo-shared run --quiet --locked -p mount-rs-cli --bin mount-rs -- \
        branch --repo "$root/catalog" --packed-dir "$root/packs" "$@"
}
branches init --fastcdc
printf 'first\nsecond\n' | branches put main /note
branches snapshot main initial
branches fork initial agent
printf 'one\nsecond\n' | branches put main /note
printf 'first\ntwo\n' | branches put agent /note --writeback journal --journal "$root/agent-journal"
branches diff main agent
branches merge main agent --dry-run --merge-text
branches merge main agent --merge-text
branches cat main /note
branches cat initial /note
branches sync --remote >"$root/receipt.json"
./scripts/cargo-shared run --quiet --locked -p mount-rs-cli --bin mount-rs -- \
    branch --repo "$root/recovered" --packed-dir "$root/packs" \
    recover-checkpoint "$root/receipt.json"
```

The merged file should contain `one` and `two`. The snapshot still contains
`first` and `second`. The last two commands recover the checkpoint into
a new catalog, sharing the same payload authority. See the
[CLI guide](../apps/mount-rs-cli/README.md#local-branch-repositories)
for native mounts, AWS S3 payloads and recovery. Run `branch list` with the same
repository and backing options to find head IDs.

## Storage and publication

The [repository](../filesystems/mount-rs-branches/src/lib.rs) stores the
revision graph, named heads, allocator and immutable metadata pages in
`revisions.sqlite3`. Every open verifies the recorded immutable-block
authority. Local repositories create their own `blocks.sqlite3`. These
private stores require macOS or GNU Linux and a supported local filesystem
for physical file identity checks. Private stores and packed stores use the
same SHA-256 block ID convention.
Equal writes with the same chunk boundaries can therefore share references
and merge without a content read. Ordinary SQLite drives still use opaque
block IDs. If you attach such a store with `init_with`, separately uploaded
copies may need a content merge even when the bytes match. In the
packed example, the catalog stays on the original host and only payloads and
their index go to the packed store during ordinary writes. **Preserve both
catalog and backing.** To recover on a new host, export a
[catalog checkpoint](branch-checkpoints.md) to a durable external store,
save its receipt separately and retain every referenced object. An S3
bucket alone cannot provide a multi-host branch coordinator.

- A writable checkout is a normal `ChunkedFs`. Opening a writer materializes its
  current namespace. Writes preserve unaffected block references. Fixed-size
  edits fetch only chunks with bytes to preserve. See [chunking](content-chunking.md)
  for FastCDC, streamed replacements and partial edits.
- [Immutable metadata pages](../filesystems/mount-rs-branches/src/pages.rs)
  persist a radix index, inode records, paged directory entries, name indexes
  and extent sequences. Unchanged pages keep their identities. The in-memory
  node map skips shared subtrees when finding changed inodes. Namespace
  topology changes still require full validation, and updating a file can
  still compare its in-memory extent vectors.
- A [read-only view](../filesystems/mount-rs-branches/src/view.rs) looks up
  metadata and intersecting extent pages on demand. Handles retain their own
  pins. Closing the last handle or dropping its view releases that reference.
- For one positional edit on an idle branch, use
  [`Repository::overwrite`](../filesystems/mount-rs-branches/src/overwrite.rs)
  or `branch overwrite BRANCH PATH OFFSET --expected-revision ID` with data
  on standard input. The path walk follows symlinks. Only the regular file's
  layout and affected index paths need hydration. The edit preserves hard
  links. A concurrent publisher can cause `EAGAIN`. See the
  [single-file workload](benchmarks/lazy-overwrite.md).
- Publication flushes new blocks before one SQLite transaction records pages,
  creates the revision and advances the head. The writer must hold the exact
  branch incarnation, expected revision, owner, fence and unexpired lease.
  Separate branches reserve disjoint ranges of 2^30 inode numbers. Integrating
  or restoring a tree allocates another range. Exhaustion is reported instead
  of wrapping or silently assigning another branch's inode.
- `name#id` binds a name to one incarnation. `@123` selects a retained revision.
  Numbers are local to a repository. Snapshots retain exact revisions.
  Restore creates a new revision with the old target as parent and records
  the selected revision as origin. It does not rewind the branch.

The [standalone version coordinator](../filesystems/mount-rs-versioned/src/lib.rs)
retains its copying fork. Use `Repository::import_version` to copy one
retained legacy version or `fork_copy` to copy from another repository. The
copy verifies ranges, rewrites references and flushes the destination before
publishing an independent root. Diff, merge and restore require shared lineage.
Inside one repository use `fork` or `fork_shared` to retain ancestry.

## What a 4 KiB edit copies

The filesystem addresses files by inode and byte offset. A file layout maps
byte ranges to immutable blocks. A gap reads as zero. A pack groups blocks
for storage, so changing one logical block does not require rewriting the
old pack. The branch API exposes a filesystem with paths and hard links.

Suppose a file has four full 64 KiB fixed chunks. Two workers fork the
same revision. Each overwrites 4 KiB inside a different chunk. Here each
letter stands for an immutable block reference.

| Published file | 0–64 KiB | 64–128 KiB | 128–192 KiB | 192–256 KiB |
| --- | --- | --- | --- | --- |
| Snapshot | A | B | C | D |
| First worker | A | B1 | C | D |
| Second worker | A | B | C | D2 |
| Merge with `--merge-extents` | A | B1 | C | D2 |

Each writer preserves the untouched bytes in one partially covered block
and stores its replacement.
The metadata tree reuses unchanged pages. The merge can select the four
references without reading file contents. The snapshot still reads B and D.
If both workers patch different bytes inside B, each fixed layout replaces
the whole B reference. The planner sees an overlap and reports a conflict.

[FastCDC positional writes](content-chunking.md) can instead preserve the
untouched prefix and suffix as slices of B. That saves the original block
read at the cost of more extents. The
[sparse recovery test](../filesystems/mount-rs-branches/tests/checkpoint.rs)
checks both layouts on a 1 TiB logical file with only a few populated ranges.
It verifies zero payload transfers during review and merge, then reads the
changed ranges and holes from a recovered catalog.

## Inspect and restore one path

```sh
branches history main --path /notes.txt --limit 10
branches diff @12 main --path /notes.txt
branches restore main @12 --path /notes.txt --expected-revision 19
```

Path history follows first parents and only reports changes to the named
entry, including creation and deletion. Diff compares stored metadata and
layout identities without reading payload blocks. A compaction can change
the layout identity while preserving the bytes. Exact paths do not follow
symbolic links.

A path restore publishes a new revision from an idle writable branch and
reuses the historical file's existing blocks. It preserves the ownership
and permissions of a current file, or recreates a deleted file beneath an
existing directory. If the current file has other hardlinks, it detaches
the restored name and leaves the other links' contents intact. For a
reviewed restore, select the target by `name#id`, choose an explicit
`@REVISION` source and pass the expected target revision.

## Landing changes

All operations take the target first and leave the source unchanged. Stop
the target writer before landing. The source is read at a published revision.
For reviewed work, bind both branches to `name#id`. Run the merge with
`--report` and inspect the base, target, source and conflicts. Submit with
the same mode and policy and `--reviewed TARGET_REV SOURCE_REV` to reject
movement while waiting in the queue. The Rust entry points are `review`
and `land_reviewed`. After planning starts, later source edits stay on
the source. A moved target always prevents publication.

| Operation | Result |
| --- | --- |
| Merge | A revision with target and source as parents |
| Squash | One first-parent revision recording the source as origin |
| Rebase / land | Replay source changes in order as first-parent revisions on the target |
| Fast-forward | Move to the source only if the target is its ancestor |

The [landing planner](../filesystems/mount-rs-branches/src/landing.rs)
serializes submissions by target across connections. It resolves the merge
base from the revision graph and compares namespace metadata. A changed
source need not be copied into the target. Merge and squash review can skip
shared metadata pages when the branches changed disjoint existing files.
For those merges and squashes, publication reuses the source inode and
extent pages and copies only the affected target index paths. Structural
changes, overlapping edits, path-specific policies and replays still use the
complete namespace planner. Content resolution can read and store
individual files. The final publication rechecks the target and commits the
whole replay in one transaction. Concurrent unrelated publishers can cause
`EAGAIN`. Inspect the current target before resubmission.

A true merge requires a unique best common ancestor. Ambiguous criss-cross
histories and replays without a first-parent path to the base fail explicitly.
Repeated squash and replay operations consult source receipts along the target
history. A preview uses an isolated scratch store with a 64 MiB budget to model
intermediate replay data. It neither moves the head nor uploads payloads.

See [merge policies](../crates/mount-rs-merge/README.md) for hard links,
renames, deletes, text and JSON limits and the custom content handler.
Use `review_with_handler` and `land_reviewed_with_handler` for application
rules. The handler runs during both steps and must be deterministic and free
of side effects. Extent merging is opt-in. Applications must establish that non-overlapping edits
are meaningful for the data format. For a database, quiesce writers and
checkpoint the application before taking an application-consistent snapshot.

## Acknowledgement and recovery

| Checkout mode | Before acknowledging an edit | Unexpected process exit |
| --- | --- | --- |
| Direct | Payload barrier and catalog publication | Reopen the published head |
| Memory writeback | Accept in volatile memory | Unpublished changes can be lost |
| Journal writeback | Persist pending changes in the local journal | Recover the same branch with the same journal |
| Remote write-through | Wait for the backing store and local catalog | Recover with both catalog and backing |

`syncfs`, a file sync and successful checkout shutdown drain through the
provider barriers. A writer must sync before handing off unpublished edits.
Snapshot and fork read the published head, even if a writer is still mounted.
Flushing the backing provider from another process cannot drain the owner's
buffers. The local journal survives a process crash while the host keeps its
local storage. Its current format serializes the full candidate namespace per edit.
The explicit `sync --remote` checkpoint copies published metadata and verifies
all retained file contents. It requires a clean catalog and can be much more
expensive than syncing one checkout. A successful remote write-through edit
alone does not update an earlier checkpoint.

Use one private journal per branch. The repository reserves the canonical
journal path and database identity for that branch incarnation. If recovery
is needed, keep the catalog, backing and journal together. After the old lease
expires, reopen with the same journal and call `WritebackCheckout::shutdown`.
The [writeback provider](../providers/mount-rs-writeback/README.md) checks the
base and payloads before replaying. A mismatched base, missing journal or
replaced backing needs investigation. Never discard a reservation to bypass
an error. A clean shutdown both drains and releases the reservation.

## Retention, sharing and maintenance

Delete unused branch and snapshot names before collection. Close and drop
checkouts, views and open handles. GC takes an exclusive repository pin,
checks for active writers and reserved journals, then marks all remaining
heads and both parents recursively. History reachable from a live head stays
live. A merge retains the source lineage. An origin alone does not pin a
revision. GC commits the metadata sweep before removing unreachable blocks in
its private SQLite database. Interrupted cleanup may leave extra blocks.
The payload database carries its owner's repository ID. Generic SQLite
openers reject it and collection checks that ID and the physical authority.

A caller-provided store can serve other repositories. GC therefore reports
live blocks and collects metadata only for that configuration. Use
`exclusive_maintenance` for repository-scoped work. Reclaiming external
objects requires retention and exclusion across every catalog using that
prefix. To keep concurrent workers from repeatedly uploading competing packs,
the CLI coordinates pack publication on the same host. Local packed stores
do this automatically. For an S3 store in Rust, call
`with_publication_directory` with the same private directory for every
writer. The version check still applies to every catalog update.
[Pack compaction](../providers/mount-rs-packed-blocks/README.md)
can repack indexed members without dropping logical IDs. Keep the handle
from `PackedBlockStore::start_compactor` while periodic compaction is wanted.
Inspect its status for failures and await shutdown before teardown.

The [repository cache](../crates/mount-rs-block-cache/BLOB.md) shares
immutable content across authorized branches of the same repository,
partition, cluster and verified backing. It cannot grant file access.
A fresh `--cache-dir` stores small records in SQLite and larger records in
segments. Existing file directories reopen in place. Check `resident.hybrid`
with `cache-status` or require a format with `--cache-layout hybrid|files`.
Choose a fresh directory when changing formats.

## Serving agent workspaces

For the CLI deployment see [branch hosting](branch-hosting.md). It connects
remote workers to the repository owner and adds an exclusive database mount
profile with a fenced handoff. Use [branch HTTPS](branch-https.md) to provision
sandbox access and edit a published branch without a mount. Keep a single writer for each live database.

The [service adapter](../crates/mount-rs-service/src/branches.rs) checks
live catalog grants against the repository identity and head incarnation.
The embedding server calls its Rust API for branch operations. Existing
QUIC clients use the ordinary drive protocol for files.

1. Construct `BranchService` with the repository, partition, catalog and
   authenticator. Install its `control_definition()` for the operator and
   `definition(&head)` for each source the operator can read.
2. Pass a bearer token separately to `execute` with a `Fork` command.
   The source and control arguments are catalog drive IDs. The new name
   starts at the latest published source revision.
3. Use the returned head to define a new drive and explicitly grant the
   worker access. A reused name gets a new ID. An old grant stays bound
   to its old ID.
4. At service startup, use `register_view` to pin a read-only revision,
   `register_checkout` for a writer or `register_writeback` for a queued
   writer. Check `checkout_flushed` on `Sync` to verify that this service
   owned and drained the writer.
5. Stop serving and shut down the target writer before landing. Submit
   `Review`, inspect the result and use `LandReviewed` with both reported
   revision IDs and the same merge options. A change while waiting requires
   a new review.

See the [service tests](../crates/mount-rs-service/tests/branches.rs) for
a catalog setup, grant changes during a live QUIC session, and journal
status visibility.

## Read packed S3 data directly

An operator with access to the repository and AWS credentials can issue a
short-lived, read-only plan for a bounded interval of a file on a pinned
revision. Use the same packed S3 bucket and prefix as the repository.

```sh
mount-rs branch --repo /srv/repository \
  --packed-s3 s3://example/repository --region us-east-1 \
  direct-read @42 /dataset 0 65536 30
```

The response includes the resolved revision, file offset, length after EOF
clipping and any signed reads. Request each URL with HTTPS GET and its exact
`Range` header. Check for HTTP 206 and the expected range and length before
using the bytes at the supplied file offset. Missing ranges are sparse holes.
An interval is limited to 8 MiB and 128 extents. Split more fragmented reads
into smaller intervals. Treat the URLs as bearer credentials and keep them out
of logs. They expire after the requested 1 to 300 seconds or sooner if the
signing credentials expire.

Maintenance may replace and retire an old immutable pack before its grant
expires. If a pack has been retired or a grant has expired, request a fresh
plan for the same revision or use the normal branch read path. Retain the
revision with a named snapshot if later plan refresh must be possible.
The direct path trusts S3 and HTTPS for the returned slice. The normal branch
read path verifies the full block digest before returning any slice.

## Verification

See the [measured results and raw counters](benchmarks/branches-20261230/README.md)
for shared forks, one-file edits, merges, cache sharing and object packing.

The [signed RustFS test](../tests/rustfs/README.md#packed-branch-recovery)
exercises an abrupt process exit before upload, journal replay, compaction
and checkpoint recovery through a loopback S3 endpoint.

Run the [branch scaling workload](benchmarks/branch-scaling.md) for counted
payload traffic and queueing. The following focused suites require no cloud
credentials or native mounts.

```sh
./scripts/cargo-shared test --locked -p mount-rs-branches -p mount-rs-merge -p mount-rs-versioned
./scripts/cargo-shared test --locked -p mount-rs-writeback -p mount-rs-packed-blocks
./scripts/cargo-shared test --locked -p mount-rs-cli -p mount-rs-service --test branches
```
