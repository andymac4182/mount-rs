# Recovering branch catalogs from a packed store

Use a checkpoint to recover a [branch repository](branches.md) after losing
its catalog host. Keep two things outside the failed host's storage.

* A trusted copy of the exact JSON receipt, together with the location and
  access configuration of its block store.
* The entire external backing, including the packed index, authority identity,
  catalog chunks, manifest and file data for every retained checkpoint.

A checkpoint captures a single administrative recovery point. Ordinary
writes, remote write-through, filesystem sync and a plain `branch sync` can
publish data without saving a new off-host catalog. Take another checkpoint
to include later edits. A local packed directory and receipt on the same
device as the catalog share that device's failure risk.

## Try a recovery

This example uses a local packed directory to simulate surviving storage.
For an actual host-loss plan, use independently durable storage, such as the
[CLI's S3 packed backing](../apps/mount-rs-cli/README.md#local-branch-repositories),
and retain the trusted receipt elsewhere. Use the same bucket and prefix for
recovery. The default repository with a private SQLite block file cannot
export a remote checkpoint.

```sh
set -eu
root="$(mktemp -d)"
mount-rs branch --repo "$root/repo" --packed-dir "$root/packs" init
printf 'saved\n' | mount-rs branch --repo "$root/repo" --packed-dir "$root/packs" put main /note
mount-rs branch --repo "$root/repo" --packed-dir "$root/packs" snapshot main baseline
mount-rs branch --repo "$root/repo" --packed-dir "$root/packs" sync --remote > "$root/receipt.json"
mount-rs branch --repo "$root/new" --packed-dir "$root/packs" recover-checkpoint "$root/receipt.json"
mount-rs branch --repo "$root/new" --packed-dir "$root/packs" cat baseline /note
```

For a quiesced checkpoint, stop applications, shut down writable checkouts
and drain any reserved [writeback journals](branches.md#acknowledgement-and-recovery).
An unexpired writer lease or a reserved journal makes the command fail with
`EBUSY`. Readers may remain open. Save each receipt to a fresh file and only
adopt it after a successful command and durable off-host copy. Retain the
previous receipt until the new one has been verified.

Restore to a **nonexistent directory** under an existing trusted parent
on a local filesystem supporting hard links, advisory locks, SQLite and
durable sync. Existing directories, even empty ones, are refused. A race
between recoveries has at most one winner. A failure during final local
publication can leave the newly created directory behind. Inspect it and
choose a different new path before retrying.

## Capture while writers are mounted

Use `branch sync --remote --live` with packed backing to capture the
catalog's published state while writable mounts remain available. This
uses a separate read transaction against SQLite's WAL. Catalog publication
can continue after that snapshot is established. The export pins the
captured revisions during verification and upload. Long captures can
delay catalog WAL truncation, so monitor local free space and schedule
checkpoints at a cadence the store and catalog can sustain.

The recovery point includes database journals and WAL files when those
files are part of the published filesystem revision. The database can
require crash recovery after restore. Gateway memory, reserved local
writeback journals and unpublished file changes stay with the original
writer. A commit acknowledged after the catalog capture began can be
absent from the receipt. Keep acknowledged application transaction IDs
and confirm the actual recovery point during a drill.

Keep each new receipt outside the authority's failure domain before
retiring the previous one. After catalog loss, fence the old coordinator
and application, restore from the chosen receipt and open the database
with its complete directory. Check integrity before accepting writes.
The standby is a restore target with a new repository identity. Use the
new identity for gateways, access catalogs and caches.

Treat the recovered catalog as an independent repository. Branch and snapshot
IDs, revision history, merge parents, replay origins, lineage, inode numbers,
allocator high-water marks and metadata pages are preserved. The repository
gets a fresh identity and starts with no writer owners, leases or journal
reservations. Rebind repository-scoped caches and issue new grants. Retire
the old writer host before redirecting clients. This procedure provides
neither automatic failover nor cross-host coordination. Changes published
to either catalog after the checkpoint stay in that catalog.

## Qualify recovery on separate hosts

Use disposable data. Place the catalog, replacement host, trusted
receipt storage and backing in their intended failure domains. Enable
the same database and filesystem sync settings as production.

1. Capture a live receipt and retain it outside the source host. Record
   the application transaction IDs before capture and after receipt
   verification. Continue writing on the source.
2. Interrupt power to the source coordinator host during writes. Verify
   the old application and coordinator are fenced before recovery.
   Start the replacement with only the receipt and surviving backing.
3. Let the engine recover the complete database directory. Run its
   integrity checker and compare the recovered transaction IDs with
   the captured boundary. Record any acknowledgments after that boundary
   separately. Run a new transaction and confirm it from a cold mount.
4. Measure elapsed time from interruption to the first verified write.
   Repeat with the latest receipt unavailable and with one intact earlier
   receipt. Try an isolated gateway partition separately to exercise
   the writer lease without replacing the catalog.

The [mounted test guide](../tests/branch_hosting/README.md) reproduces the
restore and identity checks with isolated services on one host.

## Integrity, cost and retention

[Repository::checkpoint](../filesystems/mount-rs-branches/src/checkpoint.rs)
takes a retention pin and captures a consistent SQLite transaction. A typed
record stream contains catalog data only. It spools through a temporary file
and splits into 1 MiB immutable blocks. After flushing and reading back these
blocks, the exporter publishes the manifest and waits for another durable
barrier and readback. The receipt includes the source repository ID, backing
authority, manifest content ID, SHA-256 digest of the complete stream, format,
length and chunk count. An interrupted upload may leave unused objects.
The exporter never deletes them.

`Repository::recover_checkpoint` checks that the existing backing has the
expected authority, verifies the manifest and chunks, and reconstructs the
catalog in a private staging directory. Only fixed local SQL and bound data
values are used. Both export and recovery validate page hashes, namespaces,
ancestry, inode ranges, referenced block hashes and extent bounds. Reads
bypass ordinary payload caches. An integrity error stops recovery before the
new database is published. Keep the receipt protected against replacement
or rollback. Content hashes cannot establish who issued a substituted receipt.

Expect full scans of distinct revision roots and a read of every distinct
referenced file block, including historical data. File blocks stay in the
same store. The version 1 catalog stream is limited to 512 GiB. Reserve local
temporary space for that stream, plus a fresh SQLite database on recovery.
Memory use includes one materialized namespace, the distinct page and block
IDs, the manifest and the largest record or block.

**Preserve all indexed objects while any checkpoint is retained.** The
receipt lives outside the catalog, so a current catalog's live file IDs
do not account for its checkpoint manifests, chunks or historical payloads.
Avoid lifecycle expiry, direct deletion and external block reconciliation.
Repository GC leaves external blocks alone. Packed `branch compact` preserves
all indexed block IDs while reorganizing their physical storage.

Run the [packed recovery tests](../filesystems/mount-rs-branches/tests/checkpoint.rs)
from the workspace root on Unix.

```sh
./scripts/cargo-shared test --locked -p mount-rs-branches --test checkpoint
```
