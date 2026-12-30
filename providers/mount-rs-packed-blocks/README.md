# Packed immutable block storage

Use `PackedBlockStore` when many small, immutable blocks share a backing store.
It accepts the same `b` plus lowercase SHA-256 IDs as the existing object-store
provider. Each pack holds one or more complete blocks. No existing block-store
layout is implicitly imported.

## Configure the store

```rust
use std::sync::Arc;
use mount_rs_core::{Result, storage::BlockStore};
use mount_rs_packed_blocks::{PackOptions, PackedBlockStore};
use object_store::memory::InMemory;

async fn example() -> Result<()> {
    let remote = Arc::new(InMemory::new());
    let blocks = PackedBlockStore::new(remote, "project", false, PackOptions::default())?;
    let identity = blocks.prepare_concurrent_backing().await?;
    let a = blocks.put(b"one").await?;
    let b = blocks.put(b"two").await?;
    blocks.flush().await?;
    blocks.verify_concurrent_backing(identity).await?;
    assert_eq!(blocks.get(&a).await?, b"one");
    assert_eq!(blocks.get(&b).await?, b"two");
    Ok(())
}
```

Use a dedicated prefix on a backend with strong read-after-write visibility,
atomic conditional create and conditional version updates. The caller declares
whether the backend is durable. In-memory storage is volatile.
On Unix, `PackedBlockStore::open_local(directory, options)` uses a private
directory with synced files and directories, advisory locking, and atomic
catalog replacement. Local storage requires a trusted filesystem supporting
those operations and hard links. Use this constructor for local disks.

When several processes publish to the same store, `open_local` coordinates
their flushes with `pack-publisher.lock` in the storage directory. For a
remote store, call `with_publication_directory` on each fresh store before
cloning it. Give all writers on the same host the same private directory.
The S3 branch CLI uses the repository directory. Keep the lock file in
place while clients are active. The directory must support advisory locks.

A publisher takes its turn before reading the current root and uploading
a pack. Staged writes and reads can proceed independently. This avoids
uploading many competing packs for a single catalog generation. A waiter
returns `EAGAIN` after 30 seconds of contention and retains its staged data.
Cancellation or process exit releases the advisory lock. All writers still
check the catalog version at commit. A compactor or a writer on another host
can win that race, so the loser backs off and retries with fresh object keys.

The default target is 4 MiB with up to 4,096 blocks per pack. The target can
change at each open. One block may exceed the target and gets a dedicated
pack. The current hard limit on an individual block or a pack payload is
64 MiB. A read with a partial block range still verifies that entire block.
Grouped reads combine neighboring members in a pack and may bridge gaps up
to `coalesce_gap_bytes` (4 KiB by default).

## Publication and recovery

- A successful ordinary put is visible to clones of that store. The bytes
  may still be in RAM. Use `flush` before publishing any metadata referring
  to them. Dropping the last clone loses unflushed data. Use the writeback
  journal above this provider for local crash recovery.
- A grouped `try_put_batch` seals its final pack before returning IDs.
  Uploading one block at a time with a flush per block also works but cannot
  amortize the catalog cost across writes.
- A pack is uploaded under a fresh key before its entries become visible.
  Publication replaces one version-checked root under
  `_mount-rs-packs-v1/catalog`. The root includes the stable backing ID, a
  monotonic generation, an inline tail and references to immutable index
  pages. The current page size is 1,024 entries and the root limit is 8 MiB.
  Internal page checksums and block digests reject corrupted records.
- Branch authority checks need only the catalog root. On a cold data open
  the block directory is loaded into memory, so directory memory scales with
  the indexed block count. Clients revalidate the root on remote reads and
  reuse unchanged pages. Recovery directly checks the relevant page and data.
- Publication retries use new object names. A canceled or failed flush keeps
  staged bytes available for retry. If a successful response was lost, the
  next flush verifies matching data before reusing it. Repeated contention
  returns `EAGAIN`.

## Cleanup

`compact()` preserves all indexed logical blocks. It combines small packs,
rewrites live members of sparse packs and deletes obsolete objects. It lists
candidates before comparing and swapping the root, even if it only found
abandoned uploads. This fences a competing publisher whose as-yet-unindexed
pack appeared in the listing. A reader can refresh a retired location and
retry. A crash during cleanup can leave unused objects for the next sweep.

Only the repository coordinator may call `delete` or `reconcile`.
Obtain exclusive publication authority and include every branch, retained
revision, pin and pending publication in the live set. Never reconcile one
branch in isolation. Reconciliation also requires a positive grace period,
measured from pack modification time. A caller receiving `EAGAIN` must
refresh the authoritative roots. Logical deletion retires index entries.
Compaction reclaims the corresponding physical space.

## Periodic compaction

A long-running application can opt into physical cleanup on a Tokio runtime
with timers enabled. Keep the returned handle for the lifetime of the job.

```rust
use mount_rs_core::Result;
use mount_rs_packed_blocks::PackedBlockStore;
use std::time::Duration;

async fn maintain(blocks: &PackedBlockStore) -> Result<()> {
    let mut worker = blocks.start_compactor(Duration::from_secs(300))?;
    let pass = worker.changed().await?;
    if pass.last_report.is_none() {
        eprintln!("Compaction failed {:?}", pass.last_error);
    }
    worker.shutdown().await?;
    Ok(())
}
```

There is at most one worker per store and its clones. Each pass waits a
full interval after the prior pass completes. The worker skips objects
younger than the interval, never flushes staged writes, and never drops a
logical block. It reads the published catalog independently of foreground
writers. A competing catalog update can produce `EAGAIN`. Failures are
reported and retried at the next interval.

`status()` returns cumulative attempts and failures. The latest failed pass
clears `last_report`. The most recent error remains available in
`last_error` even after recovery. `changed().await` waits for an updated
snapshot and may coalesce successive reports. `shutdown().await` joins a
running pass. `cancel().await` aborts a stalled task and joins it. Dropping
the handle requests cancellation. An operation already submitted to the
backend may still complete, so the next pass also checks for abandoned
objects. The worker releases its store reference between passes.

## Measure

The [paired runs](../../docs/benchmarks/branches-20261230/README.md#object-packing)
show both the request savings and the catalog overhead for each backing.

Run these commands from the repository root.

```sh
./scripts/cargo-shared test --locked -p mount-rs-packed-blocks
./scripts/cargo-shared run --locked --release -p mount-rs-packed-blocks --example pack_workload
./scripts/cargo-shared run --locked --release -p mount-rs-packed-blocks --example pack_workload -- --local
./scripts/cargo-shared run --locked --release -p mount-rs-packed-blocks --example pack_workload -- --delay-ms 1
```

The probe writes 2,048 unique 4 KiB blocks, flushing each 128-block group,
then cold-reads the same groups through fresh provider instances. Four pairs
alternate which implementation runs first. It checks all block IDs and
returned bytes. Output reports object request counts, transferred bytes,
logical throughput and elapsed time per group at p50 and p99. The packed
counts include catalog checks and index pages. The benchmark uses one
application caller and the in-memory object store. Both providers receive
identical 128-block read batches. The raw provider can overlap up to eight
individual GETs at a time. The packed provider coalesces adjacent members
into a ranged GET. Each run has 16 batches per phase, so its nearest-rank
p99 is the slowest batch.

The default run includes no injected latency. The optional `--delay-ms N`
applies a **synthetic** Tokio timer before each GET on both providers,
including failed, conditional, index and ranged requests. PUTs retain
in-memory latency. The `synthetic_get_delay_ms` column records the requested delay.
Timer resolution and scheduling can add time beyond the requested delay.
Use this probe to isolate sensitivity to request latency. Measure real
network and storage latency separately before sizing production packs.

The `--local` variant uses separate temporary directories on the same
filesystem. Both providers enable `fsync` for payload files and declare
durable storage. Packed publication additionally syncs the catalog.
Readers start with cold provider caches. Operating system page caches
can stay warm. Object counters exclude filesystem operations such as
taking a lock, rereading a catalog under the lock and syncing directories.
