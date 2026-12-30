# Bounded writeback for immutable block stores

Use a single queue per writable branch. The queue accepts bytes, returns their permanent content ID, and serves reads from the pending set until upload and the backing store's barrier finish. The branch checkout couples this queue to the metadata publication path.

## Choose an acknowledgement boundary

| Durability | A successful mutation has reached | What survives an abrupt exit |
| --- | --- | --- |
| `Memory` | The in-process queue and pending namespace | The latest published remote state |
| `LocalJournal(path)` | A FULL-synchronous local SQLite journal or the durable backing store, including a pending namespace when required | A same-host restart can replay the latest locally accepted state |
| `Remote` | The block store and the fenced metadata provider | The published state, subject to the providers' durability guarantees |

The options default to `Memory` **inside this opt-in adapter**. Opening a regular filesystem never enables the queue implicitly. The durable-writes capability means a successful sync can establish provider durability. A buffered write alone grants the acknowledgement in the table.

For all modes, use a file's sync, `ChunkedFs::syncfs()` or a clean checkout shutdown to wait for remote publication. A bare `BlockStore::flush()` drains payloads only. Wait for successful checkout shutdown before removing a sandbox or its local storage. A failed or cancelled barrier can leave an unknown commit outcome. Keep the journal and reopen the same branch for reconciliation.

## Open a branch

Use `Repository::checkout_with_writeback` in [mount-rs-branches](../../filesystems/mount-rs-branches). Its journal reservation prevents a second checkout or reclamation from skipping uncommitted changes after the writer lease expires. Keep the checkout alive while the transport holds its filesystem.

```rust,ignore
let queue = WritebackOptions {
    durability: Durability::LocalJournal(journal_directory),
    max_dirty_bytes: 64 * 1024 * 1024,
    upload_concurrency: 4,
    bytes_per_second: Some(32 * 1024 * 1024),
    ..WritebackOptions::default()
};
let fs = repository.checkout_with_writeback("review", chunked_options, queue).await?;
fs.write_file("/notes", b"review pending").await?;
let pending = fs.block_store().status();
fs.syncfs().await?;
fs.shutdown().await?;
```

A standalone `WritebackStore::open` caller must provide equivalent ownership, retention and recovery guarantees. Bind one private local directory to an immutable repository and branch identity, including a provider-verified block authority. The parent directory must exist. Keep the directory, its lock and its SQLite sidecars together on a trusted filesystem with working advisory locks and file and directory sync. Keep the journal outside any exported filesystem. A distributed service must route recovery to the host holding that directory. Host or disk loss can destroy unuploaded work.

Open this adapter outermost, above clean caches and optional packing. Backings must advertise `uses_sha256_block_ids()` and verify their `ConcurrentBackingId`. Every returned ID is checked against its expected digest. Random-ID providers need a content-addressed storage layer first. Journal replay additionally uses authoritative `get_for_migration` reads. Remote and journal modes require durable block storage. Journaling requires durable metadata. Use a Tokio runtime with time enabled for the queue's entire lifetime.

## Publication and recovery

1. A put checks the dirty budget before taking its own copy. Concurrent writes to the same pending ID share one upload. A local acknowledgement waits for the payload transaction.
2. The exclusive filesystem stages a validated namespace with its expected remote revision before acknowledging the edit. New edits on that base replace the previous candidate. This format serializes the complete logical namespace. Measure that cost separately from the repository's incremental metadata pages.
3. Workers upload bounded batches. After successful backing barriers, a transaction removes the corresponding payload receipts. A crash before this step may cause harmless repeated immutable puts.
4. The publication timer, sync or shutdown drains all prior puts and publishes the candidate with a fresh lease check and revision compare-and-swap. The local candidate is retired only after its metadata barrier.
5. On reopen, recovery verifies new references at the authority and renews the writer lease during long reads. It publishes only against the recorded base. If the exact candidate already exists remotely it clears the receipt without a second commit. A divergent head reports a conflict and preserves the journal.

## Limits and diagnostics

The default dirty payload budget is 64 MiB. Each queued block costs its length (at least one byte) plus 256 bytes of bookkeeping allowance. The bound excludes caller buffers, pinned read results, provider caches, SQLite space and the namespace manifest. Admission waits for capacity. One oversized block returns `EFBIG`. Recovery refuses to materialize a queue larger than the configured budget. Increase the budget to recover a journal created with a higher limit.

Four workers collect up to 256 blocks or 4 MiB per batch after a 2 ms coalescing window. A single larger block is uploaded alone. Configured bandwidth is shared across workers and counts retries. The default timeout is 60 seconds per provider attempt with three retries for transient errors. Exhaustion stops admissions and leaves dirty reads available. Resolve the provider failure before calling `retry()`. Reopen a filesystem that failed closed during publication.

The default namespace publication interval is one second. Set it to `None` to use explicit sync, shutdown or reconciliation. Intervals are scheduling targets. Provider delay, retries and the operation gate can extend them. Read `status()` for pending payload bytes, pending metadata, retained charges, active blocks, upload totals, recovered blocks, retry counts, backpressure waits and any terminal queue error.

Run `./scripts/cargo-shared test -p mount-rs-writeback --locked` from the workspace root. Tests include abrupt subprocess exit between two acknowledged overwrites and remote upload, metadata-only fencing, failed barriers, authoritative read verification and budget pressure.
