# Hosting PGlite on a writable branch

This workload runs a Node process whose PostgreSQL data directory resides on
the mount. The [socket tests](README.md) cover a different deployment where
PGlite provides metadata to mount-rs.

Use a disposable, private subdirectory on an already mounted writable branch.
Keep the mount available until the command exits. Each invocation starts
one PGlite worker at a time. Even verification needs write access because
PostgreSQL can replay WAL and update its control files at startup.

```sh
pnpm --dir tests/pglite install --frozen-lockfile
runner=tests/pglite/branch-hosting.mjs
node "$runner" --root "$SOURCE_MOUNT/pglite" --phase seed
node "$runner" --root "$SOURCE_MOUNT/pglite" --phase bench --transactions 32
```

Close the source writer and finish its durability barrier. Fork the published
revision, then mount the source and the fork as independent writable branches.
Keep the entire fixture directory, including its hidden ownership marker.

```sh
node "$runner" --root "$FORK_MOUNT/pglite" --phase verify
node "$runner" --root "$FORK_MOUNT/pglite" --phase mutate
node "$runner" --root "$FORK_MOUNT/pglite" --phase verify-mutated
node "$runner" --root "$SOURCE_MOUNT/pglite" --phase verify
```

Rerun the two final checks after closing and remounting, including on a
different client host after a handoff. Never open a live data directory
from a second engine or merge diverged PostgreSQL files. Reconcile changes
through SQL. The `.pglite-test-running` directory rejects overlapping
fixture runs. It cannot fence an unrelated application. After an interrupted
supervisor, confirm the old worker stopped before reusing its storage.

## What the workload verifies

- `seed` needs an absent or empty directory. It exercises rollback and a
  uniqueness violation, checkpoints inside an open transaction, then kills
  the worker with SIGKILL. A fresh worker checks that the uncommitted writes
  disappeared. It commits a new row and reports the acknowledgement. The
  supervisor immediately kills it again. A third worker reopens the files,
  checks every value and runs PostgreSQL amcheck on the heap, TOAST and
  both indexes before checkpointing and shutting down.
- `bench` starts from a seeded source. It times serial 4 KiB inserts with
  one commit per insert and checks for a host WAL sync at every commit.
  SIGKILL and a fresh worker test that all acknowledged bytes survive.
  The worker removes the benchmark table after verification. The JSON
  reports transactions per second and nearest-rank p50, p95 and p99 latency
  in milliseconds. Setup, crash recovery and verification are outside the
  timed interval. With 32 samples the p99 is the maximum. The supported
  count is 1 to 1,024.
- `mutate` updates, deletes and inserts in one transaction on the fork.
  `verify` and `verify-mutated` require the exact source or fork contents
  respectively. Opening an empty or unmarked directory fails.

Successful phases print one JSON object. Errors and timeouts exit nonzero.
The supervisor allows 20 minutes per worker by default. Set
`PGLITE_BRANCH_TIMEOUT_MS` to a positive integer up to 3,600,000 to adjust
it. The initial bootstrap syncs all extracted files and directories. Its
sync calls are separate from the PostgreSQL counters in the JSON.

## Durability boundary

The pinned PGlite 0.5.8 starts with `-F`, which disables PostgreSQL fsync.
Its NodeFS adapter inherits an empty `syncToFs`, and its WebAssembly
`fdatasync` implementation returns without issuing a host sync. The
[fixture](branch-hosting.mjs) removes `-F`, requests `wal_sync_method=fsync`
and forwards the module's NodeFS sync operations to Node's `fsyncSync`.
It verifies checksums, synchronous commit, full-page writes and fsync at
runtime. File and directory sync errors fail the run. The WAL count is a
subset of the file count.

These results apply to that adapter and the tested mount configuration.
Default PGlite settings have different durability behavior. A process kill
tests recovery while the operating system, mount client and storage server
are available. Qualify host loss and network partitions separately before
relying on a failover guarantee.
