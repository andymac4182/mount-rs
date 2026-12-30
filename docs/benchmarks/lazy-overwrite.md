# Fork and overwrite one file

The [paired measurements](branches-20261230/README.md#editing-one-file)
compare the direct edit and checkout paths on 1, 128 and 4,096 files.

Run the [workload](../../filesystems/mount-rs-branches/examples/lazy_overwrite.rs)
from the checkout root on a Unix host with local file locking. Use the first
command to check the fixture and the second for a longer run.

```sh
./scripts/cargo-shared run --release --locked -p mount-rs-branches --example lazy_overwrite -- 2 1
./scripts/cargo-shared run --release --locked -p mount-rs-branches --example lazy_overwrite -- 20 20
```

The first argument sets the number of trials per size for each lazy or
fork-only case (1–100, default 20). The second sets the number of full
checkout trials (0–20, at most the first argument, default up to 3). Set
it to zero to skip the checkout baseline. For equal sample counts use
`20 20`. The program exits on a failed check and removes its temporary
repository for each size.

## Workload

Each size uses one directory containing 1, 128 or 4,096 independent regular
files. All files share the same 64 KiB of nonzero content. This holds
payload size constant while increasing the number of inodes and directory
entries. Setup writes the files with metadata writeback enabled, calls
`syncfs`, snapshots the in-memory filesystem, then imports the snapshot as
`base` into a file-backed SQLite repository. The import must submit exactly
one 64 KiB block to the destination.

Each edit replaces 4 KiB at offset 32 KiB in the last file created. Every
trial forks a new branch from the unmodified base. The two fresh cases
alternate their execution order on paired trials. Both use a newly opened
catalog connection per trial. Opening the connection, seeding, counting
pages and verifying results are outside the timer. The payload provider
remains open and the operating system page cache can stay warm.

| CSV case | Timed work |
| --- | --- |
| `fresh_fork_overwrite` | Fork and call `Repository::overwrite` with the fork's revision as a precondition. Includes path resolution, payload flush and revision publication. |
| `fresh_fork_checkout` | Fork, acquire a writable checkout, open the file, write the same bytes, close, call `syncfs` and shut down the checkout. |
| `fork_only` | Fork on a reused catalog connection. |
| `overwrite_only` | Call `Repository::overwrite` on that fork using the same connection. |

Compare the two fresh rows directly. The last two rows measure the separate
operations on a different branch. Adding their percentiles cannot recover an
end-to-end percentile. The checkout case includes the cost of opening and
closing a writable filesystem for a single edit. A long-lived checkout
can spread this work over many edits.

## Reading the counters

The workload runs serially on a two-worker Tokio runtime. Throughput is the
number of samples divided by the sum of the measured intervals. Latencies
are nearest-rank percentiles in microseconds. Below 100 samples, p99 is
the maximum observation. Repeat the matrix on an idle host before drawing
conclusions about tail latency.

* `reads`, `read_bytes`, `puts` and `put_bytes` are totals per CSV row at the
  [block provider](../../filesystems/mount-rs-branches/tests/support/mod.rs).
  Divide by `samples` for per-operation traffic. With fixed 64 KiB chunks,
  a 4 KiB partial overwrite reads the original chunk and writes one 64 KiB
  replacement. This measures logical traffic even if the provider deduplicates
  identical submissions. SQLite journal writes, flush calls and device I/O
  are outside these counters.
* `mean_pages_added` counts new immutable metadata rows per operation, using
  before and after counts of `branch_pages` on a separate read-only connection.
  No garbage collection runs. Revision records, branch heads and physical
  SQLite pages are outside this count.
* `max_file_page_reads` is the largest reported `PageIo.reads` for loading
  the selected file and publishing the new root. It excludes path resolution.
  Blanks mark cases without this instrumentation.

The workload checks that a fork by itself adds zero metadata pages and
performs zero payload I/O. Each lazy edit must change one inode, read at
most 64 KiB of payload, submit one 64 KiB block, read at most 32 file and
publication pages and insert at most eight pages. The page insert count
must match the observed row delta. These bounds apply to this single-extent
fixture. After every edit the workload verifies the revision's sole parent
and compares the two roots to check that the target was the only changed
inode. It reads back all bytes of that file and an untouched sibling when
present. It also checks the original revision and file on `base` at the end.

## Scope of lazy loading

[`Repository::overwrite`](../../filesystems/mount-rs-branches/src/overwrite.rs)
calls [`BranchView::editable_file`](../../filesystems/mount-rs-branches/src/view.rs).
The path resolver looks up directory names through `pages::child`, then
`pages::file` loads the chosen inode and its complete extent layout. The
writer calls `overwrite_file`, flushes payloads and rechecks the branch
before [`pages::replace_file`](../../filesystems/mount-rs-branches/src/pages.rs)
publishes the changed metadata path. The full checkout uses
[`BranchMetadata::load_at`](../../filesystems/mount-rs-branches/src/metadata.rs)
to load the entire namespace through `pages::load`. This matrix varies
namespace size only. Highly fragmented files, deep paths, cold storage and
remote providers require separate measurements.

## Count metadata pages separately

Run the [page tests](../../filesystems/mount-rs-branches/src/pages/tests.rs)
to measure the effect of layout size independently of payload traffic.

```sh
./scripts/cargo-shared test --locked -p mount-rs-branches --lib pages::tests -- --nocapture
```

Changing one extent reference in a materialized namespace with 4,097 inodes
and a file of 8,192 extents added eight immutable pages (23,416 encoded
bytes). Seeding had inserted 5,633 pages (2,532,666 bytes). The update read
seven pages. A two-byte range read of the changed extent read eight pages.
The tests verify the previous root still returns the original extent.

A separate four-extent fixture edits a hard-linked file after reopening the
database. For eight files, loading the file read four pages and publishing
the edit read and inserted four pages each. For 4,097 files each count was
six. These counters measure the metadata tree operations. They exclude
physical database I/O and the cost of materializing a large file layout
when calling the higher-level overwrite method.
