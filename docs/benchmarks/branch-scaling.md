# Branch scaling on a local SQLite repository

See the [measured results and CSV files](branches-20261230/README.md)
for the four volume sizes, from 64 KiB to 1 GiB.

Measure payload traffic separately from elapsed time. The acceptance suite
also checks snapshot recovery, garbage collection with a live reader, rejected
fast-forwards, repeated integration from the same branch, conflict resolution
and disjoint partial-file edits.

Run [the complete matrix](../../scripts/bench-branches.sh) from a Unix checkout
with local file locks, advisory locking and space for the release build plus a
temporary 1 GiB volume. The script prints a fresh results directory and saves
the revision, working tree status, platform, compiler driver version, raw
measurements and command logs. To choose a location, supply the path of a
directory that does not exist yet.

```sh
./scripts/bench-branches.sh
```

The script covers the four volume sizes below, [lazy edits](lazy-overwrite.md),
[chunk reuse and uploaded bytes](../content-chunking.md),
[packed object traffic](../../providers/mount-rs-packed-blocks/README.md) and
[shared reads](../../crates/mount-rs-blob-cache/README.md). The cache fanout
test uses the test profile. The examples use the release profile. Each
workload uses its own temporary storage and requires no cloud credentials.

## Run just the volume tests

The benchmark uses a temporary directory and a Tokio runtime with four worker
threads. The arguments are the number of files, KiB per file, serial trials
and concurrent branches. Defaults are 128, 4, 10 and 100.

```sh
./scripts/cargo-shared test --locked -p mount-rs-branches --test acceptance
./scripts/cargo-shared run --release --locked -p mount-rs-branches --example branch_scaling -- 1 64 20 100
./scripts/cargo-shared run --release --locked -p mount-rs-branches --example branch_scaling -- 1 8192 20 100
./scripts/cargo-shared run --release --locked -p mount-rs-branches --example branch_scaling -- 128 64 20 100
./scripts/cargo-shared run --release --locked -p mount-rs-branches --example branch_scaling -- 128 8192 20 100
```

Compare cases one and two or three and four at fixed file count. Cases two
and three distribute the same 128 chunks of 64 KiB over one and 128 files.
Case four holds 1 GiB in 16,384 distinct chunks. Every chunk starts with a unique, nonzero eight-byte ID. Each run
checks the number of calls and bytes written while seeding the repository.
The seeding cost is excluded from the CSV.

## Reading the measurements

| Row | Timed work |
| --- | --- |
| `fork` | Create two independent heads per trial from the same snapshot, timed individually. |
| `overwrite_and_sync` | Write the first 4 KiB of an existing file on the source and call `syncfs`. Checkout, open, close and shutdown are outside the timer. |
| `diff` | Compare the snapshot to the edited source. |
| `preview` | Check the source against a target with an independent new file. |
| `merge` | Publish a two-parent revision. Verify the target file and edited bytes after timing. |
| `landing_wave` | Release all branches at once against main. Each has added its own path to a common base. Verify unique published revisions and read every path back after timing. |

Each serial operation records its own elapsed time. Serial throughput divides
the sample count by the sum of those intervals. A landing wave measures time
from a common submission instant, including scheduling and queueing. Wave
throughput divides the branch count by the last completion time. Percentiles
use nearest rank in microseconds. With fewer than 100 observations, p99 is
the slowest observed operation. Repeat the entire matrix on an idle machine
to assess dispersion.

Read and put counts and byte totals are sums across the samples in that row.
The probe wraps the SQLite block provider, counts whole-block and range reads
and disables optional direct sharing paths. Metadata database I/O, provider
flushes, kernel cache hits and physical device traffic are outside these
counters. A nonzero payload count for fork, diff, preview or either merge
workload fails the run. The overwrite row exposes amplification relative to
4 KiB per trial.

These measurements cover a warm, single-host repository with default
conflict rejection. A text or structured-content merge can require payload
I/O. Use separate measurements for remote providers, cold starts, operating
system mounts, compaction and client networks.
