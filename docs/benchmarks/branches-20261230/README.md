# Writable branch and storage results

Creating a writable fork of the 1 GiB fixture required zero payload reads
and writes. The median fork took 0.616 ms. A separate test isolated
namespace size. With 4,096 files, creating a branch and changing 4 KiB
took 3.845 ms at the median through `Repository::overwrite`,
compared with 59.152 ms for opening and closing a writable checkout
for that one edit. A long-lived mount can amortize checkout costs.

The measurements come from a shared Apple M1 Pro host (Darwin 27.0.0 arm64)
using `cargo 1.95.0 (f2d3ce0bd 2026-03-21)`. The run started at 04:23:51 UTC on 30 December 2026 on
[revision b6978c38e9](https://github.com/andymac4182/mount-rs/commit/b6978c38e91e601e5bd5975bdc91b7dcb5687934).
Other builds can affect timing. The file data and traffic counters provide
the more repeatable checks. Follow the [workload guide](../branch-scaling.md)
to rerun [the script](../../../scripts/bench-branches.sh) on the intended host.

## Forks and merges

[Full measurements](scaling.csv) include all six operations per size.
Latency cells show **p50 / p99 in milliseconds**. Forks ran serially with 40
samples per fixture. Each of 20 serial trials merged independent
changes from two branches. The last two columns measure one wave of 100
simultaneous submissions to a single target, including time in the queue.
The runner verified every landed path. The p99 for fewer than 100 trials
is the slowest observation.

| Files | Payload | Fork | Merge | Queued landing | Landings/s |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 64 KiB | 0.955 / 13.078 | 3.599 / 26.399 | 199.228 / 584.536 | 168.77 |
| 1 | 8 MiB | 5.105 / 34.430 | 18.296 / 54.209 | 1,307.640 / 2,323.775 | 42.69 |
| 128 | 8 MiB | 0.628 / 52.098 | 6.864 / 64.633 | 731.390 / 2,331.646 | 42.42 |
| 128 | 1 GiB | 0.616 / 10.952 | 27.872 / 67.721 | 1,847.431 / 3,257.138 | 30.39 |

The counter at the immutable block API recorded **zero file payload GETs
and PUTs** for every fork, diff, preview, metadata merge and landing wave.
Forks still update SQLite metadata. The single 8 MiB file had a higher
median fork latency than the 1 GiB fixture, despite both inserting just
one head per fork. Concurrent builds added timing variability. Use the
payload counts to evaluate sharing and measure latency on the target host.

The merge planner materializes a base namespace, so file and extent
counts can affect its latency. Content merges can fetch file bytes.

## Editing one file

[Single-edit measurements](overwrite.csv) use 20 trials of each method
with the same 64 KiB starting block and a 4 KiB write at offset 32 KiB.
Both paired paths include the fork and durable publication, with a fresh
catalog connection opened before timing. Page additions below are
per operation. The last column counts the maximum file and index page
reads during hydration and publication, excluding the initial path walk.
See [the workload definition](../lazy-overwrite.md).

| Files | Direct p50 / p99 ms | Checkout p50 / p99 ms | Pages added by fork | Pages added by edit | Max file page reads |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 3.557 / 11.287 | 6.091 / 30.391 | 0.00 | 4.00 | 8 |
| 128 | 4.604 / 40.688 | 9.251 / 24.593 | 0.00 | 5.00 | 10 |
| 4,096 | 3.845 / 21.111 | 59.152 / 113.423 | 0.00 | 6.00 | 12 |

All fixed-size edits fetched one original 64 KiB block and wrote one
replacement block. The direct edit loads the selected file's layout.
A single file with a very large extent list can still be expensive.

## Object packing

[All four paired runs per backend](objects.csv) used a single caller with
2,048 distinct 4 KiB blocks, flushing and reading groups of 128. The raw
reader overlaps up to eight block fetches at a time. Each reader starts
with an empty provider cache. The OS page cache can stay warm. Simulated
delay adds 1 ms to each GET, including catalog reads. The local and memory
backends have no injected delay. Both local stores enable `fsync` for
payloads. The packed provider also syncs its catalog. Counts cover
object API requests and exclude internal filesystem operations such as
locking and directory syncs. No cloud latency is implied.

| Phase | One object per block | Packed, including the index |
| --- | ---: | ---: |
| Write | 2,048 PUTs | 35 PUTs and 17 GETs |
| Cold read | 2,048 GETs | 34 GETs |

The table below gives the median of the four runs for each statistic.
Latency is per batch of 128 blocks. Each run has 16 batches, so p99
represents its slowest batch. Throughput counts logical data. Transfer
bytes include the index and payload for the whole 8 MiB workload.

| Medium | Phase | Layout | p50 / p99 ms | MiB/s | Transfer bytes |
| --- | --- | --- | ---: | ---: | ---: |
| Memory | Cold read | Individual | 0.668 / 23.032 | 385.87 | 8,388,608 |
| Memory | Cold read | Packed | 0.639 / 15.193 | 244.91 | 8,677,278 |
| Memory | Write | Individual | 0.716 / 6.358 | 378.59 | 8,388,608 |
| Memory | Write | Packed | 0.630 / 18.486 | 307.69 | 9,689,135 |
| Local disk | Cold read | Individual | 38.839 / 87.705 | 11.84 | 8,388,608 |
| Local disk | Cold read | Packed | 2.663 / 10.523 | 225.38 | 8,682,138 |
| Local disk | Write | Individual | 2,020.527 / 5,478.296 | 0.19 | 8,388,608 |
| Local disk | Write | Packed | 36.298 / 95.668 | 12.02 | 10,700,688 |
| Memory + 1 ms/GET | Cold read | Individual | 46.783 / 82.525 | 9.46 | 8,388,608 |
| Memory + 1 ms/GET | Cold read | Packed | 7.111 / 22.161 | 55.40 | 8,677,278 |
| Memory + 1 ms/GET | Write | Individual | 0.973 / 3.568 | 371.60 | 8,388,608 |
| Memory + 1 ms/GET | Write | Packed | 3.802 / 7.721 | 120.72 | 9,689,135 |

Packing saves requests at the cost of extra index traffic. With simulated
GET delay the packed writer must also wait for catalog validation, which
makes its write batches slower on this fixture. In memory, the small
difference in median read time came with lower packed throughput. The
largest gains came on the shared disk, where each individual object
required a durable write. Compare both phases on the intended backing
before choosing a pack size.

## Publication from independent processes

In an eight-process test the local packed store exhausted its catalog
retries. Several writers had uploaded a pack against the same generation
and only one could publish it. The
[publication change](https://github.com/andymac4182/mount-rs/commit/dd3134ac1d8c53a42f77db407c1cf2d62e627f72)
takes an advisory file lock before a local publisher reads that generation.
S3 branch commands use the same mechanism in the private catalog directory.
Every publisher still checks the root version when committing.

The [subprocess test](../../../apps/mount-rs-cli/tests/branches/load.rs)
ran eight independent writers on separate branches. Each wrote 100 files
of 4,000 bytes, including ten journaled writes. Both private SQLite and
local packed storage passed. The test checked incoming parents and target
ancestry, deleted the worker branches, ran GC and reopened all 800 files
and the original snapshot. See the [CLI commands](../../../apps/mount-rs-cli/README.md#branch-command-tests)
to repeat it. A separate [signed RustFS test](../../../tests/rustfs/src/packed_branches.rs)
verified one pack per client with zero catalog conflicts for eight simultaneous
clients and recovered their contents from a checkpoint after compaction.

The [local rerun](publication-local.csv) started at 08:11:26 UTC on the same
shared host with the publication change. It used the single-caller workload
above. All four pairs retained the same request counts and transferred bytes.
Each row reports the median across four runs of the per-run batch latency
statistics and throughput. The OS cache and concurrent builds can affect
these numbers. Compare layouts within this run. Changes in elapsed time
between runs cannot be attributed to the lock.

| Phase | Layout | Batch p50 / p99 ms | MiB/s |
| --- | --- | ---: | ---: |
| Cold read | Individual | 11.228 / 23.997 | 41.46 |
| Cold read | Packed | 1.020 / 4.823 | 370.79 |
| Write | Individual | 1,415.905 / 1,885.666 | 0.34 |
| Write | Packed | 27.824 / 66.064 | 15.90 |

## Bytes written after an edit

[Packed edit counters](edits.csv) include object payloads and the index.
Both algorithms use a 64 KiB target. Each pair starts from identical 8 MiB
contents in separate in-memory stores. The positional case patches the
middle 4 KiB. The prefix case submits the entire replacement file.

| Edit | Layout | Pack bytes written | Index bytes written | Total written | Pack bytes read |
| --- | --- | ---: | ---: | ---: | ---: |
| Prepend 13 B | Fixed | 8,388,633 | 100,921 | 8,489,554 | 0 |
| Prepend 13 B | FastCDC | 55,723 | 15,112 | 70,835 | 8,332,902 |
| Patch 4 KiB | Fixed | 65,540 | 18,516 | 84,056 | 65,536 |
| Patch 4 KiB | FastCDC | 4,100 | 15,111 | 19,211 | 0 |

FastCDC reduced object bytes written by 99.17% for
the prefix insertion and 77.14% for the positional edit.
Duplicate verification read 8,332,902 bytes in the prefix case.
This limits the reduction in total transferred bytes. The
[chunking guide](../../content-chunking.md) explains how to interpret
the [logical reuse counts](shifted.csv).

## Shared cache

The [cache fanout check](../../../crates/mount-rs-block-cache/src/blob/repository/tests.rs)
read the same 32 blocks of 4 KiB through eight authorized branches.
The [two test runs](cache.csv) used one outstanding read at a time
against identical in-memory payloads, with prefetch disabled. Counts
cover payload reads only. They exclude metadata and authority checks.
Independent scopes issued 256 backing reads (1 MiB). The shared scope
issued 32 (128 KiB). A separate [prefetch test](../../../filesystems/mount-rs-branches/examples/branch_cache.rs)
warmed four blocks. The second branch required no additional backing reads
and a revoked grant was denied.
