# Keeping small file reads moving under load

A worker can serve seven small reads after its first one. At `0a5527f1`
a reader tried to take one of those slots when all workers were busy.
If the queue was full or locked it went to sleep on the worker semaphore.
A worker could start, advertise fresh slots and serve **newer** callers
while those earlier readers still waited for independent permits. This
especially hurt p99 when clients issued the next request immediately.

In the [updated queue](../../../crates/mount-rs-block-cache/src/disk_cache/dispatch.rs)
only the first of those overflow readers waits directly on a permit.
The next one rechecks the queue as soon as the previous reader dispatches.
The turn ends before waiting for the I/O result. A reader that can get a
permit or join an active batch still goes straight through. This bounds
the work per permit and keeps the async runtime free while a permit is
unavailable. It does not guarantee global FIFO order between drives.

A [regression test](../../../crates/mount-rs-block-cache/src/disk_cache/dispatch.rs)
holds the only permit, polls three readers, cancels the first and then lets
the second start. The third must join that active worker before it finishes.

## Choosing an admission policy

All six variants started from `0a5527f1`. They used the file layout with
the ring, file descriptor retention and application RAM tier off.

- `current` tried to join once, then waited for a worker permit.
- `short` reduced the seven follower slots per worker to three.
- **`turn`** rechecked for slots in turn, as shipped in `fd3b7ad0`.
  This is a separate experiment from changing the lock used for the
  short queue operation in the [first queue study](queues.md).
- `ahead` and `more` let one or four extra groups of eight reserve slots
  before getting a worker permit. Each group added a background task
  that waited for its permit.
- `direct` gave each read its own permit and blocking dispatch.

Across eight paired passes on Linux, `turn` delivered **2.37×** the
continuous 4 KiB throughput of `current` and **0.39×** its p99. Throughput
improved in all eight passes and p99 fell in seven. CPU time per read
fell to 0.69×. With 4,096 keys, the corresponding ratios were 2.15×,
0.62× and 0.97×. With 64 clients they were 2.07×, 0.41× and 0.75×.
Linux 4 KiB mixed traffic also improved, with 1.30× the throughput.

On macOS, continuous p99 fell to 0.60×, 0.53× and 0.39× for the same
three read patterns. Throughput ratios were **0.95×, 0.91× and 1.01×**.
There is a throughput cost on some workloads. Synchronized 64 KiB p99
also rose on both systems. The short batch and direct dispatch options
lost substantial Linux throughput. Reserving batches ahead added extra
tasks and did less for the 64-client tail. We kept the turn for its
consistent reduction in continuous p99 across the two systems.

## Measurements

The tables show median reads/s and median per-run p99 in milliseconds.
The ratios above are medians of candidate/control ratios **within each
pass**. They can differ from dividing the table medians on this shared
machine. CPU includes setup and teardown. Each pass rotated the variant
order by one and passes five through eight reversed that order. Release
builds ran on an M1 Pro with Rust 1.95 and an arm64 Linux VM on the same
host with Rust 1.100.1, two CPUs and 2 GiB. Other work shared the host.

All 672 samples used four Tokio threads, four worker permits and four
fill slots. The 25 clients synchronized every round unless marked
continuous or 4,096 keys. The 64-client row varied only the number of
clients and repeat count. All 17,779,200 reads were byte-checked disk
cache hits. Operating system pages could be resident. Mixed rows added
one distinct put per five reads and checked eviction counts.

### macOS

[Raw measurements](fair-mac.csv)

| Workload | `current` | `short` | `turn` | `ahead` | `more` | `direct` |
|---|---:|---:|---:|---:|---:|---:|
| 4 KiB warm | 44,936 / 2.00 | 52,036 / 0.88 | 44,194 / 1.57 | 44,012 / 1.85 | 55,187 / 0.93 | 39,318 / 1.77 |
| 4 KiB continuous | 67,681 / 2.19 | 56,108 / 2.51 | 60,306 / 1.66 | 60,713 / 1.75 | 63,652 / 1.25 | 42,937 / 2.10 |
| 4 KiB 4,096 keys | 47,361 / 2.97 | 46,965 / 2.63 | 50,503 / 1.34 | 53,615 / 1.85 | 37,222 / 2.50 | 32,794 / 3.84 |
| 4 KiB continuous, 64 clients | 55,330 / 9.40 | 54,274 / 6.48 | 58,275 / 4.24 | 55,782 / 8.92 | 56,954 / 5.12 | 32,300 / 9.71 |
| 64 KiB warm | 34,903 / 1.23 | 33,260 / 1.24 | 29,543 / 2.40 | 25,955 / 2.45 | 31,618 / 1.57 | 31,024 / 1.25 |
| 4 KiB mixed | 11,896 / 1.86 | 15,090 / 2.50 | 15,528 / 1.79 | 9,722 / 3.08 | 10,966 / 2.24 | 11,919 / 2.86 |
| 64 KiB mixed | 9,085 / 2.77 | 7,838 / 3.09 | 6,763 / 3.87 | 6,182 / 2.37 | 11,437 / 2.99 | 10,706 / 3.99 |

### Linux

[Raw measurements](linux-fair.csv)

| Workload | `current` | `short` | `turn` | `ahead` | `more` | `direct` |
|---|---:|---:|---:|---:|---:|---:|
| 4 KiB warm | 52,373 / 1.64 | 29,244 / 2.09 | 50,954 / 2.26 | 35,221 / 3.03 | 38,132 / 2.18 | 15,047 / 5.17 |
| 4 KiB continuous | 36,932 / 6.14 | 29,411 / 5.29 | 63,866 / 2.42 | 58,307 / 2.49 | 48,544 / 3.30 | 13,391 / 9.75 |
| 4 KiB 4,096 keys | 21,149 / 6.90 | 27,510 / 5.85 | 34,160 / 4.16 | 32,238 / 4.93 | 43,845 / 3.69 | 12,615 / 10.43 |
| 4 KiB continuous, 64 clients | 22,600 / 17.91 | 27,046 / 14.87 | 51,982 / 7.48 | 44,661 / 11.93 | 45,827 / 9.75 | 13,449 / 19.79 |
| 64 KiB warm | 15,920 / 4.94 | 12,503 / 4.87 | 14,700 / 4.95 | 16,281 / 4.51 | 18,218 / 3.77 | 13,155 / 4.14 |
| 4 KiB mixed | 15,286 / 3.85 | 8,652 / 6.60 | 21,621 / 2.20 | 19,058 / 2.98 | 20,192 / 2.69 | 12,086 / 5.65 |
| 64 KiB mixed | 10,806 / 4.14 | 7,572 / 6.36 | 10,192 / 4.05 | 9,052 / 5.58 | 11,784 / 4.33 | 6,725 / 8.21 |

## Repeating the comparison

Build [the workload example](../../../filesystems/mount-rs-host/examples/disk_cache_workloads.rs)
at `0a5527f1` and `fd3b7ad0` in release mode. Follow the
[benchmark instructions](initial-results.md#measuring-the-same-work)
with the `portable` backend, specifying `CACHE_SIZE` and `CACHE_BLOCK_BYTES`
in bytes. In table order set `CACHE_REPEAT` to 3, 4, 3, 2, 2, 4 and 3.
Set `CACHE_STREAM=1` for rows 2–4, `CACHE_KEYS=4096` for row 3
and `CACHE_CLIENTS=64` for row 4. Run `warm` except for `wide` in row 3
and `mixed` in rows 6 and 7. The other four policies were experimental
edits to the file dispatcher.
