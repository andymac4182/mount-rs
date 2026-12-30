# SQLite and segment cache

See the [latest macOS and Linux results](results.md) and the
[comparison of grouped and individual writes](write-batching.md).

The target is 10× the original portable path on warm 4 KiB hits with 25
clients. This measures a complete call to the Rust disk cache, including
admission, integrity verification and scheduling. It does not imply a
speedup in physical storage or mounted filesystem requests.

## Results

| Workload | Original | Updated files | Initial hybrid | Hybrid | Hybrid + RAM |
|---|---:|---:|---:|---:|---:|
| 4 KiB hot | 17,444 / 6.938 | 23,615 / 4.713 | 66,002 / 2.947 | 53,913 / 5.604 | 839,764 / 0.007 |
| 4 KiB wide | 16,070 / 8.855 | 19,345 / 7.725 | 21,681 / 13.144 | 37,111 / 10.168 | 115,218 / 3.277 |
| 4 KiB mixed | 3,668 / 15.198 | 4,721 / 13.306 | 4,001 / 8.954 | 4,350 / 11.490 | 4,637 / 0.041 |
| 4 KiB miss | 17,989 / 14.825 | 22,508 / 10.425 | 47,970 / 8.046 | 34,062 / 10.493 | 49,894 / 2.769 |
| 1 MiB hot | 444 / 96.717 | 1,670 / 37.336 | 2,187 / 37.769 | 1,931 / 44.730 | 2,110 / 40.120 |

Each cell gives median reads/s and median run p99 in milliseconds. See
[ordered samples](hybrid.csv) for p50, backing reads, evictions, time spent
in admission, checksums and the count of hits served directly from RAM.
Use the original and final columns from the same series for speedups.

The optional RAM tier cleared 10× on the hot workload (48.1×). Querying
SQLite on every hit yielded 3.1× hot, 2.3× wide and 1.19× mixed versus the
original. Wide p99 rose from 8.855 to 10.168 ms. The tuned version gained
wide throughput over the initial hybrid but lost hot throughput in this
series. The updated file layout alone led mixed throughput. Keep hybrid
opt-in. The host-level SHA-256 update benefits all layouts.

### Warm repeatability check

[Eight additional alternating passes](repeat.csv) used the same binaries
and the `warm` filter, reversing the order each pass. Each mode completed
80,000 small and 8,000 large reads. The original median 4 KiB throughput
was 28,010/s (p99 1.831 ms), hybrid 168,848/s (0.442 ms) and hybrid plus
RAM 731,785/s (0.00675 ms). These are 6.0× and 26.1×. Hybrid varied from
69,189 to 258,180/s. Aggregating elapsed time instead of taking medians
gave 29,549, 135,601 and 696,120/s. Median 1 MiB throughput was 708, 3,277
and 3,683/s respectively. Large reads bypass the optional hot tier in
both modes, so the spread there reflects run variability. The 10× target
was achieved only with RAM hits. These tests do not establish cold-device
performance, a universal speedup or a throughput ceiling.

## Admission experiment

| Workload | Original | Updated files | SQLite individual | Hybrid | Hybrid + RAM |
|---|---:|---:|---:|---:|---:|
| 4 KiB hot | 20,165 / 2.887 | 22,604 / 3.623 | 55,548 / 1.830 | 153,161 / 0.561 | 755,388 / 0.005 |
| 4 KiB wide | 22,134 / 2.492 | 22,826 / 3.297 | 19,464 / 7.430 | 20,836 / 12.668 | 264,258 / 0.637 |
| 4 KiB mixed | 6,519 / 7.359 | 4,339 / 12.500 | 5,238 / 11.875 | 5,067 / 9.460 | 4,761 / 0.102 |
| 4 KiB miss | 19,863 / 11.215 | 48,555 / 1.789 | 117,004 / 1.834 | 71,493 / 3.861 | 94,917 / 2.139 |
| 1 MiB hot | 571 / 62.243 | 2,423 / 22.061 | 2,220 / 24.643 | 2,055 / 29.490 | 2,468 / 21.959 |

In [this earlier series](admission.csv), SQLite individual acquired a worker
permit per SQL read. The hybrid column used groups of up to 32 queued
reads per permit on the same serial connection. Neither enabled the
optional hot tier. Grouping raised warm throughput 2.76×. The wide case
still had a high p99. The initial hybrid column of the later experiment
reuses this grouped binary as a control.

## Setup and interpretation

- Native macOS ARM64, shared machine, release builds, local temporary
  directories. Host load varied substantially, including during repeated
  controls. Short runs with RAM hits are especially sensitive to scheduling.
  These are exploratory measurements, without confidence intervals.
- The original is the pre-hybrid working tree based on afa65fa2 including
  the earlier descriptor and segment work, with both options off. Updated
  files uses the same layout with sha2 0.11 and a fixed-width digest encoder.
  The hash and on-disk format are unchanged. The 1 MiB control helps
  distinguish checksum gains from layout improvements.
- Hybrid has 128 retained descriptors, 8 MiB segments and a private SQLite
  WAL database per scope. Inline records include up to 16 KiB of payload.
  The tuned version uses 8 KiB pages, a 12 MiB SQLite page cache target,
  one persistent read statement, direct payload extraction, and groups
  inline evictions with the insert. The initial version used the default
  page cache and separate eviction transactions. The tuning changes were
  tested together. Neither path forces pages out of the OS cache.
- Hybrid + RAM adds 8 MiB shared among verified records. Of 10,000 reads,
  9,975 hot and 8,976 wide reads use this tier. The others still query
  SQLite. Without this option every inline hit queries SQLite and verifies
  its key, length and SHA-256. SQLite and OS page caches still apply.
- Four Tokio threads, four worker permits and four fill slots. Each of
  25 clients waits at a barrier before every round. Hot reads repeat 25
  keys. Wide cycles 1,024 keys in a fixed permutation. The 1 MiB run has
  1,000 reads. Mixed has 2,000 reads and 400 concurrent distinct inserts
  into 64 slots. Mixed throughput includes waiting for writes, read p99
  counts only the reads. The miss test coalesces requests to a synthetic
  memory provider. The harness verifies bytes and rejects disabled caches
  or unexpected backing reads on warm and wide workloads.
- The SQLite worker time is included in file time, including the channel
  round trip. The optional hot tier skips worker admission. Hot hits are
  reported separately. Both tables use four interleaved passes. The first
  series calls the intermediate control unbatched, the second calls it initial.
  The baseline has zero hot hits by construction.

Run the current modes from the checkout root. Use saved pre-change release
binaries for the historical columns. Run each in a fresh temporary scope
as the example does.

```sh
./scripts/cargo-shared build --locked --release -p mount-rs-host --example disk_cache_workloads
for mode in hybrid tiered portable portable tiered hybrid hybrid tiered portable portable tiered hybrid
do
    ./scripts/cargo-shared run --locked --release -p mount-rs-host --example disk_cache_workloads -- "$mode"
done
```

## Design references

- [SQLite's small BLOB tests](https://www.sqlite.org/fasterthanfs.html)
  motivated avoiding file opens. [BlobDB](https://github.com/meta/rocksdb/wiki/BlobDB)
  illustrates threshold-based separation of large values and compaction.
  The 16 KiB cutoff is a starting point, not a measured crossover.
- [WAL concurrency](https://sqlite.org/wal.html) and [transaction batching](https://sqlite.org/faq.html#q19)
  informed the single owner and write grouping. [SQLite synchronization](https://sqlite.org/pragma.html#pragma_synchronous)
  explains why NORMAL may lose recent fills. Explicit invalidation also
  forces a checked WAL checkpoint before backing deletion.
- [SQLite mapping](https://sqlite.org/mmap.html) can reduce page copies,
  but a mapping I/O fault can terminate the process. Keep ordinary reads
  for a cache whose failures are supposed to fall back to the provider.
- [CacheLib Navy](https://cachelib.org/docs/Cache_Library_Architecture_Guide/navy_overview/)
  also splits small and large objects between two storage engines. Its
  thresholds depend on the device. This cache uses its own 16 KiB cutoff.
- [S3-FIFO](https://junchengyang.com/publication/sosp23-s3fifo.pdf)
  motivates testing against real incidence of one-off keys before adding
  more admission policy. In this experiment hot entries retained their bytes until
  disk eviction or replacement. A long scan could occupy the allowance. The subsequent implementation uses second chances to adapt to changes in the working set.
