# One hybrid default for blob and split-store caches

Across 16 matched pairs with eight clients, the hybrid layout served **4 KiB
disk hits 3.75× faster through the blob store and 4.14× faster through the split
store**. Blob p99 fell from 487 to 82 µs and split-store p99 from 218 to 75 µs.
These are warm local reads. The application RAM tier was off for those rows.
The SQLite pager and OS page cache were available. A cold device, networked
provider or live mount can have a different bottleneck.

The largest gain came from avoiding an open, read and close per small object.
The SQLite worker reads records up to and including 16 KiB inline. Larger records
share segments and up to eight retained descriptors by default. The blob store
also reuses a verified record's SHA-256 digest when checking the provider ID.
The split store already verified its own records once. The measurements compare
the combined paths and do not isolate the cost of hashing.

## How to read the tables

The arrow shows the median of the individual per-key file samples followed by
the median for automatic layout selection on new directories. Latencies are
medians of each run's percentiles. Ratio is the median of the **paired**
hybrid/file throughput ratios. Wins count pairs with higher hybrid throughput.
The last two sets of eight ratios are also summarized separately under
“Busy / lighter”. Differences in load can make the paired ratio quite
different from dividing the displayed medians.

Both sets were collected on a shared 10-core Apple M1 Pro, 16 GiB, macOS 27,
on 2026-12-31 UTC. The first set ran from 14:05:37 to 14:06:26 as one-minute
load rose from 9.26 to 27.59. A repeat at 14:14:04–14:14:36 ran at 5.39–6.49.
Both are included. Each pair alternated which layout ran first, using the same
release binary and four Tokio workers. These are layout controls on the merged
implementation. The two sets used the cache changes over `c7ca74e8` and
`d9c6fb55` respectively, before adding the missing-catalog rejection check.
The samples are [blob CSV](unified-blob.csv) and [split-store CSV](unified-host.csv).

## Blob and repository reads

[The local blob driver](../../../crates/mount-rs-block-cache/examples/cache_profile/layouts.rs)
inserts distinct SHA-256 addressed objects, closes the cache and reopens it.
It checks all bytes during an untimed sweep. The timed `CachedBlockStore::get`
calls cycle over 1,024, 256 and 32 keys at 4 KiB, 64 KiB and 1 MiB respectively.
Each sample makes 8,192, 2,048 or 128 calls, checks length and sentinels and
requires zero backing GETs. The RAM control reopens the same directory with
enough memory for every payload and warms it again.

| Workload | Size | Clients | Reads/s | Ratio | Wins | Busy / lighter | p50 µs | p99 µs |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| disk | 4 KiB | 1 | 19,221 → 74,200 | 3.25× | 16/16 | 2.86× / 3.86× | 43.31 → 10.81 | 167.67 → 36.92 |
| disk | 4 KiB | 8 | 58,864 → 246,423 | 3.75× | 15/16 | 1.77× / 4.84× | 97.31 → 22.96 | 487.33 → 82.29 |
| ram | 4 KiB | 1 | 1,381,210 → 1,412,852 | 1.09× | 10/16 | 1.02× / 1.12× | 0.67 → 0.67 | 1.02 → 1.00 |
| ram | 4 KiB | 8 | 3,317,340 → 3,393,157 | 1.05× | 11/16 | 1.23× / 1.03× | 0.92 → 0.92 | 2.04 → 1.48 |
| disk | 64 KiB | 1 | 7,877 → 16,959 | 2.05× | 16/16 | 1.67× / 2.11× | 109.54 → 51.75 | 365.25 → 129.54 |
| disk | 64 KiB | 8 | 38,342 → 73,894 | 1.73× | 15/16 | 1.78× / 1.73× | 180.90 → 92.77 | 467.12 → 286.71 |
| ram | 64 KiB | 1 | 395,627 → 380,406 | 0.98× | 6/16 | 0.98× / 0.99× | 2.40 → 2.50 | 3.25 → 3.75 |
| ram | 64 KiB | 8 | 570,443 → 566,302 | 0.97× | 7/16 | 0.97× / 0.97× | 4.62 → 4.75 | 8.54 → 10.02 |
| disk | 1 MiB | 1 | 824 → 1,573 | 1.88× | 15/16 | 1.68× / 1.89× | 1,157.19 → 613.08 | 2,190.94 → 943.54 |
| disk | 1 MiB | 8 | 4,010 → 6,562 | 1.80× | 16/16 | 1.81× / 1.80× | 1,813.98 → 985.25 | 3,473.85 → 1,767.58 |
| ram | 1 MiB | 1 | 37,051 → 39,866 | 1.07× | 12/16 | 1.14× / 1.03× | 25.25 → 23.79 | 36.35 → 33.46 |
| ram | 1 MiB | 8 | 53,008 → 58,389 | 1.04× | 11/16 | 1.08× / 1.02× | 48.90 → 52.31 | 176.15 → 150.56 |

Both layouts share the same RAM code. The eight-client 64 KiB RAM result was
3% lower, with seven of sixteen pairs favoring hybrid. There is no consistent
RAM improvement across sizes.

### Initial insertion and restart

Insertion is serial `LocalCache::insert_shared` including the provider check.
Open time covers `LocalCache::new` with zero application RAM, before the first
sweep. Each insertion sample is counted once even though the raw rows repeat it.
Reopen ratio is hybrid/file **time**, so smaller is better.

| Size | Objects | Inserts/s | Ratio | Reopen ms | Reopen ratio |
|---|---:|---:|---:|---:|---:|
| 4 KiB | 1024 | 3,516 → 12,221 | 3.37× | 37.785 → 8.142 | 0.20× |
| 64 KiB | 256 | 2,892 → 9,334 | 3.15× | 5.447 → 3.037 | 0.56× |
| 1 MiB | 32 | 659 → 1,038 | 1.64× | 0.809 → 2.244 | 2.76× |

The catalog pays a fixed open cost. With only 32 large objects, the median
open took about 1.4 ms longer. With 1,024 small objects, avoiding per-file
metadata work more than offset that cost. Sizes and object counts vary
together here, so these results cannot establish a universal break-even size.

## Split-store reads and writes

[The host driver](../../../filesystems/mount-rs-host/examples/disk_cache_workloads.rs)
uses four read and four write slots. Warm reads repeatedly address one key per
client. Wide reads visit 1,024 keys. Each fill run fetched 640 distinct misses,
evicting 576. Mixed runs paired 640 reads with 160 backing writes and 104
evictions. All other cases had zero backing reads, including mixed. No sample
had any application hot-tier hits. The timer includes client work and data
validation, while percentiles cover the reads themselves.

| Workload | Size | Clients | Reads/s | Ratio | Wins | Busy / lighter | p50 µs | p99 µs |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| warm | 4 KiB | 1 | 21,809 → 75,205 | 3.41× | 16/16 | 3.78× / 3.24× | 40.70 → 9.80 | 154.45 → 38.20 |
| warm | 4 KiB | 8 | 75,415 → 315,521 | 4.14× | 16/16 | 2.73× / 4.35× | 99.20 → 20.75 | 217.95 → 75.15 |
| wide | 4 KiB | 8 | 65,853 → 269,004 | 4.09× | 16/16 | 3.04× / 4.86× | 108.50 → 21.30 | 427.80 → 98.60 |
| warm | 64 KiB | 8 | 43,312 → 73,678 | 1.80× | 16/16 | 1.80× / 1.80× | 174.35 → 94.55 | 338.00 → 249.35 |
| warm | 1 MiB | 8 | 4,013 → 4,839 | 1.09× | 13/16 | 1.12× / 1.09× | 1,663.00 → 1,406.45 | 3,609.60 → 3,210.45 |
| fill | 4 KiB | 8 | 5,041 → 15,288 | 2.83× | 16/16 | 3.54× / 2.40× | 1,327.00 → 372.20 | 10,663.75 → 4,840.85 |
| mixed | 4 KiB | 8 | 16,715 → 49,394 | 2.78× | 16/16 | 2.19× / 2.84× | 111.95 → 65.20 | 328.60 → 197.30 |

The 1 MiB split-store gain was modest and varied across pairs. Measure the
payload mix and restart frequency before changing an existing cache. Automatic
selection preserves occupied file directories. To compare on a deployed
workload, use fresh private directories for the same backing generation and
do not reactivate stale copies after a delete.

## Reproduce one set

Run from the workspace root. On a Mac with mbx installed, check that
`command -v cargo` resolves to the mbx shim first.

```sh
./scripts/cargo-shared build --release --locked \
  -p mount-rs-block-cache -p mount-rs-host --features mount-rs-block-cache/blob \
  --example cache_profile --example disk_cache_workloads
. ./scripts/cargo-shared-env.sh
examples="$CARGO_TARGET_DIR/release/examples"
"$examples/cache_profile" layouts 8 > /tmp/blob-layouts.csv
python3 docs/benchmarks/cache-layout/compare.py \
  "$examples/disk_cache_workloads" "$examples/disk_cache_workloads" \
  --defaults --passes 8 > /tmp/split-layouts.csv
```

The checked-in CSVs add a run column and normalize the pair number to `pair`.
The split-store CSV keeps the common fields from the original run and the
repeat. `portable` forces per-key files, `default` selects the production
budget. The original run used the same case options via an external driver.
Both sets were checked against `compare.py`'s expected traffic counts.
