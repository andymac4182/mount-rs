# How much of the cache should SQLite read at startup?

We kept **8 KiB pages and no extra index**. Larger pages helped restart
for small blocks, but cost more WAL writes and slowed down scans beyond
the SQLite page cache. The extra index helped a sparse first read and
made a full sweep slower. See the [release measurements](results.md)
for the comparison with the original file layout.

Reopening a hybrid cache scans the keys, sizes and segment pointers
needed to rebuild its in-memory directory. A scan that visits the table
also brings in pages containing the small blocks. Skipping those pages
can help the first request and hurt the next thousand.

We tried a separate directory using a SQLite
[expression index](https://www.sqlite.org/expridx.html). SQLite
[can reuse computed values from the index](https://www.sqlite.org/releaselog/3_40_0.html).
The prototype added this index to the regular table definition.

```sql
CREATE INDEX IF NOT EXISTS blocks_directory
ON blocks(k, length(v), CASE WHEN length(v) = 32 THEN v END);
```

The row ID is already available in the index. The expression includes
the 32-byte pointer for a segment record and omits inline payloads.
`EXPLAIN QUERY PLAN` confirmed a covering index scan on both opens of
each indexed prototype. Without the extra index SQLite scanned the
table. We left the [recovery query](../../../crates/mount-rs-block-cache/src/disk_cache/hybrid.rs)
unchanged. It has no ordering clause, so switching plans can also change
which entries survive a reduced budget at restart.

## From open to first sweep

We built five variants from `0a5527f1` in release mode on arm64 Linux
with Rust 1.100.1. All used the same 12 MiB pager target. `current`
uses 8 KiB pages. `page4` and `page16` change only `PRAGMA page_size`
for a fresh scope. `cover` adds the index to `current`, and `both` adds it
to `page16`. The guest had two CPUs and 2 GiB of RAM on a shared M1 Pro.
Other builds were running. Eight passes rotated the order by one,
then reversed the rotation order within each pass for the second half.

Each run used the [reopen example](../../../filesystems/mount-rs-host/examples/disk_cache_reopen.rs)
with a syncing local backing store. We measured the main database file
after checkpointing, requested page eviction on the cache files, then
timed reopening and one verified read of key number `keys / 2`. We
followed that request with the two normal 25-client sweeps, including
the same key. Each sweep read 1,024 × 4 KiB or 512 × 64 KiB. The
application RAM tier was off. All 80 runs had zero backing misses and
exactly `1 + 2 * keys` verified hits. The host could retain pages.

[Raw restart measurements](catalog-restart.csv) include the second sweep.
Cells are medians. First includes open, and total includes open, first
read and the full first sweep. The speedup column is the median of
control time divided by candidate time **within each pass**. Wins
count faster totals. Database sizes exclude the payload segments.

| Block | Variant | DB KiB | Open ms | First ms | Sweep reads/s | Sweep p99 ms | Total ms | Speedup | Wins |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 4 KiB | current | 8,296 | 29.90 | 30.03 | 152,220 | 0.50 | 39.16 | — | — |
| 4 KiB | cover | 8,400 | 8.14 | 8.79 | 12,842 | 9.23 | 92.53 | 0.36× | 0/8 |
| 4 KiB | page16 | 5,616 | 11.07 | 11.22 | 179,822 | 0.40 | 17.67 | 1.59× | 8/8 |
| 4 KiB | page4 | 4,702 | 57.74 | 58.43 | 11,834 | 11.52 | 164.51 | 0.26× | 1/8 |
| 4 KiB | both | 5,712 | 5.54 | 5.83 | 53,376 | 2.88 | 25.55 | 1.54× | 5/8 |
| 64 KiB | current | 120 | 4.00 | 4.59 | 17,339 | 9.31 | 34.78 | — | — |
| 64 KiB | cover | 192 | 5.44 | 5.77 | 14,533 | 11.05 | 40.01 | 0.85× | 3/8 |
| 64 KiB | page16 | 160 | 4.88 | 7.09 | 19,187 | 9.74 | 32.00 | 0.93× | 3/8 |
| 64 KiB | page4 | 108 | 3.15 | 3.67 | 15,424 | 11.47 | 39.58 | 0.99× | 4/8 |
| 64 KiB | both | 240 | 3.36 | 3.66 | 16,558 | 9.30 | 34.52 | 0.91× | 3/8 |

The index reduced time to the first 4 KiB block from 30.03 to 8.79 ms.
It lost every comparison through the first sweep. The sweep p99 rose
from 0.50 to 9.23 ms. This is consistent with deferring page loads
until clients request the payloads. The 16 KiB pages without an extra
index helped all eight 4 KiB totals and cut the database size by 32%.
They won just three of eight totals for the segment-backed 64 KiB data.

## Steady traffic

[The workload measurements](linux-catalog.csv) cover 5,680,000 verified
reads across 280 runs with the same five variants and eight rotated passes.
Each cell gives median reads/s and median per-run read p99 in ms. Compare
columns within a row. A busy host affected the absolute rates.

| Workload | `current` | `cover` | `page16` | `page4` | `both` |
|---|---:|---:|---:|---:|---:|
| 4 KiB warm | 48,290 / 2.09 | 75,654 / 1.55 | 74,043 / 1.37 | 71,979 / 1.47 | 65,599 / 1.97 |
| 4 KiB 4,096 keys | 99,016 / 1.12 | 103,075 / 0.84 | 58,944 / 1.92 | 94,974 / 1.27 | 57,862 / 2.39 |
| 4 KiB mixed | 21,961 / 0.90 | 21,813 / 0.94 | 23,515 / 1.01 | 24,165 / 0.68 | 17,711 / 1.22 |
| 4 KiB distinct misses | 5,811 / 29.84 | 4,381 / 52.15 | 4,301 / 55.22 | 4,543 / 31.99 | 4,186 / 43.31 |
| 16 KiB continuous | 75,930 / 1.28 | 73,503 / 1.49 | 69,776 / 1.38 | 71,286 / 1.18 | 76,376 / 1.23 |
| 16 KiB mixed | 13,045 / 1.97 | 11,458 / 1.65 | 12,412 / 0.86 | 11,870 / 2.34 | 12,653 / 1.77 |
| 64 KiB mixed | 10,981 / 3.11 | 10,512 / 4.11 | 8,556 / 4.17 | 9,533 / 4.26 | 11,240 / 3.46 |

Compared within each pass, 16 KiB pages delivered 1.50× the warm 4 KiB
rate, yet just 0.68× on the 4,096-key scan, losing all eight pairs.
Distinct misses ran at 0.78× and p99 was higher in all eight. The
16 KiB mixed case split four pairs each. Mixed 64 KiB throughput fell
to 0.89×. The warm 4 KiB runs fit in the 12 MiB pager target for all
variants. The wide runs exceeded it.

For the [workload example](../../../filesystems/mount-rs-host/examples/disk_cache_workloads.rs)
use `hybrid`, four workers and fill copies, 25 clients and no RAM tier.
Set `CACHE_BLOCK_BYTES` and `CACHE_SIZE` to the row size. In table order
use `CACHE_REPEAT` values 4, 4, 6, 3, 3, 4 and 3. The 4,096-key row uses
`wide` with `CACHE_KEYS=4096`, the distinct misses use `fill`, the
16 KiB continuous row uses `warm`, and the others use their row names.
Set `CACHE_STREAM=1` for the wide and continuous rows only. Each mixed
row includes one distinct put per five reads. The driver verified
backing traffic and eviction counts.

## Write volume

The [WAL measurement](wal_bytes.py) isolates the SQLite work. Run it
with `python3 docs/benchmarks/cache-layout/wal_bytes.py`. It uses a new
temporary database for each case. The [results](wal-bytes.csv) used
Python's SQLite 3.53.4. A second run produced identical byte counts.

We populated 1,024 rows, checkpointed, then replaced the oldest 384 with
new keys, deleting each victim before inserting its replacement. We used
the cache schema, 64-character hex keys and the same record lengths.
A 64 KiB block contributes a 32-byte locator. Only for this byte count
we suppressed automatic checkpoints to prevent the WAL reusing space.
We checked the resulting file length against the frame count and
[SQLite's WAL format](https://www.sqlite.org/fileformat.html#walformat).
The figures exclude checkpoint writes, backing storage, segment writes,
filesystem amplification and device caching.

Each cell gives KiB appended to the WAL per replacement with one or
three changes per transaction. The three-change case models the default
limit of three simultaneous fills.

| Block | 4 KiB pages | 8 KiB pages | 16 KiB pages |
|---|---:|---:|---:|
| 1 KiB | 25.1 / 17.1 | 43.4 / 27.8 | 72.2 / 40.7 |
| 4 KiB | 30.1 / 19.2 | 61.2 / 33.7 | 96.1 / 57.2 |
| 8 KiB | 34.1 / 23.2 | 59.0 / 36.2 | 109.5 / 57.2 |
| 16 KiB | 42.2 / 31.3 | 67.0 / 44.2 | 116.1 / 65.8 |
| 64 KiB | 17.2 / 11.3 | 32.4 / 19.4 | 62.2 / 31.4 |

The 16 KiB setting reduced the 4 KiB database footprint but increased
WAL bytes by 57–70% for those replacements. For 8 KiB blocks it also
grew the database from 9,328 to 16,512 KiB. The smallest pages reduced
WAL volume but were expensive during the first sweep after restart.
