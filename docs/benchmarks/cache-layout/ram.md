# Choosing a RAM tier for a hybrid cache

Use one RAM allowance to start. Choose the shared hybrid tier when many
volumes compete for memory and their frequently reused blocks fit its 64 KiB
limit. Choose per-volume `block_cache` for larger blocks, immediate write-through
hits, idle eviction or independent limits. Both use the
[local block cache crate](../../../crates/mount-rs-block-cache/README.md).
The per-volume cache can work alone. Combining them can keep two copies
of the same bytes.

## Shared and per-drive reads

A shared hot hit previously copied a complete block before returning a small
range. It now copies just the requested bytes and can pin whole blocks for a
file snapshot. All pins must succeed before they count as hits. Eviction can
release the cache's reference while a reader finishes using its own reference.

The [layer samples](ram-layers.csv) compare the old read path at `d74cfc17`
with the new path. Both builds used the consolidated crate, configuration and
benchmark. The baseline kept the old RAM and disk implementations with the
option definitions moved. This isolates read changes from the crate move.

Eight alternating pairs per case ran on a shared 16 GiB M1 Pro with macOS
27.0 and Cargo 1.95.0. Each process started with fresh temporary storage,
the same hybrid layout, four disk permits, four fill slots and 128 retained
descriptors. Both RAM policies had **8 MiB** available. The per-drive case
used the same disk cache with shared hot RAM off. The disk control disabled
both RAM options. SQLite and the OS could keep pages in memory.

| Read | Shared before, reads/s | Shared now, reads/s | Paired speedup | Shared p99, µs before → now | Per-drive now, reads/s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Whole 4 KiB | 2,950,240 | 5,630,080 | 1.89× | 1.96 → 0.98 | 10,363,192 |
| 4 KiB range in 64 KiB | 777,406 | 5,965,459 | 7.85× | 17.58 → 1.04 | 9,891,794 |
| Whole 64 KiB, shared when possible | 620,218 | 1,679,976 | 2.77× | 7.71 → 0.73 | 1,914,694 |
| 4 KiB range in 1 MiB | 5,985 | 5,613 | 0.96× | 5,642 → 6,500 | 7,019,953 |

Rates and percentiles are medians of the individual runs. Speedup is the
median of the eight within-pair ratios. The first three cases improved in
every pair. **The last case bypasses shared RAM** and still verifies the
whole disk record. For frequently reused large blocks, keep the per-drive
cache. Its short 2,500-read run illustrates the benefit of residency and
is sensitive to scheduling.

The [example](../../../crates/mount-rs-block-cache/examples/cache_layers.rs)
warms every key twice, then releases 25 clients on four Tokio workers.
Each client reuses one key and yields every 32 reads. There are 25 keys,
or four for 1 MiB blocks. Range offsets vary. Each shared read requests
one complete extent and falls back to `get` if pinning fails. Throughput
includes checking the returned bytes. Timings for p99 stop before that
check. The main series verified 50,040,000 reads without a backing miss.

- Rotating through every key on each client still improved range reads by
  6.42× and whole 4 KiB reads by 1.74×. Remembering the last short ID's
  filename per thread never substitutes for consulting the live index.
- In the separate 12-pair `small-check` series, repeated 4 KiB reads improved
  by 1.93× and rotating reads by 1.63×. Each improved in all 12 pairs.
  With RAM off each version won six pairs. These results measure warm
  application reads and do not establish a physical disk speedup.

To reproduce the main cases, run each command in a fresh process. Repeat
`hot` with `CACHE_ROTATE=1` for the rotating cases. For the small check set
`CACHE_REPEAT=8` on shared RAM and keep the disk control at one.

```sh
./scripts/cargo-shared build --locked --release -p mount-rs-block-cache -p mount-rs-host --example cache_layers --example disk_cache_workloads
. ./scripts/cargo-shared-env.sh
bin="$CARGO_TARGET_DIR/release/examples/cache_layers"
for mode in hot ram disk; do
    repeat=4
    if [ "$mode" = disk ]; then repeat=1; fi
    for workload in small range share; do
        CACHE_REPEAT="$repeat" "$bin" "$mode" "$workload"
    done
    CACHE_REPEAT=1 "$bin" "$mode" large
done
```

### Wider traffic

The [traffic samples](ram-traffic.csv) use the host example described below.
The `main` series repeated eight alternating pairs. The warm and mixed cases
synchronize every round, so their rates include scheduling and waiting for
the slowest client. Scans synchronize the start only. All cases verify bytes.

| Case | Baseline reads/s | Unified reads/s | Paired speedup | Faster pairs |
| --- | ---: | ---: | ---: | ---: |
| 4 KiB synchronized, no hot RAM | 347,248 | 361,860 | 1.03× | 6/8 |
| 4 KiB synchronized, 8 MiB | 1,205,413 | 1,223,210 | 1.04× | 6/8 |
| Mixed, 8 MiB | 67,878 | 71,297 | 1.08× | 5/8 |
| 16 MiB scan, 32 MiB | 993,740 | 1,154,707 | 1.13× | 7/8 |
| 32 MiB scan, 32 MiB | 449,915 | 477,633 | 1.06× | 7/8 |
| Single pass, 8 MiB | 258,163 | 253,554 | 1.06× | 6/8 |

A single pass has no RAM reuse. In a separate, more variable eight-round
`one-pass-check`, the unified version was slower in six rounds with a
median ratio of 0.89×. A variant taking one owned gate guard and doing
a single lookup also reached 0.89×. Omitting the filename memo reached
0.86×. One `no-key-memo` process was sampled to investigate stalls.
The `pager-check` series used 1,024 keys, 80,000 reads and 0 or 1 MiB
of hot RAM. The new path reached 1.04× and 1.06× respectively. Shared
host load varied substantially. Treat the small differences and single
pass as inconclusive.

To reproduce the main traffic series with the commands below, set
`CACHE_REPEAT` to 8 for disk-only warm reads, 10 for warm reads with RAM,
4 for mixed, 3 for the 16 MiB scan, 2 for the 32 MiB scan and 1 for the
single pass. Use the RAM size shown in each row.

## Shared RAM sizing

Six balanced passes on an M1 Pro running macOS used the hybrid backend at
`7d9c2987` with the example's fixed 8 MiB allowance made configurable.
The [raw samples](ram-sizing.csv) give the individual runs. The table
reports median verified reads per second. Each cell used a fresh process
and cache directory per pass. There were 25 clients, four Tokio workers,
four disk permits, four fill permits and a budget of 128 retained descriptors.
Preloading through backing reads filled the disk cache without promoting
the test data to RAM. The OS and SQLite could cache pages. All measured
reads avoided the backing store.

| Shared RAM | 25 repeated 4 KiB blocks | 16 MiB scan | 32 MiB scan | Mixed | One pass |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0 MiB | 242,597 | 232,710 | 64,555 | 43,400 | 193,666 |
| 8 MiB | 1,088,092 | 314,893 | 63,947 | 40,521 | 210,837 |
| 16 MiB | 960,177 | 606,830 | 85,594 | 54,760 | 224,407 |
| 24 MiB | 931,360 | 711,495 | 114,889 | 57,284 | 217,040 |
| 32 MiB | 1,054,958 | 709,614 | 324,271 | 38,273 | 208,686 |
| 64 MiB | 978,658 | 696,484 | 308,702 | 47,829 | 156,099 |

The repeated reads and mixed load synchronized clients each round. Mixed
issued one distinct put per five reads and includes the time spent waiting
for writes. Scans synchronized the start and ran continuously. The 16 MiB
scan read 4,096 4 KiB blocks over 20,000 requests. The 32 MiB scan read
512 64 KiB blocks over 10,000 requests. The single pass read 10,000 distinct
4 KiB blocks once. Each verified promotion costs the payload plus 80 bytes,
so matching the nominal data size can still leave some keys out.

- **Repeated small reads** reached 99.9% RAM hits with 8 MiB. Mixed traffic
  had 99.6% RAM hits with both 8 and 32 MiB. Each size won three mixed
  comparisons.
- **Both scans** were faster with 32 MiB than with 8 MiB in all six pairs.
  On the larger scan the hit rate rose from 3.5% to 94.1%. Its median p99
  changed little, from 873 to 851 microseconds. The first sweep still
  needed disk reads.
- **One pass** had no RAM hits. Raising the budget from 8 to 32 MiB raised
  median process peak RSS from 34 to 58 MiB. Neither this result nor the
  mixed run supports raising every budget.

To reproduce individual cells, build once and repeat the following cases with
`CACHE_HOT_MIB` set to 0, 8, 16, 24, 32 and 64. The `tiered` example defaults
to 8 MiB. The server's optional hot tier starts disabled.

```sh
./scripts/cargo-shared build --locked --release -p mount-rs-host --example disk_cache_workloads
. ./scripts/cargo-shared-env.sh
bin="$CARGO_TARGET_DIR/release/examples/disk_cache_workloads"
export CACHE_HOT_MIB=32 CACHE_CLIENTS=25
CACHE_SIZE=4096 CACHE_REPEAT=3 "$bin" tiered warm
CACHE_SIZE=4096 CACHE_REPEAT=3 "$bin" tiered mixed
CACHE_STREAM=1 CACHE_KEYS=4096 CACHE_REPEAT=2 "$bin" tiered wide
CACHE_STREAM=1 CACHE_KEYS=512 CACHE_BLOCK_BYTES=65536 "$bin" tiered wide
CACHE_STREAM=1 CACHE_KEYS=10000 "$bin" tiered wide
```
