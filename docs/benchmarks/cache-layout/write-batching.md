# Grouping disk cache writes

At `faa24a86`, a 64 KiB fill waited for exclusive access, dispatched a
blocking task, wrote to a segment, then waited on a second thread for one
locator transaction. More concurrent requests increased time in the queue.
A single SQLite owner per drive already grouped the smaller writes.

Two experiments kept the same data checks, capacity, completion semantics
and worker limits. Both used release builds with 25 clients, four worker
permits and four fill slots. Six passes rotated the three implementations
then reversed their order. Each sample used a fresh cache. A fill pass got
2,000 distinct 64 KiB blocks from a memory provider, inserted all of them and
evicted 1,936. Mixed traffic read 25 warm keys and issued a distinct put for
every five reads, with no backing reads. The application RAM tier was off.

Cells show median reads/s and median read p99 in milliseconds. A mixed
rate includes waiting for puts at the round barrier. Its p99 measures the
reads alone. A paired speedup uses the median of the ratios **within each
pass**, so it can differ from the ratio of the table medians. Host load and
scheduling varied substantially, even for the unchanged controls.

## Inline threshold or grouped segment writes

[SQLite's BLOB measurements](https://www.sqlite.org/intern-v-extern-blob.html)
motivated testing a larger inline threshold. SQLite compared BLOBs to
individual files. Here the segment is already open. Putting the whole
block in the database also sends its bytes through the
[write-ahead log](https://www.sqlite.org/wal.html).

- `base64` used the previous blocking path and a 16 KiB inline cutoff.
- `sql64` raised the inline cutoff to 64 KiB.
- `group64` kept the cutoff. The SQL thread appended queued medium blocks
  and committed their locators, evictions and inline writes together.
  The earlier [one-at-a-time experiment](performance.md#running-segment-writes-on-the-sqlite-thread)
  held exclusive access for each append, preventing that grouping.

| System and workload | Previous | 64 KiB inline | Grouped segments | Grouped paired gain | Wins |
|---|---:|---:|---:|---:|---:|
| macOS, 64 KiB fill | 1,749 / 32.83 | 2,323 / 40.99 | 2,744 / 51.43 | 1.46× | 4/6 |
| macOS, 64 KiB mixed | 4,510 / 2.18 | 6,853 / 11.65 | 9,042 / 3.94 | 1.67× | 5/6 |
| Linux, 64 KiB fill | 1,288 / 27.97 | 2,048 / 39.59 | 3,517 / 15.11 | 2.10× | 6/6 |
| Linux, 64 KiB mixed | 4,901 / 4.62 | 6,940 / 2.98 | 7,229 / 5.00 | 1.47× | 5/6 |

The grouped path reduced Mac process CPU per distinct 64 KiB read from
219 to 183 µs, including setup. The larger inline version used 250 µs.
At 32 KiB, inline won all six Mac fill pairs against the previous path,
while grouping achieved the best Linux rate. The implementation keeps
the 16 KiB layout. See the [macOS](group-ab.csv) and [Linux](linux-group.csv)
samples, including 6,000 reads and 1,200 puts per mixed pass.

## Sharing one worker permit

The second series compared the previous implementation and the grouped
version to `shared64`. Each queued fill kept its own copy slot, fill
admission and invalidation guard. Up to 32 SQL requests could share a
worker permit because the database owner executes them serially.
This left more permits for file reads. Each mixed pass here made 10,000
reads and 2,000 puts. See the [macOS](shared-ab.csv) and
[Linux](linux-shared.csv) samples.

| System and workload | Previous | Grouped | Grouped and shared | Shared vs previous, paired | Wins |
|---|---:|---:|---:|---:|---:|
| macOS, 4 KiB mixed | 31,983 / 2.25 | 32,538 / 2.72 | 45,148 / 0.54 | 1.35× | 6/6 |
| macOS, 64 KiB mixed | 5,436 / 5.22 | 6,298 / 8.98 | 6,377 / 5.21 | 1.17× | 3/6 |
| macOS, 64 KiB fill | 1,208 / 52.03 | 1,576 / 46.17 | 3,083 / 24.64 | 1.85× | 5/6 |
| Linux, 4 KiB mixed | 13,714 / 0.60 | 16,170 / 0.66 | 19,207 / 0.63 | 1.33× | 6/6 |
| Linux, 64 KiB mixed | 4,949 / 4.67 | 7,420 / 3.97 | 6,701 / 5.54 | 1.57× | 4/6 |
| Linux, 64 KiB fill | 1,936 / 24.70 | 3,515 / 18.77 | 2,960 / 28.40 | 1.52× | 6/6 |

Sharing consistently helped mixed small reads against the previous path.
Grouping alone had lower Linux 64 KiB tails in this series. Four KiB fill
rates changed little on either system. These are implementation trials.
See [the final comparison](results.md) for the complete cache against the
original file layout and the details of each system.

## Bounding cleanup work

A final [macOS trial](refine-ab.csv) kept the shared permit in all three
builds. The control (`unmerged`) scheduled a cleanup check for each append
above the threshold. `compact64` allowed only one pending compaction per
drive. `slim64` also boxed fill messages to shrink the queue's read messages.

The single pending request bounds the work that one transaction can schedule.
At 64 KiB it produced a 1.24× median paired mixed rate with three wins and
a 0.89× fill rate with two wins. Median fill p99 rose from 28.78 to 52.11 ms.
Cleanup never ran on the 4 KiB warm control, yet its rates varied by 36%
between builds. This series supports a bound on pending work, with limited
evidence for a throughput change. The boxed variant lost all six 4 KiB mixed
pairs against the control. The selected code uses one pending cleanup and
keeps fill messages inline.
