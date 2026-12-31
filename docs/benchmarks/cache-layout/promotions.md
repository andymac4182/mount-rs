# Keeping reusable blocks in RAM

At `b5c9009e` the optional [verified payload cache](../../../crates/mount-rs-block-cache/src/disk_cache/hot.rs)
reserves bytes before it copies a block. A read still skips promotion
when the queue is busy. Reducing the time spent holding that queue
lets more reads populate it without waiting. An in-flight copy counts
against the shared limit and cannot be evicted or admitted twice.
Deleting or replacing the entry drops its payload along with the old
generation.

On a 256-key scan of 64 KiB blocks, the new policy raised the median
paired read rate by 44% on Linux and 34% on macOS. CPU time fell by 20%
and 26% respectively. This workload uses twice the RAM allowance. With
only 25 resident keys there was little to gain. The 4 KiB Linux warm
case lost 4% in the paired comparison. These results apply only when
`hot_bytes` is enabled. See the [storage comparison](results.md) for
measurements with RAM promotion disabled.

## What changed

1. **Copying.** The control held the queue through allocation and copying.
   The first [Linux](promotion-linux.csv) and [Mac](promotion-mac.csv)
   trials tested speculative copying before admission (`copy`), publishing
   a one-time cell (`once`) and reserving space while the entry's data
   slot remained empty (`reserve`). In three sweeps of 1,024 small
   blocks on Linux, reserving cut the median repeat count from 681.5 to
   35. But on the 256-key scan it admitted blocks aggressively enough to
   reduce throughput by 13%. Copying before admission also wasted work
   on rejected blocks.
2. **Eviction.** The second [Linux](policy-linux.csv) and
   [Mac](policy-mac.csv) trials tested releasing the queue only when
   there was space (`room`), deferring at the first recently used or
   pending victim in a queue longer than 32 (`probe`), requiring four
   observations before replacing a live entry on those queues (`count`)
   and combining the latter two (`shield`). Deferring helped the 256-key
   scan but cost 11% on Linux and 17% on macOS when the working set moved.
3. **Reuse.** A verified disk hit already updates the entry's access
   sequence. Subtracting the previous value estimates the gap between
   accesses on that drive, with no extra clock or map. If the gap exceeds
   the number of slots in a full queue, the scan stops at the first
   recently used or pending block and defers admission. A quickly reused key or a single-slot queue can still
   search for a victim, up to 32 steps. Slots can have different sizes,
   drives share the queue and concurrent reads may finish out of order.
   The gap is a heuristic and never affects data validity.

The last [Linux](gap-linux.csv) and [Mac](gap-mac.csv) trials compare
the original queue (`current`), fixed deferral (`probe`), adaptive
deferral plus reservation (`gap`, selected) and adaptive deferral with
the copy still inside the lock (`lean`). The control uses the cache
in `f854c8e7`. The final implementation factors out reservation and
preserves the hybrid-only check. Every trial used hybrid storage.

The largest tail cost was in some Linux bursts. For three passes over
1,024 keys, the median run p99 increased from 173 to 247 µs even as
the rate improved. In continuous traffic each client can start its
next read without waiting for others. On the Mac the
256-key continuous run made more repeat disk hits and the throughput
difference was small. An operator prioritizing tail latency should test
the actual concurrency and working set before enabling this tier.

| Platform and access pattern | Repeat disk hits, before → after | Read rate | Faster pairs | p99 duration | CPU time |
|---|---:|---:|---:|---:|---:|
| Linux, 4 KiB, 1,024 keys | 720.5 → 36.5 | 1.13× | 10/12 | 1.38× | 0.97× |
| Linux, 64 KiB, switching sets | 1,726.5 → 1,256.5 | 1.07× | 8/12 | 1.27× | 0.91× |
| Linux, 64 KiB, skew | 1,118 → 688 | 1.15× | 10/12 | 0.95× | 0.86× |
| Linux, 64 KiB, 96 keys | 59.5 → 1.5 | 0.99× | 6/12 | 1.34× | 0.94× |
| Linux, 64 KiB, 256 keys | 4,267 → 2,970 | 1.44× | 11/12 | 0.91× | 0.80× |
| Linux, 64 KiB, 192 keys | 2,873.5 → 2,015 | 1.15× | 9/12 | 1.18× | 0.80× |
| Linux, 4 KiB, 4,096 keys | 9,153 → 6,331.5 | 1.21× | 12/12 | 0.95× | 0.91× |
| Linux, 64 KiB, 144 keys | 1,023 → 763.5 | 1.21× | 9/12 | 1.35× | 0.90× |
| Linux, 64 KiB, 256 continuous | 457.5 → 439.5 | 1.06× | 8/12 | 0.86× | 1.00× |
| Linux, 64 KiB, 25 keys | 21.5 → 1 | 0.98× | 4/12 | 0.84× | 0.99× |
| Linux, 4 KiB, 25 keys | 10 → 1 | 0.96× | 3/12 | 1.03× | 0.98× |
| macOS, 4 KiB, 1,024 keys | 406.5 → 76 | 1.12× | 7/12 | 1.09× | 0.98× |
| macOS, 64 KiB, switching sets | 1,370.5 → 1,266 | 1.08× | 9/12 | 0.94× | 0.95× |
| macOS, 64 KiB, skew | 1,066.5 → 688 | 1.31× | 10/12 | 0.84× | 0.83× |
| macOS, 64 KiB, 96 keys | 29.5 → 1.5 | 1.22× | 12/12 | 0.90× | 0.91× |
| macOS, 64 KiB, 256 keys | 4,648.5 → 2,968.5 | 1.34× | 12/12 | 0.98× | 0.74× |
| macOS, 64 KiB, 192 keys | 3,154.5 → 2,015 | 1.43× | 10/12 | 1.20× | 0.78× |
| macOS, 4 KiB, 4,096 keys | 8,671.5 → 6,279 | 1.16× | 8/12 | 0.96× | 0.97× |
| macOS, 64 KiB, 144 keys | 1,072 → 743.5 | 1.12× | 7/12 | 1.08× | 0.88× |
| macOS, 64 KiB, 256 continuous | 360.5 → 447 | 1.03× | 8/12 | 0.93× | 1.01× |
| macOS, 64 KiB, 25 keys | 7.5 → 0.5 | 1.01× | 7/12 | 0.90× | 0.99× |
| macOS, 4 KiB, 25 keys | 10 → 2 | 1.07× | 7/12 | 0.98× | 0.95× |

## How to read the experiment

Each pass starts a new process and a fresh disk cache. The
[workload example](../../../filesystems/mount-rs-host/examples/disk_cache_workloads.rs)
preloads the persistent tier, then byte-checks the timed reads. Four Tokio
threads, four I/O permits, four fill slots, 128 descriptors and an 8 MiB
payload allowance were common to all trials. The allowance holds 2,008
records of 4 KiB or 127 records of 64 KiB after including 80 bytes per
record. No read reached the backing store. The SQLite pager and OS page
cache can satisfy a disk-cache hit.

A **repeat disk hit** is a timed read beyond the first read of each key
that still had to go through SQLite or the segment reader. Compute it as
`reads - keys - hot_hits`. It includes concurrent hits that raced a
promotion. It does not count physical device requests. The table reports
medians of this count for each version. The ratios are medians of
candidate divided by control within each of twelve pairs. Higher read
rates, shorter p99 times and lower CPU times are better. Each process
contributes one p99. CPU time includes startup, preload and teardown
(child usage on macOS, cgroup usage on Linux). It gives very little
information about short read bursts in isolation.

The order rotates by one version each pass and reverses after six.
These are the same shared M1 Pro and two-CPU, 2 GiB Linux VM as in the
[main comparison](results.md). Compare within each experiment. Scheduling
and memory pressure varied over time.

## Access sequences

The trials used a temporary driver that set the example's round count to
`reads / clients` in the CSV. For the uniform scans, 32 clients each read
key `((round * 32 + client) * 619) % keys` with zero-based indices.
The 1,024-key and 96-key cases make three passes. The 144-key case makes
40 passes, the 192-key case 32, the 256-key case 24 and the 4,096-key
case four. The continuous case sets `CACHE_STREAM=1`. The others use
a barrier before each round.

Two extra patterns use 32 clients, 256 keys and 192 rounds.

- In the switching case all clients move together to a different set of
  64 blocks every 16 rounds. Key number is
  `64 * ((round / 16) % 4) + ((round * 32 + client) * 619) % 64`
  with integer division.
- In the skewed case clients 0–23 read their own key. Clients 24–31 scan
  the other keys using `24 + ((round * 8 + client - 24) * 619) % 232`.

The 25-key warm tests use one fixed key per client and either 400
rounds (64 KiB) or 1,200 (4 KiB). The first experiment also includes a
64-client burst of three reads each with distinct keys per client.

Across the three experiments, all 2,784 samples completed a total of
24,710,400 timed reads. The admission experiments drew on
[S3-FIFO's analysis of objects read only once](https://s3fifo.com/)
and [Caffeine's comparison of admission policies](https://github.com/ben-manes/caffeine/wiki/Efficiency).
The implementation keeps one byte-bounded second-chance queue with
weak references and a bit marking recent use.
