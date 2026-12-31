# Mixed requests on independent drives

These release builds used Rust 1.95.0 on a ten-core Apple Silicon host
running macOS. The [Linux checks](#linux) ran inside a separate guest.
The [performance report](../../request-performance.md#mixed-requests-on-separate-drives)
defines the workloads and reproduction commands. The load generator shares
the machine with the server. IOPS counts completed application operations.
Each process uses temporary storage. The results exclude client setup,
post-run checks and shutdown from timed throughput.

[Further allocation checks](allocation-checks.md) compare
the Rust counters with the macOS allocator and process RSS.
They also cover [refilling a queue during a write batch](allocation-checks.md#bounding-a-write-batch-while-the-queue-refills)
under 32 writers. The [NFS connection tests](nfs-clients.md)
measure registration, memory and cleanup with 1,000 live TCP clients.

## Paired checkpoints for small drives

### More writers on one path and 1000 independent drives

The local journal reached **19,825 HTTP operations/s**
versus **1,132** for the original server defaults and
**3,141** with SQLite WAL. Dividing median rates gives
**17.51×** for the journal. The per-round gains ranged from
15.39× to 24.02×. None of the six full runs reached 25×. Only the sixth
reached 25× in the first two seconds. The speed check failed.
All [18 runs](journal-pressure-screen.csv) completed. We verified 1,944,000 responses,
18,000 drive reopens and 108,000 cross-drive denials.

This release is `watchbusy`. We tested the [wider writer queue](allocation-checks.md#allowing-more-writers-after-a-quiet-read-interval)
under the usual 2 MiB pack limit, which keeps same-path publication
serialized. The single-file [32-writer comparison](allocation-checks.md#thirty-two-writers-on-the-updated-journal)
uses an uncapped pack. The server uses the same storage code as
`waitopen`. The measured source excludes unrelated NFS and cluster
test changes. We verified the HTTP source and used the same client
as for the preceding comparison.

These are macOS loopback results. We rotated the original
server from `d472ed845cce` and the WAL and journal profiles
of one new release binary. Each profile started first 2 times.
The 36 cycles on each of 1,000 drives used the same eight
paths and a rotating sequence of PUT, GET and DELETE requests.
There were 700 clients at 4 KiB, 200 at 16 KiB and 100 at
128 KiB. Setup allowed 32 concurrent clients. We used
[setting C](#selecting-cache-and-reuse-settings), including
the 2 MiB block limit, 64 KiB chunks, 64 KiB reuse threshold,
paired checkpoints, a 128 KiB GET buffer and at most 12
cached blocks or 768 KiB per drive.

| Server | HTTP ops/s | First 2 s | With setup | Seconds | p99 ms | PUT / GET / DELETE p99 ms | End RSS MiB | Threads |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Original | 1,132 | 1,128 | 965 | 95.42 | 3,972.08 | 4,544.09 / 536.71 / 3,863.20 | 708.8 | 2,011 |
| SQLite WAL | 3,141 | 3,605 | 2,335 | 34.38 | 1,283.70 | 1,551.14 / 4.75 / 859.21 | 590.7 | 31 |
| Local journal | 19,825 | 23,063 | 14,214 | 5.45 | 277.01 | 353.04 / 35.71 / 276.97 | 298.6 | 35 |

These are medians. The [setup-inclusive rate](journal-pressure-screen-intervals.csv)
includes startup and work before measurement. The thread and
RSS readings are single samples taken after each workload.
The speed check requires every round to reach 25× for both
the timed workload and its first two seconds, when all
clients are active. Parentheses count passing pairs.

| Server vs original | Timed | Active | With setup | After active window | Both checks |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQLite WAL | 2.78× (0/6) | 3.20× (0/6) | 2.42× (0/6) | 2.75× (0/6) | 0/6 |
| Local journal | 17.51× (0/6) | 20.45× (1/6) | 14.73× (0/6) | 18.88× (0/6) | 0/6 |

| Trial | Timed gain | First 2 s gain | With setup | Remaining rate gain | Original clients with no reply | Journal clients with no reply |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 17.88× | 18.68× | 14.19× | 17.34× | 47 | 0 |
| 2 | 15.39× | 22.15× | 14.51× | 12.05× | 35 | 0 |
| 3 | 17.13× | 14.82× | 14.50× | 18.61× | 44 | 0 |
| 4 | 17.31× | 12.88× | 12.30× | 19.08× | 26 | 0 |
| 5 | 21.79× | 14.58× | 15.43× | 21.68× | 3 | 0 |
| 6 | 24.02× | 26.37× | 19.35× | 22.45× | 63 | 0 |

In the first two seconds, the journal completed at least
25 requests per client in every round. On the original server
3 to 63 clients received no reply during that interval.
Every client eventually finished. The [completion times](journal-pressure-screen-client-times.csv)
pair each drive with its original run in the same round.
We divided each original
completion time by the journal completion time to compute
[completion ratios](journal-pressure-screen-completions.csv) and [per-size counts](journal-pressure-screen-clients.csv).
No drive reached 25× in the median of its six comparisons.
In 26 of 6,000 individual comparisons, the same drive
finished at least 25× faster.

| Size | Completed pairs | At least 25× | Minimum | Median | Maximum |
| --- | ---: | ---: | ---: | ---: | ---: |
| 4 KiB | 4,200 | 23 | 11.43× | 17.06× | 26.48× |
| 16 KiB | 1,200 | 2 | 11.99× | 16.98× | 25.72× |
| 128 KiB | 600 | 1 | 14.41× | 17.52× | 25.59× |
| All | 6,000 | 26 | 11.43× | 17.13× | 26.48× |

The [host samples](journal-pressure-screen-host.csv) include other processes.
Compressed memory reached 7,481 MiB. Each journal run
had 2 to 3 host samples. Host conditions varied
between sessions. We cannot isolate the effect of a code
change by comparing separate sessions.

| Executable or script | SHA-256 |
| --- | --- |
| Original server | `340a5745b34d53da6520d0523a2bbc0a94c66c2d83a799e4dca4214320081c48` |
| watchbusy server | `958b709c7048a8c35dd03521f8d11cbbff1606d35f6b78560083198794452931` |
| drive_load | `55984f2ddf1d7854c91559d28148c36da599b4ab3b4bbb429ffb8c905aebe33f` |
| bench-http-drives.py | `bea27b2b62474dceb95d57b233c98bc2c58c0585e6e0efe51612b7a3a5d913cb` |

### Checking for shutdown during uploads

The local journal reached **33,529 HTTP operations/s**
versus **1,031** for the original server defaults and
**5,423** with SQLite WAL. Dividing median rates gives
**32.53×** for the journal. The per-round gains ranged from
28.75× to 36.37×. The journal cleared 25× in both
timing windows in five of six rounds. The first two seconds
in round two reached only 20.29×, so the speed check failed.
All [18 runs](journal-poll-screen.csv) completed. We verified 1,944,000 responses,
18,000 drive reopens and 108,000 cross-drive denials.

We timed the [revised request body reader](allocation-checks.md#waiting-for-a-request-body-during-shutdown)
with the usual HTTP/1 socket reads. This is `waitopen`,
which also releases the headers of large unconditional PUTs
before the body arrives. Storage is identical to `fullgrace`.
The release build predates the unrelated NFS changes and
cluster test changes. We verified the HTTP source and used
the same client as in the preceding comparisons.

These are macOS loopback results. We rotated the original
server from `d472ed845cce` and the WAL and journal profiles
of one new release binary. Each profile started first 2 times.
The 36 cycles on each of 1,000 drives used the same eight
paths and a rotating sequence of PUT, GET and DELETE requests.
There were 700 clients at 4 KiB, 200 at 16 KiB and 100 at
128 KiB. Setup allowed 32 concurrent clients. We used
[setting C](#selecting-cache-and-reuse-settings), including
the 2 MiB block limit, 64 KiB chunks, 64 KiB reuse threshold,
paired checkpoints, a 128 KiB GET buffer and at most 12
cached blocks or 768 KiB per drive.

| Server | HTTP ops/s | First 2 s | With setup | Seconds | p99 ms | PUT / GET / DELETE p99 ms | End RSS MiB | Threads |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Original | 1,031 | 1,271 | 926 | 104.84 | 4,352.39 | 4,972.39 / 593.19 / 4,294.04 | 759.1 | 2,011 |
| SQLite WAL | 5,423 | 7,370 | 3,830 | 19.91 | 584.95 | 599.54 / 3.94 / 327.37 | 774.2 | 31 |
| Local journal | 33,529 | 33,336 | 23,211 | 3.22 | 75.70 | 81.58 / 19.72 / 71.78 | 298.7 | 35 |

These are medians. The [setup-inclusive rate](journal-poll-screen-intervals.csv)
includes startup and work before measurement. The thread and
RSS readings are single samples taken after each workload.
The speed check requires every round to reach 25× for both
the timed workload and its first two seconds, when all
clients are active. Parentheses count passing pairs.

| Server vs original | Timed | Active | With setup | After active window | Both checks |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQLite WAL | 5.26× (0/6) | 5.80× (0/6) | 4.14× (0/6) | 5.05× (0/6) | 0/6 |
| Local journal | 32.53× (6/6) | 26.22× (5/6) | 25.06× (4/6) | 33.07× (6/6) | 5/6 |

| Trial | Timed gain | First 2 s gain | With setup | Remaining rate gain | Original clients with no reply | Journal clients with no reply |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 35.39× | 26.55× | 28.49× | 36.95× | 21 | 0 |
| 2 | 28.75× | 20.29× | 23.40× | 28.96× | 20 | 0 |
| 3 | 36.37× | 26.62× | 29.11× | 35.71× | 17 | 0 |
| 4 | 33.03× | 31.81× | 24.93× | 33.41× | 55 | 0 |
| 5 | 33.57× | 29.57× | 25.45× | 32.85× | 41 | 0 |
| 6 | 35.17× | 29.59× | 26.92× | 35.76× | 48 | 0 |

In the first two seconds, the journal completed at least
57 requests per client in every round. On the original server
17 to 55 clients received no reply during that interval.
Every client eventually finished. The [completion times](journal-poll-screen-client-times.csv)
pair each drive with its original run in the same round.
We divided each original
completion time by the journal completion time to compute
[completion ratios](journal-poll-screen-completions.csv) and [per-size counts](journal-poll-screen-clients.csv).
All 1,000 drives had a median ratio of at least 25×. Of
6,000 individual comparisons, 76 fell short.

| Size | Completed pairs | At least 25× | Minimum | Median | Maximum |
| --- | ---: | ---: | ---: | ---: | ---: |
| 4 KiB | 4,200 | 4,137 | 20.35× | 33.29× | 39.30× |
| 16 KiB | 1,200 | 1,187 | 20.87× | 33.33× | 38.44× |
| 128 KiB | 600 | 600 | 28.26× | 34.70× | 37.57× |
| All | 6,000 | 5,924 | 20.35× | 33.40× | 39.30× |

The [host samples](journal-poll-screen-host.csv) include other processes.
Compressed memory reached 7,362 MiB. Each journal run
had 1 to 2 host samples. Host conditions varied
between sessions. We cannot isolate the effect of a code
change by comparing separate sessions.

| Executable or script | SHA-256 |
| --- | --- |
| Original server | `340a5745b34d53da6520d0523a2bbc0a94c66c2d83a799e4dca4214320081c48` |
| waitopen server | `94e7797836849aa641cbea936aa7d326a462d89f90b5d1cbafe5e1b832a27009` |
| drive_load | `55984f2ddf1d7854c91559d28148c36da599b4ab3b4bbb429ffb8c905aebe33f` |
| bench-http-drives.py | `bea27b2b62474dceb95d57b233c98bc2c58c0585e6e0efe51612b7a3a5d913cb` |

### Testing the wider HTTP receive window against the original

The local journal reached **37,801 HTTP operations/s**
versus **1,045** for the original server defaults and
**5,500** with SQLite WAL. Dividing median rates gives
**36.19×** for the journal. The per-round gains ranged from
32.40× to 39.46×. The journal cleared 25× in both
timing windows in five of six rounds. The speed check failed
because the first two seconds in round four reached 23.18×.
All [18 runs](journal-window-screen.csv) completed. We verified 1,944,000 responses,
18,000 drive reopens and 108,000 cross-drive denials.

The candidate used the storage code of `fullgrace` and added
a [65,535-byte limit on each HTTP/1 read](allocation-checks.md#mixed-requests-with-the-receive-limits).
It kept the same header and upload limits. Like `fullgrace`,
it predates three unrelated NFS file changes. All runs used
the same `drive_load` client as `journalhandover`.

These are macOS loopback results. We rotated the original
server from `d472ed845cce` and the WAL and journal profiles
of one new release binary. Each profile started first twice.
The 36 cycles on each of 1,000 drives used the same eight
paths and a rotating sequence of PUT, GET and DELETE requests.
There were 700 clients at 4 KiB, 200 at 16 KiB and 100 at
128 KiB. Setup allowed 32 concurrent clients. We used
[setting C](#selecting-cache-and-reuse-settings), including
the 2 MiB block limit, 64 KiB chunks, 64 KiB reuse threshold,
paired checkpoints, a 128 KiB GET buffer and at most 12
cached blocks or 768 KiB per drive.

| Server | HTTP ops/s | First 2 s | With setup | Seconds | p99 ms | PUT / GET / DELETE p99 ms | End RSS MiB | Threads |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Original | 1,045 | 1,170 | 950 | 103.40 | 4,279.66 | 4,879.56 / 563.04 / 4,242.88 | 738.8 | 2,011 |
| SQLite WAL | 5,500 | 8,375 | 4,202 | 19.63 | 618.22 | 639.19 / 2.46 / 337.49 | 778.1 | 31 |
| Local journal | 37,801 | 37,514 | 26,988 | 2.86 | 63.70 | 68.23 / 17.31 / 62.42 | 294.5 | 35 |

These are medians. The [setup-inclusive rate](journal-window-screen-intervals.csv)
includes startup and work before measurement. The thread and
RSS readings are single samples taken after each workload.
The speed check requires every round to reach 25× for both
the timed workload and its first two seconds, when all
clients are active. Parentheses count passing pairs.

| Server vs original | Timed | Active | With setup | After active window | Both checks |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQLite WAL | 5.27× (0/6) | 7.16× (0/6) | 4.43× (0/6) | 4.99× (0/6) | 0/6 |
| Local journal | 36.19× (6/6) | 32.06× (5/6) | 28.42× (6/6) | 38.19× (6/6) | 5/6 |

| Trial | Timed gain | First 2 s gain | With setup | Remaining rate gain | Original clients with no reply | Journal clients with no reply |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 34.94× | 29.47× | 25.92× | 40.42× | 41 | 0 |
| 2 | 33.99× | 28.14× | 27.49× | 36.70× | 37 | 0 |
| 3 | 36.17× | 26.66× | 28.23× | 35.27× | 16 | 0 |
| 4 | 32.40× | 23.18× | 26.32× | 33.26× | 13 | 0 |
| 5 | 39.06× | 46.83× | 29.87× | 39.69× | 111 | 0 |
| 6 | 39.46× | 36.29× | 30.52× | 40.29× | 41 | 0 |

In the first two seconds, the journal completed at least
61 requests per client in every round. On the original server
13 to 111 clients received no reply during that interval.
Every client eventually finished. The [completion times](journal-window-screen-client-times.csv)
pair each drive with its original run in the same round.
We divided each original completion time by the journal
completion time to compute
[completion ratios](journal-window-screen-completions.csv) and [per-size counts](journal-window-screen-clients.csv).
All 6,000 matched drive completions cleared 25×. The closest
was 25.11× for a 16 KiB client. This comparison times all
108 requests on one drive. The early check counts requests
that completed before two seconds on all drives combined.

| Size | Completed pairs | At least 25× | Minimum | Median | Maximum |
| --- | ---: | ---: | ---: | ---: | ---: |
| 4 KiB | 4,200 | 4,200 | 25.25× | 34.52× | 42.33× |
| 16 KiB | 1,200 | 1,200 | 25.11× | 34.52× | 42.68× |
| 128 KiB | 600 | 600 | 31.22× | 35.18× | 41.43× |
| All | 6,000 | 6,000 | 25.11× | 34.64× | 42.68× |

The [host samples](journal-window-screen-host.csv) include other processes.
Compressed memory reached 7,360 MiB. Each journal run
had only one or two host samples. Host conditions varied
between sessions. We cannot isolate the effect of a code
change by comparing separate sessions.

| Executable or script | SHA-256 |
| --- | --- |
| Original server | `340a5745b34d53da6520d0523a2bbc0a94c66c2d83a799e4dca4214320081c48` |
| checkwiresockwide server | `2b2766e06aaed0a3e9730255aa3b6b3229c065a2d0544d429bbdfc615b945ff5` |
| drive_load | `55984f2ddf1d7854c91559d28148c36da599b4ab3b4bbb429ffb8c905aebe33f` |
| bench-http-drives.py | `bea27b2b62474dceb95d57b233c98bc2c58c0585e6e0efe51612b7a3a5d913cb` |

### Repeating the 36-cycle test after the reader retry

The local journal missed 25× in **all three rounds**. In this
session the median original rate was 1,545 HTTP operations/s,
so reaching 25× on the ratio of medians required about 38,625/s.
The journal delivered 23,246/s. The per-round gains ranged from
14.68× to 16.88×. Each run used a fresh set of 1,000 drives and
verified 108,000 mixed requests. Together the [nine runs](journal-grace-screen.csv)
checked 972,000 operations, 9,000 reopens and 54,000 denials.

We repeated [setting C](#selecting-cache-and-reuse-settings) with
the original executable at `d472ed845cce` and the same load
generator used for `journalhandover`. The new WAL and local journal
profiles shared the `fullgrace` release binary. It used the HTTP
and storage code from `8c494ffa`, including the [bounded wait for
older downloads](allocation-checks.md#when-an-old-reader-holds-the-last-free-pages).
The build predates three unrelated NFS file changes. We rotated
the three profiles, starting each one first once. The client
issued a PUT, verified GET and DELETE in rotating order across
eight paths, with 700 clients at 4 KiB, 200 at 16 KiB and 100 at
128 KiB. We used 32 concurrent setup tasks. The journal had a
2 MiB block limit, 64 KiB chunks and reuse threshold, 12 cache
entries up to 768 KiB, paired checkpoints and a 128 KiB GET buffer.

| Server | HTTP ops/s | First 2 s | With setup | Seconds | p99 ms | PUT / GET / DELETE p99 ms | End RSS MiB | Threads |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Original | 1,545 | 1,234 | 1,285 | 69.90 | 3,221.55 | 3,675.04 / 522.73 / 3,243.36 | 711.4 | 2,011 |
| SQLite WAL | 6,751 | 7,371 | 4,444 | 16.00 | 488.71 | 505.15 / 5.45 / 362.72 | 803.7 | 31 |
| Local journal | 23,246 | 22,207 | 17,285 | 4.65 | 125.27 | 135.94 / 46.00 / 127.40 | 295.3 | 35 |

The table reports medians of per-run results. Seconds count the
timed workload. The [setup-inclusive rate](journal-grace-screen-intervals.csv)
adds server startup and all preparation before measurement.
We sampled server RSS and threads once after each workload.
The WAL server had the lowest GET p99, and the local journal
had the lowest PUT and DELETE p99.

| Server vs original | Timed | Active | With setup | After active window | Both checks |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQLite WAL | 4.37× (0/3) | 5.97× (0/3) | 3.46× (0/3) | 4.33× (0/3) | 0/3 |
| Local journal | 15.05× (0/3) | 18.00× (0/3) | 13.45× (0/3) | 16.04× (0/3) | 0/3 |

Each gain above divides two median rates. Parentheses show how
many individual pairs cleared 25×. The two required rates cover
the full workload and the first two seconds, when all clients
are still active. The benchmark returned a failing status on
the speed check. It completed the restart and isolation checks.

| Trial | Timed gain | First 2 s gain | With setup | Remaining rate gain | Original clients with no reply | Journal clients with no reply |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 16.88× | 15.76× | 15.23× | 18.08× | 34 | 0 |
| 2 | 15.18× | 21.24× | 13.71× | 16.07× | 51 | 0 |
| 3 | 14.68× | 19.22× | 13.32× | 14.11× | 27 | 0 |

In the first two seconds the journal completed at least 33
requests per client in every round. On the original server 27
to 51 clients had no reply in that window. All clients finished.
We matched [completion times](journal-grace-screen-client-times.csv)
by round and drive, then divided the original time by the
journal time. The [per-size counts](journal-grace-screen-clients.csv)
and [completion ratios](journal-grace-screen-completions.csv)
include every drive. On the journal, the gap between the fastest
and slowest size groups by median time to finish all 108 requests
was 83, 64 and 83 ms across the three rounds. No size group
accounted for the miss on its own.

| Size | Completed pairs | At least 25× | Minimum | Median | Maximum |
| --- | ---: | ---: | ---: | ---: | ---: |
| 4 KiB | 2,100 | 0 | 10.64× | 14.99× | 18.43× |
| 16 KiB | 600 | 0 | 11.17× | 14.84× | 18.25× |
| 128 KiB | 300 | 0 | 13.79× | 15.22× | 17.64× |
| All | 3,000 | 0 | 10.64× | 15.00× | 18.43× |

Compared with the [previous 36-cycle session](#rechecking-the-smaller-cache-against-the-original),
the original server ran 54% faster while the journal ran 33%
slower. These changes span different sessions and server builds.
They cannot isolate the cost of the reader retry. The
[host samples](journal-grace-screen-host.csv) include other
processes and cover only two samples per short journal run.
Compressed memory reached 7,070 MiB during the original tests.

| Executable or script | SHA-256 |
| --- | --- |
| Original server | `340a5745b34d53da6520d0523a2bbc0a94c66c2d83a799e4dca4214320081c48` |
| `fullgrace` server | `9a7d5652c203ad0ae1229931a5639a56930a891aae08b74f03e36ec5e1667727` |
| `drive_load` | `55984f2ddf1d7854c91559d28148c36da599b4ab3b4bbb429ffb8c905aebe33f` |
| `bench-http-drives.py` | `bea27b2b62474dceb95d57b233c98bc2c58c0585e6e0efe51612b7a3a5d913cb` |

### Original defaults, SQLite WAL and paired checkpoints

The [three-server comparison](journal-hand.csv) uses the [same
workload](../../request-performance.md#reproduce-the-journal-comparison)
as the first two series. The executable `journalhandover` includes
the short-write repair below. Both updated profiles used the same
server binary. Only the journal profile used paired checkpoints
and page reuse. The original profile kept the defaults at
`d472ed845cce`. Each process used a fresh directory.

Each rate is a median across six trials at 36 cycles or three
at 216 cycles. Active rates cover the first two or twelve seconds
respectively, before any client finished. The third rate includes
server startup and client preparation. Each p99 is a median of
per-run percentiles. Memory and threads are samples of the server
after the timed requests. They can miss peaks.

| Cycles | Profile | Ops/s | Active ops/s | Ops/s with setup | p99 (ms) | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) | RSS (MiB) | Threads |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 36 | Original | 1,162 | 1,105 | 1,043 | 3,777.16 | 4,316.06 | 502.40 | 3,739.02 | 1,136 | 2,011 |
| 36 | WAL | 7,921 | 8,776 | 5,545 | 439.88 | 499.50 | 2.70 | 261.03 | 1,218 | 31 |
| 36 | Journal | 34,368 | 34,688 | 24,224 | 80.55 | 88.15 | 22.86 | 80.43 | 636 | 35 |
| 216 | Original | 1,102 | 1,093 | 1,083 | 4,072.71 | 4,636.60 | 549.34 | 4,035.88 | 1,914 | 2,011 |
| 216 | WAL | 6,559 | 9,228 | 6,165 | 1,024.20 | 1,161.83 | 2.16 | 586.28 | 1,353 | 31 |
| 216 | Journal | 29,540 | 28,839 | 27,908 | 265.73 | 418.53 | 13.19 | 247.89 | 584 | 35 |

The journal took a median 3.14 seconds to finish 108,000
operations. Compared with the original's 92.96 seconds, the
[median rates](journal-hand-intervals.csv) give **29.58×** over
the full run and **31.40×** in the active window. With startup and
setup included the gain was 23.22×. Five of six pairs passed the
25× check in both required intervals. The first was slower at
22.02× overall and 24.78× in the active window. That miss caused
the short comparison to exit with status 1.

Of 6,000 [short client pairs](journal-hand-client-times.csv),
4,910 reached 25× individually. The median was 28.98× and the
lowest was 16.63×. [Every journal client](journal-hand-clients.csv)
received at least 51 replies during the first two seconds.
Depending on the trial, 18 to 58 clients on the original server
were still waiting for their first reply.

At 648,000 operations the journal took a median **21.94 seconds**.
The original took **588.23 seconds**. Median throughput increased
**26.82×** over the full run, **26.40×** in the first twelve
seconds and **25.78×** including startup and setup. The full-run
gains were 26.25×, 27.22× and 21.05× in trial order. The third
pair also fell short at 21.53× in the active window, so the longer
comparison exited with status 1 too. Of the 3,000 [individual
completions](journal-hand-completions.csv), 1,605 reached 25×.
The lowest gain was 16.41×. Every journal client received at least
276 replies during the first twelve seconds.

The slowest long journal run had a PUT p99 of 474.49 ms and
DELETE p99 of 336.36 ms. GET p99 was the lowest of the three
at 10.42 ms. Block files occupied 418.23 MiB in aggregate in
all three runs, with a maximum of 1,412 KiB per drive. At the
end of each timed journal run, all 1,000 drives used paired
checkpoints. Every clean shutdown returned to an ordinary log.

The [host samples](journal-hand-host.csv) cover the period between
the first and second readiness messages, including shutdown
and restart. They use four-second polling of macOS `vm_stat` with
16 KiB pages. Counts measure the whole machine and the samples
include untimed work. For three of the six short journal runs
there was only one sample. Blank cells mean no interval was
available. The first short run had 4,860 MiB of compression
activity in a four-second sample interval. The slowest long
run had less compression activity than the first long run.
These observations cannot establish a cause for either miss.

All **7,776,000 requests**, **27,000 drive reopens** and
**162,000 cross-drive denials** passed verification. Neither
speed check excludes the slower pairs. The original binary was
[unchanged](#release-comparison-with-1000-private-drives). The
updated server SHA-256 was
`3b785efffdb5438f4a3d70407ae6cd4d3fa1219856966bfbd172e47af98977d5`.
All three profiles used one load generator,
`55984f2ddf1d7854c91559d28148c36da599b4ab3b4bbb429ffb8c905aebe33f`.

### Selecting cache and reuse settings

We ran [four journal profiles](journal-hand-eff.csv) for 216 cycles
per drive. Each of four rounds put every profile in a different
position. The order was ABDC, BCAD, CDBA and DACB. Each profile
immediately preceded every other profile once within a round.
The server, client, setup limit, 2 MiB cap, 64 KiB storage chunks,
128 KiB HTTP reads and ten runtime workers stayed fixed. As above,
the active interval was twelve seconds. We selected the highest
**minimum rate**, considering both intervals in every round.

| Profile | Reuse after | Cache per drive | Entry limit | Median ops/s | Lowest full rate | Lowest active rate | p99 (ms) | GET p99 (ms) | RSS (MiB) | Total block files (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A | 256 KiB | 1 MiB | 16 | 37,355 | 31,176 | 31,710 | 74.19 | 13.51 | 642 | 418.23 |
| B | 64 KiB | 1 MiB | 16 | 38,543 | 25,889 | 26,678 | 71.10 | 16.20 | 615 | 237.89 |
| C | 64 KiB | 768 KiB | 12 | 35,673 | **33,304** | **34,127** | 81.93 | 18.26 | 665 | 237.89 |
| D | 64 KiB | Off | 0 | 33,564 | 30,956 | 30,016 | 99.68 | 18.73 | 326 | 237.89 |

B had the highest median rate. C had the highest minimum and
the lowest worst p99 across its four runs at 188.30 ms. The
shorter reuse interval reduced the block files by 43%. D used
about half as much memory in the post-run samples. The [longer
memory tests](#resource-use-over-multiple-renewals) show why one
sample cannot establish a safe budget.

These runs verified 10,368,000 requests, 16,000 cold drive
reopens and 96,000 denials. They did not include the original
server. For the next paired comparison we chose C and kept the
same workload and durability settings. To reproduce C, change
`--reuse-after-bytes 262144` to `--reuse-after-bytes 65536` and
`--block-cache 1048576 16` to `--block-cache 786432 12` in the
[comparison commands](../../request-performance.md#reproduce-the-journal-comparison).

### Rechecking the smaller cache against the original

We ran the [three profiles](journal-hand-setting-c.csv) in all
six orders at 36 cycles and three rotated orders at 216 cycles
on fresh drives. This uses [setting C](#selecting-cache-and-reuse-settings).
Both updated profiles used a 768 KiB cache with 12 entries per
drive. Only the journal profile used the 64 KiB page reuse
threshold. The executables, load generator and mix were
[unchanged](#original-defaults-sqlite-wal-and-paired-checkpoints).

| Cycles | Profile | Ops/s | Active ops/s | Ops/s with setup | p99 (ms) | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) | RSS (MiB) | Threads |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 36 | Original | 1,006 | 988 | 904 | 4,540.11 | 5,199.81 | 601.94 | 4,497.58 | 1,046 | 2,011 |
| 36 | WAL | 14,238 | 14,462 | 8,341 | 230.16 | 243.77 | 2.02 | 131.15 | 1,209 | 31 |
| 36 | Journal | 34,555 | 34,890 | 24,934 | 73.27 | 78.50 | 13.21 | 75.73 | 614 | 35 |
| 216 | Original | 1,074 | 1,027 | 1,056 | 4,059.49 | 4,611.21 | 548.22 | 4,054.02 | 2,213 | 2,011 |
| 216 | WAL | 10,748 | 13,608 | 10,008 | 544.03 | 696.09 | 1.01 | 406.76 | 1,321 | 31 |
| 216 | Journal | 34,735 | 34,848 | 32,687 | 196.49 | 239.35 | 14.22 | 235.67 | 759 | 35 |

Across the six short trials, ratios of median rates were
**34.36×** overall, **35.32×** during the first two seconds
and **27.59×** including startup and setup. Five pairs passed
both 25× checks. Four reached 25× with startup included. Compared
with the earlier series on this build, the median journal rate
rose by just 0.5%. Most of the extra gain came from a lower
original throughput.

The fourth trial missed both checks at 22.57× overall and
15.96× during the first two seconds. It exited with a verified
result and caused the short comparison to return status 1.
Startup took 1.99 seconds for the journal in this run, versus
0.45–0.58 seconds in the others. The [host samples](journal-hand-setting-c-host.csv)
showed no increase in compression activity in the four-second
interval sampled while the journal was ready. These samples
are too coarse to attribute a pause to a specific process.

The [per-client times](journal-hand-setting-c-client-times.csv)
put 4,996 of 6,000 short client pairs at or above 25×. The
median was 32.22× and the minimum was 16.53×. Every journal
client received at least 30 replies in two seconds. Between
34 and 142 clients on the original received none.

For the 216-cycle comparison, the original took a median
603.08 seconds. The journal took 18.66 seconds. The
[median rates](journal-hand-setting-c-intervals.csv) give
**32.33×** overall and **33.92×** during the first twelve
seconds. Including server startup and client preparation
gave **30.94×**. The three full-run gains in order were 38.89×,
28.24× and 32.33×. All three cleared 25× in each interval,
including setup.

Of 3,000 [individual drive comparisons](journal-hand-setting-c-completions.csv)
in these longer trials, 2,963 reached 25×. The median was
31.43× and the minimum 22.53×. [All journal clients](journal-hand-setting-c-clients.csv)
received at least 357 replies in twelve seconds.

In the long trials the journal took **15.85, 21.07 and 18.66
seconds** for 648,000 operations. Throughput ranged from
30,753 to 40,888 ops/s. GET p99 ranged from 11.66 to 14.93
ms. PUT p99 varied more, from 72.84 to 374.46 ms, as did
DELETE p99, from 66.04 to 294.40 ms. Each run ended with
1,000 paired metadata files, 237.89 MiB of block files and a largest
block file of 1,284 KiB. A clean shutdown converted all
the metadata files to ordinary checkpoints.

We also compared each client with its own original-server time
across repetitions. Taking the median ratio separately for each
drive index, all 1,000 reached 25× at both run lengths. The
lowest such median was 26.95× in the short set and 25.54× in
the long set. The 37 long client misses came from 32 drives
using 4 KiB requests and five using 16 KiB. All 300 long
comparisons at 128 KiB reached 25×. No single drive cleared
25× in every short trial.

Eight of nine pairs passed both aggregate checks. The client
checks covered **7,776,000 timed requests**, **27,000 reopens**
and **162,000 expected denials**. WAL had lower GET p99 at
both lengths. The journal finished ahead of WAL in all 9,000
drive comparisons. Each profile had one connection per drive
during measurement. These timings do not include network transit
between machines.

### Repeating the 32-writer test with the same release

These tests used one drive and 1,024 PUTs of 128 KiB shared
among the writers in each trial. We report medians from six
alternating pairs per setting on macOS. Writers each used their
own file unless stated otherwise. The server had no block cache.
This is a separate workload from the 25× comparison.

The [first set](journal-hand-writers-reuse.csv) requested page
reuse after 256 KiB and enabled paired checkpoints where the
namespace fit. A volume can fall back to ordinary logging with
more files. The [second set](journal-hand-writers.csv) used
ordinary metadata logging and append-only blocks. Each pair ran a fresh copy of each server, one at a time. Test order and host conditions can affect rates between
sets.

| Chunk | Writers | Original PUT/s | Reuse PUT/s | Original p99 (ms) | Reuse p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 16 KiB | 1 | 201.5 | 1,794.6 | 41.22 | 1.70 |
| 16 KiB | 8 | 617.7 | 5,617.6 | 75.42 | 2.52 |
| 16 KiB | 32 | 937.8 | 4,970.5 | 89.37 | 16.08 |
| 64 KiB | 1 | 532.4 | 2,279.8 | 7.88 | 0.62 |
| 64 KiB | 8 | 1,057.0 | 6,740.6 | 29.54 | 3.10 |
| 64 KiB | 32 | 2,230.2 | 8,648.6 | 24.73 | 7.38 |

The 16 KiB configuration wrote eight blocks per request. Moving
from 8 to 32 concurrent writers raised journal p99 from 2.52 to
16.08 ms and **reduced** throughput by 12%. With 64 KiB chunks
the same requests used two blocks each. Throughput rose 28%
as concurrency increased and p99 rose from 3.10 to 7.38 ms.
With one outstanding PUT per writer, four times as many writers
shared the same drive, block writer and publication queue. The
[earlier traces](../../request-performance.md#where-writers-waited)
show the additional waits in the original server.

Adding four readers on separate paths with 64 KiB GETs and
16 KiB storage chunks gave 769 to 5,237 PUTs/s and 2,017
to 4,654 GETs/s. PUT p99 fell from 103.26 to 10.72 ms. GET
p99 fell from 10.58 to 3.07 ms. Readers ran until the writers
finished. Their total operation count varied with the duration.

When all 32 writers replaced one file, each of the four readers
saw a mixed version with HTTP 200 on the original server in
all six trials. We excluded these failed trials from the speed
comparison. All 12,805 reads of the shared file on the updated
server returned a complete version. Its medians were 2,172 PUTs/s
and 4,592 GETs/s.

With append-only blocks and 32 writers, 16 KiB chunks gave
929 to 5,487 PUTs/s and a p99 of 127.02 to 32.91 ms. At 64 KiB
the increase from 2,020 to 6,080 PUTs/s came with a **higher**
p99 of 36.52 ms compared with 35.45 ms originally. Only three
of six pairs improved p99 at that setting. The original server
again returned 24 mixed versions when all writers and readers
shared one path. The updated server verified 16,241 shared-file
GETs, with 1,693 PUTs/s and 4,740 GETs/s. In total these two
sets checked 196,608 PUTs and verified 2,760 files on restart.

To repeat the journal test, use the [writer benchmark](../../request-performance.md#other-checks-and-reproduction)
with the same two release binaries.

```sh
run_writer_comparison() {
  python3 -I scripts/serve-http-e2e.py --write-profile --baseline "$BASELINE" \
    --trials 6 --writes 1024 --local-journal --paired-checkpoints --reuse-after-bytes 262144 \
    "$@" "$CARGO_TARGET_DIR/release/mount-rs" "$(mktemp -d)"
}
run_writer_comparison
run_writer_comparison --chunk-bytes 65536
run_writer_comparison --writers 32 --readers 4 --read-bytes 65536
run_writer_comparison --writers 32 --readers 4 --same-file
```

For append-only blocks remove `--paired-checkpoints` and
`--reuse-after-bytes 262144`. The shared-file command exits
unsuccessfully if either build serves an invalid version. Check
the reported build and trial on every rejected GET.

### Page reuse with 32 writers on one drive

We repeated the previous private-path workload with **2,048**
128 KiB PUTs per trial. Each group used four rounds in the same
four orders as the cache test, alternating which chunk size
went first. There was no application block cache. The first
group [varied the log format and page reuse](journal-hand-sweep-layouts.csv).
The second [varied the scan interval](journal-hand-sweep-interval.csv).
They share one configuration, shown with all eight trials.
The table reports median rates and p99s and the largest block
file observed after each series of PUTs.

| Chunk (KiB) | Paired requested | Reuse after (KiB) | Runs | PUTs/s | p99 (ms) | Peak final block file (MiB) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 16 | No | Off | 4 | 6,049 | 13.53 | 256.13 |
| 16 | No | 256 | 4 | 4,994 | 29.68 | 8.15 |
| 16 | Yes | Off | 4 | 7,552 | 9.62 | 256.13 |
| 16 | Yes | 64 | 4 | 5,047 | 12.52 | 8.02 |
| 16 | Yes | 256 | 8 | 5,142 | 16.00 | 8.16 |
| 16 | Yes | 2,048 | 4 | 6,400 | 46.39 | 9.52 |
| 16 | Yes | 8,192 | 4 | 7,488 | 39.19 | 14.50 |
| 64 | No | Off | 4 | 8,056 | 9.69 | 256.13 |
| 64 | No | 256 | 4 | 8,369 | 9.68 | 8.13 |
| 64 | Yes | Off | 4 | 7,551 | 14.57 | 256.13 |
| 64 | Yes | 64 | 4 | 8,677 | 5.99 | 8.00 |
| 64 | Yes | 256 | 8 | 6,731 | 42.66 | 8.13 |
| 64 | Yes | 2,048 | 4 | 6,678 | 51.99 | 9.25 |
| 64 | Yes | 8,192 | 4 | 8,963 | 7.21 | 13.75 |

With 64 KiB chunks and a 64 KiB interval, p99 ranged from
5.78 to 7.95 ms. The 8 MiB interval handled 3% more PUTs/s
and used up to 72% more space. The 256 KiB interval showed
substantial variation. Its p99 ranged from 6.63 to 72.25 ms.
Longer intervals helped the median rate with 16 KiB chunks,
at the cost of some long waits. These runs completed 131,072
timed PUTs and verified 2,048 final files after restart.

We [checked the active log format](journal-hand-writer-format.csv)
in 36 separate trials by reading the metadata header after
256 PUTs, before stopping the process. All requested paired
checkpoints. With 32 writers **all twelve** trials had switched
to ordinary logging. With one writer all twelve still used
paired checkpoints. With eight writers, only the three runs
using 64 KiB chunks without page reuse kept the pair. These
checks verified 9,216 PUTs and 492 reopened files. The option
alone cannot explain performance differences on this workload.

### Which stages grew with 32 writers

The [traces](journal-hand-stages-mixed.csv) used
`MOUNT_RS_TRACE_REQUESTS=1` on the same release, with 1,024
PUTs per run. The server used the 256 KiB reuse interval.
These are medians of **mean times per request** across four
runs, in milliseconds. Trace output adds overhead. Use the
uninstrumented comparisons for throughput. The batch counts
also include one warmup per writer.

| Writers | Chunk (KiB) | Prepare | Blocks | Flush | Publication | Whole write | HTTP path lock | Metadata batches |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 16 | 0.244 | 1.091 | 0.018 | 0.719 | 2.008 | 0.015 | 384.5 |
| 32 | 16 | 1.688 | 3.884 | 0.023 | 1.458 | 7.383 | 0.024 | 150 |
| 8 | 64 | 0.503 | 0.857 | 0.018 | 0.701 | 2.169 | 0.015 | 454 |
| 32 | 64 | 1.591 | 2.704 | 0.028 | 1.298 | 5.887 | 0.028 | 169.5 |

The larger group shared more commits. Each PUT still waited
for its blocks to become durable before publishing. Preparation
also covers admission to a drive where page reuse may need to
drain writers, lifecycle admission, lease checks and path lookup.
It excludes the earlier HTTP path lock and body read.

The [separate interval traces](journal-hand-stages-sizes.csv)
used 32 writers and 16 KiB chunks. Increasing the reuse interval
from 64 KiB to 2 MiB lowered mean preparation time from 3.52
to 0.93 ms and the block stage from 3.75 to 2.07 ms.
At 8 MiB preparation was 0.96 ms and publication took 3.02 ms.
This timing alone cannot separate time waiting for a scan
from other preparation work.

### Queue sizes and the wait for another writer

We used a diagnostic copy of `journalhandover` to vary worker
counts and the number of scheduling turns spent waiting to
combine a metadata change with another one. The comparison
used setting C, 216 cycles per drive, 1,000 drives and four
rotated rounds per group. Nothing changed in the client or
the storage barriers. The active interval was twelve seconds.
The minimum includes both rates across all four rounds.

The [first group](journal-width-queue.csv) kept the normal
batching policy. Each pool can still serve an additional
group of writes on a separate worker if enough drives are
queued. The ranges here apply to macOS.

| Block workers | Metadata workers | Ops/s | Active ops/s | Minimum | p99 (ms) | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) | Threads |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 4 | 39,118 | 39,078 | 30,451 | 72.83 | 81.81 | 10.66 | 80.35 | 35 |
| 4 | 6 | 39,790 | 40,789 | 36,300 | 103.09 | 160.81 | 28.04 | 96.30 | 37 |
| 6 | 8 | 32,562 | 36,067 | 31,882 | 218.39 | 302.85 | 32.45 | 164.15 | 41 |
| 8 | 12 | 38,729 | 38,824 | 30,251 | 97.92 | 123.19 | 32.80 | 95.62 | 47 |

Two more metadata workers raised median throughput by 1.7%
and improved the lowest observed rate by 19%. But PUT p99
nearly doubled and GET p99 rose by a factor of 2.6. Every
larger pool had worse GET p99 than the four plus four split
in every matched round.

In the [second group](journal-width-gather.csv), four block
and four metadata workers served the same load. We shortened
the gathering window only if one metadata change was waiting
and no other write on that drive was preparing to publish.
The normal algorithm checks after each cooperative yield and
usually waits at least eight turns. No setting added a timer.

| Turns on a quiet drive | Ops/s | Active ops/s | Minimum | p99 (ms) | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 29,039 | 28,501 | 24,072 | 127.48 | 152.70 | 32.98 | 129.39 |
| 2 | 28,869 | 30,144 | 24,767 | 143.13 | 177.59 | 37.86 | 151.91 |
| 1 | 30,616 | 31,134 | 29,057 | 99.70 | 115.46 | 43.74 | 88.11 |
| 0 | 29,430 | 29,426 | 25,005 | 116.91 | 141.40 | 53.72 | 110.13 |

One turn increased the median rate by 5.4% and gave a lower
overall p99 in three of four rounds, but GET p99 worsened
in all four. Eliminating the wait also worsened GET p99 in
all four. Even the identical control settings changed from
39,118 to 29,039 ops/s between these two series. There was
no original-server run in either group. Neither comparison
supports changing the release defaults for all workloads.

### Extra writers on one of the 1,000 drives

The [pressure test](journal-width-busy2s.csv) added 32 writers
to the first drive. They sent another 6,912 PUTs of 128 KiB each using
distinct paths. The other 999 drives had one mixed client each.
The block file limit was 16 MiB. Every row summarizes four fresh
trials, each with 648,000 regular requests. The mixed rate
counts only those requests. The extra rate counts just the
6,912 PUTs until those writers finished. They started together.
The two rates cover different intervals and cannot be added.

In the [first four attempts](journal-width-pressure.csv), one
mixed client finished during the twelve-second interval on
the last attempt. The harness rejected that trial. We kept
all four attempts separate and used two seconds as the common
interval in every new trial. The number of operations was
unchanged. All 1,000 mixed clients finished at least one request
during each of these shorter intervals. The extra writers were
still active as a group at two seconds.

| Block workers | Metadata workers | Mixed ops/s | Active ops/s | Mixed p99 (ms) | GET p99 (ms) | Extra PUT/s | Extra PUT p99 (ms) | Extra writers finished (s) | All finished (s) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 4 | 30,516 | 30,406 | 110.42 | 31.71 | 593 | 368.54 | 11.68 | 21.24 |
| 3 | 4 | 31,277 | 28,739 | 105.53 | 31.49 | 678 | 276.47 | 10.21 | 20.72 |
| 3 | 3 | 32,672 | 30,272 | 91.71 | 23.75 | 1,070 | 223.72 | 6.46 | 19.84 |
| 4 | 6 | 28,322 | 29,230 | 186.95 | 36.12 | 447 | 672.37 | 15.96 | 22.90 |

Moving from four workers per pool to three raised the median
extra PUT rate by 81% and reduced extra PUT p99 by 39%. The
extra writers improved on both measures in all four rounds.
GET p99 also fell in all four. The full mixed rate improved
in three, the active mixed rate in two. With three workers
per pool the active rate fell to 26,389 ops/s in one trial.
Each of the 16 runs reopened all drives, verified the 32
additional files, and checked 6,000 cross-drive denials.

### Reducing the number of storage workers on macOS

The extra-writer trial suggested a benefit to running fewer
simultaneous writes. We checked the same four combinations of
three and four workers **without** extra writers at both run
lengths. Each row gives medians over four rotated rounds on
`widthtrial`, with a two-second or twelve-second active interval.
The minimum is the lowest of the full and active rates.
These [36-cycle](journal-width-shortpool.csv) and [216-cycle](journal-width-smallpool.csv)
results compare scheduling on the journal server only.

| Cycles | Block workers | Metadata workers | Ops/s | Active ops/s | Minimum | p99 (ms) | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 36 | 4 | 4 | 33,403 | 33,070 | 26,402 | 96.92 | 106.82 | 29.31 | 96.89 |
| 36 | 4 | 3 | 34,382 | 33,935 | 32,760 | 81.82 | 91.12 | 21.64 | 83.78 |
| 36 | 3 | 4 | 29,927 | 28,533 | 27,068 | 92.41 | 100.31 | 27.85 | 89.94 |
| 36 | 3 | 3 | 30,896 | 30,424 | 28,367 | 110.24 | 128.36 | 22.69 | 121.90 |
| 216 | 4 | 4 | 27,884 | 28,896 | 18,903 | 134.33 | 172.28 | 34.09 | 122.89 |
| 216 | 4 | 3 | 32,965 | 32,691 | 16,434 | 92.12 | 106.49 | 22.34 | 97.41 |
| 216 | 3 | 4 | 28,877 | 29,382 | 24,123 | 148.32 | 184.40 | 30.98 | 110.29 |
| 216 | 3 | 3 | 30,349 | 32,140 | 21,050 | 97.88 | 106.40 | 25.09 | 99.83 |

In the long trials, three workers per pool improved every
reported latency percentile in the table in each of four
matched rounds. Both throughput measures improved in three.
Four block workers and three metadata workers gave the best
median rates but recorded a low of 16,434 ops/s while all
clients were active. The control varied between 19,777 and
31,637 ops/s over complete runs in this group.

Four block workers and three metadata workers delivered the
highest median rates at both lengths. Across eight matched
rounds the full and active rates both improved in six.
GET p99 fell in all eight, PUT and DELETE p99 in seven.
Using three workers in each pool reduced the short-run
rate by 7.5% and raised short PUT p99 by 20%.

To compare clients we matched drive index, payload and trial
against the four plus four control. The [per-trial counts](journal-width-clients.csv)
include the earliest and latest completions and the minimum
reply count. The [matched comparisons](journal-width-pairs.csv)
use reference time divided by test time for completion and
test replies divided by reference replies for the common
interval. We use a strict improvement and take the median
of four ratios for each client.

* At 216 cycles, each of the 1,000 clients completed faster
  in three of four trials with three workers per pool.
  In the remaining trial every client was slower. The 4,000
  comparisons share the same four pairs of server runs.
* At 36 cycles, no client had a better median completion
  ratio with three workers in each pool. With four block
  workers and three metadata workers, 846 of 1,000 had a
  better median completion ratio and 703 had a better
  median early reply ratio. At 216 cycles these counts
  reached 1,000 for both measures.
* With 32 extra writers, 996 of the other 999 clients had a
  better median completion ratio using three workers per
  pool, but only 321 improved their median early reply ratio.
  Their slowest completion fell from 21.24 to 19.84 seconds
  at the median. The mixed client on the busy drive finished
  in 13.79 seconds, down from 19.59 seconds.

### Repeating the busy drive test in all six orders

We tried four block workers with three metadata workers alongside
the two equal splits. All [18 runs](journal-width-busy3.csv)
used the same 1,000 mixed clients, 32 extra writers, 216 cycles
per client, 128 KiB extra PUTs and two-second window as the
[pressure test](#extra-writers-on-one-of-the-1000-drives).
The [client results](journal-width-busy3-clients.csv) include
the time to finish both groups. Each figure below is a median
across six runs. Only the last column counts all 654,912 requests.

| Block workers | Metadata workers | Mixed ops/s | Active ops/s | Mixed p99 (ms) | GET p99 (ms) | Extra PUT/s | Extra PUT p99 (ms) | Last writer (s) | All finished (s) | Combined ops/s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 4 | 30,343 | 31,763 | 108.32 | 31.17 | 482 | 391.54 | 14.36 | 21.42 | 30,667 |
| 4 | 3 | 27,576 | 31,011 | 189.20 | 24.88 | 1,124 | 229.99 | 6.20 | 23.55 | 27,870 |
| 3 | 3 | 31,073 | 30,789 | 112.01 | 23.08 | 1,320 | 204.65 | 5.25 | 20.86 | 31,404 |

With three metadata workers, both alternatives improved the
extra writer rate and GET p99 in all six rounds. Four block
workers and three metadata workers improved the full mixed
rate in only two and the active rate in one. With three
workers in each pool these counts were four and two.
The advantage for the extra writers does not generalize to
the short, independent-drive workload above. Each trial
reopened all 1,000 drives and verified 32 extra files. The
series covered 11,664,000 mixed operations, 124,416 extra
PUTs and 108,000 expected denials.

### Publication queues and concurrent syncs

A [timing build](journal-timing-local.csv) recorded 432,000
publications and 237,600 block PUTs per run. The observer
skipped the 11 setup publications on each drive, then stopped
counting at the end of the 216 cycles. The counts were checked
against the HTTP results for all eight trials. Requests kept
the same durable writes, payloads, clients and cache as setting C.
The results include the cost of collecting timestamps.
Each of four pairs alternated which worker split ran first.

The queue interval starts when the provider receives a publication.
It includes admission, the turn on that drive and scheduling until
the worker begins. Service includes namespace and block checks,
encoding, the file check, writing and sync. Each figure below is
a median of four per-run means, except the p99 column which uses
the median of the upper bounds of the p99 histogram buckets.

| Block / metadata workers | Publication queue (ms) | Queue p99 (ms) | Service (µs) | Validate (µs) | Encode (µs) | File check (µs) | Write (µs) | Sync (µs) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 / 4 | 29.45 | 69.63 | 132.91 | 34.16 | 13.43 | 11.57 | 18.37 | 51.28 |
| 4 / 3 | 37.32 | 118.78 | 121.82 | 27.11 | 10.72 | 9.57 | 13.96 | 57.42 |

The queue accounted for 96.5% and 98.7% of mean publication
time respectively. Mean block queue waits were 0.43 and 0.25 ms
per batch. With four workers per pool, the slowest run completed
23,292 ops/s at p99 of 342.54 ms. Only 0.82% of metadata syncs
took at least one millisecond, but they accounted for 53.07%
of metadata sync time. Block syncs above the same threshold
accounted for 63.83% of their total time.

The [250 ms windows](journal-timing-local-windows.csv) record
overlap among sync calls lasting at least one millisecond.
We dropped the first and last window in each run and grouped
the lowest tenth by completed publications, rounded down. The
last column counts time with every worker in **both** pools
inside a measured sync. The two preceding columns count each
pool independently. No extra group workers ran for this load.

| Workers | Windows | Count | Publications/s | All metadata workers | All block workers | Both pools |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 4 / 4 | Lowest tenth | 36 | 11,355 | 21.82% | 18.65% | 16.84% |
| 4 / 4 | Other | 328 | 19,574 | 3.82% | 3.91% | 2.80% |
| 4 / 3 | Lowest tenth | 35 | 9,851 | 37.55% | 26.64% | 22.30% |
| 4 / 3 | Other | 333 | 19,458 | 4.75% | 3.81% | 2.80% |

[Host samples](journal-timing-local-host.csv) match 171 one-second
disk measurements with four adjacent windows each. Both edges
had to agree within 130 ms. In the slowest matched second of
the 23,292 ops/s run the two pools spent 703 ms together in
sync calls. The host reported 133 MiB/s and compressed 361 MiB
of memory during the sample. Other hosts and filesystems may
behave differently. These measurements include other processes,
and a thread can be descheduled inside a timed call. The overlap
alone cannot identify a device fault or attribute the stalls to
a particular process. We kept four workers per pool on macOS.

### Waiting for a page reuse scan

We instrumented the same writer admission path separately on
one drive, with 32 writers replacing distinct 128 KiB files.
The [16 KiB](journal-hand-admission-small.csv) and [64 KiB](journal-hand-admission-large.csv)
chunk comparisons used four trials per row. Each run had 1,024
measured PUTs and 32 cold file checks. The trace excludes the
warmup uploads. Stage columns give medians of run means in
milliseconds. Each p99 is a median of the per-run percentiles.

| Chunk (KiB) | Reuse interval (KiB) | Wait for writers (ms) | Wait p99 (ms) | All preparation (ms) | Block stage (ms) | Publication (ms) | Whole write p99 (ms) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 | Append only | 0 | 0 | 0.69 | 8.53 | 2.53 | 47.60 |
| 16 | 64 | 3.71 | 20.85 | 4.02 | 3.82 | 1.65 | 26.94 |
| 16 | 256 | 3.36 | 18.84 | 3.60 | 5.90 | 2.20 | 36.62 |
| 16 | 2,048 | 1.40 | 7.47 | 1.77 | 3.33 | 2.05 | 18.99 |
| 64 | Append only | 0 | 0 | 1.19 | 3.42 | 4.07 | 46.79 |
| 64 | 64 | 3.95 | 21.99 | 4.29 | 2.46 | 1.99 | 30.39 |
| 64 | 256 | 2.42 | 10.29 | 2.70 | 1.63 | 1.77 | 14.93 |
| 64 | 2,048 | 1.35 | 6.39 | 1.83 | 2.12 | 2.10 | 28.53 |

During reclamation the drive stops admitting writers and waits
for earlier writes to publish before deciding which pages it
can reuse. New writers spent most of their preparation time
waiting at this gate with 64 or 256 KiB intervals. The separate
lifecycle gate had a median p99 of at most one microsecond.
Extending the interval gives writers fewer stops but can raise
block file growth and move more time to another stage. Use
the [uninstrumented writer tests](#page-reuse-with-32-writers-on-one-drive)
to compare end-to-end rates.

### Checking the refreshed dependencies

We [compared the two journal builds](journal-lock-deps-mixed.csv)
with the same client from the earlier comparison and the same setting C.
The first server (`journalhandover`) used the pins from
`07563469`. The second (`journallocked`, `9f80b8a7`) included
the updated locks, SDK validation cleanup and HTTP fixture change.
Each ran first three times. Each run had 1,000 drives, 216 cycles,
eight paths and the same mix of payloads. The timed interval started
after setup. The first twelve seconds finished before any client left.

| Server | Median ops/s | Active ops/s | p99 (ms) | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Earlier | 27,563 | 26,835 | 124.81 | 140.32 | 38.99 | 131.10 |
| Refreshed | 29,108 | 28,945 | 114.49 | 129.91 | 36.94 | 118.16 |

The refreshed server was faster in five of six pairs. Its median
rate was 5.6% higher, but individual rate changes ranged from
−19.6% to +27.8%. These runs do not isolate a particular dependency.
All 7,776,000 requests, 12,000 cold reopens and 72,000 access denials
were verified. Both builds kept all 1,000 drives in the paired format
during the timed workload. Neither server was the original SQLite
baseline. Use the [three-server comparison](#rechecking-the-smaller-cache-against-the-original)
for that question.

### Cost of checking one name change

We used a separate release test executable to [time publication
validation](journal-entry-validation.csv) without serialization, storage,
HTTP or directory construction. The directory already had the number of
regular files in the first column. We appended one new name, removed
the first name from that larger directory, or changed a file timestamp
with no name changes. All fixtures passed full namespace validation.
Each cell is the median of eight per-process medians, in microseconds.
Each process took seven samples. The original validator and the
candidate (`delta`) each ran first in four rounds.

| Files | Append before | Append after | Remove before | Remove after | Content before | Content after |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 1.046 | 0.272 | 1.022 | 0.264 | 0.256 | 0.254 |
| 64 | 8.883 | 0.911 | 8.623 | 0.649 | 0.370 | 0.386 |
| 256 | 40.46 | 1.60 | 39.68 | 1.21 | 0.417 | 0.423 |
| 4,096 | 995.61 | 17.38 | 1,000.94 | 10.97 | 0.548 | 0.576 |
| 16,384 | 4,714.56 | 68.40 | 4,689.31 | 52.15 | 0.528 | 0.548 |

The candidate checks for a single regular file and its sole link in a
previously validated namespace. It compares the entries before and
after the changed name, validates any new name, and still checks for
duplicates. Work grows with the parent directory. Other structural
edits use full validation. Both versions check the new block references
before publication. The content-only path already examined just the
changed files. Its median cost increased by up to 28 ns here.

### HTTP trials for single file changes

Both servers came from `07563469`. The second added the validation
change above. Each ran first in three of six pairs, against the same
local client with 64 KiB blocks and setting C. We increased the block
file limit from 2 MiB to 64 MiB on the wider directories to fit
the live data. All drives on the wider runs fell back to the ordinary
log. The eight-path runs used paired checkpoints throughout.

| Clients | Paths per drive | Cycles | Median ops/s before / after | Faster pairs | p99 before / after (ms) | RSS before / after (MiB) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| [1,000](journal-entry-delta-mixed.csv) | 8 | 216 | 31,247 / 29,458 | 3/6 | 105.91 / 117.66 | 480.5 / 477.7 |
| [32](journal-entry-delta-wide64.csv) | 64 | 216 | 19,806 / 20,450 | 4/6 | 5.23 / 6.29 | 45.1 / 43.0 |
| [32](journal-entry-delta-wide256.csv) | 256 | 216 | 11,485 / 15,646 | 3/6 | 10.14 / 10.19 | 58.8 / 52.6 |
| [32](journal-entry-extended-wide256.csv) | 256 | 2,160 | 16,881 / 15,392 | 1/6 | 6.56 / 16.84 | 59.7 / 70.4 |

At 1,000 drives the first twelve seconds with all clients active
reached 30,843 and 30,668 ops/s. The faster validation did not
translate to a clear throughput gain there. The short runs on
256 paths took only about one to two seconds. Their median
within-pair speedup was 1.21×, and RSS was lower in all six pairs.

Repeating the 256-path test at ten times the duration reversed that
result. Only one pair got faster, PUT p99 went from 9.43 to 29.48 ms
and median RSS rose 18%. We kept the full namespace checks. The four
comparisons verified 10,761,984 timed requests, 13,152 reopens and
78,912 access denials.

### Memory used by whole-file replacements

In [ten rounds](journal-layout-cost.csv), a single-threaded release
test used the in-memory block and metadata stores. The test warmed up
both versions of a file, counted allocations during one replacement,
then alternated file contents for seven timing intervals and verified
the final bytes. Each implementation occupied each position twice and
immediately preceded each other implementation twice. Bytes are
cumulative allocation requests for one overwrite. Timings are medians
of per-process medians and include the work of the memory stores.

| Payload | Chunk | Allocations before / after | Bytes before / after | Time before / after (µs) |
| ---: | ---: | ---: | ---: | ---: |
| 1 KiB | 64 KiB | 93 / 83 | 10,530 / 9,099 | 7.65 / 7.10 |
| 4 KiB | 64 KiB | 93 / 83 | 10,530 / 9,099 | 13.85 / 13.32 |
| 16 KiB | 64 KiB | 93 / 83 | 10,530 / 9,099 | 37.97 / 37.51 |
| 128 KiB | 64 KiB | 107 / 95 | 19,137 / 10,496 | 262.12 / 260.63 |
| 128 KiB | 16 KiB | 174 / 150 | 26,283 / 16,718 | 267.90 / 263.71 |
| 8 MiB | 4 KiB | 24,892 / 20,788 | 2,769,011 / 2,223,078 | 18,005.95 / 17,833.18 |

The table compares `base` and `both`. For a 128 KiB file split in two,
sizing the temporary buffer for two blocks (`fit`) reduced allocation
requests to 12,193 bytes. Sharing immutable metadata and the prepared
replacement with the replay path (`share`) alone reached 17,440 bytes.
Combining those changes saved 45% of the requested bytes, with a 0.6%
reduction in median time. A further two-block special case (`pair`)
saved 560 bytes and 0.30 µs on that input. We left that extra branch
out of the server trials. These measurements exclude disk syncs.

### Replacement metadata under concurrent load

We compared the same journal build (`07563469`, `journalhandover`)
with a version using both changes above. In [one-drive
trials](journal-layout-writers-both.csv), each pair used identical
settings. Each version ran first equally often. Median rates and
p99s below are for 32 writers replacing 128 KiB files. Each writer
had a separate file except in the last two rows, where four readers
also checked for complete versions of the shared file.

| Files | Chunk KiB | Reuse KiB | PUT/s before / after | Faster pairs | PUT p99 before / after (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Separate | 16 | 64 | 5,134 / 4,382 | 3/8 | 12.11 / 50.33 |
| Separate | 64 | 64 | 8,165 / 7,464 | 3/8 | 7.14 / 9.10 |
| Separate | 16 | 2,048 | 6,199 / 6,575 | 6/8 | 50.24 / 31.89 |
| Separate | 64 | 2,048 | 6,283 / 6,930 | 5/8 | 13.49 / 13.34 |
| Shared | 16 | 64 | 1,442 / 2,033 | 4/6 | 34.95 / 21.43 |
| Shared | 64 | 64 | 2,166 / 2,245 | 4/6 | 19.84 / 20.28 |

The full set of 136 trials also covered one writer, 4 KiB
replacements and 4 KiB chunks. We verified 204,800 PUTs, 50,644
overlapping GETs and 2,864 files on reopen.

We then ran six pairs per workload with 1,000 drives, 216 cycles,
64 KiB chunks and setting C. The second workload increased the
block file limit to 16 MiB and added 32 writers to the first drive,
as in the [pressure test](#extra-writers-on-one-of-the-1000-drives).
The mixed rates exclude these writers. All mixed clients remained
active through the first 12 seconds in the first workload and the
first two seconds in the second.

| Workload | Mixed ops/s before / after | Faster pairs | p99 before / after (ms) | GET p99 before / after (ms) |
| --- | ---: | ---: | ---: | ---: |
| [Mixed](journal-layout-both-mixed.csv) | 30,660 / 35,738 | 4/6 | 190.09 / 85.80 | 17.66 / 20.25 |
| [Mixed plus writers](journal-layout-both-writers.csv) | 33,314 / 29,855 | 2/6 | 141.48 / 157.72 | 18.65 / 18.95 |

With mixed clients only, PUT p99 improved in every pair and GET p99
worsened in five. With extra writers, their median rate fell from
1,649 to 1,533 PUT/s and their p99 rose from 107.47 to 138.48 ms.
We verified 15,552,000 mixed requests, 82,944 extra PUTs, 24,000
reopened drives and 144,000 denials. Given the regressions on
busy drives, we kept replay sharing out of the next trials and
tested the smaller temporary buffer separately.

### Measuring server allocations

These diagnostic builds used the Rust system allocator on macOS.
We started with `811804ff` and added counters only to a separate
release executable. A local socket synchronized its first and last
samples with the HTTP client, after setup and before checking the
final state. All runs still checked response bodies, denials and
cold reopens. Each 1,000-drive pair used setting C, 36 cycles,
eight paths per drive, the same mixed request sizes and the
same client executable. Each version went first three times.

* A call is a successful Rust allocation, zeroed allocation or
  reallocation in the server. Bytes include the full new size of
  each reallocation. Dividing by completed PUTs, GETs and DELETEs
  gives the allocation traffic per request. Freed memory can be
  counted many times as it is reused.
* The innermost instrumented scope owns each allocation. We
  set the scope for each poll of an async operation and restored
  it when the poll returned. Allocations outside those scopes
  include runtime and HTTP work. Size bins give inclusive upper
  bounds. A zero limit is the overflow bin.
* Live bytes are requested sizes less releases since startup.
  Reallocation releases the prior size. The sampler excluded
  its own measurements and read per-thread counters roughly
  every 100 ms. Concurrent updates can straddle a sample. These
  counts omit native allocations outside the Rust allocator,
  allocator overhead and reserved pages.
* For 1,000 drives we also sampled the server's resident set
  (RSS) roughly once a second, including setup and verification,
  and took a final reading. Both sampled maxima can miss short
  spikes. The memory columns below are medians of per-run maxima.
  Per-poll wrappers can enlarge the async state stored in each
  allocation. The scope counts describe these diagnostic builds.
  Sampling and instrumentation also affect timings. Compare each
  candidate with its own control. Use uninstrumented runs for
  throughput decisions.

| Pair | Calls/op | Bytes/op | Live MiB | RSS MiB | Ops/s | p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| [Buffers](journal-alloc-buffers-mixed.csv), control | 117.09 | 71,780 | 531.2 | 528.2 | 31,772 | 93.48 |
| Buffers, reuse | 116.49 | 64,071 | 528.4 | 564.7 | 27,409 | 118.06 |
| [Tables](journal-alloc-tables-mixed.csv), control | 117.07 | 71,886 | 533.4 | 615.0 | 37,939 | 68.35 |
| Tables, delayed allocation | 117.07 | 71,877 | 299.8 | 382.6 | 37,564 | 77.21 |

The buffers experiment returned an owned upload buffer from the
storage queue to the cache and kept a complete single HTTP frame
when it matched the declared length. [Allocation counts by
stage](journal-alloc-buffers-mixed-counts.csv) put cache insertion
during PUT at 6,593 then 200 bytes per mixed operation. Body
assembly fell from 6,417 to 4,960. The savings were consistent,
but [live memory](journal-alloc-buffers-mixed-live.csv) barely
changed and throughput improved in only two of six pairs.

In [separate 32-drive pairs](journal-alloc-buffers-cases.csv),
the same change reduced cumulative allocation requests in each case.
Each row uses six trials per version, with 64 KiB chunks.

| Profile | Cycles | Bytes/op before | Bytes/op after |
| --- | ---: | ---: | ---: |
| Mixed | 216 | 70,225 | 62,583 |
| Mixed, SQLite WAL | 108 | 70,755 | 63,345 |
| Mixed, cache disabled | 216 | 64,611 | 63,356 |
| 4 KiB | 128 | 36,980 | 34,366 |
| 16 KiB | 128 | 61,327 | 53,517 |
| 128 KiB | 128 | 340,475 | 294,589 |

The tables experiment delayed two allocations on each drive.
The open-reference table originally reserved 1,024 padded slots
even when clients used only whole-file requests. The cache also
reserved 256 slots for concurrent misses. Deferring both reduced
[sampled live memory](journal-alloc-tables-mixed-live.csv) by
43.8% and RSS by 37.8%. Both decreased in all six pairs.
The [allocation counts](journal-alloc-tables-mixed-counts.csv)
during requests changed very little. The difference was already
visible just after setup, at 453.6 versus 216.4 MiB live.
The experiment still paid the full cost on each drive that
used both features.

### Memory after the first cache miss and open

A separate [memory test](journal-alloc-activated-footprint.csv)
took each of 1,000 independent in-memory drives through the same
steps, sequentially on a single runtime thread. We used 64 KiB
chunks, a 768 KiB cache with 12 entries, no access-time writes
and a five-second lease cache. Each drive had one 4 KiB file. We
checked the bytes on a cache hit, cleared each cache, required one
backing read on the next snapshot, then opened and read one handle
per drive. We held all 1,000 handles open at once before closing
them and shutting down every drive. This isolates the filesystem's
memory from sockets, durable stores and HTTP request buffering.

The table gives median live Rust allocations in MiB above the
initial sample. Each version ran six times in all six possible
orders. The delayed version (`lazy`) allocated each entire table on
first use. The smaller version (`compact`) allocated reference slots
in groups of 64 and used 32 cache miss slots for this cache size.

| After | Original tables | Delayed | Smaller |
| --- | ---: | ---: | ---: |
| Mount | 275.93 | 26.06 | 26.31 |
| Write | 289.98 | 40.11 | 40.37 |
| Cache hit | 289.98 | 40.11 | 40.37 |
| Cache miss | 289.98 | 165.11 | 55.99 |
| Open and read | 291.10 | 291.23 | 64.92 |
| Close | 289.98 | 290.11 | 63.80 |
| Shutdown and one runtime yield | 8.95 | 9.06 | 9.29 |
| Another 100 ms | 0.008 | 0.008 | 0.008 |

Delaying allocation alone lost the benefit as soon as every
drive used both features. Smaller tables saved 226.18 MiB
(77.7%) with all handles open. A drive that touches every
reference group can still allocate all 1,024 slots. The last
sample was 8,304 bytes above the initial reading in all 18
processes. One runtime yield was insufficient for shutdown
work such as polling cancelled heartbeat tasks to finish.

Run the same checks on the current build with the allocator
in [dispatch_baseline](../../../examples/dispatch_baseline.rs).

```sh
./scripts/cargo-shared run --release --locked -p mount-rs-core \
  --example dispatch_baseline -- --drive-footprint 1000
```

The example accepts 1 to 1,000 drives. `liveBytes` includes runtime
work but excludes report construction. The phase counters count
allocations and reallocations separately. `phaseGrowthBytes`
includes allocation sizes and only the growth of reallocations.
`phaseReleasedBytes` includes frees and the shrinkage of
reallocations. The net changes sum to the current live count
in bytes. The HTTP counters above charge the full new size of
each reallocation when measuring cumulative traffic.

### Reducing allocation traffic during requests

We compared four implementations on the same 1,000-drive
workload with 36 cycles, using the [HTTP allocation
measurements](#measuring-server-allocations) above. Every
version occupied each position once and immediately preceded
each other version once. The order was ABDC, BCAD, CDBA, DACB.

* A (`base`) was the control.
* B (`compact`) reduced the tables as in the memory test.
* C (`slim`) also checked chunker configurations without allocating
  discarded chunkers, reused existing counts for directory parents,
  skipped the traversal stack for a single validated root, and
  borrowed the chunker in the volume header. It reused one encoding
  buffer up to 16 KiB per metadata worker after a successful commit
  and sized temporary write batches to the available chunk count.
* D (`path`) also copied canonical paths directly, borrowed
  components during lookup, and constructed new files with
  their prepared layout. It avoided building an empty layout
  that was immediately replaced.

| Version | Calls/op | Bytes/op | Live MiB | RSS MiB | Ops/s | p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A | 116.99 | 71,773 | 534.4 | 474.7 | 25,104 | 109.26 |
| B | 117.00 | 71,822 | 283.3 | 354.9 | 31,640 | 84.71 |
| C | 103.43 | 66,634 | 287.1 | 346.9 | 29,111 | 99.16 |
| D | 82.42 | 66,013 | 290.4 | 353.0 | 29,700 | 105.04 |

In the [16 trials](journal-alloc-retained-mixed.csv) we verified
1,728,000 requests, 16,000 cold reopens and 96,000 denials. Relative
to A, D cut call counts 29.6%, requested bytes 8.0%, [sampled live
memory](journal-alloc-retained-mixed-live.csv) 45.7% and sampled RSS
25.6%. All four measures fell in each round. B had the highest
instrumented median throughput, beating A in every round. D beat
A in three rounds. The minimum and maximum within-round rate
changes for D were −12.4% and +30.2%.

[Counts per stage](journal-alloc-retained-mixed-counts.csv)
show where the difference came from. Metadata validation dropped
from 13.56 to 2.33 allocator calls per mixed operation. The
encoder had 360,000 calls requesting 1,769,472,000 bytes in A's
four timed intervals. With initialized buffers, it had none in C
or D for this workload. Larger records and cold workers can still
require new allocations. Adding D's path and file changes to C
saved another 21 calls per request, across the request handler,
file preparation and mutation.

We repeated the [32-drive allocation tests](journal-alloc-retained-cases.csv)
using four processes per version and workload. The following table
compares the control with all of these changes. The rows include
1,419,264 verified operations across all four versions, 3,072
reopens and 18,432 denials.

| Profile | Calls/op before / after | Bytes/op before / after | Live MiB before / after | Ops/s before / after |
| --- | ---: | ---: | ---: | ---: |
| Mixed | 121.86 / 86.76 | 70,082 / 64,055 | 17.14 / 9.46 | 26,087 / 22,184 |
| Mixed, SQLite WAL | 114.30 / 93.30 | 70,588 / 69,764 | 17.86 / 9.88 | 8,610 / 9,332 |
| Mixed, cache disabled | 118.75 / 83.67 | 64,454 / 58,736 | 8.51 / 4.17 | 26,548 / 28,411 |
| 4 KiB | 117.95 / 82.99 | 36,980 / 31,357 | 13.19 / 5.24 | 27,981 / 22,179 |
| 16 KiB | 118.80 / 83.85 | 61,326 / 55,701 | 18.60 / 10.61 | 21,998 / 25,419 |
| 128 KiB | 145.52 / 110.57 | 339,014 / 332,050 | 46.14 / 37.94 | 14,314 / 14,109 |

Allocation calls fell for every workload. The reduction on SQLite
came from walking paths and constructing files. SQLite does not
use the local journal's record encoder or publication checks.
Throughput in these short instrumented tests varied in both
directions. In particular, the 4 KiB rate fell 20.7% while the
16 KiB rate rose 15.5%.

This checkpoint takes D. We selected it for the measured memory
reduction under load and lower allocation traffic. The tests below
show the variability in throughput. The change keeps the configured
cache limits, number of available open-reference slots, journal
format and sync rules. In addition to the measured implementation
we made probe indices wrap on integer overflow (relevant on
32-bit builds) and added tests for full tables and collisions.

### Concurrent opens and block reads

In a [separate test](journal-alloc-activated-contention.csv)
we ran the public filesystem and block cache APIs from 8 or
32 threads on one in-memory drive. We compared A, B and D
from the previous section in all six orders without allocator
counters. Each process synchronized the start, timed each
operation, checked the returned bytes and used the last
completion for the aggregate rate. The table shows medians of
per-process rates and p99s. Each case below had 262,144
operations per process.

* The first two cases opened a file, read eight bytes and
  closed it on each iteration. All threads used the same file
  or each used its own. A 64-entry cache kept all the separate
  files resident. All other cases below used 12 entries.
* The last three cases read 64 bytes from 1 KiB blocks.
  Threads either chose from 4,096 blocks independently, cycled
  through the same 32 blocks, or read one resident block.
  The cache was cleared before the first two of those workloads.

| Threads | Operation | A Mops/s | B Mops/s | D Mops/s | A p99 (µs) | B p99 (µs) | D p99 (µs) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | One file | 2.11 | 2.15 | 2.82 | 5.54 | 5.35 | 4.21 |
| 8 | Separate files | 2.29 | 2.01 | 2.83 | 5.08 | 5.50 | 3.81 |
| 8 | Random reads | 1.92 | 1.85 | 2.02 | 23.90 | 24.60 | 24.58 |
| 8 | Cyclic reads | 1.30 | 1.11 | 1.32 | 71.83 | 85.19 | 73.63 |
| 8 | Cache hits | 11.16 | 10.99 | 11.19 | 1.00 | 1.10 | 1.10 |
| 32 | One file | 2.16 | 2.24 | 2.56 | 7.96 | 8.17 | 6.13 |
| 32 | Separate files | 2.52 | 2.31 | 3.18 | 6.85 | 7.52 | 5.65 |
| 32 | Random reads | 1.96 | 1.79 | 1.61 | 35.81 | 33.63 | 33.67 |
| 32 | Cyclic reads | 1.36 | 1.30 | 1.33 | 286.73 | 286.75 | 279.54 |
| 32 | Cache hits | 12.19 | 10.82 | 11.71 | 1.06 | 1.44 | 1.40 |

D completed the open/read/close cases faster than A in all six
rounds at both thread counts. B alone lost throughput on separate
files. D also lost throughput in all six rounds of random reads
with 32 threads. About 99.7% of those reads reached the backing
store in all versions. Raising the cache capacity to 128 entries
also raised the miss table size to 256. On that workload the
rates were 1.70, 1.77 and 1.67 million reads/s respectively.
We ran a separate table size comparison to distinguish the
effects. Including the 128-entry case and longer 8-thread,
64-entry tests, the 216 processes verified 80,704,512 operations.

#### Choosing a miss table size

The [longer tests](journal-alloc-gates-contention.csv) kept the
12-entry cache fixed. We repeated four cases with 1,048,576
verified reads per process. Each version occupied every position
twice across ten rounds. The first column of results is A, with
256 slots allocated at startup. The others are D with 32, 64, 128
and 256 slots allocated at the first cache miss (`path`,
`balanced`, `guard`, `light` in the data). Rates are medians
in millions of reads per second.

| Threads | Access | A | 32 | 64 | 128 | 256 |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 32 | Random | 2.681 | 2.720 | 2.685 | 2.755 | 2.647 |
| 32 | Cyclic | 1.574 | 1.583 | 1.649 | 1.600 | 1.618 |
| 8 | Random | 1.823 | 1.862 | 1.740 | 1.955 | 1.881 |
| 32 | Hits | 10.483 | 12.461 | 11.277 | 11.292 | 11.731 |

The short random-read slowdown was absent from the longer
medians. With 32 threads, D with 32 slots still beat A in only
four of ten random-read rounds. The two median p99s were
36.52 µs for A and 35.77 µs for D. About 99.72% of random
reads reached the backing store in each version. On cyclic
reads the corresponding range was 61.4% to 61.7%. A table
at capacity can cause duplicate reads. A slow remote store or
more simultaneous cold reads may change the trade-off.

We repeated the [1,000-drive memory test](journal-alloc-gatecost-footprint.csv)
four times per size using B with 32, 64, 128 and 256 slots
(`compact`, `slots`, `fills`, `maximal`). After a miss and
open on every drive the respective totals were 64.92, 80.55,
111.80 and 174.30 MiB. The 32-slot option saved 109.38 MiB
compared with 256 slots. The larger tables gave no consistent
speedup across workloads. For a cache of this size we chose 32
slots. Larger caches use twice the entry limit, rounded up to
a power of two and capped at 256 slots.

### Release tests after the memory changes

We removed the allocation counters and used the same release
client for all [18 trials](journal-alloc-standard-long.csv).
The server builds started at `811804ff`. The control A already
had the local journal, paired checkpoints and block page reuse.
We kept setting C from the storage comparison, including a
12-entry, 768 KiB cache on each drive. Each round used 216 cycles
on 1,000 separately authenticated drives. B changed only the two
tables. D included the path, validation and buffer changes. Each
ran in all six orders with A and the other candidate.

| Build | Ops/s | First 12 s | p99 (ms) | PUT p99 | GET p99 | DELETE p99 | Peak RSS (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A | 41,815 | 41,713 | 59.49 | 66.27 | 13.99 | 59.55 | 628 |
| B | 37,565 | 36,074 | 168.75 | 225.22 | 14.77 | 158.24 | 400 |
| D | 32,599 | 28,877 | 247.92 | 319.83 | 14.45 | 254.80 | 416 |

These are medians of per-run results. Peak RSS is the largest
server reading among the periodic samples and the final reading.
We verified 11,664,000 mixed operations, 18,000 reopened drives
and 108,000 denials. Both candidates reduced peak RSS in every
round. B and D saved 36% and 34% respectively by median. But B
won only three of six throughput comparisons and D won two.
D lost 22% of median throughput. A ranged from 19,789 to 43,484
ops/s and D from 19,137 to 44,630. PUT and DELETE latency varied
far more than GET latency. These figures compare changes to a
journal server. The original-default comparison uses SQLite.

#### One drive with concurrent writers

We repeated the [single-drive tests](journal-alloc-writers-path.csv)
for A and D. The two versions alternated first position within
each case. Each writer replaced its own file, except when four
readers checked complete versions of a file shared by all 32
writers. Writes were 128 KiB except for the row marked 4 KiB.
The reuse column is the interval between block reuse scans.
Rates and p99s are medians. Times are in milliseconds.

| Writers | Readers | Chunk KiB | Reuse KiB | Pairs | PUT/s A / D | PUT p99 A / D |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0 | 16 | 64 | 6 | 2,024 / 2,074 | 0.82 / 0.89 |
| 32 | 0 | 16 | 64 | 8 | 4,791 / 4,796 | 14.88 / 14.68 |
| 32 | 0 | 16 | 2,048 | 8 | 6,508 / 6,530 | 13.41 / 10.28 |
| 1 | 0 | 64 | 64 | 6 | 1,999 / 2,027 | 0.77 / 0.71 |
| 32 | 0 | 64 | 64 | 8 | 6,995 / 7,026 | 10.61 / 9.41 |
| 32 | 0 | 64 | 2,048 | 8 | 8,082 / 7,596 | 8.64 / 10.29 |
| 32 | 4 | 16 | 64 | 6 | 1,954 / 1,964 | 19.63 / 19.93 |
| 32 | 4 | 64 | 64 | 6 | 2,745 / 2,798 | 15.93 / 15.25 |
| 32 (4 KiB) | 0 | 64 | 64 | 6 | 9,384 / 9,264 | 7.79 / 7.97 |
| 32 | 0 | 4 | 2,048 | 6 | 3,787 / 3,511 | 16.56 / 20.85 |

Across 136 runs we counted 204,800 PUTs, 47,682 checked GETs
during writes and 2,864 files verified after reopening. With
64 KiB chunks and reuse every 64 KiB, D won six of eight
throughput comparisons on separate files. The median difference
was 0.4%. With four readers, verified reads rose from 4,378
to 4,483/s and GET p99 fell from 2.06 to 1.85 ms. With 4 KiB
chunks and a longer reuse interval, D was slower in five of
six pairs. Throughput fell 7.3% by median.

#### Adding 32 writers to a busy drive

For [six more pairs](journal-alloc-path-writers.csv), 1,000
clients did the same 216 cycles with 32 additional writers
targeting the first drive. Each extra writer replaced its own
128 KiB file 216 times. The block file limit was 16 MiB, and
999 drives retained paired checkpoints. We counted the extra
writes separately. The first two seconds included all clients.

| Median | A | D | Rounds better in D |
| --- | ---: | ---: | ---: |
| Mixed ops/s | 25,834 | 30,068 | 6/6 |
| Mixed ops/s in first 2 s | 25,328 | 31,594 | 4/6 |
| Mixed p99 (ms) | 144.64 | 98.99 | 5/6 |
| PUT p99 (ms) | 185.15 | 109.60 | 5/6 |
| GET p99 (ms) | 27.94 | 26.81 | 5/6 |
| DELETE p99 (ms) | 158.08 | 101.84 | 5/6 |
| Extra PUT/s | 1,316 | 1,303 | 3/6 |
| Extra PUT p99 (ms) | 134.52 | 116.01 | 4/6 |
| Final RSS (MiB) | 491 | 345 | 6/6 |

D completed the mixed work 3.3% to 28.7% faster within pairs.
The median extra write rate fell 1%, with individual pair changes
from −37.5% to +33.8%. Memory was sampled after the run, so
peak usage may have been higher. We verified 7,776,000 mixed
requests and 82,944 extra writes, reopened 12,000 drives and
checked 72,000 denials. The direction of the throughput change
differed from the mixed-only tests above.

#### Separating stalls from sustained throughput

To investigate the mixed-only result, we ran [four longer
pairs](journal-alloc-recheck-deep.csv) using release builds A
and D. The order was AD, DA, DA, AD. We kept setting C and
doubled the workload to 432 cycles. We used a separate client
build to record the elapsed second alongside each latency. It
grouped each verified reply by time since the common start
and calculated the per-second summaries after measurement.
The [one-second records](journal-alloc-recheck-deep-seconds.csv)
include every reply. The final, partial second of each run counts
towards the overall results. We omit it only from comparisons of
complete seconds.

| Pair | A ops/s | D ops/s | A p99 (ms) | D p99 (ms) | A peak RSS (MiB) | D peak RSS (MiB) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 31,952 | 46,605 | 311.6 | 42.3 | 870 | 489 |
| 2 | 45,481 | 40,504 | 45.9 | 113.8 | 778 | 504 |
| 3 | 29,501 | 35,000 | 263.1 | 196.8 | 557 | 419 |
| 4 | 24,450 | 25,248 | 216.2 | 252.2 | 499 | 363 |
| Median | 30,727 | 37,752 | 239.7 | 155.3 | 668 | 454 |

D won three of four throughput comparisons and two of four p99
comparisons. Median throughput with all clients active in the first
12 seconds was 21,718/s for A and 32,820/s for D. We verified
10,368,000 mixed requests, 8,000 cold reopens and 48,000 denials.

* Of 164 complete seconds on A, 52 had fewer than 25,000 replies.
  On D the count was 39 of 146. This cutoff describes a low rate
  on this machine. The separate 25× goal uses the original
  server's actual rate. In pair 1, A went from about 46,000/s
  to 8,000–15,000/s for 15 seconds, then recovered to about
  46,000/s. In pair 2, D fell below 25,000/s for six seconds
  before recovering to about 47,000/s.
* A had 179,602 requests taking at least 100 ms, including
  110,794 PUTs, 68,805 DELETEs and three GETs. D had 109,913,
  including 71,108 PUTs, 38,804 DELETEs and one GET. At the
  500 ms threshold we counted 4,435 and 4,128 respectively.
* [Host measurements](journal-alloc-recheck-deep-host.csv)
  cover four-second intervals wholly within each test process,
  including setup and verification. The columns are changes in
  system counters except for the start time, duration and one-minute
  load average. The page size was 16 KiB. In pair 4 the machine
  swapped out about 829 MiB during A and 218 MiB during D.
  Earlier stalls also occurred with zero swap-outs. Disk activity
  includes other processes. These data do not identify which
  component caused a particular stall. The [journal timing
  tests](#publication-queues-and-concurrent-syncs) directly
  measured overlap among slow syncs and time in the queue.

Across both mixed-only series, sampled peak RSS fell in all ten
pairs. The throughput result was split five to five. We use
the memory results to size the tables, and retain both series
when reporting the effect on latency.

### Cache capacity and repeated block reads

The [cache size comparison](journal-alloc-sizing-cases.csv)
used instrumented D on 32 drives. We varied the data cache,
independently of the earlier miss table experiment. Each entry
allowed 64 KiB of capacity. The control disabled the data cache.
Each option occupied each position once in four rounds. All tests
used eight paths, verified the data and restarted the server.

The repeated GET in this workload reads an older generation. A
128 KiB file uses two 64 KiB blocks, so a 12-entry cache can
hold only six such files. Access order also matters. A hit can
keep an older block resident while a newer one is evicted. The
following are per-run medians. The backing column counts payload
buffers allocated by the journal for reads during the timed
interval. In these tests every backing read made exactly one.

| Workload | Entries | Backing reads | Backing MiB | Calls/op | Bytes/op | Live MiB | GET p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Mixed | 0 | 7,560 | 120.66 | 83.70 | 59,020 | 4.53 | 1.42 |
| Mixed | 12 | 1,288 | 80.50 | 86.81 | 64,376 | 9.22 | 1.13 |
| Mixed | 16 | 429 | 26.81 | 85.18 | 60,859 | 10.83 | 0.93 |
| Mixed | 18 | 0 | 0 | 84.95 | 59,565 | 11.25 | 0.94 |
| 128 KiB | 0 | 8,192 | 512 | 97.24 | 285,688 | 13.05 | 2.56 |
| 128 KiB | 12 | 8,108 | 506.75 | 110.65 | 332,085 | 38.87 | 2.93 |
| 128 KiB | 16 | 2,690 | 168.12 | 102.60 | 300,785 | 46.90 | 2.02 |
| 128 KiB | 18 | 0 | 0 | 99.79 | 286,931 | 48.65 | 1.35 |

The mixed case used 216 cycles, the large case 128. The 32
processes verified 528,384 requests, 1,024 cold reopens and
6,144 denials. The backing counts were identical across repetitions.
A larger cache reduced allocation traffic between 12 and 18 entries,
but retained more data throughout the run. Zero backing reads
during measurement relies on the seeded data, access pattern
and cache population on writes. Setup and cold reads still
require backing I/O.

#### Repeating the cache test with 1,000 drives

We used the [same four capacities](journal-alloc-requests-cases.csv)
with instrumented D for 36 cycles per drive. Each run included
36,000 GETs. The 100 drives with 128 KiB files each needed two
blocks per GET. All other drives needed one. The 16 trials verified
1,728,000 operations, 16,000 reopens and 96,000 denials.

| Entries | Backing reads | Backing MiB | Calls/op | Bytes/op | Peak live MiB | Peak RSS MiB | GET p99 (ms) | Ops/s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 39,600 | 660.94 | 79.37 | 60,670 | 136.60 | 328 | 14.38 | 31,718 |
| 12 | 6,934 | 433.38 | 82.45 | 66,151 | 314.65 | 443 | 16.64 | 25,013 |
| 16 | 2,266 | 141.62 | 80.82 | 62,587 | 342.93 | 554 | 18.37 | 34,887 |
| 18 | 0 | 0 | 80.57 | 61,372 | 385.99 | 479 | 16.14 | 20,857 |

Both peaks are medians of per-run samples. The server allocated
less data per operation with 16 entries than with 12 in all four
pairs. It also retained more data in all four. At the end of the
timed section the median live totals were 291.5 and 241.6 MiB
respectively. Increasing to 18 entries eliminated backing reads
in the timed interval but lost three throughput comparisons
against 12. The client checked every GET. This instrumented
series measures allocator traffic. We also ran longer trials
without counters to check throughput.

#### Trading cache capacity for memory on the HTTP server

For the [release comparison](journal-alloc-capacity-cases.csv)
we rotated five configurations so each occupied each position
once. We kept the private journals, 1,000 drives, 64 KiB chunks,
64 KiB reuse interval, eight paths and payload mix. Each drive
completed 216 cycles. Each cache slot allowed 64 KiB of block
data. Zero disables the block cache entirely. The 25 trials checked
16.2 million operations, 25,000 reopens and 150,000 denials.

The table shows medians, including the first 12 seconds with
all clients active, the slowest run by overall rate and the
number of rounds beating D at 12 entries. The sampled peak is
the highest server RSS observed in one-second samples or at
the end. The sampling can miss short peaks.

| Build | Entries | Ops/s | Active ops/s | Slowest ops/s | p99 ms | GET p99 ms | Peak RSS MiB | Faster rounds |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| D (`path12`) | 12 | 38,911 | 37,760 | 23,918 | 97 | 13.94 | 389 | — |
| `reserve12` | 12 | 26,690 | 25,927 | 14,883 | 189 | 14.72 | 375 | 1/5 |
| `reserve0` | 0 | 27,923 | 39,595 | 22,843 | 302 | 15.21 | 204 | 3/5 |
| `reserve16` | 16 | 22,016 | 31,349 | 16,119 | 312 | 14.83 | 470 | 2/5 |
| `reserve18` | 18 | 22,892 | 26,635 | 18,810 | 347 | 15.34 | 548 | 1/5 |

`reserve` bounds pending cache fills as described below. With
the cache off, every sampled server peak stayed below 221 MiB.
This saved memory but the overall p99 reached 302 ms at the
median. A larger cache eliminated more reads in the instrumented
test and failed to produce a consistent speedup here.

A scan of disk usage and removal of 2.4 GiB of temporary debug
builds overlapped round four. We kept those results and
[repeated all five runs in order](journal-alloc-cleancache-cases.csv).
The repeat checked another 3.24 million operations, 5,000
reopens and 30,000 denials. Substituting the repeat changes
the median for D to 24,070/s. The bounded 12-entry cache still
achieved 26,690/s and won two of five comparisons. Counting
all six rounds gives 31,490/s for D and 26,632/s for the bounded
cache. A regression on the HTTP workload remained possible.

[Host samples](journal-alloc-capacity-host.csv) covered 27 of
the 30 runs. We sampled at roughly four-second intervals across
setup, timed requests and verification. The first three trials
lack enough samples. Median host disk traffic was 455 MiB/s for
the ten runs below 25,000 operations/s and 757 MiB/s for the
eleven above 35,000/s. The host compressed a median 114 MiB/s
of memory in the lower group and zero in the higher group.
These counters include other processes. They establish neither
the source of the pressure nor its effect on any one trial.

### Limiting memory while the cache index is busy

These tests use the same release sources as D, built from
`811804ff` with the [request allocation changes](#reducing-allocation-traffic-during-requests).
The server variants differ in the cache. See the earlier
[three-server comparison](#rechecking-the-smaller-cache-against-the-original)
for the baseline against the original SQLite defaults.

The cache already had limits on resident entries and bytes. A
separate queue held successful puts and read fills while another
thread was updating the index. That queue could grow past both
limits. A delete or clear could also wait while new arrivals
continued to join the drain.

We [held the index](journal-cache-pending.csv) on one in-memory
drive while one or 32 threads issued puts. Each thread waited
for a common start and used its own runtime. After all puts
completed we counted the entries in the queue, released the index
and timed an explicit cache clear. We read each block both through
the cache and directly from the backing store to check its bytes.
No network or disk sync was involved. This deliberately stalled
a private index and measures the worst backlog for these writes.
It does not establish how often this happens in the HTTP server.

The initial fix (`bounded`) bypasses the queue on an uncontended
insertion. Under contention, pending copies have a separate budget
of at most the configured bytes and the smaller of 64 entries or
the configured entry limit. Excess arrivals skip the cache after
a successful backing operation. Queue storage is allocated on
first contention. In-flight requests, readers holding an evicted
block and entries awaiting reclamation also use memory.

| Writers | Puts | Bytes/put | Entries | KiB limit | Queued before / after | Payload KiB before / after | Clear µs before / after |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1,024 | 4,096 | 12 | 768 | 1,024 / 12 | 4,096 / 48 | 762 / 18 |
| 32 | 4,096 | 4,096 | 12 | 768 | 4,096 / 12 | 16,384 / 48 | 7,999 / 24 |
| 32 | 1,024 | 65,536 | 12 | 768 | 1,024 / 12 | 65,536 / 768 | 2,279 / 26 |
| 32 | 1,024 | 65,536 | 96 | 768 | 1,024 / 12 | 65,536 / 768 | 2,089 / 27 |
| 32 | 4,096 | 0 | 12 | 768 | 4,096 / 12 | 0 / 0 | 8,367 / 27 |
| 32 | 4,096 | 4,096 | 1,024 | 8,192 | 4,096 / 64 | 16,384 / 256 | 9,402 / 121 |

The 96-entry case repeated the same bytes for every put. The
others used distinct payloads except for the empty blocks. The
byte limit still applies when many puts share one immutable ID,
and the entry limit still applies to empty blocks. Across eight
alternating pairs we checked 245,760 successful puts. Payload
counts exclude IDs and allocator overhead. Times are medians.

The selected version (`reserve`) returns the bytes to the
queue budget once per batch. It limits how many entries a thread
files after a turn even if other threads keep refilling a small
queue. During a clear or delete it processes at most the queue's
capacity before invalidating the relevant generations. Every
queued and direct insertion must still match the generation from
before its backing operation.

A [second set of eight pairs](journal-cache-pending-recheck.csv)
verified another 245,760 writes. The queue and payload counts
matched every row above. For 32 writers issuing distinct 64 KiB
blocks, median clear time fell from 1,954 to 30 µs, and the
time to complete all writes fell from 21.29 to 20.40 ms. The
8 MiB, 1,024-entry case took 10.12 ms for writes, up from 9.64.

#### Memory under sustained cache misses

We also [measured the processes](journal-alloc-backlog-contention.csv)
without pausing the index. Each had a 12-entry, 768 KiB cache on
one in-memory drive. All three builds ran in all six orders.
We collected the maximum resident set size in bytes from macOS
`/usr/bin/time -l` for each process, including the driver, backing
storage and latency samples. Threads started together and checked
64 bytes per operation. Each process completed 1,048,576 reads.

The first two cases used initially cold caches, with independent
random choices among 4,096 blocks or threads cycling over the same
32 blocks. Each block held 1 KiB. The last case used one resident
block. The following medians compare D (`path`) with `reserve`.

| Threads | Access | Peak RSS MiB | Million reads/s | p99 µs | Faster pairs |
| ---: | --- | ---: | ---: | ---: | ---: |
| 8 | Random | 1,156.0 / 25.6 | 2.758 / 3.080 | 22.60 / 22.36 | 6/6 |
| 8 | Cyclic | 656.0 / 19.3 | 1.843 / 1.875 | 47.71 / 47.06 | 5/6 |
| 8 | Resident | 18.9 / 18.8 | 14.692 / 14.142 | 0.94 / 0.98 | 1/6 |
| 32 | Random | 1,204.8 / 25.6 | 2.854 / 3.119 | 35.54 / 34.69 | 6/6 |
| 32 | Cyclic | 694.4 / 19.4 | 1.733 / 1.883 | 202.35 / 197.63 | 6/6 |
| 32 | Resident | 19.0 / 18.9 | 12.355 / 11.135 | 1.44 / 1.56 | 2/6 |

The resident entry count stayed at or below the limit in all
108 processes, including those whose RSS exceeded 1 GiB. The
bounded queue lowered peak RSS in 24 of 24 cold comparisons.
At 32 threads, random access still needed about 1.046 million
backing reads per run. Cyclic reads reached the backing store
a median 604,477 times, down from 648,967.

The all-hit case lost about 10% at 32 threads. We repeated
[just that access pattern](journal-alloc-warmer-contention.csv)
with 4,194,304 reads per process and eight pairs per thread count.
Median rates in millions/s changed from 9.695 to 9.687 at one
thread, 12.975 to 14.263 at eight and 10.918 to 11.540 at 32.
The selected build won five of eight pairs at 32 threads. No
all-hit trial needed a backing read. The longer runs did not
confirm a consistent throughput penalty. The new queue affects
cache admission, so its benefit depends on encountering misses
or writes while another thread is updating the index.

The repository includes a 32-reader version of the random
workload. Run the diagnostic on its own when measuring memory.

```sh
./scripts/cargo-shared test --locked --release -p mount-rs-block-cache --no-default-features --features ram --lib \
  ram::miss_profile::profile_small_cache_with_32_readers -- --exact --ignored --nocapture
```

Exclude the compiler and Cargo when reporting the test process's
peak RSS. The earlier table used a separate timing executable.

In three runs of the repository diagnostic the 32-reader test
peaked at 26.31, 26.28 and 26.20 MiB. All 1,048,576 reads in
each process returned the expected bytes. The final hit and
miss counters, however, fell short of the actual number of reads
by 13, 14 and 12. A reader can retain a reference while eviction
collects the old entry's hit count and then add its hit too late.
We used completed reads to calculate the rate. The later
[counter fix](#counting-reads-during-eviction) also checks the
total in each diagnostic.

#### Long HTTP runs with and without the queue limit

We kept the 12-entry profile and used the diagnostic client to
[count completions each second](journal-alloc-backfill-deep-seconds.csv).
In [four pairs](journal-alloc-backfill-deep.csv), each run had
1,000 drives with 432 cycles each. We reversed the order in
pairs 2 and 3. All 10,368,000 operations, 8,000 reopens and
48,000 cross-drive denials passed.

| Pair | Ops/s D / bounded | p99 ms D / bounded | Sampled peak RSS MiB D / bounded |
| --- | ---: | ---: | ---: |
| 1 | 41,872 / 26,193 | 61 / 412 | 469 / 422 |
| 2 | 21,368 / 24,549 | 353 / 366 | 508 / 380 |
| 3 | 29,241 / 20,953 | 250 / 422 | 585 / 401 |
| 4 | 42,193 / 34,922 | 76 / 192 | 452 / 546 |
| Median | 35,557 / 25,371 | 163 / 389 | 488 / 411 |

The bounded version lost three of four pairs by throughput and
all four by p99. Active throughput over the first twelve seconds
fell from 32,915 to 24,160/s at the median. In the first bounded
trial, the rate exceeded 33,000/s in each of the first 22 seconds,
then fell to 9,895/s in the next second. The following counts
include all timed completions except where indicated.

* D spent 53 of 164 whole seconds below 25,000/s. Its median
  rate in the other seconds was 40,136/s. The bounded build
  spent 100 of 199 whole seconds below that threshold and
  delivered 39,727/s at the median in the other seconds.
* Of 196,668 requests taking at least 100 ms on D, 129,685
  were PUTs, 66,939 were DELETEs and 44 were GETs. On the
  bounded build those counts were 203,535, 90,795 and 51.
  Median GET p99 was 16.06 ms on D and 15.52 ms with the bound.
* The [host samples](journal-alloc-backfill-deep-host.csv)
  include 166 MiB of swap-out during the second bounded run
  and 156 MiB of swap-in during the third. Both builds experienced
  intervals of low disk throughput. These sequential runs do
  not distinguish a change in the cache from variation in host
  conditions. We kept both the slower and faster intervals.

#### HTTP comparison with volatile storage

To take disk sync out of the comparison, we used the same
release binaries and set both providers to memory on every
drive. The [volatile runs](journal-alloc-volatile-pending.csv)
kept the fixed chunks, cache entries and rotating paths. We
bounded the run lengths because immutable blocks in the volatile
store persist for the life of the server. The drives still
received different payloads every cycle.

| Drives | Cycles | Ops/s D / bounded | p99 ms D / bounded | End RSS MiB D / bounded | Server CPU s D / bounded | Faster pairs |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | 432 | 72,844 / 70,275 | 0.98 / 1.06 | 283 / 283 | 2.96 / 2.96 | 2/8 |
| 1,000 | 18 | 69,162 / 63,639 | 46.11 / 53.53 | 837 / 758 | 6.10 / 6.13 | 2/8 |

The table reports medians. We reversed the order in pairs
2, 3, 6 and 7. CPU time and RSS include server startup, client
setup and the first verification. The 1,000-drive medians imply
an 8% throughput drop. These short runs share a host with the
load generator. Server CPU time moved by less than 1%.

We verified 1,527,552 operations and 99,072 isolation checks.
The second verification read the final paths on each of the
16,512 mounted drives through fresh connections to the **same
process**. Volatile stores cannot verify persistence on restart.
Only the journal measurements above count towards durable
throughput.

#### Running both journal servers at the same time

To control for periods when the host slows down, we ran two
journal servers together, each on **500 independent drives**,
with disjoint temporary directories. Both used the same
12-entry configuration. The two clients began setup after
both servers were ready. We reversed process launch order in
rounds 2, 3, 6 and 7. This changes the number of worker pools,
processes and drives per server. It is a diagnostic comparison
and cannot establish single-server capacity.

The [eight pairs](journal-alloc-duet-queue.csv) verified 10,368,000
operations, 8,000 cold reopens and 48,000 denials. Each client
ran 432 cycles per drive. We estimated the start of each timed
interval by adding setup and warmup to the launch timestamp.
This omits client process startup. The maximum estimated gap
was 180 ms and every pair overlapped for at least 98% of each
timed interval.

| Pair | D ops/s | Bounded ops/s | Change |
| ---: | ---: | ---: | ---: |
| 1 | 20,593 | 20,970 | +1.83% |
| 2 | 9,178 | 9,188 | +0.11% |
| 3 | 12,613 | 12,668 | +0.44% |
| 4 | 20,120 | 19,961 | −0.79% |
| 5 | 15,880 | 15,873 | −0.05% |
| 6 | 13,640 | 13,736 | +0.70% |
| 7 | 11,601 | 11,597 | −0.03% |
| 8 | 15,793 | 15,876 | +0.52% |

Median throughput changed from 14,717 to 14,804/s per server.
The median within-pair change was +0.28% overall and +0.64%
in the first 12 seconds. Median p99 went from 290 to 293 ms.
PUT p99 increased from 368 to 401 ms. The bounded build won
five throughput comparisons and three p99 comparisons.

Using [per-second counts](journal-alloc-duet-queue-seconds.csv),
we omitted second zero and any second either client did not
complete in full. Of 357 matched seconds, D fell below 10,000
operations in 154 and the bounded build in 156. They did so
together in 152 seconds. Pearson correlation across the 357
pairs of counts was 0.988. Both servers slowed at nearly the
same time, consistent with a shared bottleneck. The comparison
cannot rule out a cost on a less saturated host or on a single
server with all 1,000 drives.

#### Writers sharing a bounded block cache

We repeated the [one-drive HTTP tests with the cache enabled](journal-alloc-writers-cachequeue.csv)
on both servers. Both used paired checkpoints, 64 KiB page
reuse and 12 entries with a 768 KiB budget. Pairs alternated
which server went first. Both processes in each pair received
the same sequence of payloads. Each writer used its own file
except in the four-reader rows, where all writers replaced
the same file and each reader checked complete versions.
All 100 timed runs completed. The client verified 135,168 PUTs,
64,621 concurrent GETs and 1,464 final files after cold reopen.

| Writers | Readers | PUT KiB | Chunk KiB | Pairs | PUT/s D / bounded | PUT p99 ms D / bounded | Faster pairs |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0 | 128 | 16 | 6 | 2,146 / 2,221 | 0.96 / 0.68 | 4/6 |
| 32 | 0 | 128 | 16 | 8 | 5,177 / 5,272 | 11.24 / 12.64 | 4/8 |
| 32 | 4 | 128 | 16 | 8 | 2,287 / 2,242 | 20.63 / 21.02 | 2/8 |
| 1 | 0 | 128 | 64 | 6 | 2,344 / 2,569 | 0.62 / 0.54 | 4/6 |
| 32 | 0 | 128 | 64 | 8 | 7,352 / 7,310 | 11.67 / 9.98 | 3/8 |
| 32 | 4 | 128 | 64 | 8 | 2,970 / 3,159 | 21.05 / 12.10 | 6/8 |
| 32 | 0 | 4 | 64 | 6 | 10,710 / 10,237 | 6.62 / 7.53 | 2/6 |

With four readers and 64 KiB chunks, median GET throughput
increased from 4,839 to 4,978/s and GET p99 decreased from 1.90
to 1.84 ms. With 16 KiB chunks the rate fell from 5,212 to
5,065/s and GET p99 increased from 1.49 to 1.51 ms. The smaller
4 KiB PUTs without readers lost 4.4% and p99 increased in
five of six pairs. The reason to bound the queue is the
measured backlog and memory use during sustained admissions.
The results do not support a general throughput claim.

#### Counting reads during eviction

The cache used to collect an entry's hits just before removing
it. A reader holding that entry could increment the counter
afterwards. In a regression test on the previous implementation
all 32,768 reads returned the right bytes, but the cache
recorded only 32,582 lookups.

We moved the counters to the cache. Threads spread writes
over eight sets of counters, each aligned to 128 bytes. A hit
records recency on the block and increments the thread's
counter. The cache keeps totals across replacement, deletion
and clearing. A miss that later shares a fill counts as one
miss. Reading statistics adds up eight sets of counters without
scanning every slot. During activity the fields can be sampled
at different instants. Read after the workers finish to reconcile
totals.

The trade-off is 1 KiB of counters per cache, including
padding. Across 1,000 caches that is 0.98 MiB before subtracting
the six previous cache counters and one 8-byte counter per
resident block. The allocation containing the counters also has
stricter alignment. This estimate covers the counters alone.

In [six rounds with six builds](journal-alloc-account-contention.csv)
we compared the previous code (`reserve`), one cache-wide hit
counter (`directhit`), eight hit counters (`lanes`), and four,
eight or sixteen sets of all six read counters (`smallstats`,
`allstats`, `widestats`). Each build read and checked 50,331,648
slices. The previous counters missed 26,490 lookups. All five
alternatives recorded every lookup.

One shared hit counter reduced median throughput on the 32-block
cycle with room for 128 blocks from 30.96 to 12.22 million
reads/s at 32 threads. Keeping one shared set of miss counters
with eight hit counters cost throughput on the 4,096-block
random workload, from 3.25 to 2.23 million/s. We chose eight
sets of all read counters. Sixteen were faster on some
32-thread tests but used twice the space and lost throughput
in the eight-thread resident cycle.

For a [second comparison](journal-alloc-recount-contention.csv)
we kept just the previous and selected builds. Each pair ran
1,048,576 reads per process with the same cache, backing store
and timing method as the sustained miss comparison above. All
reads copied and checked 64 bytes from offset 128 in a 1 KiB
block. The one-block case started warm. For the cycles and
random reads we cleared the cache after loading the backing
store. We balanced which version ran first. The rates are
medians of eight runs in millions of reads/s. The final column
counts pairs with a higher rate on the new build.

| Threads | Blocks and pattern | Entries | Before | After | Faster pairs |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | 4,096 random | 12 | 0.648 | 0.669 | 4 |
| 1 | 32 cycle | 12 | 0.750 | 0.755 | 5 |
| 1 | 32 cycle | 128 | 9.67 | 9.71 | 5 |
| 1 | 1 warm | 12 | 9.86 | 9.91 | 6 |
| 8 | 4,096 random | 12 | 2.98 | 3.13 | 6 |
| 8 | 32 cycle | 12 | 1.80 | 1.91 | 8 |
| 8 | 32 cycle | 128 | 27.61 | 39.34 | 8 |
| 8 | 1 warm | 12 | 13.29 | 37.91 | 8 |
| 32 | 4,096 random | 12 | 3.04 | 3.33 | 6 |
| 32 | 32 cycle | 12 | 1.85 | 1.84 | 4 |
| 32 | 32 cycle | 128 | 30.79 | 39.72 | 8 |
| 32 | 1 warm | 12 | 11.63 | 35.75 | 8 |

The new build reconciled 100,663,296 reads exactly. The old
one missed 33,545. With 32 readers the median p99 for the warm
block dropped from 1.50 to 0.73 µs. With continual evictions on
the 32-block cycle it rose from 201 to 204 µs. Peak process RSS
on the 32-thread random workload was 25.63 and 25.78 MiB.

In a [third comparison](journal-alloc-resident-contention.csv)
we quadrupled the length of the two mostly resident cases
to 4,194,304 reads per process. The new counters recorded
201,326,592 out of 201,326,592 reads. At 32 threads the warm
block improved from 11.98 to 41.52 million/s and the cycle
from 35.47 to 43.86 million/s, both faster in eight of eight
pairs. At one thread the cycle ran at 9.64 and 9.62 million/s.
Expect the largest gains when many readers share hot blocks.

To exercise the same four patterns in the checkout, run the
diagnostics one at a time. These tests check byte contents,
counts, provider errors and capacity. The timed comparisons
above used separate executables with the same load and a
two-thread Tokio runtime. A test binary has a different memory
footprint, and the longer cases retain more latency samples.

```sh
./scripts/cargo-shared test --release --locked -p mount-rs-block-cache --no-default-features --features ram --lib \
  ram::miss_profile -- --ignored --nocapture --test-threads=1
```

The rates in these tests are in-memory block reads on a single
drive. The mixed HTTP tests time complete file operations and
check persistence on separate drives.

### Where the server allocates memory

We sampled allocation sites on the 1,000-drive workload with
64 KiB chunks, paired checkpoints, a reuse request at 64 KiB
and a 768 KiB cache per drive. These [four runs](journal-alloc-showpath-mixed.csv)
used two instrumented builds. One measured allocation stacks
on the earlier `path` implementation. The other measured
cache insertions on `reserve`, with the waiting queue bounded.
Both count Rust allocator calls throughout the server. Their
timed windows include 36 cycles per client and exclude setup,
the checks at the end, and the restart. Together they verified
432,000 requests, 4,000 reopens and 24,000 cross-drive denials.
We use these runs for attribution only. Sampling stacks adds
work and reserved memory.

#### Small allocations and large buffers

The [call counts](journal-alloc-showpath-mixed-counts.csv) and
[bytes by size](journal-alloc-showpath-mixed-sizes.csv) tell
different stories. In the two stack runs, requests of up to
32 bytes accounted for 47.4% of calls and 0.81% of bytes.
Requests of exactly 64 or 128 KiB accounted for 0.40% of calls
and 45.7–45.8% of bytes. Calls requesting at least 4 KiB
accounted for 77.7% of bytes. The bins give inclusive upper
bounds with powers of two split out. In this version of the
counter, zero covers sizes above 512 KiB except exactly 1 MiB,
which has its own row.

A successful allocation or reallocation contributes the full
requested size. A successful reallocation also releases the
old size. This measures traffic through the Rust allocator.
The [live samples](journal-alloc-showpath-mixed-live.csv) instead
track cumulative requested bytes minus released bytes at roughly
100 ms intervals, including memory still held from startup.
A sample can miss a short peak. RSS also includes stack pages,
native libraries and memory retained by the allocator.

#### Sampled allocation stacks

A diagnostic allocator sampled successful calls in the server
with a separate pseudo-random stream per thread. The sampling
probability was 1/512 below 1 KiB, 1/128 from 1 KiB, 1/32 from
8 KiB and 1/8 from 64 KiB. We kept at most 36 frames and
symbolized executable offsets against that exact binary. Both
runs fit inside the sample buffer. We grouped calls by the
first matching server or library frame, separating the HTTP/1
receive buffer reserves by calling path. Inlining can put a
helper's cost under its caller.

The [54,742 samples](journal-alloc-showpath-mixed-stacks.csv)
weighted by inverse probability yielded 81.57 calls and 61,642
requested bytes per operation. The full counters measured 82.49
calls and 61,658 bytes. Individual sites have more sampling
error than the total. Each row below is a share of that total
divided by all operations, including DELETEs.

| Stack group | Estimated bytes/op |
| --- | ---: |
| HTTP/1 keep-alive read buffer | 11,696 |
| Journal block PUT | 6,638 |
| Whole-file read snapshot | 6,637 |
| Cache PUT | 6,626 |
| HTTP file handler | 6,530 |
| HTTP/1 body read buffer | 6,346 |
| Journal pack read | 4,393 |
| HTTP/1 response dispatch | 2,175 |

The two receive buffer paths together accounted for about 29%
of the bytes. A reserve can happen while the server checks
whether the client has closed the connection during a response.
A call to reserve does not imply that data arrived.

#### Did the waiting queue fill on separate drives?

The second build [counted cache admissions](journal-alloc-showpath-mixed-admissions.csv)
in both phases. Each run made 11,300 direct insertions through
setup and 46,534 during the timed workload. None waited, entered
the queue or got skipped because it was full. Each client was
issuing one operation at a time on a private drive. Contending
for the same cache index requires a different test, such as the
32 readers on one drive above.

#### Memory reserved by a pending operation

A private release example measured [future sizes](journal-alloc-plain-states.csv)
with the memory stores and a block cache. These are bytes in
the unpolled Rust future, including the inner state for boxed
cache methods. Nested futures can occupy the same space at
different times. These numbers depend on the compiler and
concrete types. They cannot be added together or interpreted
as bytes allocated per request.

| Future | Queue limit (`reserve`) | Replacement and lease changes (`admitted`) | Also use one invalidation stamp (`minicache`) |
| --- | ---: | ---: | ---: |
| Renew lease | 1,000 | 296 | 296 |
| Atomic write | 3,616 | 2,816 | 2,816 |
| Publish namespace | 1,880 | 1,272 | 1,272 |
| Submit unlink | 2,648 | 2,080 | 2,080 |
| Cache PUT | 568 | 568 | 64 |
| Cache GET | 120 | 120 | 120 |
| HTTP request | 4,616 | 4,616 | 4,616 |

The renewal prototype allocates a separate future only when
it has to reacquire an expired lease. A cache PUT starts
before it knows the block ID. The stamp prototype saves one
sequence number at that point and checks the affected stripe
at insertion. Previously each PUT retained a copy of all
64 stripe counters across the backing write.

#### Comparing allocation changes with the same counters

These [36 runs](journal-alloc-plain-mixed.csv) used the same
server-wide Rust counters across six variants. They had no
sampling of stack traces or instrumentation around individual
functions. The latter changes how much state futures hold,
so compare these numbers within this table. We rotated builds
through all six positions on the same host. Each trial used
1,000 clients and 1,000 fresh authenticated drives with the same
36-cycle workload and storage options as the stack traces.
All 3,888,000 requests, 36,000 reopens and 216,000 cross-drive
denials passed.

Each figure is a median across six trials. The [allocation
counts](journal-alloc-plain-mixed-counts.csv) and [size
buckets](journal-alloc-plain-mixed-sizes.csv) cover the timed
interval. The [live samples](journal-alloc-plain-mixed-live.csv)
also include allocations still held from setup. RSS includes
the whole process. We use the instrumented rates to show the
spread in this experiment.

| Build | Calls/op | Bytes/op | Peak live MiB | Final live MiB | Peak RSS MiB | Ops/s | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `native` | 117.02 | 67,557 | 529.2 | 485.2 | 630.3 | 33,014 | 268.70 |
| `nativepath` | 82.40 | 61,923 | 303.7 | 237.9 | 400.4 | 17,265 | 343.90 |
| `nativereserve` | 82.02 | 61,773 | 296.6 | 236.5 | 381.5 | 33,592 | 182.70 |
| `nativeadmitted` | 77.63 | 60,204 | 298.9 | 235.9 | 385.4 | 19,913 | 482.13 |
| `nativeminicache` | 77.61 | 60,092 | 299.3 | 235.0 | 391.8 | 15,868 | 403.81 |
| `nativeindexed` | 76.28 | 59,731 | 290.1 | 233.3 | 364.6 | 26,746 | 328.13 |

The control (`native`) is the journal build at `811804ff`. The
next two add the earlier D changes and the queue limit in turn.
All three subsequent builds are experiments. `nativeadmitted`
restores fixed chunkers without boxing them, moves whole-file
layouts through preparation and retry, and boxes the rare lease
recovery. `nativeminicache` adds the invalidation stamp described
above. `nativeindexed` also shares one immutable allocation
between the read table and both cache indexes, and can retire
one entry without allocating a list. All six predate the
correction to read counters during eviction.

The last build reduced allocation calls by 34.8%, bytes by
11.6% and sampled peak RSS by 42.2% relative to the first.
Much of that saving was already present in `nativereserve`.
Relative to that build the improvements were 7.0%, 3.3% and
4.4%. It saved calls and requested bytes in all six pairs and
peak RSS in four. Buffers of exactly 64 or 128 KiB still cost
about 28,300 bytes per operation in both builds.

`nativeindexed` won three of six pairs against `nativereserve`
for throughput and three for p99. Its median rate fell 20.4%
and p99 rose 79.6%. Taking the median of within-round changes
instead gives a 13.1% rate loss and a 0.6% increase in p99.
The indexed runs ranged from 13,846 to 46,764 operations/s.
The changes to allocation traffic were considerably more
repeatable than changes to elapsed time.

#### Allocation changes on 32 separate drives

These [216 runs](journal-alloc-plain-cases.csv) used the same
six builds and 32 independent clients, one per drive. We ran six
rounds in each case and verified 3,193,344 operations, 6,912
reopens and 41,472 denials. Each cell compares the medians for
`nativereserve` and `nativeindexed`. All cases except the second
used a 768 KiB, 12-entry block cache per drive. The journal mix
used 216 cycles, WAL used 108 and the fixed sizes used 128.

| Profile | Calls/op | Requested bytes/op | Instrumented ops/s |
| --- | ---: | ---: | ---: |
| Journal, mixed | 86.32 / 80.62 | 59,925 / 57,899 | 43,337 / 43,239 |
| Journal, mixed, cache off | 83.68 / 79.31 | 54,924 / 53,337 | 43,880 / 43,360 |
| SQLite WAL, mixed | 92.94 / 87.23 | 65,544 / 63,631 | 6,416 / 7,155 |
| Journal, 4 KiB | 82.63 / 77.23 | 27,023 / 25,062 | 50,139 / 49,917 |
| Journal, 16 KiB | 83.47 / 78.07 | 51,369 / 49,404 | 44,380 / 43,708 |
| Journal, 128 KiB | 109.32 / 100.47 | 327,043 / 324,358 | 23,256 / 24,439 |

The metadata changes also helped with the cache disabled.
For a fixed 4 KiB file, the combined changes saved 7.3% of
requested bytes. For 128 KiB files the saving fell to 0.8%,
which motivated measuring payload copies separately.

#### Passing the stored buffer back to the cache

The [next 16 runs](journal-alloc-transfer-mixed.csv) rotated four
builds through all four positions, using the same clients, payloads
and storage settings. We verified another 1,728,000 requests,
16,000 reopens and 96,000 cross-drive denials. Each table entry is
a median across four trials. The [counts](journal-alloc-transfer-mixed-counts.csv),
[size buckets](journal-alloc-transfer-mixed-sizes.csv) and
[live samples](journal-alloc-transfer-mixed-live.csv) use the same
units as the preceding table.

The control here is `nativeindexed`. `nativecharged` lets the
journal worker return the queued buffer with a successful PUT,
then removes any excess capacity before cache insertion.
`nativetightest` also keeps a complete HTTP body frame as received
when its length matches the declaration. `nativewaiting` repeats
the earlier queue test with [admission counts](journal-alloc-transfer-mixed-admissions.csv).

| Build | Calls/op | Bytes/op | Peak live MiB | Final live MiB | Peak RSS MiB | Ops/s | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `nativeindexed` | 76.27 | 59,836 | 297.0 | 233.7 | 381.3 | 19,882 | 357.88 |
| `nativecharged` | 75.96 | 53,333 | 293.3 | 234.0 | 418.3 | 39,900 | 133.75 |
| `nativetightest` | 75.71 | 51,930 | 284.2 | 233.8 | 358.2 | 28,944 | 221.74 |
| `nativewaiting` | 82.00 | 61,963 | 303.0 | 236.5 | 438.6 | 18,431 | 359.05 |

Returning the worker buffer saved 6,503 bytes per operation
(10.9%). The candidate saved bytes, finished faster and reduced
p99 in all four pairs. The median of the paired rate changes
was +57.8%. However, the process also used more RSS in three
pairs, reaching 545.5 MiB in one run. The highest live sample
in that run was 290.5 MiB. We cannot infer a release speedup
or a lower memory limit from these profiles.

Keeping a whole HTTP frame saved another 1,403 bytes per
operation. Throughput fell at the median and improved in only two
pairs. The queue trials again recorded 46,534 direct admissions
and zero queued or skipped per run.

These two buffer experiments have different risks. A completed
worker reply can keep a payload alive after the worker releases
its queue permit, until the caller runs again or drops the
request. A small HTTP frame can refer to a much larger receive
buffer. These measurements precede tests with bounded outstanding
reply bytes and trimming the receive allocation.

#### Counting allocations on the drive with 32 writers

The [one-drive runs](journal-alloc-writer-meter-pending.csv) put
the start marker at the barrier after every connection warmed up.
The last writer sent the finish marker before the barrier released
the writers for readback. There were no readers during the timed
interval. Each pair used the same random payloads in opposite
build order from the previous pair. All 106,496 PUTs succeeded
and all 1,320 final files matched after a cold restart.

Each cell compares the medians for `nativereserve` and
`nativeindexed` on one journal with a 12-entry cache. A shared
path means all writers replaced one file. Other cases used one
file per writer. The 4 KiB chunk case used a 2 MiB reuse interval,
all others 64 KiB. The allocation meter was active in both builds.

| Writers | Path | PUT / chunk KiB | Pairs | Calls/PUT | Bytes/PUT | Peak live MiB | PUTs/s | PUT p99 ms |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Own | 128 / 64 | 4 | 173 / 152 | 613,104 / 612,697 | 1.31 / 1.17 | 2,672 / 2,669 | 0.435 / 0.445 |
| 32 | Own | 128 / 64 | 6 | 147 / 127 | 701,951 / 694,855 | 16.03 / 14.90 | 8,984 / 9,056 | 5.715 / 5.705 |
| 32 | Shared | 128 / 64 | 6 | 170 / 149 | 682,128 / 677,751 | 13.95 / 13.82 | 4,268 / 4,328 | 7.835 / 7.820 |
| 1 | Own | 128 / 16 | 4 | 322 / 277 | 655,559 / 635,359 | 0.77 / 0.65 | 2,535 / 2,573 | 0.490 / 0.460 |
| 32 | Own | 128 / 16 | 6 | 282 / 250 | 691,109 / 682,968 | 15.32 / 15.03 | 5,646 / 5,693 | 10.185 / 9.735 |
| 32 | Shared | 128 / 16 | 6 | 319 / 274 | 712,414 / 699,372 | 13.63 / 13.45 | 4,061 / 4,109 | 8.420 / 8.400 |
| 32 | Own | 4 / 64 | 4 | 125 / 108 | 49,827 / 45,938 | 1.40 / 1.38 | 11,061 / 11,093 | 6.400 / 6.335 |
| 32 | Own | 128 / 4 | 4 | 811 / 742 | 823,212 / 794,417 | 18.59 / 16.73 | 3,996 / 3,679 | 15.225 / 18.820 |

The indexed build saved calls in all 40 pairs and bytes in 35.
With 64 KiB chunks and separate paths the control made fewer
calls per PUT with 32 writers than with one. It requested 14.5%
more bytes per PUT, held over twelve times as much live memory
at the sampled peak and took over thirteen times as long at p99.
Removing another 20 allocations per PUT changed median p99 by
only 0.010 ms. This is consistent with the earlier
[measurement of time waiting on other writers](#which-stages-grew-with-32-writers).
The 4 KiB chunk case lost 7.9% in median throughput and took
23.6% longer at p99 despite saving 69 calls per PUT.

#### When the file contains many blocks

We also [isolated the cost of creating, replacing and removing a file](journal-alloc-leaf.csv)
with in-memory stores, an exclusive writer and no block cache or
HTTP. We used 12 rounds, each with six builds in separate
processes. Each build appeared twice in each position and each
ordered pair of builds appeared twice as neighbors. Every process
checked readback and deletion. We counted allocator calls for
one warmed operation, then disabled counting and took the median
of seven timed batches. This leaves the cost of checking the
counter switch in all builds. The table gives medians across
the 12 processes per build.

The control (`allstats`) has the earlier allocation changes
and the corrected cache counters. `admitted` uses the same
replacement, retry and lease changes as `nativeadmitted`.
Three builds add one change each to `admitted`. `leaves` keeps a
snapshot of the original inode and replaces its entry without
copying the old extents. `borrowlist` moves the prepared extent
list into the exclusive publication only after all conflict
checks. `unlink` skips editing the old layout on the last unlink
of a closed inode. `noextent` combines all three changes.

| Edit | File / blocks | Calls before / combined | Requested bytes before / combined | Time µs before / combined | Faster rounds |
| --- | --- | ---: | ---: | ---: | ---: |
| Create | 4 KiB / 1 | 64 / 49 | 9,233 / 6,462 | 11.82 / 11.39 | 12/12 |
| Replace | 4 KiB / 1 | 72 / 53 | 9,955 / 6,871 | 11.99 / 11.29 | 12/12 |
| Unlink | 4 KiB / 1 | 36 / 36 | 5,714 / 5,146 | 3.17 / 2.94 | 12/12 |
| Replace | 128 KiB / 2 | 86 / 64 | 11,618 / 8,135 | 248.98 / 247.97 | 11/12 |
| Create | 8 MiB / 2,048 | 20,769 / 16,660 | 2,223,212 / 1,675,939 | 16,972 / 16,861 | 11/12 |
| Replace | 8 MiB / 2,048 | 24,871 / 18,711 | 2,768,436 / 1,948,599 | 17,156 / 16,918 | 11/12 |
| Unlink | 8 MiB / 2,048 | 2,083 / 2,083 | 277,965 / 277,397 | 73.76 / 24.47 | 12/12 |

The largest replacement saved 820 KB in allocation traffic
while elapsed time improved by only 1.4%. The cost of hashing
and storing all the new blocks remains. For unlink the time
saving was much larger. The counted operation followed a
verification read with strict access times. The timed unlink
loop followed writes with no intervening read. That distinction
affects how much metadata the next mutation must copy.

A [follow-up with four preparations](journal-alloc-read-before-write.csv)
isolated the effect of a pending access time. We measured a
single edit after a write or a read under each policy, four
processes per build. We checked that only a read under strict
access times queued a timestamp. For an 8 MiB file with 2,048
blocks the median counts were as follows.

| Edit in `noextent` | Pending timestamp | Calls | Requested bytes |
| --- | --- | ---: | ---: |
| Replace | Yes | 18,711 | 1,948,599 |
| Replace | No | 16,657 | 1,675,555 |
| Unlink | Yes | 2,083 | 277,397 |
| Unlink | No | 29 | 4,353 |

Applying a pending timestamp to a snapshot still copied
the existing file layout in this candidate. With no pending
timestamp `admitted` needed 2,082 calls and 277,333 bytes
for unlink. The three preparations with no pending timestamp
gave equal counts, including the write under strict access
times. These are diagnostic runs. We kept access time policy
fixed for each server comparison.

We also measured [construction of an empty block cache](journal-alloc-cache-construction.csv).
In the `allstats` build a 12-entry cache made eight allocations
requesting 5,680 bytes. Initializing the state directly avoided
building and discarding a second set of counters, bringing
this to five calls and 3,376 bytes. Across 1,000 drives the
difference is 3,000 calls and 2.20 MiB in allocation traffic
at setup. The active cache has the same size in both cases.
The server now initializes the state directly, sharing the
configured lookup table with the cache index from the start.
The other two builds used the earlier counter layout and saved
1,152 bytes per cache.

#### Keeping pending timestamps without copying the old layout

The [first change](journal-alloc-read-before-write-late.csv)
(`late`) captures the pending timestamps as before. A batch
of whole-file writes and unlinks applies them to the surviving
inodes after editing. If a handle keeps the last unlinked inode
open, that inode gets its pending time before it leaves the
namespace. The change saved one copy of the old file layout
in every case with a pending timestamp. It also added 24 bytes
per edit when nothing was pending.

The [second change](journal-alloc-read-before-write-scopedlate.csv)
(`scopedlate`) ends the preparation step before waiting for
publication. It saved 256 bytes per edit over `late` in all
256 measurements. The table compares the original snapshot
order in `noextent` with the second change. All these edits
follow a strict read with one pending timestamp.

| Edit | Blocks | Calls before / after | Requested bytes before / after |
| --- | ---: | ---: | ---: |
| Replace | 1 (4 KiB) | 53 / 47 | 6,871 / 5,910 |
| Replace | 2 (128 KiB) | 64 / 57 | 8,135 / 7,041 |
| Replace | 2,048 (8 MiB) | 18,711 / 16,658 | 1,948,599 / 1,675,387 |
| Unlink | 1 (4 KiB) | 36 / 30 | 5,146 / 4,185 |
| Unlink | 2,048 (8 MiB) | 2,083 / 30 | 277,397 / 4,185 |

A closed last unlink without a pending timestamp used 29 calls
and 4,121 bytes for every file size tested. These figures come
from the in-memory fixture above. Physical block reclamation,
persistence and network handling are outside the measurement.

### Checking the write path without allocation counters

These [136 single-drive trials](journal-alloc-writers-admitted.csv)
compared two release builds. `mainline` has the Rust sources
from `01b4e585`, including the bounded cache queue and corrected
hit counters. `finalwork` moves the path and prepared layout
into the mutation queue and returns them to the caller for a
retry. It also restores the fixed chunk size without a boxed
chunker, sizes the read batch to the available extents, and
allocates the expired-lease recovery future only on that path.
The journal, sync calls, replay rules and client were the same.

We disabled the application block cache for this test. The
writers used separate files unless marked shared. In a shared
test four readers also verified complete versions of the file.
PUTs were 128 KiB unless specified. Each row gives medians
across paired trials, with each build going first equally often.

| Writers | Chunk / reuse (KiB) | PUT/s before / after | PUT p99 ms before / after | Higher rate | Lower p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 16 / 64 | 2,512 / 2,578 | 0.515 / 0.545 | 3/6 | 3/6 |
| 32 | 16 / 64 | 5,711 / 5,890 | 10.155 / 9.570 | 7/8 | 6/8 |
| 32 | 16 / 2,048 | 8,352 / 8,214 | 7.645 / 7.475 | 4/8 | 4/8 |
| 1 | 64 / 64 | 2,661 / 2,690 | 0.480 / 0.440 | 2/6 | 3/6 |
| 32 | 64 / 64 | 8,460 / 8,657 | 6.320 / 5.910 | 4/8 | 5/8 |
| 32 | 64 / 2,048 | 9,826 / 9,839 | 6.140 / 6.165 | 4/8 | 3/8 |
| 32 shared | 16 / 64 | 2,121 / 2,124 | 16.765 / 16.980 | 2/6 | 3/6 |
| 32 shared | 64 / 64 | 3,187 / 3,187 | 11.190 / 11.200 | 3/6 | 3/6 |
| 32, 4 KiB PUT | 64 / 64 | 10,905 / 10,933 | 6.325 / 6.410 | 3/6 | 2/6 |
| 32 | 4 / 2,048 | 4,336 / 4,180 | 15.470 / 14.950 | 3/6 | 3/6 |

The completed runs covered 204,800 PUTs, 49,651 verified
reads and 2,864 file checks after reopening. With 32 separate
writers and a 64 KiB reuse interval, median p99 improved 5.8%
with 16 KiB chunks and 6.5% with 64 KiB chunks. Sharing a
single file gave little change. With 4 KiB chunks the median
rate fell 3.6%.

#### With 1,000 clients and extra writers on the first drive

For [six pairs with 32 additional writers](journal-alloc-admitted-writers.csv)
we used 216 cycles per client, setting C and a 16 MiB block
file limit. The extra writers replaced their own 128 KiB files
on the first drive 216 times each. All 1,000 clients stayed
active for the first two seconds. The mixed rate excludes
the extra PUTs. We kept all runs, including the stalls.

| Median | Before | After | Better pairs |
| --- | ---: | ---: | ---: |
| Mixed ops/s | 18,802 | 20,027 | 2/6 |
| Mixed ops/s in first 2 s | 22,703 | 19,547 | 1/6 |
| Mixed p99 (ms) | 385.80 | 413.72 | 1/6 |
| PUT p99 (ms) | 490.04 | 611.46 | 0/6 |
| GET p99 (ms) | 13.96 | 14.55 | 2/6 |
| DELETE p99 (ms) | 294.07 | 296.17 | 2/6 |
| Extra PUT/s | 2,025 | 1,607 | 2/6 |
| Extra PUT p99 (ms) | 100.63 | 166.20 | 2/6 |
| Final RSS (MiB) | 449.8 | 437.5 | 3/6 |

The ratio of median mixed rates was 1.065. The median of
the six within-pair ratios was **0.801**, with a range of
0.671 to 1.472. PUT p99 increased in every pair. Lower
allocation counts on their own do not establish that this
change helps under sustained write load. The runs verified
7,776,000 mixed operations, 82,944 extra writes, 12,000
reopens and 72,000 access denials. The separate comparison
against the original defaults has no extra writers.

#### With 12 cache entries on one drive

We ran [100 trials of a shared cache entry](journal-alloc-writers-cacheindexed.csv)
and [100 trials that also reused the storage buffer](journal-alloc-writers-cachereply.csv).
Each series repeated the `mainline` control and changed only the
server under test. Both used the 12-entry, 768 KiB cache and a
64 KiB reuse interval. The first candidate (`finalindex`) adds
a shared entry for the two cache indexes and a smaller record of
pending invalidations to `finalwork`. The second (`finalreply`)
also returns the stored buffer after a successful write. It
limits bytes and entries held by pending replies. At that limit
the write still completes through the regular path.

Each row compares 32 writers against the control from the
same series. Six pairs used 4 KiB uploads. Eight pairs used
128 KiB uploads for each other case. Readers still checked
each version in the shared cases. Compare within each row
because the control rates changed between series.

| Candidate | Path | Upload / chunk (KiB) | PUT/s before / after | PUT p99 ms before / after | Higher rate | Lower p99 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Shared entry | Own | 128 / 16 | 5,376 / 5,559 | 12.650 / 12.120 | 6/8 | 4/8 |
| Shared entry | Shared | 128 / 16 | 2,424 / 2,437 | 15.330 / 16.180 | 3/8 | 3/8 |
| Shared entry | Own | 128 / 64 | 8,297 / 8,106 | 8.205 / 8.670 | 2/8 | 3/8 |
| Shared entry | Shared | 128 / 64 | 2,470 / 2,415 | 21.900 / 25.455 | 3/8 | 3/8 |
| Shared entry | Own | 4 / 64 | 8,149 / 8,357 | 11.365 / 10.375 | 3/6 | 4/6 |
| Buffer reuse | Own | 128 / 16 | 4,364 / 4,380 | 20.460 / 19.615 | 5/8 | 6/8 |
| Buffer reuse | Shared | 128 / 16 | 2,361 / 2,464 | 16.620 / 14.720 | 5/8 | 5/8 |
| Buffer reuse | Own | 128 / 64 | 6,688 / 7,243 | 19.855 / 15.820 | 6/8 | 5/8 |
| Buffer reuse | Shared | 128 / 64 | 3,563 / 3,620 | 9.995 / 10.105 | 5/8 | 4/8 |
| Buffer reuse | Own | 4 / 64 | 8,296 / 7,707 | 10.735 / 11.510 | 2/6 | 1/6 |

With 128 KiB uploads and 64 KiB chunks on separate paths, the
second candidate improved the median rate by 8.3% and reduced
p99 by 20.3%. But 4 KiB uploads lost 7.1% in median throughput
and took 7.2% longer at p99. Across the two series, including
single-writer trials, we checked 270,336 PUTs, 119,244 reads
and 2,928 files after restart.

### Allocations and errors when a write spans many blocks

The [in-memory measurements](journal-alloc-puts.csv) cover 12
file and chunk size combinations. In each of 12 rounds we ran six
release test processes in an order balanced for position and
adjacent pairs. Each process warmed two files' worth of data
at the same path, then counted allocations and reallocations
in one replacement after a read, one unlink after a read and
one creation. For timing, counting was off. Each process took
the median of seven batches, checking the final contents.

The control here is the experimental `scopedlate` build above.
The only change in `manyputs` is how it collects block results.
It polls the provider futures in one reusable list and stores
each completed extent in its original slot until the batch
finishes. It keeps the limits of 64 blocks and 8 MiB in flight,
with at least one block allowed. A single chunk skips the list.

| Replacement | Chunk KiB | Blocks | Calls before / after | Bytes before / after | Median µs before / after |
| --- | ---: | ---: | ---: | ---: | ---: |
| 4 KiB | 64 | 1 | 47 / 47 | 5,910 / 5,910 | 11.61 / 11.42 |
| 128 KiB | 64 | 2 | 57 / 55 | 7,041 / 6,577 | 249.07 / 247.97 |
| 128 KiB | 16 | 8 | 100 / 97 | 11,667 / 9,619 | 251.80 / 251.32 |
| 120 KiB | 4 | 30 | 256 / 251 | 29,525 / 21,125 | 251.06 / 248.23 |
| 124 KiB | 4 | 31 | 298 / 258 | 34,112 / 21,648 | 262.23 / 255.72 |
| 128 KiB | 4 | 32 | 306 / 265 | 34,843 / 22,171 | 266.61 / 263.61 |
| 256 KiB | 4 | 64 | 564 / 489 | 64,379 / 38,907 | 532.96 / 523.22 |
| 8 MiB | 4 | 2,048 | 16,658 / 14,382 | 1,675,387 / 1,076,539 | 17,141.98 / 16,790.47 |

At 32 blocks the saving was 36% of requested bytes. The
median paired time fell only 1.2%. Even the unchanged single
chunk path showed variation of this size. Using an iterator
with the old join (`iterputs`) saved just one allocation
and 3,584 bytes at 32 blocks. The other controls isolate the
pending timestamp change (`noextent`) and removing one shared
acknowledgment flag (`closed` and `readyputs`, without and with
the new batch respectively). The latter saved another 72 bytes
per replacement. None of these fixture times include HTTP or
disk waits.

#### When the first block never finishes

In the pinned `futures-util` 0.3.34, `try_join_all` switches to
`FuturesOrdered` above 30 entries. A later error may then wait
behind an unfinished earlier result. This threshold counts
blocks in one write, independently of the number of clients.

We [held the first put open](journal-alloc-puts-errors.csv) and
returned `ENOSPC` from either the second or last put in the first
batch at 11 sizes from 2 to 128 chunks. At two chunks these two
positions coincide. The store confirmed that the error occurred
in every case. We polled up to 256 times with a no-op waker and
counted pending calls before and after dropping the write.

| Implementation | Error on first poll | Still pending at poll 256 | Pending calls after drop |
| --- | ---: | ---: | ---: |
| Original join (`holdprior`) | 8/22 | 14/22 | 0 |
| Iterator and original join (`holditerated`) | 8/22 | 14/22 | 0 |
| Reusable list (`holdproposed`) | 22/22 | 0/22 | 0 |

The control used the `01b4e585` write path. Both ordered joins
stalled at every size above 30. With the reusable list, observing
an error released the earlier future immediately. Already
submitted storage jobs may still complete. The filesystem
publishes the replacement only after all required blocks succeed.

#### Changing only block batching on the HTTP server

We compared two uninstrumented release servers. `starterinit`
matches `bdc8e894`. `batchonly` adds just the reusable list and its
regression test. In the [136 trials without a block cache](journal-alloc-writers-chunkputs.csv)
and [100 with a 768 KiB, 12-entry cache](journal-alloc-writers-cacheputs.csv),
each pair used the same client, upload bytes and journal options.
We reversed the order in half the pairs. Writers replaced separate
files except for the shared rows, which used one file with four
additional readers. The upload size was 128 KiB except where shown.

| Writers | Cache | Chunk / reuse KiB | PUT/s before / after | PUT p99 ms before / after | Higher rate | Lower p99 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Off | 64 / 64 | 2,684 / 2,699 | 0.460 / 0.435 | 5/6 | 4/6 |
| 32 | Off | 64 / 64 | 9,087 / 9,190 | 5.690 / 5.580 | 5/8 | 5/8 |
| 32 | Off | 16 / 64 | 5,791 / 5,726 | 10.085 / 10.805 | 2/8 | 2/8 |
| 32 | Off | 16 / 2,048 | 8,003 / 8,173 | 8.825 / 8.230 | 5/8 | 6/8 |
| 32 | Off | 4 / 2,048 | 3,596 / 3,846 | 16.795 / 15.765 | 5/6 | 5/6 |
| 32 shared | Off | 64 / 64 | 3,157 / 3,186 | 11.080 / 11.275 | 5/6 | 1/6 |
| 1 | On | 64 / 64 | 2,669 / 2,663 | 0.450 / 0.440 | 2/6 | 3/6 |
| 32 | On | 64 / 64 | 8,937 / 9,019 | 6.225 / 5.655 | 5/8 | 6/8 |
| 32 | On | 16 / 64 | 5,652 / 5,663 | 10.510 / 10.440 | 5/8 | 2/8 |
| 32 shared | On | 64 / 64 | 3,595 / 3,603 | 9.915 / 9.910 | 4/8 | 4/8 |
| 32, 4 KiB PUT | On | 64 / 64 | 11,057 / 10,974 | 6.385 / 6.520 | 2/6 | 2/6 |

These trials verified 339,968 PUTs, 107,703 reads and 4,328
files after reopen. The clearest rate gain was 6.9% at 32
blocks per upload. The usual 64 KiB chunks give two blocks
and about a 1% gain with 32 independent writers. At 16 KiB
with frequent reuse and no cache, p99 increased 7.1%. The
smaller allocation footprint and prompt errors are the main
benefits of the change.

For [six mixed pairs](journal-alloc-singleputs-mixed.csv) with
the same two builds we used setting C and 36 cycles per drive.
Median throughput was 46,088 before and 46,021 ops/s after.
Three pairs improved, with a median paired change of +0.12%.
Median p99 went from 52.76 to 49.14 ms, improving in four
pairs. The sampled server peak was 341 versus 343 MiB. Across
all twelve trials, every client received at least 61 replies
within the first two seconds and none finished that soon.
These runs verified 1,296,000 mixed operations, 12,000 drive
reopens and 72,000 cross-drive denials.

### Where writes wait during slow seconds

We repeated the `mainline` and `finalwork` comparison with
timestamps in the journal. Here `waitbase` and `waitfast` label
those two diagnostic builds. Both used 1,000 clients, a separate
authenticated drive per client, setting C and 216 cycles. We
ran four pairs in each workload, reversing the order for the
middle two pairs. Sync calls and the storage format stayed the
same. These trials predate the change to block batching.

| Extra writers | Build | Mixed ops/s | Active ops/s | Mixed p99 ms | PUT p99 ms | GET p99 ms | Extra PUT/s | Peak RSS MiB |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | Control | 32,238 | 34,347 | 227.46 | 284.88 | 17.68 | 1,462 | 432 |
| 32 | Experiment | 33,828 | 30,863 | 131.30 | 208.68 | 16.62 | 1,444 | 464 |
| 0 | Control | 41,999 | 42,125 | 69.75 | 78.04 | 18.51 | — | 394 |
| 0 | Experiment | 33,628 | 39,238 | 256.66 | 376.69 | 14.82 | — | 460 |

The figures are medians across runs. RSS is the highest server
sample per run. The [busy drive runs](journal-alloc-workers-busy.csv)
used a 16 MiB block file limit and a two-second active interval.
The [separate drive runs](journal-alloc-workers-long.csv) used
2 MiB and twelve seconds. Extra PUTs on the first drive are
excluded from mixed ops/s. The two workloads also ran at
different times, so the difference between them cannot isolate
the cost of the extra writers. The 16 trials verified 10,368,000
mixed operations, 55,296 extra PUTs, 16,000 reopens and 96,000
cross-drive denials.

We ranked complete seconds by mixed requests completed, skipping
the first and last complete seconds of each run. The table
compares the bottom and top quarters within each trial, rounded
down to whole seconds. Each cell is the median of four trial
values. Wait runs from submission to a worker queue until the
job starts. It excludes earlier admission and the time taken to
form a batch. Sync measures time inside the file sync call. Each
event is counted in the second in which its timer stopped.
Wait and sync are means over events. One job can cover multiple
blocks, and the metadata pool also serves jobs other than
publication.

| Extra writers | Build | Quarter | Ops/s | Block wait ms | Metadata wait ms | Block sync µs | Metadata sync µs |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: |
| 32 | Control | Slow | 18,877 | 39.33 | 82.76 | 688 | 361 |
| 32 | Control | Fast | 45,443 | 0.10 | 26.30 | 66 | 50 |
| 32 | Experiment | Slow | 19,904 | 4.92 | 65.00 | 387 | 213 |
| 32 | Experiment | Fast | 45,022 | 0.08 | 28.01 | 65 | 49 |
| 0 | Control | Slow | 36,474 | 3.48 | 24.69 | 101 | 67 |
| 0 | Control | Fast | 46,541 | 0.12 | 25.58 | 65 | 49 |
| 0 | Experiment | Slow | 12,176 | 60.93 | 81.47 | 853 | 444 |
| 0 | Experiment | Fast | 45,581 | 0.24 | 27.85 | 69 | 52 |

With extra writers, the slow group had longer mean syncs for
both types of file in all eight trials. In the first control
run the longest sync in each pool reached 372 ms in the same
second. Block writes into the file took 14 µs on average in
the control's slow group versus 11 µs in the fast group.
These timings include scheduling delays. The host counters
cover other processes too.

Without extra writers, the experiment improved GET p99 in
all four pairs, but lost throughput and raised PUT p99 in
three. Its median paired rate fell 17.5%. We left the
experimental combination out of the server.

* With extra writers, see [client seconds](journal-alloc-workers-busy-seconds.csv),
  [worker events](journal-alloc-workers-busy-journal.csv) and
  [host samples](journal-alloc-workers-busy-host.csv).
* With one client per drive, see [client seconds](journal-alloc-workers-long-seconds.csv),
  [worker events](journal-alloc-workers-long-journal.csv) and
  [host samples](journal-alloc-workers-long-host.csv).

### Lease checks during slow storage operations

We reproduced an unexpected owner change with a single candidate,
an isolated Redis registry and a SQLite-backed split drive. This used
the [cluster failover fixture](../../../crates/mount-rs-cluster/tests/failover.rs)
with a 2 s lease, a 100 ms poll interval, a 1.5 s route TTL and
failback disabled. The route check stopped waiting after 500 ms.
The owner heartbeat allowed 1 s for its own renewal.

In a temporary test we waited for the route to be published, then held
`BEGIN IMMEDIATE` on a separate connection to `meta.db` for 775 ms
and rolled it back without changing any rows. We sampled the published
route and the supervisor's events 4 s after the helper exited.
[All eight runs](lease-delay.csv) used separate directories. The lock
and helper times are elapsed milliseconds since the initial route check.

| Build | Trials | Lease losses | Open attempts per trial | Initial → final fence |
| --- | ---: | ---: | ---: | ---: |
| `batchonly` at `db6467e0` | 3 | 3 | 6 | 1 → 2 |
| `safeowner` | 5 | 0 | 1 | 1 → 1 |

The SQLite worker could finish a renewal after the route check
stopped waiting. The worker changed the stored expiry. The next
check still held the old expiry, so an exact comparison failed even
though there was no competing writer. The same change of fence had
appeared in CI with failback disabled. The CI trace did not establish
what caused that occurrence.

The new code keeps one provider operation under the drive's lease
lock. A later caller can finish an interrupted renewal or recovery.
Before trusting a delayed result, it checks the returned token with
storage again. The heartbeat timeout still fails the drive closed.
Shutdown keeps the lease lock through release.

The [chunked filesystem tests](../../../filesystems/mount-rs-chunked/src/lib.rs)
use a manual clock to interrupt a check before renewal, after its
commit, after reacquisition and after loading the revision. They
repeat cancellation and verify that a real successor fences out the
old owner. A second test races a check with release and retries an
interrupted shutdown.

#### Mixed requests with the lease fix

We compared the two release builds on the same 1,000-drive
workload with setting C. The client, journal, cache and storage
settings were unchanged. In each of [six pairs](journal-alloc-renewal-mixed.csv)
the client made 36 cycles per drive. The order was balanced.
We checked 1,296,000 timed requests, 12,000 reopens and 72,000
cross-drive denials. Every client completed at least 80 requests
in the first two seconds of every run.

| Median across runs | Before | After |
| --- | ---: | ---: |
| Mixed operations/s | 46,131 | 46,268 |
| First two seconds, operations/s | 45,875 | 46,098 |
| Overall p99 ms | 54.16 | 47.65 |
| PUT p99 ms | 57.97 | 51.27 |
| GET p99 ms | 11.87 | 11.04 |
| DELETE p99 ms | 46.80 | 46.04 |
| Sampled peak server RSS MiB | 349.9 | 347.6 |

The fix raised throughput in three of six pairs. It lowered p99 in
four, with a median change of −6.0% within pairs. Neither variant
had a competing writer or injected delay during these runs. Use the
[original comparison](#rechecking-the-smaller-cache-against-the-original)
for the gain over the original server defaults.

#### Writer timing and memory during lease checks

We repeated the [writer comparison](journal-alloc-writers-owner.csv)
with [the same binaries](journal-alloc-writers-againowner.csv) after
the first series showed a higher tail latency for 16 KiB chunks.
The two series covered 409,600 PUTs, 98,335 verified reads and
5,728 files checked after reopening. Each column below is a median
over both series. Each row uses 32 writers sending 128 KiB per PUT,
the journal with paired checkpoints and no RAM block cache.
The shared-file cases include four readers. The last two columns
count pairs in which the new release did better.

| Path | Chunk KiB | Reuse KiB | Pairs | PUT/s before → after | PUT p99 ms before → after | Faster | Lower p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Own | 16 | 64 | 16 | 5,771 → 5,650 | 10.13 → 10.40 | 6 | 3 |
| Own | 16 | 2,048 | 16 | 7,881 → 7,813 | 8.99 → 8.92 | 5 | 8 |
| Own | 64 | 64 | 16 | 9,090 → 8,999 | 6.00 → 5.85 | 6 | 9 |
| Own | 64 | 2,048 | 16 | 9,802 → 9,829 | 6.24 → 6.19 | 10 | 7 |
| Own | 4 | 2,048 | 12 | 4,246 → 4,231 | 15.33 → 15.24 | 2 | 7 |
| Shared | 16 | 64 | 12 | 2,198 → 2,215 | 15.89 → 15.54 | 6 | 6 |
| Shared | 64 | 64 | 12 | 3,174 → 3,189 | 11.25 → 11.12 | 6 | 9 |

For the first row p99 went from 10.93 to 14.20 ms in the first
series and from 9.22 to 9.46 ms in the repeat. The median change
within pairs across the series was +6.6%. With 4 KiB chunks, the
median throughput change within pairs was −1.4%. The reliability
fix does not provide a consistent increase in write throughput.

The lease check now shares the lease object, including the owner
name. A provider renewal allocates one future that can outlive the
request. Recovery allocates its larger state only on a stale-token
error. The [instrumented comparison](journal-alloc-gatealloc-mixed.csv)
used the same 1,000 private drives and mix as the release comparison.
It checked 864,000 operations, 8,000 reopens and 48,000 denials in
four pairs.

| Median | Before | After |
| --- | ---: | ---: |
| Allocation calls/op | 81.98 | 80.23 |
| Requested bytes/op | 61,663 | 60,369 |
| Initial live MiB | 201.6 | 200.7 |
| Peak live MiB sampled every 100 ms | 277.5 | 295.5 |
| Final live MiB | 237.7 | 236.9 |
| Sampled peak server RSS MiB | 359.4 | 373.2 |

The [counters](journal-alloc-gatealloc-mixed-counts.csv) and
[size buckets](journal-alloc-gatealloc-mixed-sizes.csv) show fewer
calls and fewer bytes requested in all four pairs. The
[live samples](journal-alloc-gatealloc-mixed-live.csv) show lower
final live bytes in four pairs and lower peak live bytes in one.
RSS was higher in all four instrumented pairs. In the release runs,
it was higher in two of six pairs. Sampling can miss a short peak.

### Preparing immutable blocks during another commit

The `safeowner` release at `c72b1bad` validates the lease before
preparing a replacement. This can stall a second writer behind the
first metadata commit. To isolate it, we suspended a directory
creation inside its metadata provider. A second request could not
issue its first block PUT even with a confirmed lease.

The `overlap` experiment skipped the preparation check in
`write_file_atomic` only for an exclusive, non-delegated owner with
a trusted cached lease. We left batch admission, revision checks
and the provider commit unchanged. The second writer could start
its PUT while the first was parked. Without a cached deadline it
still waited. Both changes became visible when the first commit resumed.
If another owner acquired the lease instead, neither change
published.

The [first writer series](journal-alloc-writers-overlap.csv) and
[repeat](journal-alloc-writers-againoverlap.csv) used the same
release binaries and no block cache. A [third series](journal-alloc-writers-cacheoverlap.csv)
used 12 entries and 768 KiB. Across all 372 runs the client checked
544,768 PUTs, 160,734 GETs and 7,192 files after restart. The
table covers 32 writers with one path each, 128 KiB PUTs and the
paired journal. Rates and latencies are medians. The final two
columns count pairs where `overlap` did better.

| Cache KiB | Chunk KiB | Reuse KiB | Pairs | PUT/s before → experiment | PUT p99 ms before → experiment | Faster | Lower p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 16 | 64 | 16 | 4,758 → 4,736 | 14.39 → 13.60 | 10 | 10 |
| 0 | 16 | 2,048 | 16 | 5,415 → 6,031 | 18.52 → 13.02 | 10 | 9 |
| 0 | 64 | 64 | 16 | 7,454 → 6,782 | 8.99 → 11.67 | 4 | 4 |
| 0 | 64 | 2,048 | 16 | 8,910 → 8,504 | 7.48 → 7.65 | 8 | 8 |
| 768 | 16 | 64 | 8 | 5,143 → 5,300 | 14.92 → 12.16 | 4 | 7 |
| 768 | 64 | 64 | 8 | 8,832 → 8,660 | 6.28 → 6.76 | 3 | 3 |

The [six mixed pairs](journal-alloc-overlap-mixed.csv) used
1,000 separate drives, one client per drive and 36 cycles. They
verified 1,296,000 operations, 12,000 reopens and 72,000 denials.
Median throughput went from 30,912 to 34,157 operations/s and p99
from 118.63 to 95.03 ms. The median changes within pairs were
+4.9% and −5.0%. Throughput rose in four pairs, including a pair
that ran at 21,156 and 42,955 operations/s. During the first two
seconds the median rates were 33,794 and 34,084, with three wins.

There was little opportunity to overlap writes within a drive
in that mix. We kept the existing lock. On the 32-writer workload
with 64 KiB chunks and 64 KiB reuse the experiment regressed
both throughput and p99 in each uncached series and with the
cache enabled.

### Which allocations coincide at the peak

To check the higher peaks seen during the lease change, we repeated
the [mixed workload](journal-alloc-surges-mixed.csv) in four rounds
with a new process and 1,000 private drives per run. Each executable
occupied every position once. All used the same client. We checked
1,728,000 requests, 16,000 reopens and 96,000 isolation denials.

The four instrumented servers were `db6467e0` (`nativepeakold`),
`c72b1bad` (`nativepeaklease`) and two independent experiments
on the latter. `nativepeakoverlap` narrowed the lease check as
described above. `nativepeakheaders` dropped the HTTP request URI
and released unconditional request headers after routing. It saved
the declared PUT length and kept headers for range requests and
conditional operations.

We requested samples every 10 ms instead of 100 ms. The [6,194
snapshots](journal-alloc-surges-mixed-live.csv) had a median interval
of 12.01 ms excluding the final partial intervals. For each run we
took the [size breakdown at its highest total](journal-alloc-surges-mixed-peaks.csv).
All 34 buckets at that instant sum to the observed peak. Each
[sample range](journal-alloc-surges-mixed-ranges.csv) also gives the
time-weighted mean, the p95 across samples and the peaks we would
have observed by retaining every tenth sample at ten different
offsets, always including the endpoints. The [size totals](journal-alloc-surges-mixed-sizes.csv)
match the initial and final snapshots and the [allocation counters](journal-alloc-surges-mixed-counts.csv).
The counter thread excluded its own storage and wrote the breakdown
after the last sample.

| Median | Before lease change | Current lease | Overlap | Release headers early |
| --- | ---: | ---: | ---: | ---: |
| Allocation calls/op | 81.95 | 80.21 | 80.21 | 79.99 |
| Requested bytes/op | 61,735 | 60,470 | 60,531 | 55,605 |
| Initial live MiB | 201.6 | 200.7 | 200.7 | 200.9 |
| Time-weighted live MiB | 270.3 | 271.4 | 274.0 | 263.1 |
| p95 live MiB | 282.8 | 289.8 | 298.5 | 282.9 |
| Sampled peak live MiB | 295.9 | 297.2 | 303.1 | 284.2 |
| Final live MiB | 237.6 | 237.1 | 237.2 | 238.7 |
| Sampled peak server RSS MiB | 363.5 | 384.3 | 377.7 | 367.7 |
| Instrumented operations/s | 30,518 | 30,940 | 25,043 | 16,280 |

The current lease reduced allocation calls, requested bytes and
final live memory in every pair. Its sampled peak live memory rose
twice and fell twice, while its peak RSS rose three times. The
difference in median live peaks narrowed from 18.0 MiB in the
earlier session to 1.3 MiB here. Run order, sampling and the timing
of simultaneous requests can affect these peaks. The data do not
isolate a single cause for the difference between sessions.

At the peak, the current build had a median 89.8 MiB in exact
64 KiB allocations and 30.9 MiB in exact 128 KiB allocations.
Releasing headers early lowered those figures to 87.5 and 22.2
MiB. It also raised memory in exact 256 KiB allocations from
0.25 to 3.25 MiB. The size of an allocation alone cannot identify
its owner. These columns are separate medians and need not add up.

The early release reduced requested bytes by 8.0% and lowered
sampled peak live bytes in every pair. Final live memory increased
in all four. Instrumented throughput fell in every pair, by a median
23.8% within pairs. The counter measures Rust allocator calls in
the server, including reallocations at the new size. It changes
timing and does not measure allocator overhead, kernel buffers
or all native-library allocations.

### Testing early release of HTTP request storage

A URI or a short header can retain a much larger receive buffer.
In this experiment we let the built-in file handler keep just
the declared PUT length after routing and authorization. It
released the URI and header map before awaiting the body, a
permit or the driver. Requests with a range, `If-Match` or
`If-None-Match` kept their headers for the existing checks.
`If-Range` still accompanied the range. Custom handlers kept
the original request.

We compared the release binaries without allocation counters in
[six alternating pairs](journal-alloc-releaseheaders-mixed.csv).
Both served 1,000 separate drives for 36 cycles with the 768 KiB
block cache and 64 KiB reuse interval. The same client verified
1,296,000 operations, 12,000 reopens and 72,000 isolation denials.
The table shows medians and how often the experiment improved
the result in the same round.

| Measure | Before (`safeowner`) | Early release (`freeheaders`) | Improved pairs |
| --- | ---: | ---: | ---: |
| Sampled peak server RSS MiB | 359.38 | 332.86 | 6/6 |
| Final server RSS MiB | 359.38 | 332.73 | 6/6 |
| Completed operations/s | 44,918 | 44,753 | 4/6 |
| p99 ms | 55.37 | 51.84 | 4/6 |
| PUT p99 ms | 59.47 | 58.40 | 3/6 |
| GET p99 ms | 12.51 | 10.73 | 3/6 |
| DELETE p99 ms | 54.49 | 49.81 | 4/6 |

Each short run yielded just two to five RSS observations. The
difference in median sampled peaks was 26.5 MiB. The median of
the six percentage changes was −9.8%. The third control run
slowed to 23,084 operations/s with p99 of 426 ms. We kept it in
the table. The two median rates differed by less than 0.4%.

The regression test shares a 64 KiB allocation between the
URI, one small header and an upload that immediately returns
EOF. The old handler still referenced the allocation on the
first body poll. Only the body did so with early release, and
the declared length of three bytes still caused a 400 response.
The `earlyheaders` build includes that test and an explanatory
comment. Its executable source is otherwise the same as
`freeheaders`.

The [longer comparison](journal-alloc-releaseheaders-long.csv)
ran 216 cycles per client with the same storage settings. The
eight runs checked 5,184,000 operations, 8,000 reopens and 48,000
isolation denials. Every client made progress during the
twelve-second active interval.

| Measure | Before | Early release | Improved pairs |
| --- | ---: | ---: | ---: |
| Sampled peak server RSS MiB | 375.73 | 368.95 | 3/4 |
| Completed operations/s | 37,967 | 39,895 | 2/4 |
| Active operations/s | 41,516 | 40,272 | 1/4 |
| p99 ms | 89.20 | 66.00 | 3/4 |
| PUT p99 ms | 116.70 | 74.85 | 2/4 |
| GET p99 ms | 17.27 | 14.51 | 3/4 |
| DELETE p99 ms | 96.60 | 66.50 | 3/4 |

The two throughput medians hide the spread. Within pairs the
median change in completed operations/s was −0.05% and the
median change during the active interval was −2.93%. The
[34 short-run samples](journal-alloc-releaseheaders-mixed-rss.csv)
and [126 long-run samples](journal-alloc-releaseheaders-long-rss.csv)
show how server RSS changed. The final readings are in the
main result tables. In the first long pair the experimental
server grew from 326 to 433 MiB while the control finished at
356 MiB. Median growth from the first observation to the final
reading was 28.6 MiB before and 56.6 MiB after early release.
The lower initial RSS therefore did not always last.

#### Live allocations over 216 cycles

The [instrumented repeat](journal-alloc-headerage-long.csv)
covered another 5,184,000 timed requests, 8,000 reopens and
48,000 isolation denials. It used the same two builds with the
10 ms allocator probe as the earlier short experiment. The
[allocation counters](journal-alloc-headerage-long-counts.csv)
and [size groups](journal-alloc-headerage-long-sizes.csv)
cover the server between setup and verification. We checked
[14,169 samples](journal-alloc-headerage-long-live.csv) against
the sum across all 34 buckets at each instant. The [peak
breakdown](journal-alloc-headerage-long-peaks.csv) uses the
highest total for each run. The [summary](journal-alloc-headerage-long-ranges.csv)
also includes the time-weighted mean.

| Median | Before | Early release | Lower in |
| --- | ---: | ---: | ---: |
| Requested bytes/op | 60,566 | 53,479 | 4/4 |
| Allocation calls/op | 84.66 | 84.45 | 4/4 |
| Time-weighted live MiB | 271.62 | 257.67 | 4/4 |
| Sampled peak live MiB | 300.84 | 269.19 | 4/4 |
| Final live MiB | 236.21 | 239.07 | 0/4 |
| Sampled peak server RSS MiB | 399.54 | 403.75 | 3/4 |

At the peak, exact 128 KiB allocations fell from 31.5 to
20.4 MiB. Final live bytes rose in all four pairs. The first
two runs of the experimental server had very similar live peaks
of 261.7 and 262.9 MiB but sampled peak RSS of 330.4 and
455.3 MiB. Rust's requested sizes alone cannot explain that
difference. Throughput with the probe also differed from the
uninstrumented test, so the release rates above are the ones
to use for comparison.

#### Concurrent writes after releasing headers

The [first set of writer runs](journal-alloc-writers-headers.csv)
and [repeat](journal-alloc-writers-againheaders.csv) disabled the
block cache. We also ran [the cached comparison](journal-alloc-writers-cacheheaders.csv)
and [its repeat](journal-alloc-writers-cacheagainheaders.csv).
All four used the same two binaries as the longer mixed test.
Across the 472 runs we checked 679,936 PUTs, 227,315 GETs and
8,656 files after restart. The following medians cover 32
writers on one drive, 128 KiB bodies and a 64 KiB reuse interval.
The one-path cases also have four readers. The last two columns
count wins by the early release build.

| Cache KiB | Paths | Chunk KiB | Pairs | PUT/s before → after | PUT p99 ms before → after | Faster | Lower p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 32 | 16 | 16 | 5,471 → 5,535 | 10.63 → 10.46 | 9 | 7 |
| 0 | 32 | 64 | 16 | 8,669 → 8,758 | 6.24 → 6.30 | 9 | 9 |
| 0 | 1 | 16 | 12 | 1,981 → 2,046 | 24.28 → 23.58 | 6 | 7 |
| 0 | 1 | 64 | 12 | 2,743 → 2,641 | 16.97 → 19.81 | 6 | 4 |
| 768 | 32 | 16 | 16 | 5,234 → 5,305 | 13.12 → 13.54 | 8 | 8 |
| 768 | 32 | 64 | 16 | 8,249 → 8,150 | 7.25 → 8.39 | 8 | 7 |
| 768 | 1 | 16 | 16 | 2,271 → 2,351 | 22.24 → 21.81 | 9 | 7 |
| 768 | 1 | 64 | 16 | 3,247 → 3,295 | 17.93 → 12.05 | 11 | 9 |

With no block cache and 64 KiB chunks, median PUT p99 for
the shared path increased in both series. Across pairs the
median increase was 32.8%. With the cache the median change
on this workload was −29.0%. A single writer with the cache
lost throughput in ten of twelve 16 KiB pairs and nine of
twelve 64 KiB pairs. Conversely, 32 writers uploading just
4 KiB each on separate paths without a cache improved from
9,372 to 10,220 PUT/s and median p99 fell from 10.53 to
7.44 ms. Given the losses under contention and with a
single writer we kept early release as an experiment.

### Recovering a write queue when a worker never starts

Under sustained load a caller can finish one metadata batch and
hand the remaining work to a Tokio task. The queue stays claimed
during that handoff. The old task created its cleanup guard on
its first poll. If the runtime stopped before then, subsequent
writes and unlinks on the same filesystem could wait forever
because the queue still had a designated worker.

The regression test claims the queue, parks a follower trying to
unlink a file and hands the work to a current-thread runtime.
It drops that runtime before the task gets polled. The original
implementation left the worker flag set. With the fix, the
handoff itself owns cleanup until the task starts. The follower
receives `EIO`, the queue is empty, the metadata revision is
unchanged and retrying the unlink advances it exactly once.
A running worker still uses the existing cancellation path.
No additional task or timer runs on an idle drive.

The [writer comparison](journal-alloc-writers-briefhandoff.csv)
and [repeat](journal-alloc-writers-briefagainhandoff.csv) isolate
the handoff change (`safeowner` and `afterhandoff`).
Both used 32 writers, 128 KiB PUTs, the paired journal with a
64 KiB reuse interval and no block cache. The single-path tests
also ran four readers. Each case had twelve alternating pairs.
All 147,456 writes, 101,165 reads and 1,584 files reopened after
restart were verified. These are medians. The last two columns
count wins for the change.

| Paths | Chunk KiB | Pairs | PUT/s before → after | PUT p99 ms before → after | Faster | Lower p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | 16 | 12 | 5,433 → 5,406 | 12.27 → 12.98 | 5 | 5 |
| 32 | 64 | 12 | 8,331 → 8,014 | 8.60 → 8.79 | 5 | 6 |
| 1 | 16 | 12 | 1,910 → 1,955 | 25.16 → 25.66 | 8 | 5 |
| 1 | 64 | 12 | 2,846 → 2,631 | 19.34 → 21.73 | 4 | 2 |

The 64 KiB shared-file p99 was higher in ten of twelve pairs.
To see whether the background path ran at all, we counted
admissions, batches, handoffs and first polls in [32 separate
diagnostic runs](journal-alloc-handoffs-both.csv). Both versions
used the same counters. These runs checked 49,152 writes plus
1,088 warmups, 32,872 GETs and 528 files after restart. Each
reader also writes a warmup file before the timed work begins.

| Paths | Version | Admitted | Batches | Largest batch | Handed off | Started |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Before | 8,480 | 8,480 | 1 | 0 | 0 |
| 1 | After | 8,480 | 8,480 | 1 | 0 | 0 |
| 32 | Before | 16,640 | 2,462 | 32 | 602 | 602 |
| 32 | After | 16,640 | 2,437 | 32 | 602 | 602 |

HTTP serializes publication to a single path. No shared-path
probe entered the new handoff code. This rules out time spent
inside the handoff in those probes. The counters cannot identify
what changed the tail latency of the uninstrumented executables.
On separate paths all sixteen probes handed work to another task
and every scheduled worker ran. We retained the fix for the
reproducible shutdown stall and make no speed claim for it.

### Testing the release settings

These [diagnostic comparisons](journal-checkpoint-candidate.csv)
used the same workload and verification as the earlier fixed-region
tests. Each run started a fresh server and 1,000 private drives.
The command set the number of Tokio runtime workers on the server.
The client used the same executable and settings throughout. Every
drive had a 1 MiB block cache with 16 entries, reuse after 256 KiB
and a 2 MiB block file limit. The measurements used 128 KiB HTTP
reads and 64 KiB storage chunks.

In each row we took the median of two trials, one from each order.
Active throughput counts replies in the first ten seconds, while
all clients were running. The two rates in the fourth column follow
execution order. `legacy` selects ordinary metadata logging in this
same build. Each run checked the metadata signature of every drive
after timing and verified a clean release back to an ordinary log.

| Series | Format | Workers | Ops/s in order | Median ops/s | Active ops/s | p99 (ms) | GET p99 (ms) | Sampled server RSS (MiB) |
| --- | --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| `carrier`, 216 cycles | Ordinary | 10 | 17,804 / 19,387 | 18,595 | 17,345 | 250.51 | 4.28 | 605 |
| | Paired | 10 | 27,771 / 31,048 | 29,409 | 32,393 | 122.62 | 26.89 | 603 |
| | Paired | 14 | 26,997 / 31,064 | 29,031 | 34,274 | 178.12 | 21.05 | 587 |
| | Paired | 18 | 34,406 / 22,904 | 28,655 | 26,861 | 181.15 | 11.06 | 609 |
| | Paired | 24 | 19,243 / 22,300 | 20,771 | 23,282 | 281.54 | 11.27 | 650 |
| `carrierlong`, 432 cycles | Paired | 10 | 39,215 / 34,287 | 36,751 | 39,236 | 104.95 | 10.81 | 897 |
| | Paired | 14 | 30,959 / 28,437 | 29,698 | 33,908 | 201.41 | 8.04 | 768 |
| | Paired | 18 | 26,724 / 26,214 | 26,469 | 35,609 | 226.39 | 5.82 | 726 |

At 216 cycles and ten workers, paired checkpoints increased the
median rate by 58% and reduced p99 by 51%. GET p99 rose from 4.28
to 26.89 ms. Additional workers helped GET latency, especially
at 432 cycles. We kept ten for the release comparisons because
it gave the best median throughput and overall p99 at both lengths.
At that setting the two longer runs were faster than both short
runs. Host activity changed between the two series. A longer
test by itself need not improve performance.

Together these 16 runs verified 14,256,000 timed requests,
16,000 drive reopens and 96,000 expected denials. They used
the candidate before the repair below. The original server
comparison uses a fresh build including the repair.

### Recovering a reported partial metadata write

The first paired build could leave a damaged record in a fixed
region if a write changed just part of its contents. The complete
file still measured 56 KiB. The next process rejected it because
the record checksum failed. Replaying an older revision would risk
returning the wrong file if its pages had already been reused.

The [interrupted write test](journal-hand-short-writes.csv)
starts two volumes, updates the first file, kills the test server
and waits for the leases to expire. A reader from the preceding
release must fail to open the first drive without changing either
file. The test then sets a file size limit on the replacement
process only. The limit interrupts a full checkpoint at 28 KiB or
a change record at 44 KiB, plus 1, 39, 40, 97 or 4,095 bytes.
It checks the failure response, a neighbouring drive, readiness,
the last known good content after restart and a later replacement
after a second restart.

The initial build rejected all ten interrupted requests with HTTP
507. Readiness returned 503 while the other drive continued to
serve PUT and GET. Eight cases failed to reopen. In the remaining
two the first byte did not change.

The updated server still owns the drive and holds its last
committed namespace and lease when the operating system reports
a short write. It now installs that state as a synced ordinary
checkpoint while preserving the original failure response and
requiring a restart. It does this only for a reported write error,
before requesting fsync. The code neither guesses at the result
of a failed fsync nor rolls a damaged log back during open.

After this change **all ten cases recovered**, with 40 verified
drive reopens across the first and second restarts. HTTP status,
readiness and the ability to use the neighbouring drive were
unchanged. In each case the older reader refused the active
paired journal and left both files unchanged. In the Rust
regression tests an unrelated file substituted during a failed
write remains untouched. The repair requires a writable directory
and space for a checkpoint. These tests cover reported errors,
including short writes on a running process. A process killed
mid-record cannot perform this repair. Keep verified backups.

The first iterations of the test used a four-second lease and
did not reach the intended record reliably. That entire lifetime
lies within the five-second renewal margin. One GET advanced the
sequence by six lease updates. To isolate the intended offset,
we used 7.2-second leases and aligned both drives before the
interruption. The throughput comparisons use the normal 240-second
serving leases.

## Grouped writes and connection handover

`journalbatch` gives a busy drive a limited number of turns on
an additional block or metadata worker. A group of four or more
pending block submissions grants 32 turns shared by both queues.
Only a backlog of at least 16 jobs allows use of the extra
worker. Each pool has at most one additional worker and one
pending slot. When the slot is occupied the same job goes to
the ordinary queue. A lone request starts immediately.

### Effects of individual changes

These [42 additional measurements](journal-batch-diagnostics.csv)
use the same 1,000 clients and mixed workload without the original
server. In total the clients checked 21,600,000 timed replies,
252,000 expected cross-drive denials and 42,000 reopens.
The following rates and p99s are medians within each set. Rates
include all clients through the final verified reply. CPU columns
record CPU seconds per wall second during the workload client process,
including setup. The active windows in this diagnostic were 10 s
at 216 cycles and 3 s at 144 cycles.

| Series | Build | Cycles | Trials | Mixed ops/s | Overall p99 (ms) | GET p99 (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `base` | Previous release | 216 | 4 | 32,207 | 89.56 | 24.34 |
| `base` | Grouped writes | 216 | 4 | 31,399 | 106.71 | 24.27 |
| `proof` | Grouped writes | 216 | 2 | 30,041 | 109.46 | 25.48 |
| `proof` | Cached descriptor identities | 216 | 2 | 30,206 | 109.78 | 27.02 |
| `shortclock` | Connection handover | 144 | 2 | 29,896 | 111.50 | 28.91 |
| `shortclock` | Handover with one buffered request timer | 144 | 2 | 29,548 | 112.17 | 25.34 |
| `shortclock` | Handover, 16 runtime workers | 144 | 2 | 31,077 | 107.29 | 12.52 |
| `shortclock` | One timer, 16 runtime workers | 144 | 2 | 30,988 | 128.09 | 12.27 |

The `base` comparison used both orders for `private` and `batch`. The earlier
release also ran more slowly here than in its original comparisons.
Host conditions varied between sessions. The `batch` scheduling
change targets **additional writers sharing a drive**. None of
the rows above includes additional writers.

A six-second sample of the grouped build found metadata workers
in fsync in 886 of 2,308 observations, and in pwrite in 422.
Of 5,770 runtime worker observations, 316 were waiting on
mutexes. Registering or clearing timers accounted for 158 of
those waits. This motivated two separate experiments.

- The `keys` variant cached the identity of each open descriptor
  while retaining checks against the current path. Its last
  two digits give the block and metadata worker counts. We also
  tried four and five workers, then three and five respectively.
  None consistently improved throughput or p99. We kept the
  descriptor checks.
- The `clock` variant used the existing request deadline alone
  for buffered mutations, while keeping a separate publication
  timer on streaming uploads. The comparator `grace` retained
  both timers. Neither worker count showed a throughput advantage
  from removing the timer. We kept the original deadlines.
  The `runtimes` and `runtimes2` rows also show that increasing
  runtime workers can help GET p99 without improving overall IOPS.

### Replacing connections under load

One additional test of `keys.10.cached.24` ended with eight
connection refusals at a limit of 1,024. It has no completed
report and is excluded from the 42 rates. The next series
repeated that configuration. The error led to a separate
[controlled test](journal-batch-transitions.csv). It establishes
a way to reproduce the refusal count. The incomplete run did
not log exactly when the old sockets closed.

On one server with 1,000 open connections, 968 stayed connected
while 32 clients opened replacements. Each replacement requested
its own drive's marker. We closed the previous 32 sockets either
5 ms before connecting or after sending the replacement requests.
We ran six trials at each interval, reversing the order on
alternate trials. `hold_ms` is the requested delay, with zero
meaning no added delay. The client also recorded actual timing.

| When the old sockets closed | Trials per build | Original admission, refusals | With a 10 ms wait, refusals |
| --- | ---: | ---: | ---: |
| 5 ms before connecting | 6 | 0 | 0 |
| Immediately after sending | 6 | 48 | 0 |
| 2 ms after sending | 6 | 48 | 0 |
| 5 ms after sending | 6 | 48 | 0 |
| 15 ms after sending | 6 | 48 | 48 |
| 40 ms after sending | 6 | 48 | 48 |
| 125 ms after sending | 6 | 48 | 48 |

The server and client refusal counts matched exactly. Both
servers kept the other 968 connections usable and reported no
accept errors. The wait allows a vacated slot to be reused.
Sustained overlap still exceeded the 24 available slots by
eight. The host's separate backlog can also drop a connection
before it reaches the server.

### Repeating the three-server comparison

We repeated the [release comparison](#release-comparison-with-1000-private-drives)
with `journalbatch` in both updated profiles. The original server,
workload generator, drives, sizes, cache settings, setup and order
were unchanged. The [full results](journal-batch.csv) include
7,776,000 verified timed replies, 162,000 expected denials and
27,000 drives reopened across 27 runs. Both performance checks
exited with status 1 because some individual pairs missed 25×.

| Cycles | Trials | Original ops/s | WAL ops/s | Journal ops/s | Journal gain | Lowest paired gain | Pairs reaching 25× for the full run / active window / both |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 36 | 6 | 1,262 | 13,587 | 32,952 | 26.10× | 22.76× | 4 / 4 / 2 |
| 216 | 3 | 963 | 8,689 | 17,169 | 17.84× | 16.95× | 0 / 1 / 0 |

| Cycles | Original p99 (ms) | WAL p99 (ms) | Journal p99 (ms) | Journal PUT / GET / DELETE p99 (ms) | Journal active ops/s | Active gain | After active window (ops/s) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 36 | 3,695.57 | 217.93 | 85.18 | 94.00 / 24.41 / 87.58 | 32,227 | 26.04× | 33,520 |
| 216 | 4,676.73 | 568.90 | 393.29 | 517.67 / 15.65 / 284.94 | 24,769 | 21.60× | 14,743 |

Each rate is the median of per-run rates. Gains divide those
medians. The [intervals](journal-batch-intervals.csv) cover the
first 2 or 12 seconds and the remaining time separately.
The [client counts](journal-batch-clients.csv),
[elapsed times](journal-batch-client-times.csv) and
[completion summary](journal-batch-completions.csv) break
out the effects across clients.

Most of the long-run slowdown occurred after the first 12 seconds.
Host conditions changed between sessions. In the last two long
trials we sampled disk space and system-wide VM counters about
every four seconds. During the third trial the compressor occupied
up to 6.5 GiB with the journal server and 7.7 GiB with the original.
Available disk space dipped below 5 GiB with WAL. These measurements
include other processes on the host. They cannot isolate the cause
of a particular request's latency. The interleaved `base` trials
above found much less difference between the two journal builds
than between separate benchmark sessions.

### Rechecking HTTP cache validators

A conditional range request sometimes returned 206 after a
same-length overwrite. The response should contain the full
new representation with status 200 when the old tag no longer
matches. With the memory filesystem, 12 of 50 repetitions failed
with both request timers and 13 of 50 failed with just one.
The files could have the same length and modification time
despite containing different bytes.

The updated memory filesystem computes a SHA-256 content tag once
per version and shares it with pinned reads. It hashes outside
the namespace lock. Persisted snapshots omit this derived value.
All 100 repetitions passed with the delay between writes removed.
The focused tests also check same-timestamp partial writes, pinned
reads, and 16 conditional writers racing for one version.

### Disk allocation, runtime scheduling and checkpoint timing

A disposable build (`meter`) used the same hardware and load
generator as [the grouped write trials](#effects-of-individual-changes).
We ran each list in both directions. The tables report medians
of the two runs for each setting. Across both lists the
[28 runs](journal-hand-diagnostics.csv) checked 10,368,000
timed replies, 28,000 reopens and 168,000 expected denials.
The build kept four metadata and four block workers plus ten
runtime workers. The numbers in the first column select the
individual variations inside this temporary build.

| `screen` setting | Change for 72 cycles | Ops/s | Active ops/s, 3 s | p99 (ms) | GET p99 (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| Default | Leave file allocation and polling alone | 25,268 | 30,856 | 146.98 | 22.91 |
| 23 | Reserve 32 KiB | 26,919 | 30,343 | 155.59 | 25.72 |
| 24 | Reserve 64 KiB | 27,505 | 31,564 | 191.35 | 24.49 |
| 25 | Reserve 128 KiB | 32,017 | 32,527 | 91.17 | 24.02 |
| 26 | Reserve 256 KiB | 31,397 | 31,663 | 99.70 | 26.26 |
| 33 | Poll I/O after 8 task polls | 32,152 | 32,268 | 79.52 | 17.34 |
| 34 | Poll I/O after 16 task polls | 34,077 | 34,470 | 87.45 | 13.66 |
| 36 | Check the global task queue after 5 polls | 32,474 | 32,834 | 79.12 | 15.33 |
| 38 | Check the global task queue after 61 polls | 29,885 | 30,891 | 96.75 | 17.58 |

The macOS file reservation experiment requested physical space
after the first 16 KiB of metadata, without extending the logical
length. Throughput with the 128 KiB increment fell from 37,023
to 27,011 ops/s between orders. The default ran first and last.
Host activity could affect those two runs differently from the
settings in the middle. The [earlier scheduling experiments](#how-often-the-runtime-polls-for-io)
also showed different results at other run lengths.

| `spread` setting | First checkpoint threshold | Ops/s | Active ops/s, 10 s | p99 (ms) | PUT p99 (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| Default | 1,024 KiB | 24,923 | 25,917 | 138.16 | 157.60 |
| 43 | 768–1,024 KiB | 22,305 | 23,646 | 238.90 | 337.04 |
| 44 | 1,024–1,280 KiB | 21,508 | 23,524 | 171.87 | 307.81 |
| 46 | 1,024–1,536 KiB | 17,335 | 19,027 | 405.97 | 510.65 |
| 47 | 768–1,280 KiB | 21,968 | 21,619 | 184.45 | 270.31 |

At 216 cycles we varied the first regular checkpoint according
to the drive's random volume ID. Each subsequent checkpoint used
the same 1 MiB threshold for a small namespace. None of these
variations improved the median rate or p99. Each commit used
the same fsync barriers throughout.

### Sharing metadata and replacing small snapshots

We tried three ways of keeping metadata while continuing to
use an independent, synced block file for each drive. This
[set of 36 pilot runs](journal-storage-pilots.csv) checked
11,160,000 timed replies, 36,000 drive reopens and 216,000
expected denials. It includes 12-cycle setup tests plus two
comparisons in forward and reverse order. No run in this set
uses the original server as its baseline. Each rate and
latency below is the median of two runs. The last numbers
in the CSV's configuration column select the settings.

The `cohort` pilot uses one or more shared SQLite WAL databases
with FULL synchronous commits. A dedicated thread per database
can commit requests from several metadata workers together.
Each volume has a separate key. The server either stores a
sequence of changes or replaces the previous snapshot outright.
It reloads from SQLite on restart. The separate drive logs
contain a conventional checkpoint after a clean shutdown for
the independent verification. These temporary builds require
a new disposable fleet with all drives together. They do not
support moving or recovering a single drive independently.

| `cohort1`, 72 cycles | SQLite files | Metadata workers | Ops/s | p99 (ms) | GET p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Per-drive journal | 0 | 4 | 26,513 | 113.90 | 35.40 |
| 24, changes | 1 | 32 | 11,720 | 208.43 | 2.77 |
| 34, changes | 2 | 32 | 14,306 | 182.61 | 1.75 |
| 35, changes | 2 | 64 | 15,021 | 161.51 | 2.81 |
| 45, changes | 4 | 64 | 18,400 | 131.09 | 2.58 |
| 47, snapshots | 1 | 32 | 20,024 | 98.45 | 1.84 |
| 48, snapshots | 2 | 64 | 23,132 | 109.21 | 3.60 |

The other pilots alternate between two full snapshots. A
completed write leaves the latest previous checkpoint untouched.
The first attempt (`at00`, `twin`) reserved one 4 KiB page per
slot. All 1,000 clients failed setup. The first recorded
failure was HTTP 500 on a PUT as the snapshot outgrew a slot. The CSV includes its completed control,
with no rate for that failed attempt. The `wide` pilot enlarged
the slots. It kept them in each drive's own file or put the pairs
in a set of shared files. The latter let a single fsync cover
multiple drives. The private variant folded the active pair
into a standard checkpoint on clean release. These pilots
had no automatic fallback on overflow.

| `xlab1`, 216 cycles | Ops/s | Range | Active ops/s, 10 s | p99 (ms) | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Per-drive journal | 21,419 | 20,588–22,251 | 24,260 | 209.72 | 273.08 | 36.93 | 222.23 |
| 23, private 16 KiB slots | 28,459 | 28,154–28,765 | 30,257 | 117.72 | 131.65 | 37.40 | 120.97 |
| 24, private 32 KiB slots | 24,257 | 24,110–24,404 | 25,766 | 149.55 | 215.24 | 40.94 | 143.56 |
| 44, one shared file | 20,106 | 19,837–20,374 | 20,867 | 180.98 | 220.35 | 1.71 | 221.56 |
| 48, four shared files | 23,217 | 22,803–23,631 | 21,822 | 211.93 | 258.64 | 43.85 | 231.51 |
| `meter` 34, check I/O every 16 polls | 17,114 | 14,887–19,341 | 21,511 | 402.44 | 491.32 | 36.61 | 264.26 |

The 16 KiB private slots improved the median rate by 33% and
reduced p99 by 44% compared with the per-drive journal in the
same series. GET p99 changed little. One shared file reduced
GET latency further but also cut the overall rate. Both shared
variants used eight metadata workers and 16 KiB slots. The
12-cycle test of setting 43 used one file and four workers.
Each `wide` trial used the usual block and metadata sync policy.

### Fixed regions with a checkpoint and a short history

We compared writing a full snapshot on every operation with
recording a few changes after each snapshot. All variants kept
the last durable state in a different location from the next
write. The `wheel` prototype used two fixed regions of the same
size in each drive. The first record in each region is a full
snapshot. Remaining records are single 4 KiB changes. After the
last change, the next snapshot goes into the other region.
Each update still waits for fsync. The test build also replayed
the fixed regions after timing and checked that the reconstructed
state matched memory before writing a conventional checkpoint
on clean shutdown.

The `p2` build tried two full 16 KiB snapshots with overflow
handling. It could move back to ordinary logging without failing
a write once a snapshot no longer fit. The initial `wheel` build
measured fixed capacities before adding overflow handling. None
of the measured requests in this series overflowed. Both builds
included a control using regular appends to the metadata log.

These [measurements](journal-checkpoint-pilots.csv) used the
same mixed workload and block page reuse as the other pilots.
Each setting ran twice in reverse orders. Each rate and latency
in the tables is the median of two measurements. The active
window lasted ten seconds at both lengths. The 12-cycle
`spin00` series was a separate initial check.

| 216 cycles, `roll1` | Changes after each checkpoint | Ops/s | Active ops/s | p99 (ms) | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `p2` control | Ordinary log | 17,516 | 19,985 | 239.12 | 266.35 | 8.36 | 268.68 |
| `p2` 23 | 0 | 26,714 | 26,477 | 163.55 | 203.08 | 32.34 | 170.76 |
| `wheel` 24 | 1 | 28,883 | 26,097 | 128.08 | 156.61 | 28.30 | 128.56 |
| `wheel` 25 | 3 | 31,852 | 32,512 | 97.70 | 107.56 | 30.33 | 98.90 |
| `wheel` 26 | 7 | 28,844 | 28,869 | 114.94 | 129.67 | 35.37 | 120.14 |
| `wheel` 33 | 15 | 28,420 | 29,417 | 111.32 | 133.73 | 32.33 | 120.37 |

| 432 cycles, `roll2` | Changes after each checkpoint | Ops/s | Active ops/s | p99 (ms) | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `wheel` control | Ordinary log | 17,590 | 22,515 | 271.81 | 325.39 | 6.19 | 302.28 |
| `p2` 23 | 0 | 26,767 | 25,888 | 198.12 | 244.29 | 29.98 | 198.32 |
| `wheel` 24 | 1 | 26,563 | 26,917 | 206.74 | 259.61 | 29.76 | 216.98 |
| `wheel` 25 | 3 | 26,146 | 32,130 | 175.29 | 232.35 | 30.09 | 165.57 |

The three-change format had the highest throughput in the
first ten seconds and the lowest p99 at both lengths. Over
the entire longer run the two-snapshot variant was 2.4% faster.
The higher GET latency with fixed regions matters on drives
that primarily serve reads. The following comparison varied
the runtime worker count and cache to investigate that tradeoff.

| 216 cycles, `rollw` | Workers | Cache per drive | Ops/s | Active ops/s | p99 (ms) | GET p99 (ms) | Sampled server RSS (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `wheel` 25 | 8 | 1 MiB | 27,764 | 27,854 | 179.25 | 28.05 | 597 |
| `wheel` 25 | 10 | 1 MiB | 24,447 | 27,055 | 240.19 | 32.88 | 603 |
| `wheel` 25 | 14 | 1 MiB | 29,632 | 31,117 | 162.30 | 23.40 | 600 |
| `wheel` 25 | 10 | 512 KiB | 29,669 | 31,406 | 110.88 | 36.27 | 590 |
| `wheel` 25 | 10 | Disabled | 26,723 | 26,743 | 119.44 | 40.55 | 299 |

The full cache with 14 workers gave the lowest GET p99. Its two
rates ranged from 25,673 to 33,591 ops/s. At ten workers, halving
the cache gave similar throughput across both runs. Disabling it
cut sampled memory roughly in half and raised GET p99. There are
only two observations per setting, with substantial variation
between runs on this host.

Across these four series, 36 trials covered 24,840,000 timed
operations, 36,000 successful drive reopens and 216,000 expected
denials. They compare development builds against each other.
Only runs that include the original server measure the 25× goal.

## Release comparison with 1,000 private drives

We tested [the same HTTP workload](../../request-performance.md#reproduce-the-journal-comparison)
against three storage profiles. Each configured drive used a
distinct token file. Seven hundred clients used 4 KiB files,
200 used 16 KiB and 100 used 128 KiB. Each client worked on
eight rotating paths in a separate drive with 64 KiB storage
chunks. One cycle does one PUT, one GET and one DELETE, with
the order rotated across clients and cycles.

All processes used a 1,024-connection ceiling to fit 1,000
persistent sockets, with 30 seconds for request and drain
timeouts. Setup admitted 32 clients at a time. The timed work
began at a common barrier, and each connection had one request
outstanding at a time. It finished when the slowest client
received and verified its last response. Failed requests end a
run. Client reconnections for validation and checks after a
server restart happen outside the timed interval.

| Profile | Executable | Storage |
| --- | --- | --- |
| `before` | Original revision `d472ed84` | Original SQLite defaults, fresh rollback databases |
| `wal` | Updated `journalprivate` | SQLite in WAL mode |
| `journal` | Same updated executable | Local journals with online reuse every 256 KiB and a 2 MiB block file ceiling per drive |

Both updated profiles require distinct tokens and enable file
identity checks for SQLite drives. Both use ten runtime workers,
a 1 MiB cache with 16 entries per drive and 128 KiB HTTP reads.
We used fresh storage for each run. No setting reduces the
number of clients, the work assigned to a client or the sync
requirements for an acknowledged change.

[Individual trials](journal-private.csv) appear in execution order.
Use `suite` and `trial` to pair the three servers. At 36 cycles
the six trials cover all six orders. At 216 cycles the three
trials rotate which server goes first. Each rate or latency in
the table is a median of per-run results. Gains compare median
rates. The minimum and pass count use individual pairs. We
also compare only replies during the first two seconds and
twelve seconds respectively, while all 1,000 clients were active.
Client progress is [broken down by file size](journal-private-clients.csv).

| Measurement | 36 cycles, original | 36 cycles, WAL | 36 cycles, journal | 216 cycles, original | 216 cycles, WAL | 216 cycles, journal |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Mixed operations/s | 1,139 | 19,163 | 40,726 | 1,127 | 19,315 | 37,164 |
| Gain over original defaults | 1.00× | 16.83× | 35.76× | 1.00× | 17.15× | 32.99× |
| Lowest paired gain | – | 16.10× | 35.02× | – | 15.88× | 29.17× |
| Pairs reaching 25× | – | 0/6 | 6/6 | – | 0/3 | 3/3 |
| Operations/s in active interval | 1,158 | 18,401 | 40,042 | 1,103 | 20,886 | 36,074 |
| Gain in that interval | 1.00× | 15.89× | 34.59× | 1.00× | 18.93× | 32.70× |
| Lowest paired gain in interval | – | 14.72× | 33.27× | – | 18.26× | 32.14× |
| Pairs reaching 25× in interval | – | 0/6 | 6/6 | – | 0/3 | 3/3 |
| Clients without a reply in interval | 28–74 | 0–0 | 0–0 | 0–0 | 0–0 | 0–0 |
| Time through last response (s) | 94.84 | 5.64 | 2.65 | 575.23 | 33.55 | 17.44 |
| All requests p50 (ms) | 586.89 | 49.34 | 31.83 | 608.79 | 48.28 | 31.84 |
| All requests p95 (ms) | 2,558.67 | 119.06 | 46.54 | 2,569.25 | 115.01 | 59.56 |
| All requests p99 (ms) | 3,839.77 | 142.37 | 64.29 | 3,796.45 | 172.01 | 109.33 |
| PUT p99 (ms) | 4,393.40 | 157.49 | 81.80 | 4,330.37 | 250.24 | 121.01 |
| GET p99 (ms) | 530.17 | 1.24 | 4.90 | 516.60 | 0.64 | 4.14 |
| DELETE p99 (ms) | 3,785.02 | 82.98 | 59.26 | 3,756.55 | 108.70 | 117.48 |
| Startup (s) | 4.21 | 2.92 | 0.62 | 4.48 | 2.84 | 0.63 |
| Client setup (s) | 4.62 | 1.04 | 0.78 | 4.70 | 1.02 | 0.77 |
| Shutdown (s) | 1.30 | 1.86 | 0.89 | 1.44 | 2.07 | 1.12 |
| Restart (s) | 1.23 | 1.47 | 0.34 | 1.51 | 2.67 | 0.34 |
| Server RSS after verification (MiB) | 1,262 | 1,332 | 647 | 2,652 | 1,346 | 676 |
| Server threads | 2,011 | 31 | 35 | 2,011 | 31 | 35 |

The lowest paired journal gain was **29.17×** over a full
run and **32.14×** while all 1,000 clients were active.
Journal throughput was 2.13× and 1.92× the WAL rate for the
short and long runs respectively. The 27 runs verified
**7,776,000 timed replies**, 27,000 drive reopens and 162,000
expected denials of credentials from other drives.

Each journal client completed 75–85 requests within two seconds
in the short trials, and 423–466 within twelve seconds in the long
trials. The first journal client finished after 2.504 and
17.119 seconds respectively. Every run completed all assigned
work on every drive.

The combined size of the 1,000 block files after 216 cycles
per client was 438.54 MB at the median. The largest individual
file was 1,412 KiB. The metadata logs added 782.34 MB before
shutdown and measured 24.58 MB after restart and another
clean shutdown. All drives ended at revision 83 after 36 cycles
or 443 after 216 cycles.

| macOS executable or script | SHA-256 |
| --- | --- |
| Original CLI (`d472ed84`) | `340a5745b34d53da6520d0523a2bbc0a94c66c2d83a799e4dca4214320081c48` |
| Updated CLI (`journalprivate`) | `002e638a6889686b284254fa967e2f51f5c4710c91d323b2d184995ab2d9226e` |
| Load generator (`drive_load`) | `53ed99a202d0823ed2357410f844336ad6d1450a74aaf25ba30ad2e6fe9cb8c6` |
| HTTP runner (`bench-http-drives.py`) | `47ca5529b9569595da946c626e61fcd174c6eefe03baea5fe1eed057ea873441` |
| Writer runner (`serve-http-e2e.py`) | `f49042bd405def997db93aaad8b781bb88fb3d50d675ba6b6931b21ce29c651e` |
| Offline utility (`sqlite_compact_copy`) | `ec7645d55bdecbcdc0ebbe90b8138a26107c61820ad3945b5959962fbf7fd466` |

### How much do startup and the last clients cost?

The [time breakdown](journal-private-intervals.csv) gives two
additional views of the same 27 runs. **With setup** divides
the timed replies by the sum of server startup, the client's
pre-measurement time and the full timed run. Pre-measurement
includes connecting, populating the files and checking access.
We count none of that work as timed operations. These intervals
exclude launching the client process, checks after measurement,
shutdown and restart.

**After the common interval** measures the remaining verified
replies after two seconds or twelve seconds respectively,
through the last response. All 1,000 clients were active at
the boundary. Clients finish during this last portion and
the number of outstanding requests falls. Rates are medians.
Payload counts timed PUT and GET file contents in both
directions combined per second of the full timed run. It
excludes DELETEs, headers and other protocol traffic.

| Cycles | Storage | Measured setup and I/O (s) | With setup (ops/s) | Gain with setup | After common interval (ops/s) | Lowest paired gain after interval | Payload (MiB/s) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 36 | Original | 103.80 | 1,040 | 1.00× | 1,141 | 1.00× | 13.9 |
| 36 | WAL | 9.74 | 11,092 | 10.66× | 19,414 | 16.09× | 234.5 |
| 36 | Journal | 4.12 | 26,195 | 25.18× | 43,324 | 36.65× | 498.5 |
| 216 | Original | 584.60 | 1,108 | 1.00× | 1,127 | 1.00× | 13.8 |
| 216 | WAL | 37.45 | 17,304 | 15.61× | 18,331 | 14.78× | 236.4 |
| 216 | Journal | 18.76 | 34,542 | 31.16× | 34,351 | 24.99× | 454.9 |

Including startup and setup gave gains of **25.18×** and
**31.16×** for the journal, comparing medians. Three of six
short pairs and all three long pairs reached 25× on this basis.
The lowest gains with setup were 24.42× and 27.57× respectively.

After the common interval, the journal completed 34,351,
28,154 and 40,823 operations/s in the three long trials.
That last portion of the second run was just under 25× at
24.99×. The full run reached 29.17× and its first twelve
seconds reached 32.14×.

### Completion times for individual clients

The [per-client comparison](journal-private-completions.csv)
matches the same drive and trial in each profile. Divide that
client's elapsed time on the original build by its elapsed
time for the same work on the updated build. Both start at the
shared barrier. The [reproduction commands](../../request-performance.md#reproduce-the-journal-comparison)
include the calculation. A fleet gain of 25× does not guarantee
that each client finishes 25× sooner.

| Cycles | Updated profile | KiB | Client pairs | Reached 25× | Min | p1 | Median | p99 | Minimum replies in active window |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 36 | WAL | 4 | 4,200 | 0 | 12.59× | 13.63× | 16.24× | 17.51× | 33 |
| 36 | WAL | 16 | 1,200 | 0 | 12.69× | 13.73× | 16.30× | 17.50× | 33 |
| 36 | WAL | 128 | 600 | 0 | 15.61× | 15.86× | 16.80× | 17.48× | 33 |
| 36 | WAL | All | 6,000 | 0 | 12.59× | 13.70× | 16.32× | 17.51× | 33 |
| 36 | Journal | 4 | 4,200 | 4,200 | 27.39× | 29.41× | 34.88× | 38.64× | 75 |
| 36 | Journal | 16 | 1,200 | 1,200 | 27.64× | 29.67× | 34.91× | 38.57× | 75 |
| 36 | Journal | 128 | 600 | 600 | 33.66× | 34.43× | 35.47× | 38.64× | 75 |
| 36 | Journal | All | 6,000 | 6,000 | 27.39× | 29.52× | 35.03× | 38.63× | 75 |
| 216 | WAL | 4 | 2,100 | 0 | 13.04× | 13.93× | 16.35× | 17.62× | 243 |
| 216 | WAL | 16 | 600 | 0 | 13.18× | 14.28× | 16.50× | 17.60× | 243 |
| 216 | WAL | 128 | 300 | 0 | 15.66× | 15.72× | 17.02× | 17.59× | 240 |
| 216 | WAL | All | 3,000 | 0 | 13.04× | 14.02× | 16.44× | 17.61× | 240 |
| 216 | Journal | 4 | 2,100 | 2,092 | 23.92× | 25.64× | 31.55× | 33.76× | 427 |
| 216 | Journal | 16 | 600 | 599 | 24.18× | 26.19× | 31.81× | 33.70× | 427 |
| 216 | Journal | 128 | 300 | 300 | 28.76× | 28.88× | 33.06× | 33.76× | 423 |
| 216 | Journal | All | 3,000 | 2,991 | 23.92× | 25.74× | 31.76× | 33.75× | 423 |

The journal cut each client's completion time by a factor of
at least 25 in all **6,000 short pairs** and **2,991 of 3,000
long pairs**. The minimum gains were 27.39× and 23.92×.
The slowest single journal request took 546 ms.

The [individual times and counts](journal-private-client-times.csv)
allow a direct check. Each row is one synthetic client in one trial.
For that row, divide `before_us` by `journal_us` or `wal_us`.
The `_active` columns count verified replies within the first
`active_s` seconds. They exclude setup, authentication checks
and final readback. Each row in the table below covers 1,000
of these triplets.

| Cycles | Trial | Original first–last (s) | Journal first–last (s) | 25× or more | Lowest gain | Journal replies per client during common interval |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 36 | 1 | 76.732–95.318 | 2.505–2.577 | 1,000 | 29.97× | 79–85 |
| 36 | 2 | 72.958–94.520 | 2.565–2.647 | 1,000 | 27.57× | 78–83 |
| 36 | 3 | 75.440–99.101 | 2.504–2.579 | 1,000 | 29.82× | 79–85 |
| 36 | 4 | 71.800–93.017 | 2.585–2.656 | 1,000 | 27.64× | 77–83 |
| 36 | 5 | 73.055–94.133 | 2.609–2.673 | 1,000 | 27.39× | 78–82 |
| 36 | 6 | 73.845–95.156 | 2.639–2.695 | 1,000 | 27.57× | 75–80 |
| 216 | 1 | 475.492–588.428 | 17.317–17.436 | 1,000 | 27.39× | 455–466 |
| 216 | 2 | 470.021–575.231 | 19.593–19.723 | 991 | 23.92× | 423–434 |
| 216 | 3 | 453.601–571.695 | 17.119–17.270 | 1,000 | 26.32× | 425–437 |

All nine client pairs below 25× came from the second 216-cycle
trial. Eight used 4 KiB files and one used 16 KiB. These clients
finished in 470.02–490.96 seconds on the original server, well
before its median of 560.48 seconds. With journals they finished
in 19.649–19.699 seconds, close to the median of 19.690.
The same nine clients completed 430–433 replies each in the
first twelve seconds.

### Credential rotation and recovery on the same release

These [credential checks](journal-private-tokens.csv) used
the [same overlapping token rotation](#credentials-and-volume-ids-during-writes)
as the first page reuse test. Clients held the last byte of
32 PUTs while each signal was delivered. Each drive gained a
new valid token before its old token was removed. The times
include delivery of the last reload log.

| Drives | Add (ms) | Revoke (ms) | Checked PUTs | Verified GETs | Expected denials |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | 2.61 | 2.91 | 192 | 192 | 384 |
| 1,000 | 34.25 | 33.26 | 6,000 | 6,000 | 12,000 |

The clients checked revocation over the same connections and
after restart with explicit volume IDs. Each of the three
methods had to reject both old and neighbouring credentials.
All 1,032 block files retained their checksums across restart.

The [format checks](journal-private-compatibility.csv) alternated
the earlier append-only build (`journalguard`) with the updated
one (`journalprivate`) over five server starts. The 32- and
1,000-drive trials each ran with and without the RAM cache.
The first build filled a 36 KiB pack per drive with a header,
one persistent file and seven generations of another file.
It deleted the second file and confirmed another PUT returned
507. The updated server could write it again using retired pages.
Both versions could read the results. The older build still
returned 507 on the full pack and preserved the latest contents.

The tests verified all 8,256 reopens, 53,664 PUTs with reuse,
4,128 expected capacity failures, 10,320 denials of a neighbouring
credential and 4,128 final file bodies. Each start incremented
the writer fence and each clean shutdown left no lease holder.
The volume IDs and block file lengths stayed fixed throughout.

### Partial writes and capacity errors

The [ten storage fault tests](journal-private-faults.csv) imposed
a file size limit on a temporary server process with two drives.
The limits were 64 KiB for the block file tests and 256 KiB for
the log tests, plus 1, 39, 40, 97 or 4,095 bytes in each series.
The log header takes 40 bytes. In the block file tests, the
write began inside the file at the start of a retired 128 KiB
block, with another 128 KiB of live data following it.

Every failed PUT returned HTTP 507. The five block writes
changed 61,441 to 65,535 bytes in the retired block. The live
block stayed unchanged. Each metadata failure left a partial
append. The other drive still accepted a write and read it
back. After a heartbeat the readiness endpoint returned 503,
the affected drive returned 500 on GET and the process exited
with status 1 on shutdown.

After the four-second test lease expired, a new process reopened
both drives, verified the last acknowledged values and replaced
the affected file. A final restart checked both files again.
These tests verified 60 drive reopens including those at the
start of fault injection. All final fences were four. The tests
exercise operating system write errors and application recovery.
They cannot establish survival of a power failure.

### Restart, isolation and sustained traffic

The [eleven checks](journal-private-recovery.csv) use the release
above. Each row is a separate trial. These checks have no paired
original. Reopen measures a new server becoming ready after the
first stopped. For an interrupted process this excludes waiting
for the old lease. Sizes cover the block files before stopping.

The CI workload (`jciprivate`) uses three paths per client,
a 16 KiB reuse interval and the default runtime. All others
use eight paths and ten runtime workers. `jprivatemini` and
`jprivatedry` use a 64 KiB reuse interval. The remaining trials
use 256 KiB. Trials with additional writers allow 16 MiB per
block file and count the extra PUTs separately. The others
limit each to 2 MiB. Extra writers always use drive zero.

| Run | Drives | Cycles | Additional writers | Ops/s | p99 (ms) | Ready (s) | Reopen (s) | Block files (MB) | Largest (KiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `jciprivate` | 1,000 | 4 | 32 | 30,859 | 55.24 | 0.58 | 0.33 | 115.42 | 8,212 |
| `jprivatemini` | 32 | 36 | 32 | 16,896 | 4.77 | 0.03 | 0.02 | 16.09 | 8,360 |
| `jprivatedry` | 1,000 | 36 | 0 | 40,932 | 55.51 | 0.57 | 0.34 | 247.53 | 1,284 |
| `jprivatefull` | 1,000 | 216 | 0 | 39,129 | 72.70 | 0.61 | 0.45 | 438.54 | 1,412 |
| `jprivateall` | 1,000 | 36 | 0 | 41,017 | 67.97 | 0.63 | 0.32 | 357.04 | 1,412 |
| `jprivateburst` | 1,000 | 216 | 0 | 37,519 | 101.26 | 0.58 | 1.43 | 438.54 | 1,412 |
| `jprivatepartial` | 1,000 | 216 | 0 | 38,380 | 77.19 | 0.58 | 1.42 | 438.54 | 1,412 |
| `jprivatecopy` | 1,000 | 216 | 0 | 38,610 | 88.95 | 0.58 | 0.32 | 438.54 | 1,412 |
| `jprivatechurn` | 1,000 | 2,160 | 0 | 33,389 | 114.89 | 0.58 | 0.47 | 439.50 | 1,412 |
| `jprivatechurnhot` | 1,000 | 216 | 32 | 32,397 | 140.38 | 0.58 | 0.32 | 446.94 | 8,488 |
| `jprivatelease` | 1,000 | 4,320 | 0 | 33,301 | 128.70 | 0.58 | 0.31 | 439.50 | 1,412 |

**Sustained writes.** The two longest runs completed 6,480,000
and 12,960,000 requests in 194.07 and 389.17 seconds. All
drives renewed their leases. The block files had exactly
the same total length at both stops, 439,500,800 bytes.
After the longer test all 1,000 drives had reached revision
8,651. The minimum, median and maximum replies per client
in the first two minutes were 4,039, 4,086 and 4,098.

**One drive under additional load.** In `jprivatechurnhot`
32 extra clients each wrote 216 versions of a 128 KiB file.
Those 6,912 PUTs completed at 346/s with p50 of 79.18 ms
and p99 of 625.27 ms. The mixed client on this drive received
173 replies in twelve seconds, compared with 409 at the
median. It finished last at 20.002 seconds. The extra writers
finished at 19.976 seconds.

The eleven runs totalled **22,911,456 mixed operations**,
8,192 additional PUTs, 10,032 drive reopens and 6,053,952
expected cross-drive denials. The checks on compacted copies
are separate.

**Access checks.** In `jprivateall`, every token attempted a
GET, PUT and DELETE against each of the other 999 drives,
both before measurement and after restart. All 5,994,000
attempts returned 401. The 32-drive run also tested every
pair. The other rows check a neighbouring drive.

**Process termination.** The interrupted trials used a
30-second writer lease, a 31-second wait before reopening
and a 16 KiB threshold for streaming uploads.

* `jprivateburst` released the last byte of 1,000 separate
  4 KiB PUTs and sent SIGKILL after the first 250 complete
  acknowledgements. Including replies already in transit,
  373 succeeded. Every acknowledged file reopened with the
  expected bytes. Of the 627 writes without a complete
  acknowledgement, four were present and complete, and 623
  were absent. The drives ended at revision 443 or 444.
* `jprivatepartial` sent 64 KiB of a declared 128 KiB PUT
  over an existing file. The test waited for the checksum
  of the block file to change before sending SIGKILL.
  The original file survived and every drive ended at
  revision 443.

**Offline compaction.** After two clean stops,
`jprivatecopy` compacted all 1,000 volumes in 11.92 seconds
using four concurrent workers. The new block files totalled
158,105,600 bytes with 8,800 live blocks and 154,009,600 bytes
of payload. A third server opened the copies by their new
volume IDs, checked the files and repeated 3,000 cross-drive
denials. The original block and metadata files retained their
checksums. The [copy procedure](../../local-journal.md#compact-a-stopped-journal)
keeps the source separate until the copy has been verified.

### Queueing on a single drive

In these tests 1, 8 or 32 writers shared one drive on
`journalprivate`. Each trial sent 1,024 PUTs of random 128 KiB
payloads, overwriting one path per writer, except for the
shared path in the last row. Every pair used the same data
and alternated which server went first. We rotated writer
counts across the six pairs for each chunk size. The
[reusable journal](journal-private-writers-reuse.csv)
scanned after 256 KiB of allocation. The
[append-only journal](journal-private-writers.csv)
did no online reclamation. Neither test used the RAM
block cache. Each column compares against its own paired
original with fresh SQLite rollback databases.

The table shows medians on macOS. The first reader test used
four other 64 KiB files. The last had all 36 connections
reading or replacing a single 128 KiB file.

| Chunk | Writers | Additional readers | Original → reuse, PUT/s | Original → reuse, PUT p99 (ms) | Original → append, PUT/s | Original → append, PUT p99 (ms) |
| ---: | ---: | --- | ---: | ---: | ---: | ---: |
| 16 KiB | 1 | 0 | 267 → 2,435 | 5.39 → 0.53 | 266 → 2,098 | 5.18 → 0.71 |
| 16 KiB | 8 | 0 | 802 → 5,751 | 13.03 → 2.39 | 802 → 6,827 | 12.62 → 2.05 |
| 16 KiB | 32 | 0 | 1,161 → 6,167 | 50.19 → 8.64 | 1,150 → 8,106 | 49.41 → 9.40 |
| 64 KiB | 1 | 0 | 677 → 2,621 | 1.85 → 0.49 | 657 → 2,313 | 2.29 → 0.70 |
| 64 KiB | 8 | 0 | 1,642 → 7,392 | 7.69 → 1.95 | 1,624 → 7,633 | 6.02 → 1.62 |
| 64 KiB | 32 | 0 | 2,392 → 9,165 | 24.02 → 6.05 | 2,323 → 8,940 | 24.07 → 6.86 |
| 16 KiB | 32 | 4, other files | 994 → 5,490 | 55.12 → 10.40 | 994 → 7,245 | 55.07 → 8.32 |
| 16 KiB | 32 | 4, same file | — → 2,307 | — → 15.09 | — → 2,071 | — → 18.16 |

For every pair with separate writer paths the journal
improved both PUT measures. At 32 writers and 64 KiB chunks,
reuse increased throughput by 3.83× and cut p99 by 75%
against its paired original. Reuse capped the observed
block files at 8.27 MiB across the 32-writer cases. The
largest append-only file was 132.50 MiB.

For the four independent readers, median GET/s changed
from 2,534 to 4,896 with reuse, and GET p99 from 5.71 to
3.00 ms. With append alone those changes were 2,539 to
2,307 GET/s and 5.44 to 4.68 ms.

In **both** shared-path tests each of the original's 24
readers rejected an HTTP 200 with 128 KiB of data that
matched no complete version. Each command reported status
1 for this case. The original rates and latencies for
these trials are omitted. The updated server verified
12,913 reads with reuse and 14,380 with append. Medians
were 4,832 and 4,848 GET/s with p99 of 1.47 and 1.44 ms.
All 192 trials passed the final file checks and 2,760
files were verified after restart.

To repeat, use the [writer command](../../request-performance.md#reproduction)
with `scripts/serve-http-e2e.py --write-profile --baseline "$BASELINE"`,
`--local-journal --writes 1024 --trials 6`, the new binary
and a fresh output directory. Add `--reuse-after-bytes 262144`
for the reuse cases. Run once with the default writer
counts, then add `--chunk-bytes 65536` for the second set.
With default chunks, pass `--writers 32 --readers 4` and
either `--read-bytes 65536` or `--same-file` for the last
two cases.

### Connecting 1,000 clients to the release

The [first 24 attempts](journal-private-starts.csv) used
either 32 or 1,000 simultaneous setups. All connected clients
then ran together for 12 cycles with a separate drive and
token file per client. On half of the runs 32 additional
writers shared drive zero, starting after the mixed clients
had connected. The [full results](journal-private-starts-verified.csv)
retain the runs that completed all checks. The speed figures
below give medians for the successful attempts. The rates
count only the mixed operations.

| Simultaneous setups | Extra writers | Passed | Setup (s) | Mixed replies/s | Mixed p99 (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | 0 | 6/6 | 0.710 | 37,586 | 70.09 |
| 1,000 | 0 | 5/6 | 0.769 | 37,893 | 60.95 |
| 32 | 32 | 6/6 | 0.710 | 36,650 | 68.16 |
| 1,000 | 32 | 5/6 | 0.794 | 36,795 | 62.51 |

The 22 successful trials verified 792,000 timed mixed operations,
4,224 additional PUTs, 22,000 drive reopens and 132,000 denials.

Two launch attempts at a setup limit of 1,000 failed.
In the fourth trial without extra writers, the client
reported ten failed setups. The first error was a
connection reset on a marker PUT. In the fourth trial
with extra writers, the server completed its initial
work and shut down. The client reported 769 failed
setups while checking the restart. The first error
was also a connection reset. Neither attempt passed
all checks. No timed rate was retained for either.

The host reported `kern.ipc.somaxconn = 128` during this
test series. The listener requested a pending connection
queue of 1,024 or 1,056 sockets, depending on the number
of extra writers. Neither failed trial reported an accept
error or a refusal at the service connection limit. The
client errors alone cannot establish where a reset began.
The tests made no changes to the host's TCP settings.

The [next 36 attempts](journal-private-ramp.csv) checked
intermediate limits with the [same verification](journal-private-ramp-verified.csv).
The setup limit controls how many clients can establish their
connections and seed their files at once. The timed workload
still uses all 1,000 clients.

| Simultaneous setups | Extra writers | Passed | Setup (s) | Mixed replies/s | Mixed p99 (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 32 | 6/6 | 0.663 | 36,420 | 68.29 |
| 128 | 32 | 6/6 | 0.638 | 36,727 | 70.01 |
| 256 | 32 | 6/6 | 0.666 | 35,856 | 74.54 |
| 512 | 32 | 6/6 | 0.712 | 36,408 | 74.64 |
| 768 | 32 | 6/6 | 0.689 | 36,681 | 63.54 |
| 1,000 | 32 | 6/6 | 0.776 | 37,069 | 64.97 |

The 36 successful trials verified 1,296,000 timed mixed operations,
13,824 additional PUTs, 36,000 drive reopens and 216,000 denials.

Across both sets, **42 of 42** attempts with limited
setup passed. Of the 18 allowing 1,000 simultaneous
setups, **16 passed**. The 128-client setup limit
had the lowest median setup time in the sweep. These
measurements support limiting pending connects, while
allowing all 1,000 established clients to use their own
drives. The [main benchmark](#release-comparison-with-1000-private-drives)
keeps the previous setup limit of 32 for each server.

### Losing the client connection during a change

The [disconnect checks](journal-private-disconnect.csv)
repeat [the publication test](#client-disconnects-during-publication)
on the release used for the performance comparison.
Each row counts client closes. We checked an unrelated
drive on the live server, checked the affected paths,
then restarted and confirmed every affected drive could
still accept a change. A client that closed before
receiving a reply needs to read back the path before
deciding whether to retry.

| Storage | Build | Clients | Trials | Client closes | Readiness 503 | Failed drive reads | Live old / changed | After reopen old / changed | Shutdown errors |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| journal | `journalprivate` | 1,000 | 3 | 3,000 | 0 | 0 | 918 / 2,082 | 918 / 2,082 | 0 |
| journal | `journalprivate` | 32 | 12 | 384 | 0 | 0 | 95 / 289 | 95 / 289 | 0 |
| WAL | `journalprivate` | 32 | 12 | 384 | 0 | 0 | 128 / 256 | 128 / 256 | 0 |

With 1,000 simultaneous changes the clients closed
connections immediately after sending the last bytes.
The 1,000 buffered PUTs and 1,000 DELETEs took effect.
Of the 1,000 streamed PUTs, 82 reached publication and
918 left the previous file intact. The smaller runs
used delays of 0, 150, 400 and 1,000 microseconds before
starting to close the sockets. All 27 trials had a
healthy readiness probe, matching live and cold reads
on every affected drive and a clean exit on both stops.

### When 32 extra writers share the first of 1,000 drives

The [36 additional trials](journal-private-many-writers.csv)
kept the same 216 cycles and 1,000 mixed clients as in the
release comparison. At the common barrier another 8 or 32
clients began overwriting their own paths on drive zero.
Each extra writer sent 216 PUTs of 128 KiB. The rate for
each group uses its own last completion. The mixed figure
counts only the original 648,000 mixed requests. The two
reply counts compare the first twelve seconds of the mixed
client on drive zero with the median on the other drives.

The block ceiling was 32 MiB on every drive. The first
drive used one of three allocation thresholds for page
reuse. The other 999 always used 256 KiB. Six trials per
combination covered the six orders of the thresholds.
Medians below are across trials, except for the largest
file. The test checked 23,328,000 mixed operations,
155,520 additional PUTs, 36,000 reopens and 216,000
expected cross-drive denials.

| Extra writers | Drive zero interval | Extra PUT/s | Extra PUT p50 / p99 (ms) | Mixed ops/s | Mixed p99 (ms) | Active replies on drive zero / other median | Largest block file (MiB) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 256 KiB | 102.4 | 73.75 / 241.18 | 38,321 | 82.96 | 216.0 / 455.0 | 2.29 |
| 8 | 4,096 KiB | 103.3 | 70.17 / 255.95 | 38,661 | 86.81 | 247.5 / 461.5 | 5.93 |
| 8 | 16,384 KiB | 101.5 | 70.35 / 224.94 | 37,991 | 77.34 | 246.0 / 451.5 | 17.95 |
| 32 | 256 KiB | 404.6 | 76.69 / 267.82 | 37,866 | 83.22 | 183.0 / 449.0 | 8.35 |
| 32 | 4,096 KiB | 393.2 | 76.01 / 291.92 | 36,798 | 81.88 | 222.5 / 447.0 | 11.10 |
| 32 | 16,384 KiB | 384.4 | 75.21 / 313.00 | 35,980 | 118.49 | 215.0 / 425.5 | 23.80 |

For the 32 extra writers at 256 KiB, individual p99
values ranged from 208 to 395 ms. The earlier 625 ms
result used a 16 MiB ceiling and resource sampling. It
was higher than any of the six new repeats. The median
latency of the extra writers stayed above 75 ms across
all three thresholds. Raising the threshold to 4 MiB
increased the median number of active replies on drive
zero from 183 to 222.5. It reduced writer p99 in four
of six rounds, but increased median p99 across the
rounds. It increased both mixed throughput and extra
writer throughput in only two of six rounds. The
larger thresholds do not consistently resolve the
long waits and need more disk space.

The [single-drive test](#queueing-on-a-single-drive)
had little competition for the shared workers. Here
many drives can queue for the same four block writers
and four metadata writers. Every batch on a drive
needs a turn in those queues. The next test changes
which drives share the pools.

To reproduce this variation use the [216-cycle command](../../request-performance.md#reproduce-the-journal-comparison)
with the journal binary only. Omit `--baseline` and
`--require-speedup`. Run one trial per invocation with
`--hot-writers 8` or `--hot-writers 32`, and
`--journal-max-bytes 33554432`. On a private copy of the
Python runner, insert the following in `measure` after
`write_config(args, path, env)`. Set `DRIVE_ZERO_KIB` to
`256`, `4096` or `16384`.

```python
        # Only drive zero has concurrent extra writers. All the other
        # drives retain the standard reuse interval and every drive keeps
        # the same cap. This configuration is reused for the cold check.
        assert not args.baseline and args.local_journal and args.hot_writers in (8, 32)
        assert args.clients in (32, 1000) and args.reuse_after_bytes == 262144
        assert args.journal_max_bytes == 33554432
        hot_reuse = int(os.environ["DRIVE_ZERO_KIB"]) * 1024
        assert hot_reuse in (262144, 4194304, 16777216)
        fleet = json.loads(path.read_bytes())
        hot_storage = fleet["http"]["drives"][0]["driver"]["storage"]["local_journal"]
        assert hot_storage["directory"] == "./volume-0"
        hot_storage["reuse_after_bytes"] = hot_reuse
        path.write_text(json.dumps(fleet))
        assert all(d["driver"]["storage"]["local_journal"]["reuse_after_bytes"] == 262144
                   for d in json.loads(path.read_bytes())["http"]["drives"][1:])
```

After `result = run(args, path, env, burst=burst)` record
`result["hot_drive"]["drive_zero_reuse_bytes"] = hot_reuse`.
The runner SHA-256 for this variation was
`e889d51a5cfcbf9535df43d477d6d0c19483025c0ef714ec680d592422252bc4`. The server and load
generator are unchanged.

### Separating the process that owns the busy drive

We tried [three placements for the same 1,000 drives](journal-private-owners.csv).
All used the same macOS server executable and disk. The
first served all drives from one process. The others gave
a second process either drive zero alone or drives 0
through 63, with the remaining drives on the original
process. Each process ran its own ten runtime workers and
storage workers. No drive had more than one owner.

A separate diagnostic client connected directly to the
port for each drive. It checked each path using the
correct token and repeated the cross-drive checks against
the server holding the actual target. It also recorded
when each reply arrived. Every measured connection
started at a common barrier and stayed on its own port
without retries. The control used this same client on
one server. The mixed workload used 216 cycles per
drive, with 32 extra writers each doing 216 PUTs of
128 KiB against distinct paths on drive zero. Reuse
started after 256 KiB of allocation, with a 32 MiB
ceiling per block file.

These are medians for each placement over six trials,
one in each of the six possible orders. Each rate
uses the end time of its own group. In particular,
the extra PUT rate only covers the period before the
last extra writer finished.

| Drives in extra process | Trials | Mixed ops/s | Mixed p99 (ms) | Extra PUT/s | Extra PUT p50 / p99 (ms) | Drive zero end (s) | Extra writers end (s) | Last mixed client (s) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 6 | 35,864 | 100.85 | 383 | 76.65 / 353.69 | 18.07 | 18.04 | 18.07 |
| 1 | 6 | 38,312 | 94.42 | 6,419 | 4.45 / 11.68 | 1.20 | 1.08 | 16.92 |
| 64 | 6 | 38,207 | 101.88 | 2,580 | 10.94 / 35.16 | 2.82 | 2.68 | 16.98 |

Both placements reduced the 32 extra writers' median
latency and p99 and increased their throughput in **all
six** rounds. Across the 18 trials we checked 11,664,000
mixed replies, 124,416 additional PUTs, 18,000 reopens
and 108,000 expected access denials.

The extra writers finished much sooner in separate
processes. For a second view we count only operations
finished by the instant **the first of the 1,032 clients
finished its work**. The duration varies by trial. These
intervals reveal competition while both groups are busy.
They differ from the fixed two- and twelve-second windows
in the main comparison.

| Drives in extra process | Median time to first finish (s) | Mixed ops/s before first finish | Extra PUT/s before first finish | Extra PUT p99 before first finish (ms) | Combined RSS (MiB) | Combined threads |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 17.710 | 36,156 | 300 | 356.46 | 702 | 35 |
| 1 | 1.014 | 26,779 | 6,496 | 11.74 | 725 | 59 |
| 64 | 2.330 | 37,050 | 2,275 | 35.82 | 725 | 66 |

The extra process for one drive reduced mixed throughput
by 26% before the first client finished. Giving that
process 64 drives kept the other clients moving while
also improving latency for the 32 writers. The slowest
extra PUT over all six runs fell from 805 to 94 ms with
the 64-drive split. Every mixed client received at least
45 replies before the first finish in those six runs.

The RSS and thread figures add the two processes' samples
after verification. A separate process changes the number
of workers, scheduling and memory use as well as queue
depth. All the trials shared the same host and disk.
There was no external proxy or additional machine.

### Memory trade-offs for separate drives

The [cache comparison](journal-private-cache.csv) kept the same
runtime, 128 KiB HTTP reads, 64 KiB chunks, page reuse, 2 MiB
block limit, 1,000 drives and independent credentials. Only the
RAM block cache changed. Each configuration ran in each position
once. For each trial at 864 cycles per drive we [sampled the
process](journal-private-cache-rss.csv) while clients worked.
The table gives the medians of rates and latencies from three
trials. Resident memory is in MiB, sampled near 10 and 60 seconds.
The last column gives the largest individual sample.

| Cache per drive | Runs | Ops/s | Active ops/s | GET p99 (ms) | PUT p99 (ms) | DELETE p99 (ms) | All p99 (ms) | RSS at 10 s | At 60 s | Highest sampled RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Off | 3 | 33,404 | 34,047 | 6.50 | 168.36 | 145.98 | 122.62 | 302 | 318 | 432 |
| 128 KiB, 8 entries | 3 | 33,271 | 33,307 | 6.04 | 158.18 | 144.76 | 123.16 | 513 | 704 | 922 |
| 1,024 KiB, 16 entries | 3 | 34,382 | 35,208 | 4.57 | 167.26 | 149.02 | 134.69 | 680 | 996 | 1,104 |

The nine trials verified 23,328,000 timed requests. The active
interval was the first 48 seconds. All 1,000 clients returned
replies in that interval and none had finished. Every trial
renewed the leases and reopened all 1,000 drives.

With the cache off, median throughput was within 3% of the
1 MiB setting. GET p99 rose by 1.93 ms and the largest RSS
sample fell by 672 MiB. The smaller cache gave a narrower
improvement in GET p99. Peak RSS with 128 KiB per drive
varied from 535 to 922 MiB. We would start with the cache off
on a memory-constrained host and measure GET latency with
representative files before increasing it.

A cache budget applies to stored payloads. It does not bound
the allocator's retained space or the total cost of handling
requests. The [allocation samples](#live-allocations-and-resident-memory)
from a different build illustrate this variability.

### Resource use over multiple renewals

The [resource samples](journal-private-resources.csv) include
setup and final checks as well as the timed workload. Each
sample reads the server's resident memory, thread count and
open descriptors. We report medians of samples within 2.5 s
of each time shown, ending with the last time reached. Memory
values are in MiB. Peaks refer to samples and can miss brief
spikes. Timings include the effects of sampling. The main
comparisons use no such observer.

The last row [repeats 4,320 cycles without the block cache](journal-private-uncached-long.csv).
Renewed leases count distinct drives on which the expiry
advanced without changing the fence during the run.

| Trial | Seconds | Ops/s | First finish (s) | Sampled RSS after 10 / 60 / 120 / 180 / 240 / 300 / 360 s (MiB) | Peak RSS | After checks | On restart | Peak FDs | Peak threads | Renewed leases |
| --- | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `jprivatedry` | 2.64 | 40,932 | 2.56 | – | 634 | 634 | 491 | 4,010 | 35 | 0 |
| `jprivatefull` | 16.56 | 39,129 | 16.40 | 647 | 651 | 651 | 492 | 4,010 | 35 | 0 |
| `jprivatechurn` | 194.07 | 33,389 | 192.32 | 647 / 676 / 676 / 879 | 958 | 959 | 490 | 4,011 | 35 | 1,000 |
| `jprivatelease` | 389.17 | 33,301 | 388.09 | 651 / 684 / 801 / 1,032 / 1,034 / 1,057 / 1,134 | 1,176 | 1,047 | 492 | 4,018 | 35 | 1,000 |
| `jprivatechurnhot` | 20.00 | 32,397 | 19.68 | 718 | 780 | 785 | 492 | 4,042 | 35 | 0 |
| `jprivatenochurn` | 396.06 | 32,723 | 394.64 | 316 / 331 / 515 / 704 / 885 / 996 / 1,171 | 1,182 | 821 | 210 | 4,018 | 35 | 1,000 |

The early memory advantage without a cache did **not** persist
through this longer test. At ten seconds, the run without caching
used 335 MiB less resident memory. By six minutes it used 37 MiB
more. Both peaks were close to 1.2 GiB. Neither the short tests
nor this one establish a maximum memory requirement. Measure over
the intended uptime and leave room for the operating system, its
file cache and any proxy or other services.

Each 4,320-cycle trial completed 12,960,000 requests. With and
without the optional cache respectively, overall p99 was 128.70
and 130.36 ms. GET p99 was 4.24 and 5.06 ms. The first 120 seconds
returned 34,019 and 33,161 verified replies/s. Both trials finished
with 439,500,800 bytes of block data across all 1,000 drives and the
largest single block file was 1,445,888 bytes. Each went beyond the
240-second lease duration, renewed all 1,000 leases and passed
readback from a fresh process.

### Throughput with no application block cache

For the [paired comparison without the RAM cache](journal-private-uncached.csv)
we removed only `--block-cache 1048576 16` from the
[release command](../../request-performance.md#reproduce-the-journal-comparison).
The operating system could still cache files. The three 36-cycle
comparisons used the first three orders from the six-trial series.
At 216 cycles we measured one set in the order original, WAL,
journal. The common intervals were two and twelve seconds. Values
below are medians unless they identify ranges, minima or counts.

| Measurement | 36 cycles, original | 36 cycles, WAL | 36 cycles, journal | 216 cycles, original | 216 cycles, WAL | 216 cycles, journal |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Mixed operations/s | 1,118 | 19,610 | 40,644 | 1,112 | 16,551 | 33,470 |
| Gain over original defaults | 1.00× | 17.54× | 36.36× | 1.00× | 14.88× | 30.10× |
| Lowest paired gain | – | 16.92× | 36.26× | – | 14.88× | 30.10× |
| Pairs reaching 25× | – | 0/3 | 3/3 | – | 0/1 | 1/1 |
| Operations/s in active interval | 1,141 | 19,616 | 40,154 | 1,131 | 19,137 | 35,469 |
| Gain in that interval | 1.00× | 17.19× | 35.19× | 1.00× | 16.92× | 31.37× |
| Lowest paired gain in interval | – | 16.46× | 34.89× | – | 16.92× | 31.37× |
| Pairs reaching 25× in interval | – | 0/3 | 3/3 | – | 0/1 | 1/1 |
| Clients without a reply in interval | 36–56 | 0–0 | 0–0 | 0–0 | 0–0 | 0–0 |
| Time through last response (s) | 96.61 | 5.51 | 2.66 | 582.67 | 39.15 | 19.36 |
| All requests p50 (ms) | 599.88 | 49.10 | 32.49 | 618.45 | 50.71 | 33.08 |
| All requests p95 (ms) | 2,621.72 | 113.22 | 43.84 | 2,602.18 | 129.80 | 63.73 |
| All requests p99 (ms) | 3,921.84 | 123.90 | 57.81 | 3,847.25 | 393.51 | 124.05 |
| PUT p99 (ms) | 4,504.07 | 140.71 | 64.43 | 4,408.88 | 467.37 | 218.94 |
| GET p99 (ms) | 517.94 | 1.56 | 6.42 | 518.41 | 0.74 | 5.78 |
| DELETE p99 (ms) | 3,840.07 | 71.67 | 56.45 | 3,824.12 | 316.82 | 219.04 |
| Startup (s) | 4.18 | 2.82 | 0.56 | 4.25 | 2.88 | 0.60 |
| Client setup (s) | 4.57 | 1.06 | 0.70 | 4.52 | 1.17 | 0.81 |
| Shutdown (s) | 1.25 | 1.71 | 0.83 | 1.79 | 2.89 | 0.89 |
| Restart (s) | 1.14 | 1.32 | 0.29 | 1.54 | 1.71 | 0.31 |
| Server RSS after verification (MiB) | 1,287 | 1,040 | 299 | 2,666 | 1,119 | 317 |
| Server threads | 2,011 | 31 | 35 | 2,011 | 31 | 35 |

Across the 12 runs the client verified 2,916,000 timed replies,
12,000 drive reopens and 72,000 denials. The [client summaries](journal-private-uncached-clients.csv)
and [individual completion comparisons](journal-private-uncached-completions.csv)
also show the spread within each workload. Across all sizes,
3,000 of 3,000 clients in the short trials and 999 of 1,000
in the long trial finished at least 25× faster with the journal.
The lowest individual gains were 27.31× and 23.80×. The throughput
target applied to the whole group.

For this workload the journal achieved the aggregate target in
all four pairs even without the application cache. WAL had faster
reads. With only one long pair in this series, use the
[repeated comparisons](#release-comparison-with-1000-private-drives)
to judge variability and the [longer samples](#resource-use-over-multiple-renewals)
to estimate resident memory.

### Distributing a burst of new connections

The [connection trials](journal-private-groups.csv)
compare the original one-process placement with eight
independent server processes on the same Mac. Each
process had its own loopback listener. All storage
used the same filesystem and the same journal release.
Each drive had one owner. The [verified results](journal-private-groups-verified.csv)
include only trials that passed all checks.

The one-process server used ten runtime workers and a
1,024-connection limit. Eight processes had two runtime
workers each, with 125 drives and a limit of 128 sockets
apiece. When the workload added 32 writers on drive zero
we added 32 slots to the listener for that drive. Each
server also has its own storage workers. The combined
connection limit, tokens, client count and mix of work
were the same for each comparison.

This diagnostic client used the port of the target
drive, including for the negative checks on the boundaries
between groups. It used one common starting barrier for
36 cycles per drive. Each process opened in sequence,
then the client connected with a setup limit of 32 or
1,000 clients. All the connections were directly to the
servers. Each trial had to verify its results and then
reopen all 1,000 drives in fresh processes. There were
no retries.

The table gives medians of successful attempts. Open
is the sum of process startup times. RSS and threads
are sums of per-process samples after the timed work.

| Processes | Setup concurrency | Additional writers | Passed | Open (s) | Setup (s) | Mixed ops/s | Mixed p99 (ms) | Extra PUT/s | Extra p99 (ms) | RSS (MiB) | Threads |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 32 | 0 | 6/6 | 0.58 | 0.659 | 41,110 | 62.25 | — | — | 639 | 35 |
| 8 | 32 | 0 | 6/6 | 0.64 | 0.692 | 36,263 | 219.45 | — | — | 763 | 184 |
| 1 | 1,000 | 0 | 6/6 | 0.59 | 0.775 | 40,900 | 57.49 | — | — | 667 | 35 |
| 8 | 1,000 | 0 | 6/6 | 0.64 | 3.183 | 38,338 | 199.05 | — | — | 792 | 184 |
| 1 | 32 | 32 | 6/6 | 0.58 | 0.660 | 40,104 | 58.79 | 428 | 186.61 | 666 | 35 |
| 8 | 32 | 32 | 6/6 | 0.64 | 0.691 | 36,767 | 219.11 | 428 | 518.68 | 797 | 184 |
| 1 | 1,000 | 32 | 5/6 | 0.59 | 0.774 | 40,239 | 56.44 | 430 | 180.63 | 688 | 35 |
| 8 | 1,000 | 32 | 6/6 | 0.64 | 3.232 | 37,297 | 203.71 | 415 | 516.00 | 826 | 184 |

At a setup limit of 32, all 24 trials passed. Eight processes
used 184 threads against 35 and ran the mixed workload more slowly
in each of the four comparisons of medians. Extra writers sharing
the first drive had similar throughput and a higher p99 with eight
processes.

At a limit of 1,000 simultaneous setups there were 12 successes
with eight processes and 11 with one. The failed attempt used
one server and 32 extra writers in round three. A fresh connection
reset on a GET of `work-5` on drive 118 during readback after the
timed work and before restart. We excluded that run from the rates.
The other 47 trials verified 5,076,000 mixed replies, 26,496 extra
PUTs, 47,000 drive reopens and 282,000 expected access denials.

One failure is too little evidence to conclude that the extra
listeners corrected the problem. With setup at 1,000, the eight
processes needed more than four times as long for setup. We would
use one process, limit simultaneous connections in progress and
let all established clients run together. A dedicated process
for [a particularly busy drive](#separating-the-process-that-owns-the-busy-drive)
targets a different problem.

#### Reproducing the process experiments

The client changes for [drive placement](drive-placement.patch),
[connection setup](drive-connections.patch),
[writers on several drives](drive-spread.patch), and
[matching intervals](drive-intervals.patch) apply to private
copies of `drive_load.rs` and `bench-http-drives.py`. These
patches only change how the clients run and collect results.
No client patch is needed for the
single-server [25× comparison](../../request-performance.md#reproduce-the-journal-comparison).

Run the following from the repository root, with `SERVER`
set to the absolute path of the release server. Use a new
temporary directory for each build. The extra client has
its own Cargo cache. Its manifest uses only the HTTP client's
dependencies. The first check resolves it against the
workspace lockfile in the temporary directory. The release
build uses the resulting lockfile.

```sh
prepare_client() {
  mode=$1
  case "$mode" in
    split) patch=drive-placement ;;
    wave) patch=drive-connections ;;
    spread|intervals) patch=drive-spread ;;
    *) return 1 ;;
  esac
  work=$(mktemp -d) || return 1
  work=$(cd "$work" && pwd -P) || return 1
  mkdir "$work/src" || return 1
  cp transports/mount-rs-http/examples/drive_load.rs "$work/src/main.rs" || return 1
  cp Cargo.lock scripts/bench-http-drives.py "$work/" || return 1
  patch_path="$PWD/docs/benchmarks/mixed-drives-20261214/$patch.patch"
  (cd "$work" && git apply --unidiff-zero "$patch_path") || return 1
  if test "$mode" = intervals; then
    times="$PWD/docs/benchmarks/mixed-drives-20261214/drive-intervals.patch"
    (cd "$work" && git apply --unidiff-zero "$times") || return 1
  fi
  CARGO_TARGET_DIR="$work/build" ./scripts/cargo-shared check \
    --release --manifest-path "$work/Cargo.toml" || return 1
  CARGO_TARGET_DIR="$work/build" ./scripts/cargo-shared build \
    --release --locked --manifest-path "$work/Cargo.toml" || return 1
  client="$work/build/release/$mode-load"
}
run_trial() {
  python3 -I "$work/bench-http-drives.py" --binary "$SERVER" --client "$client" \
    --clients 1000 --files 8 --chunk-size 65536 --reads-per-cycle 1 \
    --size 4096,4096,4096,4096,4096,4096,4096,16384,16384,131072 \
    --local-journal --reuse-after-bytes 262144 --journal-max-bytes 33554432 \
    --token-files --require-distinct-tokens --require-distinct-sqlite-files \
    --read-chunk-bytes 131072 --block-cache 1048576 16 \
    --fresh-checks --client-times --timeout 1200 "$@"
}
```

For the placement experiment use `HOT_COUNT=0`, `1` and `64`.
For connections use `WAVE_OWNERS=1` with ten workers or
`8` with two workers per server. Test each of `--setup 32`
and `--setup 1000` with `--hot-writers 0` and
`--hot-writers 32`. For the grouped worker tests on one
server, use `split` with `HOT_COUNT=0` and choose eight or 32
writers. For the multi-drive tests, `WRITER_DRIVES` sets
how many drives share the additional writers. Replace
`--chunk-size` and `--size` as shown in the
[multi-drive results](#several-drives-receiving-extra-writes).
The `intervals` client applies the spread patch first, then
counts completions in 10 ms intervals from the timestamps
already recorded by that client. Start the runs separately. On macOS we left at least 25 s
between start times for port reuse.

```sh
prepare_client split &&
  HOT_COUNT=1 run_trial --runtime-workers 10 --cycles 216 --setup 32 --hot-writers 32

prepare_client wave &&
  WAVE_OWNERS=8 run_trial --runtime-workers 2 --cycles 36 --setup 1000 --hot-writers 32

prepare_client spread &&
  WRITER_DRIVES=4 run_trial --runtime-workers 10 --cycles 216 --setup 32 --hot-writers 32

prepare_client intervals &&
  WRITER_DRIVES=16 run_trial --runtime-workers 10 --cycles 72 --setup 32 --hot-writers 32
```

SHA-256 digests from the diagnostic clients.

| File | Placement | Connections | Writers on several drives | Matched intervals |
| --- | --- | --- | --- | --- |
| `src/main.rs` | `0b811cff8df910c92e60938d45c592cc3f86a9019d9fdadf5f46e40a3228714b` | `c2d9956e60f6518163fbf053d112682a9e0451cc40eae27846018ba43ee64a37` | `cb9ecd5b76f2a2c30e05e555c2bd376ebbafd692c60d883977d6200a64cdfae7` | `fc61c68ce046cf1f936b994a570510d607bbc3f3097ab4c0dfcbce989a657610` |
| `bench-http-drives.py` | `7567d80cb599f1c5b45f2e73534dbaaa13033a3c46c78a56928fa9fa826795d4` | `ce6feb528617433991c9c0a8e3cebb4395618e4d4d678383e01a1522f3b02e33` | `feb8df5f300f0d68aef8ab857b5c516601f647325fb06a524331cdd702f59635` | `feb8df5f300f0d68aef8ab857b5c516601f647325fb06a524331cdd702f59635` |
| `Cargo.toml` | `76bdc02216c170eb38b648a43477af57fb5fbe9003c401ec22c77792f433882d` | `c296cb0925fed687d7c8c54c5028d1a56d6e0eb6b3d14a154a3e340c99f28e45` | `eda7deef690d1669e8296688a88d68e635fcd4ba87c29deddfd220546ba26b7f` | `783c438d12b7f6ca1b85630311d98c4a2e343e68f9a2b72610b0dd5e6ffce801` |
| Release executable | `df9f56a771aba3354a455d9bbf4fde10fc1ebeb69b2675fc8a9c354101cc423c` | `3e09d4c93af31a13864fe1baf12290498be00d6d4601eb95b9c14f56cd226731` | `e2a663fd4830aa73aede439b0725d731aa49074deac5e91e9aaa2d54575a6d35` | `e0955d5c650b857b1ffddf0d164d42cb74d384323312255180bd3fe67da4ce9f` |
| Resolved lockfile | `0db9429c4b356f6a785c22f81ac0d294eef75fc9d9e74a344e9f1bae1f0d2ca7` | `9e14a045a8ef84a3866ba33e0d40d6528aade46141c4df0192955b25538ff5b8` | `d68384d962a5d14537007416b9566e29f6cec0f877d0524cec8fe68837d22408` | `95ffa28db8aafd4c51455dd21a392052b06942fc857a2d77e15fa26fa090d12b` |
| Patch | `90c1b89fdbf427d30d1b3e56ad3148024d11df71963629241a8459ba1e95e21d` | `986e7454a33e5b855df3b22aed88118926395806d0694b272eae5e22e68f713e` | `cd1ffc703b1b60a211eae1b6dff52546a01efd8c05a2dc2f6cb06565876d156f` | `54c2b0dee59c1ce09df67ba6164d8d7396b5d29c910177036508d6a7d7a43a3a` |

### Scheduling grouped writes under load

The [single-process comparison](journal-private-worker-queues.csv)
retained the 1,000-drive mixture and 32 additional 128 KiB writers
on drive zero from the [placement test](#separating-the-process-that-owns-the-busy-drive).
Each of the six rounds used a different order. In every trial
we counted the 648,000 mixed replies and 6,912 additional PUTs
separately. Only the server executable changed. The same client
measured each interval, with `HOT_COUNT=0`.

The control, `private`, gave each drive a single turn in a
shared FIFO queue for its pending block writes. A group of puts
waited in the same queue as a single put from another drive.
Metadata commits waited in a separate FIFO shared across drives.
The volume still needed both queues to publish a file.

Both experiments allowed a group to use a spare worker when
at least 16 jobs were waiting in the corresponding queue. Each
queue could start one additional thread and accept one waiting
job on it. Further work returned to the ordinary queue. The
drive kept its existing serialization, memory permits and sync
requirements. Reads still ran separately.

* `oneshot` recognized four or more pending blocks in a turn
  or in the preceding turn on that drive. A group also made
  metadata jobs eligible until a smaller block turn started.
* `grouped` kept the signal until four consecutive small block
  turns. Each turn could include blocks from several PUTs or
  several blocks from one PUT.

| Build | Trials | Mixed ops/s | Mixed p99 (ms) | Extra PUT/s | Extra PUT p50 / p99 (ms) | Drive zero end (s) | Extra writers end (s) | Last mixed client (s) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| private | 6 | 35,165 | 98.51 | 376 | 79.04 / 345.15 | 18.46 | 18.43 | 18.46 |
| oneshot | 6 | 38,216 | 72.81 | 992 | 12.44 / 117.73 | 14.24 | 6.97 | 16.96 |
| grouped | 6 | 35,860 | 105.93 | 2,362 | 7.58 / 78.74 | 10.37 | 2.93 | 18.10 |

The next table cuts off the counts and p99 at the first
client or extra writer to finish. Rates, seconds, p99 and thread
counts are medians. Fewest replies is the minimum across all
other drives and all six trials by that cutoff. The worst PUT
covers all extra writers over **entire** runs. Threads are
process samples taken during verification.

| Build | First finish (s) | Mixed ops/s | Extra PUT/s | Extra PUT p99 (ms) | Fewest replies on another drive | Worst extra PUT (ms) | Threads |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| private | 18.055 | 35,452 | 289 | 416.68 | 625 | 862.02 | 35 |
| oneshot | 6.438 | 39,573 | 1,043 | 117.87 | 201 | 179.94 | 37 |
| grouped | 2.558 | 36,371 | 2,590 | 78.73 | 80 | 132.42 | 37 |

Both experiments improved the 32 writers' throughput,
median latency and p99 in every round. With `grouped` the
six full runs ranged from 33,800 to 39,329 mixed replies/s.
The writers' p99 ranged from 57.71 to 84.31 ms, down from
211.16 to 637.88 ms. Only three of the six rounds improved
the mixed clients' p99. `oneshot` had the lowest mixed p99
at the median but more frequent long waits for extra writers.
The trials verified 11,664,000 mixed replies, 124,416 extra
PUTs, 18,000 reopens and 108,000 access denials.

| CLI | SHA-256 |
| --- | --- |
| `journalprivate` | `002e638a6889686b284254fa967e2f51f5c4710c91d323b2d184995ab2d9226e` |
| `journaloneshot` | `2823d9638db410d3d69028422cff773a2406d7a0de30b65df5b18383cec71df9` |
| `journalgrouped` | `17741d4c29fd3fae65d2c25dcaae1b0913f60ea7870c173a123becf884174eac` |

### How long to favour grouped writes

The tests with [32 extra writers](journal-private-turns-full.csv)
and [eight extra writers](journal-private-turns-few.csv) varied
how long each drive remained eligible for the two additional
workers. The `grouped` build stopped after four consecutive
block turns with fewer than four blocks. The `linger` builds
waited for 8, 16 or 64 of these small turns. Each new group
of four or more blocks reset the counter.

We tested one server and the same 1,000 mixed clients for
216 cycles throughout. All extra writers targeted drive zero.
Each build appeared in each position once per set of four
rounds. The values are medians except for the single worst
extra PUT across the runs. The two rates before first finish
count replies up to and including the earliest completion by
any client or additional writer.

| Extra writers | Build | Runs | Mixed ops/s | Mixed p99 (ms) | Extra PUT/s | Extra p99 (ms) | Mixed ops/s before first finish | Extra PUT/s before first finish | Worst extra PUT (ms) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | grouped | 4 | 36,318 | 93.06 | 2,359 | 84.49 | 35,979 | 2,487 | 126.20 |
| 32 | linger8 | 4 | 39,321 | 69.31 | 3,248 | 51.01 | 35,046 | 3,301 | 110.72 |
| 32 | linger16 | 4 | 39,370 | 71.72 | 3,575 | 25.79 | 34,120 | 3,756 | 70.55 |
| 32 | linger64 | 4 | 35,489 | 100.31 | 3,663 | 25.88 | 33,998 | 3,689 | 70.02 |
| 8 | grouped | 4 | 38,929 | 74.12 | 760 | 91.61 | 39,217 | 851 | 146.03 |
| 8 | linger8 | 4 | 38,578 | 81.38 | 1,729 | 40.19 | 34,308 | 1,901 | 114.25 |
| 8 | linger16 | 4 | 39,466 | 70.31 | 1,893 | 18.41 | 32,458 | 2,194 | 140.77 |
| 8 | linger64 | 4 | 35,499 | 106.93 | 2,232 | 13.31 | 32,286 | 2,248 | 33.86 |

The 16-turn build had the highest median full-run mixed
throughput for both writer counts. Raising the limit to 64
cut p99 further for eight extra writers, but the mixed clients'
p99 rose to 107 ms. With 32 extra writers those on drive zero
saw similar PUT p99s at 16 and 64. The mixed client on drive
zero finished in 4.56 s at 64 turns versus 7.75 s at 16.

Even at 16 turns the mixed clients gave up throughput while
all eight extra writers were active. They went from 39,217
to 32,458 replies/s until the first finish. That interval
also shortened from 1.992 s to 0.771 s. Each other drive
completed at least 22 requests before the first finish at
16 turns with eight writers, and at least 51 with 32 writers.
Across all 32 runs we checked 20,736,000 mixed replies,
138,240 additional PUTs, 32,000 reopens and 192,000 denials.

| CLI | SHA-256 |
| --- | --- |
| `journalgrouped` | `17741d4c29fd3fae65d2c25dcaae1b0913f60ea7870c173a123becf884174eac` |
| `journallinger8` | `9e303efd3e7c4a8ed1c51836768bf4ae31e28c2f8d003ed1be5216fe4f459f65` |
| `journallinger16` | `fe11cf7a8bb3f4ae02dcc9a86e6e6f9cbd93c13a725e0c8aeb1c571a6bf06f58` |
| `journallinger64` | `04068d3ac355d4d5ebf855de4736a503af13bdedf14d530e5620c37ed21dafa4` |

### Bounding preferential scheduling

Counting only block turns left a hole. After a burst of PUTs,
a drive issuing just deletes or other metadata operations
could continue using a separate worker indefinitely. We tested
a shared allowance for the next 16, 32 or 64 block and metadata
submissions, called `turns` below, against `linger16` from
the preceding test. Each block group of at least four replenished
the allowance. Small turns consumed it even when there was no
backlog. Scheduling still depended on queue depth and the extra
worker being available.

The [32-writer](journal-private-budget-full.csv) and
[eight-writer](journal-private-budget-few.csv) tests used
the same workload, timing and rotation as above.

| Extra writers | Build | Runs | Mixed ops/s | Mixed p99 (ms) | Extra PUT/s | Extra p99 (ms) | Mixed ops/s before first finish | Extra PUT/s before first finish | Worst extra PUT (ms) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | linger16 | 4 | 38,501 | 80.82 | 3,492 | 28.84 | 34,302 | 3,488 | 75.84 |
| 32 | turns16 | 4 | 39,005 | 71.04 | 3,696 | 27.86 | 33,593 | 3,802 | 66.88 |
| 32 | turns32 | 4 | 39,460 | 69.63 | 3,436 | 28.12 | 34,689 | 3,507 | 67.46 |
| 32 | turns64 | 4 | 35,425 | 107.28 | 3,558 | 28.49 | 34,131 | 3,596 | 80.73 |
| 8 | linger16 | 4 | 39,203 | 73.36 | 2,217 | 11.80 | 31,735 | 2,236 | 64.16 |
| 8 | turns16 | 4 | 38,551 | 78.48 | 2,169 | 15.69 | 32,720 | 2,295 | 110.77 |
| 8 | turns32 | 4 | 39,031 | 79.35 | 2,310 | 13.50 | 31,963 | 2,323 | 66.95 |
| 8 | turns64 | 4 | 35,099 | 104.85 | 2,086 | 13.86 | 32,555 | 2,104 | 76.17 |

We took 32 turns into the multi-drive comparison. With 32
extra writers the 16-turn version had the highest PUT rate
and most consistent writer p99 (27.41–29.11 ms). The 32-turn
version had the highest mixed throughput, both through the
first finish and through the last mixed client. With eight
extra writers it also had the highest extra PUT rate. Its
worst mixed rate before the first finish was 29,830/s over
the eight trials, versus 27,975/s with 16 turns.

The 64-turn version lost mixed throughput to `linger16` in
every 32-writer trial and three of the four eight-writer
trials. The 32 runs verified 20,736,000 mixed replies,
138,240 additional PUTs, 32,000 reopens and 192,000 denials.

| CLI | SHA-256 |
| --- | --- |
| `journallinger16` | `fe11cf7a8bb3f4ae02dcc9a86e6e6f9cbd93c13a725e0c8aeb1c571a6bf06f58` |
| `journalturns16` | `e7c3728eda5a7c8020234c191b742addae9067f316e094c953462741fb2365aa` |
| `journalturns32` | `33084e3f19d8107753634c171249758eed5a2e3f78d7c4211edd5268314098bc` |
| `journalturns64` | `cc510f416e2f3671d8b60aa33e0be0c8f1aed03cfbfd4b0906795e88f66fbde2` |

### Several drives receiving extra writes

The [multi-drive tests](journal-private-spread.csv) assigned
additional writers round-robin to the first few drives. Each
writer used its drive's credential, changed the contents of
a separate 128 KiB file on each overwrite and checked the last
version before and after restart. All 1,000 mixed clients also
ran, including one on every drive with extra writers.

Each pair used the same workload on a single process with the
same worker settings. The order reversed on alternate rounds.
Values are medians of all runs, including the last column which
takes the largest individual writer p99 in each run and then
the median across runs. With fewer than 100 PUTs per writer,
that writer’s nearest-rank p99 is its slowest PUT.

* `mix` used 64 KiB chunks and the usual distribution of file
  sizes. Cases with 32 extra writers used 216 cycles, those
  with 128 extra writers used 72.
* `smallchunks` used the same files with 16 KiB chunks for
  72 cycles. One file could submit eight blocks at once.
* `large` used 128 KiB files on all 1,000 drives and 16 KiB
  chunks for 36 cycles.

| Workload | Writers | Busy drives | Build | Runs | Mixed ops/s | Mixed p99 (ms) | Extra PUT/s | Extra p99 (ms) | Slowest writer p99 (ms) |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| mix | 32 | 4 | private | 4 | 33,211 | 99.87 | 361 | 285.29 | 310.03 |
| mix | 32 | 4 | turns32 | 4 | 36,967 | 84.53 | 2,980 | 79.91 | 92.06 |
| mix | 32 | 16 | private | 4 | 36,351 | 79.48 | 439 | 197.60 | 211.96 |
| mix | 32 | 16 | turns32 | 4 | 35,783 | 75.32 | 913 | 119.88 | 129.67 |
| mix | 128 | 16 | private | 4 | 37,794 | 61.70 | 1,627 | 162.85 | 232.48 |
| mix | 128 | 16 | turns32 | 4 | 37,695 | 68.81 | 3,925 | 110.37 | 187.15 |
| mix | 128 | 64 | private | 4 | 37,448 | 72.50 | 1,822 | 131.90 | 195.89 |
| mix | 128 | 64 | turns32 | 4 | 38,397 | 66.05 | 3,093 | 121.39 | 199.25 |
| smallchunks | 32 | 4 | private | 4 | 38,385 | 55.96 | 410 | 160.58 | 202.34 |
| smallchunks | 32 | 4 | turns32 | 4 | 38,890 | 67.88 | 722 | 142.19 | 187.27 |
| large | 32 | 4 | private | 4 | 17,464 | 180.39 | 262 | 242.54 | 288.67 |
| large | 32 | 4 | turns32 | 4 | 18,550 | 151.72 | 288 | 213.38 | 242.67 |

The pair counts below compare `turns32` with `private`.
The arrows go from `private` to `turns32`. In each run
the first finish ended the interval with all clients and extra
writers active. We measured the median completion time of the
extra writers on each busy drive. **Writer completion spread**
is the ratio of the slowest to the fastest of these per-drive
medians. A ratio near one means the drives finished at similar
times. The table gives medians over four runs per configuration.

| Workload | Writers | Drives | Pairs | Pairs faster for writers / lower writer p99 / faster mixed | Mixed ops/s before first finish | First finish (s) | Writer completion spread |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| mix | 32 | 4 | 4 | 4 / 4 / 2 | 33,253 → 33,611 | 18.02 → 1.89 | 1.00 → 1.25 |
| mix | 32 | 16 | 4 | 4 / 4 / 2 | 36,252 → 36,809 | 14.03 → 2.91 | 1.10 → 2.63 |
| mix | 128 | 16 | 4 | 4 / 4 / 2 | 37,960 → 30,911 | 5.19 → 1.47 | 1.05 → 1.47 |
| mix | 128 | 64 | 4 | 4 / 3 / 2 | 36,784 → 31,644 | 4.09 → 1.73 | 1.23 → 1.65 |
| smallchunks | 32 | 4 | 4 | 4 / 4 / 3 | 38,605 → 33,684 | 5.44 → 2.33 | 1.00 → 1.26 |
| large | 32 | 4 | 4 | 4 / 4 / 4 | 17,245 → 18,211 | 3.64 → 3.32 | 1.10 → 1.12 |

The extra writers finished sooner in 24 of 24 pairs.
Their aggregate PUT p99 fell in 23, and the slowest individual
writer's p99 fell in 21. The exception for the aggregate was
the fourth 128-writer pair on 64 drives. The p99 went from
134.6 to 226.5 ms and the slowest PUT took 401 ms on `turns32`.

The mixed clients finished sooner in 15 of 24 pairs. Both
128-writer workloads cost the mixed clients throughput before
the first finish in every pair. For example, with eight extra
writers on each of 16 drives, that interval shortened from
5.19 to 1.47 s but mixed throughput fell by 19% in it.
With two extra writers on each of 16 drives the first writer
finished in 2.91 s and the last in 7.59 s, versus 14.03 and
15.76 s on `private`. The queues reduced delays but left
more variation between drives.

The 48 trials verified 16,416,000 mixed replies, 285,696
extra PUTs, 48,000 reopens and 288,000 denials.

### Queue depth when several drives are busy

A single waiting job on a separate worker can help one drive
for many consecutive groups. Some of the other busy drives
go back to the ordinary queue behind hundreds of small jobs.
We kept one extra worker per write pool and the same 32-turn
allowance. In the [queue length tests](journal-private-depth.csv)
the `depth` builds also compared the waiting jobs per worker
between the two queues. Groups could enter the shorter queue
up to a hard cap of four or sixteen waiting jobs. They took the
ordinary queue if it had fewer than sixteen waiting jobs.

We used the [same writer placement](#several-drives-receiving-extra-writes)
with shorter trials. Each client ran 72 cycles for `mix` with
32 writers and 36 cycles with 128. We used 36 cycles for
`smallchunks` and twelve for `large`. Each build ran once in
each of the three positions. Active mixed throughput covers
the interval through the first finish. The spread compares
the slowest and fastest busy drives as above. Values are
medians.

| Workload | Writers | Busy drives | Build | Runs | Mixed ops/s | Mixed p99 (ms) | Extra PUT/s | Extra p99 (ms) | Active mixed ops/s | Writer completion spread |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| mix | 32 | 4 | turns32 | 3 | 40,878 | 60.72 | 2,848 | 84.84 | 27,577 | 1.63 |
| mix | 32 | 4 | depth4 | 3 | 41,243 | 72.44 | 5,453 | 23.91 | 24,002 | 1.15 |
| mix | 32 | 4 | depth16 | 3 | 40,126 | 72.64 | 5,175 | 23.35 | 24,820 | 1.20 |
| mix | 32 | 16 | turns32 | 3 | 40,845 | 63.66 | 926 | 126.24 | 30,568 | 3.13 |
| mix | 32 | 16 | depth4 | 3 | 40,363 | 70.24 | 911 | 117.27 | 24,896 | 6.20 |
| mix | 32 | 16 | depth16 | 3 | 40,311 | 71.25 | 1,565 | 103.42 | 24,885 | 4.22 |
| mix | 128 | 16 | turns32 | 3 | 38,003 | 74.13 | 4,173 | 112.96 | 21,973 | 2.90 |
| mix | 128 | 16 | depth4 | 3 | 38,733 | 82.01 | 5,397 | 97.36 | 19,566 | 2.81 |
| mix | 128 | 16 | depth16 | 3 | 31,543 | 116.24 | 6,473 | 66.87 | 24,564 | 1.33 |
| mix | 128 | 64 | turns32 | 3 | 37,171 | 70.30 | 2,457 | 132.12 | 28,843 | 2.61 |
| mix | 128 | 64 | depth4 | 3 | 36,996 | 93.40 | 2,657 | 149.95 | 19,481 | 6.59 |
| mix | 128 | 64 | depth16 | 3 | 38,264 | 91.40 | 3,072 | 117.83 | 24,434 | 2.75 |
| smallchunks | 32 | 4 | turns32 | 3 | 37,256 | 115.19 | 667 | 190.12 | 29,644 | 1.15 |
| smallchunks | 32 | 4 | depth4 | 3 | 38,170 | 91.08 | 802 | 144.64 | 29,811 | 1.14 |
| smallchunks | 32 | 4 | depth16 | 3 | 38,583 | 82.07 | 871 | 117.77 | 29,433 | 1.56 |
| large | 32 | 4 | turns32 | 3 | 18,381 | 158.44 | 244 | 224.06 | 17,430 | 1.24 |
| large | 32 | 4 | depth4 | 3 | 18,373 | 156.84 | 246 | 253.87 | 17,488 | 1.11 |
| large | 32 | 4 | depth16 | 3 | 15,290 | 203.25 | 206 | 258.32 | 15,064 | 1.17 |

Each triple below compares both longer queues with a single
waiting job on the same workload in the same round. Lower
spread means the median extra writer on each busy drive
finished at more nearly the same time. The active interval
can end sooner when the additional writers are faster.
We also [matched the intervals](#when-a-turn-counts-as-a-group)
in the following experiment.

| Workload | Compared with one waiting job | Triples | Writer rate up | Writer p99 down | Slowest writer p99 down | Mixed rate up | Mixed p99 down | Active mixed rate up | Spread down |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| mix | depth4 | 12 | 9 | 9 | 6 | 9 | 2 | 1 | 3 |
| mix | depth16 | 12 | 11 | 12 | 7 | 6 | 1 | 2 | 8 |
| smallchunks | depth4 | 3 | 3 | 2 | 2 | 2 | 2 | 1 | 3 |
| smallchunks | depth16 | 3 | 3 | 3 | 3 | 3 | 2 | 1 | 0 |
| large | depth4 | 3 | 1 | 1 | 1 | 2 | 1 | 2 | 3 |
| large | depth16 | 3 | 1 | 1 | 1 | 0 | 0 | 1 | 2 |

We kept one waiting job. Four waiting jobs brought the extra
writers' p99 down from 85 to 24 ms on four busy drives with
32 extra writers. The mixed clients' p99 rose from 61 to
72 ms. With the same writers on sixteen drives, completion
spread went from 3.13 to 6.20. With 128 writers on sixteen
drives, sixteen waiting jobs helped the writers but reduced
overall mixed throughput by 17%. With only large files that
build also had the highest median sampled server RSS at
2,338 MiB, compared with 1,154 MiB for one waiting job and
1,108 MiB for four. These are samples, not peak measurements.

The 54 runs completed 7,128,000 mixed requests and 138,240
additional PUTs. They checked 324,000 denials and 54,000
drive reopens. We included every run, including the first
thirteen with longer server startup times.

| CLI | SHA-256 |
| --- | --- |
| `journalturns32` | `33084e3f19d8107753634c171249758eed5a2e3f78d7c4211edd5268314098bc` |
| `journaldepth4` | `37f3431ca061d91108e98e387559ed509775ab2343e34d32c4c5cb832df1d45d` |
| `journaldepth16` | `368397a05fd4d62bdb183d93ff045acc8df14a366d02d95fcf6cb1894b6a7efe` |

### When a turn counts as a group

The [group size tests](journal-private-threshold.csv) returned
to one waiting job on each additional worker. They changed only
the minimum number of blocks needed to identify a group.
`turns32` used four. `three` used three. A single request
in the mixed workload could supply two blocks on its own.
Three could also catch two writers whose blocks happened to
arrive in different turns.

All 1,000 mixed clients ran in every trial. We used 64 KiB chunks,
the same [distribution across drives](#several-drives-receiving-extra-writes)
and four alternating pairs per case. The trials ran for 72 cycles
with 32 extra writers and 36 with 128. The slowest writer p99
is the median of the per-run maxima of individual writer p99s.
In these short trials it is the median of the slowest individual
PUTs.

| Workload | Writers | Busy drives | Build | Runs | Mixed ops/s | Mixed p99 (ms) | Extra PUT/s | Extra p99 (ms) | Slowest writer p99 (ms) |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| mix | 32 | 4 | turns32 | 4 | 36,868 | 71.39 | 2,142 | 90.30 | 134.79 |
| mix | 32 | 4 | three | 4 | 36,010 | 85.57 | 1,846 | 103.01 | 158.95 |
| mix | 32 | 16 | turns32 | 4 | 33,756 | 80.26 | 840 | 130.18 | 206.74 |
| mix | 32 | 16 | three | 4 | 34,058 | 88.37 | 924 | 109.50 | 189.28 |
| mix | 128 | 16 | turns32 | 4 | 31,471 | 98.26 | 2,237 | 152.44 | 202.76 |
| mix | 128 | 16 | three | 4 | 31,813 | 97.43 | 2,184 | 158.07 | 233.79 |
| mix | 128 | 64 | turns32 | 4 | 31,379 | 99.84 | 2,117 | 156.68 | 242.37 |
| mix | 128 | 64 | three | 4 | 31,570 | 106.06 | 2,129 | 153.21 | 235.25 |

For a fair comparison when the first client finishes at different
times, we kept counts for every complete 10 ms interval from
the common start. We used the shorter sequence in each pair,
so both rates measure the same elapsed time with all clients
and writers active. The last partial interval contributes to
the full run only. The matched time is the median across pairs.

All mixed includes clients on the busy drives. Other drives
counts only clients without any additional writers on their
drive. Extra PUTs always have a separate rate. Completion
spread uses the full run for each group of writers. Arrows
go from four blocks to three.

| Extra writers | Busy drives | Cycles | Matched time (s) | All mixed ops/s | Other drives ops/s | Extra PUT/s | Completion spread |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | 4 | 72 | 0.53 | 27,341 → 25,722 | 26,791 → 25,188 | 2,990 → 2,507 | 1.74 → 1.64 |
| 32 | 16 | 72 | 0.84 | 29,005 → 28,551 | 27,942 → 27,525 | 1,342 → 1,388 | 2.90 → 2.01 |
| 128 | 16 | 36 | 0.94 | 26,703 → 27,143 | 26,204 → 26,683 | 2,926 → 2,692 | 1.67 → 1.69 |
| 128 | 64 | 36 | 0.88 | 25,466 → 25,224 | 23,537 → 23,319 | 2,629 → 2,619 | 2.26 → 1.97 |

The matched intervals lasted between 0.46 and 1.12 seconds.
The three-block threshold improved the rate on drives without
additional writers in nine of sixteen pairs. Extra PUT throughput
improved during seven matched intervals and nine full runs.
Extra writer p99 fell in eleven pairs. The worst individual
writer p99 fell in eight.

With 32 writers spread across sixteen drives, the three-block
threshold reduced writer p99 in every pair. On four drives it
reduced p99 in three pairs but had a worse median. For example,
the fourth pair went from 64.4 to 129.6 ms. We kept all four
pairs and checked both thresholds over longer runs below.

All 32 trials completed, with 5,184,000 mixed operations,
110,592 additional PUTs, 192,000 denials and 32,000 drive
reopens. The SHA-256 of `journalthree` was
`30367c6d9acc397ff1e8b79cfb1867bad7dd8ea5e2ca7a5f0bc5d9125a3ff473`.
We used the same `journalturns32` executable as in the queue
depth tests.

#### Repeating the comparison for 216 cycles

The [longer runs](journal-private-threshold-long.csv)
checked the same four- and three-block thresholds with eight
or 32 additional writers on a single drive and 32 additional
writers across four or sixteen drives. Each mixed client
completed 648 requests and each additional writer sent
216 PUTs. The slowest writer p99 is the largest individual
p99, calculated separately in each run before taking the
median. Each rate pair below again uses the same elapsed
time from startup of the measured work in each build.

| Workload | Writers | Busy drives | Build | Runs | Mixed ops/s | Mixed p99 (ms) | Extra PUT/s | Extra p99 (ms) | Slowest writer p99 (ms) |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| mix | 8 | 1 | turns32 | 4 | 35,279 | 98.77 | 2,145 | 12.29 | 14.00 |
| mix | 8 | 1 | three | 4 | 39,736 | 70.45 | 2,280 | 12.98 | 13.92 |
| mix | 32 | 1 | turns32 | 4 | 37,134 | 85.52 | 3,666 | 26.54 | 28.69 |
| mix | 32 | 1 | three | 4 | 38,997 | 70.97 | 3,545 | 26.31 | 29.86 |
| mix | 32 | 4 | turns32 | 4 | 36,931 | 87.06 | 2,977 | 67.06 | 82.65 |
| mix | 32 | 4 | three | 4 | 37,029 | 93.91 | 2,888 | 72.38 | 83.73 |
| mix | 32 | 16 | turns32 | 4 | 38,265 | 72.01 | 978 | 120.13 | 145.98 |
| mix | 32 | 16 | three | 4 | 34,955 | 105.94 | 1,864 | 89.38 | 116.26 |

The next table uses the same matched intervals as the shorter runs. Arrows go from four blocks to three.

| Extra writers | Busy drives | Cycles | Matched time (s) | All mixed ops/s | Other drives ops/s | Extra PUT/s | Completion spread |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 1 | 216 | 0.69 | 30,123 → 32,526 | 29,592 → 32,087 | 2,094 → 2,328 | 1.00 → 1.00 |
| 32 | 1 | 216 | 1.78 | 34,096 → 33,872 | 33,901 → 33,683 | 3,695 → 3,631 | 1.00 → 1.00 |
| 32 | 4 | 216 | 1.69 | 34,948 → 33,418 | 34,308 → 32,775 | 3,169 → 3,098 | 1.28 → 1.23 |
| 32 | 16 | 216 | 2.21 | 36,801 → 35,870 | 35,387 → 34,236 | 1,817 → 2,162 | 2.99 → 1.38 |

With 32 additional writers sharing a single drive, the four-block
threshold had higher writer throughput in all four pairs. Their
median p99s differed by less than 1%. With 32 additional writers
across sixteen drives, the result reversed. Three blocks improved
writer throughput, writer p99 and completion spread in all four
pairs. The median last writer finished in 3.71 s, down from 7.07 s.

There was a cost to the mixed clients. In that sixteen-drive
case, mixed p99 rose from 72 to 106 ms. In all eight pairs
with 32 writers across four or sixteen drives, the three-block
threshold gave lower matched throughput to clients on other
drives. Changing the threshold alone could shift substantial
work between drives.

The 32 trials verified 20,736,000 mixed operations, 179,712
additional PUTs, 192,000 denials and 32,000 drive reopens.

#### Shortening the allowance for smaller groups

We [repeated the 216-cycle trials](journal-private-threshold-budget.csv)
with a shorter allowance for the three-block threshold. The first
server (`turns32`) used the four-block threshold and 32 turns.
The second (`half`) required three blocks but allowed only
sixteen subsequent turns, counting both block writes and
metadata. This kept the same queue and worker limits as the
[preceding pair](#repeating-the-comparison-for-216-cycles).
There were four pairs in alternating order for each placement.

| Workload | Writers | Busy drives | Build | Runs | Mixed ops/s | Mixed p99 (ms) | Extra PUT/s | Extra p99 (ms) | Slowest writer p99 (ms) |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| mix | 8 | 1 | turns32 | 4 | 31,214 | 117.64 | 1,423 | 24.29 | 27.77 |
| mix | 8 | 1 | half | 4 | 30,415 | 152.63 | 1,595 | 40.77 | 46.69 |
| mix | 32 | 1 | turns32 | 4 | 29,219 | 156.64 | 2,534 | 52.77 | 59.58 |
| mix | 32 | 1 | half | 4 | 32,131 | 121.03 | 2,469 | 56.06 | 63.55 |
| mix | 32 | 4 | turns32 | 4 | 29,535 | 209.91 | 2,214 | 89.64 | 111.49 |
| mix | 32 | 4 | half | 4 | 29,384 | 137.26 | 1,985 | 88.52 | 107.23 |
| mix | 32 | 16 | turns32 | 4 | 29,078 | 144.32 | 911 | 158.81 | 209.78 |
| mix | 32 | 16 | half | 4 | 29,649 | 130.84 | 1,146 | 125.19 | 160.94 |

Matched intervals count the replies while all clients are active
as in the preceding tests. Arrows go from four blocks and
32 turns to three blocks and sixteen turns. Completion spread
uses all the additional writer results.

| Extra writers | Busy drives | Cycles | Matched time (s) | All mixed ops/s | Other drives ops/s | Extra PUT/s | Completion spread |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 1 | 216 | 0.99 | 28,672 → 26,399 | 28,388 → 26,052 | 1,497 → 1,597 | 1.00 → 1.00 |
| 32 | 1 | 216 | 2.45 | 30,321 → 30,566 | 30,188 → 30,425 | 2,536 → 2,644 | 1.00 → 1.00 |
| 32 | 4 | 216 | 2.48 | 30,135 → 30,703 | 29,667 → 30,267 | 2,360 → 2,169 | 1.24 → 1.13 |
| 32 | 16 | 216 | 3.55 | 29,475 → 32,979 | 28,427 → 31,834 | 1,329 → 1,486 | 2.03 → 1.57 |

The shorter allowance improved completion spread on 16
busy drives in all four pairs. With 32 writers on one drive it
raised the slowest writer's p99 in all four pairs and the
combined extra writer p99 in three. With eight writers it also
raised the combined extra writer p99 in all four comparisons.
Across all 16 pairs it delivered more mixed replies per second
in nine and more extra PUTs per second in eight over the full
run. It had the higher extra PUT rate in seven of 16 matched
intervals. We kept the four-block threshold and the 32-turn
allowance for the workload with writers sharing one drive.

All 32 trials verified 20,736,000 mixed replies, 179,712 extra
PUTs, 32,000 drive reopens and 192,000 expected access denials.
The shorter-allowance executable's SHA-256 was
`c5c361a907e39093a11eb73e94777652758c72ba4070966e3e8f1ab36a0c4f48`.

### Opening the private journals at startup

Opening each of 1,000 drives in sequence took a substantial
part of the time before the first timed request. We compared
[six startup policies](journal-private-startup.csv) on one
diagnostic server with the same local journal, worker counts
and cache. Each trial ran for 36 cycles after setup with the
same client and checks as the release comparison. Each policy
appeared in each position once over six rounds.

* `serial` awaited one open at a time, as in `journalprivate`.
* `block4` ran four opens concurrently using the existing
  blocking tasks for independent SQLite configurations.
* The `async` trials used batches of two to sixteen tasks on
  the server runtime. The journal workers performed disk I/O.

Every policy waited for all drives before accepting connections.
All completed startup tasks had to be collected even if a sibling
failed. The same policy applied to the restart. Open includes
server startup. Setup includes warm-up and access checks. The
table uses medians over all runs for each policy. With setup
counts only the timed replies and includes open, setup and
timed requests in the denominator.

| Batch | Runs | Open (s) | Open + setup (s) | Restart (s) | Mixed ops/s | With setup (ops/s) | P99 (ms) | Threads | RSS (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| serial | 6 | 0.585 | 1.354 | 0.302 | 40,783 | 26,935 | 61.0 | 35 | 642 |
| block4 | 6 | 0.361 | 1.144 | 0.214 | 40,388 | 28,263 | 73.3 | 39 | 642 |
| async2 | 6 | 0.425 | 1.214 | 0.242 | 40,798 | 27,796 | 55.5 | 35 | 637 |
| async4 | 6 | 0.371 | 1.092 | 0.233 | 40,484 | 28,366 | 60.6 | 35 | 642 |
| async8 | 6 | 0.327 | 1.081 | 0.182 | 40,260 | 28,585 | 60.1 | 35 | 641 |
| async16 | 6 | 0.312 | 1.059 | 0.179 | 40,121 | 28,714 | 65.0 | 35 | 648 |

We chose eight asynchronous opens for a server using only
local journals. Eight reduced startup, restart and preparation
through the common start in all six rounds. The median startup
fell 44% and the median restart fell 40%. Including setup,
median throughput rose 6.1%. Counting just the timed requests,
it fell 1.3%. There was no consistent improvement to the mixed
rate or p99 once the drives were open.

Doubling the width to sixteen saved a further 15 ms at startup
and 3 ms on restart. It also doubled the number of drives that
could start opening in a batch that fails. Both widths used
35 threads at the sampling point. The other server configurations
keep their existing startup policy.

The 36 runs verified 3,888,000 mixed requests, 216,000 denials
and 36,000 drive reopens. The SHA-256 of the diagnostic
`journalopentrial` was
`a6f7868e771a61b8c27f8e13e9b8fe17f666f2c5abe67eb1b35d1afe6745777b`.

### Walking the inode tree

A change to a namespace can involve several comparisons of inode
trees. The server uses those comparisons to decide what to validate
and which inode records to write. Even a comparison of identical
trees allocated an empty reference-counted branch. That branch
was needed only when walking trees of different heights with
a missing first child, and only for the duration of that walk.

The [isolated measurement](journal-node-walks.csv) used the
same Rust release build for all implementations and rotated
them through ten orders. A thread-local counter recorded allocation
and reallocation calls and requested bytes per walk over 100
repetitions. A separate timed loop on that thread measured the
elapsed time per walk. We verified matching results before
taking medians. Latency here is in nanoseconds per tree operation.
HTTP and disk I/O are excluded.

The **unchanged** case compares a tree with itself. **One edit**
changes the file size on the last inode. **Grow to maximum key**
adds the largest possible inode number to a copy. A **full scan**
visits every entry of the initial tree. The tests include all
eleven levels of the tree, missing lower branches in both orders
and a visitor stopping on the first change.

In the [pilot](journal-node-walks-pilot.csv), `borrow` used
a temporary empty branch without reference counting. It cut
the time for one edit to an eight-inode tree from 39.8 to
20.8 ns and saved one 48-byte allocation. The `bounded`
variant also saved the taller tree's extra levels in a
fixed array. It saved all four allocations for growth, but
the code ran even when both trees had the same height.
The `stack` iterator indexed an array of remaining slices at
every step. It made eight-inode scans faster but increased
the median time for 8,192 inodes from 22.67 to 24.27 µs.
The `all` variant combined these changes.

The second test kept the `before` and `borrow` cases.
It skipped the height adjustment entirely on equal-height
trees in the `bounded`, `stack` and `all` cases. In the
last two, the iterator holds the current slice iterator
directly. It saves the remaining slice for each parent only
on descent. The `stack` variant reserves space for the
actual height and `all` keeps space inline for ten parents.

We chose `stack`. In this arm64 build the iterator itself
occupies 48 bytes, up from 32 and smaller than the 192 bytes
for `all`. A one-level scan needs no heap allocation.
For deeper trees there is one allocation for the actual
height. Both implementations avoid all heap allocations
when comparing trees. The following table compares
`before` and `stack` in this second test.

| Inodes | Work | Allocations | Bytes | ns / walk |
| ---: | --- | ---: | ---: | ---: |
| 8 | Unchanged | 1 → 0 | 48 → 0 | 46.7 → 1.8 |
| 8 | One edit | 1 → 0 | 48 → 0 | 57.0 → 27.9 |
| 8 | Grow to maximum key | 4 → 0 | 496 → 0 | 373.6 → 216.0 |
| 8 | Full scan | 1 → 0 | 16 → 0 | 57.7 → 18.5 |
| 128 | Unchanged | 1 → 0 | 48 → 0 | 38.8 → 1.8 |
| 128 | One edit | 1 → 0 | 48 → 0 | 52.5 → 29.9 |
| 128 | Grow to maximum key | 4 → 0 | 496 → 0 | 355.5 → 257.1 |
| 128 | Full scan | 2 → 1 | 80 → 16 | 477.0 → 281.5 |
| 8,192 | Unchanged | 1 → 0 | 48 → 0 | 36.1 → 1.8 |
| 8,192 | One edit | 1 → 0 | 48 → 0 | 67.5 → 37.3 |
| 8,192 | Grow to maximum key | 3 → 0 | 240 → 0 | 299.4 → 152.2 |
| 8,192 | Full scan | 2 → 1 | 80 → 32 | 31,138.1 → 22,003.0 |

The [repeat](journal-node-walks-repeat.csv) used the same
executable. Absolute times varied. For example, the unchanged
eight-inode comparison took 25.8 ns on the earlier code in
the repeat, versus 46.7 ns in the table. The selected version
took 1.7 and 1.8 ns. Full scans of 8,192 inodes in the repeat
went from 22.97 to 18.81 µs.

Across the two sets of ten rounds, `stack` beat `before` on
all 60 one-edit comparisons and 58 of 60 full scans. Its
median time relative to `all` within each matched scan
was 1.00×, 1.05× and 0.99× at 8, 128 and 8,192 inodes.
The comparison covers 1,200 measurements and the pilot
another 600. All five variants passed the same six map
tests. The SHA-256 of the executable for both sets was
`6ae8087070dc4f1b5a3769ef4082da012284e42ef6ef32745705aa935f345fa6`.

### Synchronization during page reuse

The [paired runs](journal-private-sync.csv) isolate the
synchronization changes on the earlier server before batching
and parallel startup. Both builds used ten runtime workers,
the 1 MiB per-drive cache, a 128 KiB HTTP read limit and the
256 KiB reuse interval. These medians cover the same 1,000
private drives with the standard file mix and two different
block file limits. The trials with 32 extra 128 KiB writers on
drive zero used a 32 MiB cap. The others used 2 MiB.
Execution order alternated within each group of pairs.

The revised server uses the workspace's async turns to keep
each metadata operation exclusive until its worker has finished.
Scans drain writers before readers. Shutdown retains the
reuse worker's handle until it has joined, even if the first
shutdown is cancelled. No replacement can start while the
lease is draining. Neither build holds a queue lock through
disk I/O.

| Cycles | Extra writers | Synchronization | Runs | Mixed ops/s | All p99 (ms) | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) | Extra PUT/s | Extra PUT p99 (ms) |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 36 | 0 | Previous | 6 | 35,884 | 76.98 | 88.07 | 9.40 | 73.53 | – | – |
| 36 | 0 | Revised | 6 | 35,270 | 72.47 | 93.06 | 11.19 | 70.54 | – | – |
| 216 | 0 | Previous | 4 | 30,418 | 157.00 | 200.19 | 9.16 | 186.57 | – | – |
| 216 | 0 | Revised | 4 | 28,243 | 192.94 | 227.16 | 8.91 | 225.18 | – | – |
| 216 | 32 | Previous | 4 | 30,086 | 127.59 | 146.72 | 15.74 | 140.14 | 321 | 410.37 |
| 216 | 32 | Revised | 4 | 31,148 | 106.44 | 118.90 | 14.12 | 116.15 | 333 | 387.35 |

All 28 runs verified 11,664,000 mixed operations, 55,296
extra PUTs, 28,000 reopens and 168,000 expected denials.
Without additional writers, median throughput fell 1.7% in the
short runs and 7.2% in the long runs. Both builds slowed in
the last long pair, to 25,946 and 25,816 mixed operations/s.
With the extra writers the revised build had higher mixed
throughput and higher extra PUT throughput in three of four
pairs. The slowest previous build in this group ran at
22,595 mixed operations/s. Host load varied during the tests.
We kept the revised version for shutdown correctness and
consistency with the workspace's synchronization rules.
We do not infer a general throughput improvement from this test.

The diagnostic executable's SHA-256 was
`096e16cf83700c616457cb300f72f2cc40ba2fb7ca0b25a94cfa1cb7697ba0c1`.

## Comparing the original defaults, WAL and reusable journals

Use the [same HTTP workload](../../request-performance.md#reproduce-the-journal-comparison)
on the same host for all three profiles. This series changes
the storage used by the journal profile. Each drive can reclaim
pages after 256 KiB of allocation. Each block file has a 2 MiB
limit. The [threshold runs](#choosing-the-page-reuse-interval)
preceded this comparison. The earlier [append-only test](#original-defaults-versus-local-journals)
includes the long pair that fell below 25×.

| macOS executable or runner | SHA-256 |
| --- | --- |
| Original CLI (`d472ed84`) | `340a5745b34d53da6520d0523a2bbc0a94c66c2d83a799e4dca4214320081c48` |
| WAL and journal CLI (`journalreuse`) | `3c6a8aab50a23607cd52882ec3c18f8e7d6daa8c39b624129bd4b9aace5f374d` |
| Load generator (`drive_load`) | `53ed99a202d0823ed2357410f844336ad6d1450a74aaf25ba30ad2e6fe9cb8c6` |
| HTTP runner (`bench-http-drives.py`) | `47ca5529b9569595da946c626e61fcd174c6eefe03baea5fe1eed057ea873441` |
| Writer runner (`serve-http-e2e.py`) | `f49042bd405def997db93aaad8b781bb88fb3d50d675ba6b6931b21ce29c651e` |
| Offline utility (`sqlite_compact_copy`) | `af8e11bb4f4cb977054af383946337b3188c79bb306e2780bcee0fe651fbc0c7` |

[Results in run order](journal-reuse.csv) record each fresh server
and the [client counts](journal-reuse-clients.csv) separate file
sizes. In every trial, `before` uses the original SQLite defaults,
`wal` uses the updated CLI with SQLite WAL and `journal` uses the
same updated CLI with local journals. The updated profiles use
ten runtime workers, a 1 MiB cache with 16 entries per drive and
128 KiB HTTP reads. Both check for distinct tokens and enable file
identity checks for SQLite drives. Neither profile changes the
number of clients, 64 KiB chunks, setup, eight paths per drive,
payloads or mix.

The runner compares **each journal run with its own original**
through the slowest client's last reply. It also checks the first
two or twelve seconds when all 1,000 clients are still active.
`no_reply` counts clients that received no response in that interval.
The ratio of medians compares the three series in aggregate.
Minimum ratios and pass counts use individual pairs. Reported
percentiles are medians of per-run percentiles.

| Measurement | 36 cycles, original | 36 cycles, WAL | 36 cycles, journal | 216 cycles, original | 216 cycles, WAL | 216 cycles, journal |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Mixed operations/s | 1,147 | 20,085 | 38,472 | 1,104 | 17,009 | 29,489 |
| Gain over original defaults | 1.00× | 17.51× | 33.55× | 1.00× | 15.40× | 26.70× |
| Lowest paired gain | – | 17.24× | 32.05× | – | 14.98× | 26.09× |
| Pairs reaching 25× | – | 0/6 | 6/6 | – | 0/3 | 3/3 |
| Operations/s in active interval | 1,177 | 19,863 | 37,908 | 1,129 | 18,541 | 30,609 |
| Gain in that interval | 1.00× | 16.88× | 32.21× | 1.00× | 16.42× | 27.11× |
| Lowest paired gain in interval | – | 15.28× | 28.43× | – | 16.09× | 27.11× |
| Pairs reaching 25× in interval | – | 1/6 | 6/6 | – | 0/3 | 3/3 |
| Clients without a reply in interval | 26–127 | 0 | 0 | 0 | 0 | 0 |
| Time through last response (s) | 94.17 | 5.38 | 2.81 | 586.70 | 38.10 | 21.97 |
| All requests p50 (ms) | 590.17 | 47.83 | 33.58 | 618.86 | 49.96 | 35.34 |
| All requests p95 (ms) | 2,517.83 | 112.29 | 61.42 | 2,608.48 | 133.44 | 81.74 |
| All requests p99 (ms) | 3,738.54 | 127.65 | 79.81 | 3,865.71 | 245.28 | 207.57 |
| PUT p99 (ms) | 4,228.70 | 138.97 | 85.46 | 4,392.99 | 316.75 | 279.61 |
| GET p99 (ms) | 514.87 | 1.13 | 7.46 | 517.39 | 0.64 | 6.76 |
| DELETE p99 (ms) | 3,710.78 | 72.39 | 43.89 | 3,822.19 | 175.57 | 240.76 |
| Startup (s) | 4.18 | 2.76 | 0.56 | 4.25 | 2.90 | 0.77 |
| Client setup (s) | 4.45 | 1.00 | 0.68 | 6.14 | 1.00 | 1.08 |
| Shutdown (s) | 1.24 | 1.75 | 0.88 | 1.92 | 2.15 | 1.17 |
| Restart (s) | 1.10 | 1.34 | 0.28 | 1.60 | 1.72 | 0.31 |
| Server RSS after verification (MiB) | 1,290 | 1,383 | 650 | 2,588 | 1,345 | 689 |
| Server threads | 2,011 | 31 | 36 | 2,011 | 31 | 36 |

**All nine journal pairs passed both checks.** The journal's
median rate was 1.92× WAL over the short runs and 1.73× WAL
over the long runs. The lowest gain over the original server was
26.09× in a full run and 27.11× during a common active interval.
On the longer workload, WAL still had lower GET and DELETE p99.

The six short trials checked all six orders. The three long trials
rotated which build went first. Together the 27 runs verified
**7,776,000 timed replies** plus 27,000 drive reopens and 162,000
expected cross-drive denials. The journal clients completed 67–80
requests each in two seconds and 340–410 each in twelve seconds.
The first finished after 2.695 and 20.296 seconds respectively. The
runner kept the same amount of work per client through the end.

**Space use.** Across 1,000 drives, 216 cycles per drive left 438.54 MB
in block files at the median, down 89.9% from 4,335.62 MB in the
[earlier append-only run](journal-target.csv).
The largest individual file was 1,412 KiB. The active metadata logs
added 782.34 MB. After restart and a second clean shutdown, metadata
totalled 24.58 MB. All 1,000 journals ended at revision 83 in each
short run and 443 in each long run.

**Tail latency.** In order, the long journal runs completed 29,489,
28,870 and 30,960 operations/s. After twelve seconds their remaining
rates were 29,808, 23,692 and 31,432/s. That second late interval
alone ran below the full-run target. The longest single request took
701 ms. WAL served GETs with lower p99 latency in both series.
Use the separate storage diagnostics below when interpreting long runs.

### Client completion times with the first reuse build

The [completion analysis](journal-reuse-completions.csv) pairs
the same drive number, file size and trial with the original
server. Divide that client's time through its last response on
the original by its time for the same number of operations on
the updated server. Each time starts at the common release of
the load generator. A client who finished unusually early on
the original can see a smaller gain than the fleet. These
ratios describe time to finish a fixed amount of work. A single
GET or PUT can still take longer.

| Cycles | Updated profile | KiB | Client pairs | Reached 25× | Min | p1 | Median | p99 | Minimum replies in active window |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 36 | WAL | All | 6,000 | 0 | 13.15× | 14.30× | 17.03× | 17.67× | 37 |
| 36 | Journal | All | 6,000 | 5,998 | 24.14× | 27.07× | 32.40× | 34.27× | 67 |
| 216 | WAL | All | 3,000 | 0 | 11.94× | 13.14× | 15.39× | 17.12× | 218 |
| 216 | Journal | All | 3,000 | 2,390 | 20.83× | 22.59× | 25.91× | 31.65× | 340 |

The first reusable journal passed all nine fleet comparisons.
The per-client gain was below 25× in 2 of 6,000 short comparisons
and 610 of 3,000 long ones. All 900 client pairs using 128 KiB
files reached 25×. Each process serves 1,000 concurrent clients,
so client samples within a trial are correlated. Percentiles
use nearest rank and the median averages the two middle values.

### Long runs, isolation and recovery with page reuse

The [ten checks](journal-reuse-recovery.csv) used the `journalreuse`
CLI. They verified 9,951,456 mixed requests, 8,192 additional PUTs
on busy drives, 9,032 reopens of the original drives and 1,000
reopens of compact copies. The clients checked 6,050,952 expected
denials including the copies. The `jreuseall` run accounted for
5,994,000 of those requests. Before the timed work and after
restart it tried every credential on all 999 other drives using
each method and checked every owner's marker afterward.

The `jreusechurn` test ran **2,160 cycles per drive** in 223.39 s.
Every drive renewed its lease. In the first 120 seconds every
client received 3,408–3,535 replies. The rates were 29,182/s
during that interval, 28,806/s through the remainder and
29,008/s overall. The first client finished at 220.77 s. The
99th percentile was 119 ms and the maximum was 445 ms.
There was no original-server run at this length.

The longer test used the same settings as the 216-cycle comparison.
The block files totalled **439.50 MB**, up from 438.54 MB for
one tenth the work. The largest remained 1,412 KiB. Every journal
ended at revision 4,331. There were up to 4,018 open file
descriptors and 36 threads in the samples. Resident memory
grew over most of this run, peaking at 1,488 MiB before falling
to 1,246 MiB after client checks. The restarted process used
490 MiB after checking the same files.

With 32 extra writers on drive zero (`jreusechurnhot`), 1,000
mixed clients completed 648,000 operations at 30,522/s. The
32 writers completed 6,912 additional 128 KiB PUTs at 326/s
with p99 of 255 ms. The combined rate was 30,847/s including
the last completion across both groups. This test used a 16 MiB
block limit. Drive zero shared its write queue with its mixed
client. In twelve seconds, progress ranged from 182 to 388
mixed requests per client.

The interruption tests used a 30-second lease and a 16 KiB
buffered request limit. Both killed the temporary server after
216 cycles per drive and waited for lease expiry before reopening.
A partially transmitted 128 KiB PUT had already changed the block
file on drive zero. The previous contents were still visible on
restart. In the 1,000-way burst, **486 acknowledged writes**
survived. Of the unconfirmed requests, five were fully present
and 509 absent. No read returned incomplete or mismatched data.
The new servers took 3.53 and 3.68 seconds to start respectively,
excluding the wait for lease expiry.

A separate clean test compacted all 1,000 stopped drives in
12.07 seconds. The 8,800 blocks in the new files held
154,009,600 payload bytes in 158,105,600 bytes of block files.
A third process opened the copies under the new volume IDs and
verified the files and expected denials.

### Credentials and volume IDs during writes

The [rotation checks](journal-tokens.csv) followed the [configuration
and enrolment guide](../../local-journal.md#configure-the-server).
They ran on 32 and 1,000 separate private journals. Each process
kept one open connection per drive. Clients held back the final
byte of 32 PUTs while the test sent SIGHUP to the server. One
reload added an overlapping token on every drive. A second
removed the former token. Times run from the signal to the last
successful per-drive reload log, including stderr delivery.

| Drives | Add (ms) | Revoke (ms) | Checked PUTs | Verified GETs | Expected denials |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | 3.13 | 3.95 | 192 | 192 | 384 |
| 1,000 | 34.82 | 36.66 | 6,000 | 6,000 | 12,000 |

After revocation, requests using the previous or neighbouring
token had to return 401 for each method on the original socket.
After a clean stop the test enrolled the volume IDs, restarted
the server and repeated the checks. All block files retained
their checksums and all leases were released after shutdown.

### Concurrent writers with page reuse

The [96 macOS trials](journal-writers-reuse.csv) used the
[same method](#writers-sharing-a-local-journal) as the
append-only tests, with a scan threshold of 256 KiB. Both
builds completed 1,024 PUTs per trial. The original used
rollback journals. The updated server used `journalreuse`.
For the first seven rows, every writer used its own file.

| Chunk | Writers | Original PUT/s | Journal PUT/s | Original PUT p99 (ms) | Journal PUT p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 16 KiB | 1 | 273 | 1,257 | 5.01 | 0.97 |
| 16 KiB | 8 | 775 | 1,958 | 14.72 | 6.20 |
| 16 KiB | 32 | 1,144 | 1,997 | 48.02 | 26.49 |
| 64 KiB | 1 | 659 | 1,370 | 2.18 | 0.86 |
| 64 KiB | 8 | 1,607 | 2,132 | 6.77 | 6.05 |
| 64 KiB | 32 | 2,310 | 2,170 | 24.02 | 22.75 |
| 16 KiB | 32 + 4 readers | 982 | 1,925 | 55.40 | 26.53 |
| 16 KiB | 32 + 4 readers, one shared file | — | 1,239 | — | 27.21 |

With 32 writers and 64 KiB chunks the updated server lost
6% throughput and won on PUT p99 in four of six pairs. The
four independent readers completed 2,489 and 3,115 GETs/s,
with p99 rising from **5.86 to 14.29 ms**. Reclamation has
to wait for all active requests on this drive to drain.
For the shared file, each of the 24 readers on the original
received an invalid HTTP 200. The runner returned status 1
and discarded rates from the affected trials. The updated
server verified 21,065 timed reads, with a median of 4,256
GETs/s and p99 of 1.33 ms. All restart checks passed.

### Reconnecting to private journals

The [24 reconnect trials](journal-starts.csv) used the release above
with 12 cycles per drive and either 32 or 1,000 concurrent client
setups. Each trial used fresh volumes. Half also ran 32 additional
PUT clients on a shared drive and raised the block file ceiling from
2 to 16 MiB. The runner reversed the order every other round.
[Verified rates](journal-starts-verified.csv) exclude the extra
PUTs, setup and shutdown. Each table entry is a median.

| Simultaneous setups | Extra writers | Passed | Setup (s) | Mixed replies/s | Mixed p99 (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | 0 | 6/6 | 0.760 | 31,645 | 92.90 |
| 1,000 | 0 | 6/6 | 0.862 | 31,922 | 87.68 |
| 32 | 32 | 6/6 | 0.741 | 31,122 | 95.90 |
| 1,000 | 32 | 5/6 | 0.882 | 30,055 | 96.69 |

The 23 successful trials verified 828,000 timed mixed operations,
4,224 additional PUTs, 23,000 drive reopens and 138,000 denials.

In the remaining run, 37 of 1,000 clients failed during the
initial setup. The first reported failure was a reset on the
first marker PUT. No additional writer had connected yet. These
clients start after setup. There was no timed result from that
attempt and no retry. Using 32 concurrent setups succeeded in
all twelve attempts and took less time at the median. Both
setup limits used **all 1,000 clients together** during timing.

### When the journal slowed down

A separate observer polled HTTP success counters and checked the
inode number of `metadata.log` on 100 of the 1,000 drives, sampling
each payload size in proportion. It used a second loopback listener
and aimed for 50 ms intervals. Changing inodes mark replacement
checkpoints. [Full trials](journal-observe.csv) include client work.
The [interval rates](journal-observe-checkpoints.csv) come from
server counters between observations, excluding startup, the edges
and the interval after the first client finished.

| Cycles | Median replies/s with a sampled checkpoint | Without one | Intervals with a checkpoint in the slowest tenth | Peak replacements in one interval |
| ---: | ---: | ---: | ---: | ---: |
| 216 | 19,151 | 33,495 | 17 of 17 | 14 |
| 216 | 19,650 | 33,475 | 20 of 22 | 11 |
| 432 | 20,269 | 32,567 | 34 of 93 | 14 |

The three peaks occurred 10.91–11.08 seconds after setup. The drives
start together and write similar amounts of metadata, so a large
group can reach the checkpoint threshold in a short interval.
Other slow intervals had no observed checkpoint. In the longer run
the success counters did not advance over five successive intervals
around 22.5 seconds. The observer samples only a tenth of the drives
and cannot identify which system call was waiting.

## Evaluating journal changes

These macOS trials compare two journal builds directly. The baseline
column in each CSV identifies the earlier journal in the pair. Neither
side is the original SQLite server used for the 25× comparison.
Every pair used the same pre-generated 128 KiB PUTs, with the two
builds alternating first place across six trials. The runner verified
the visible files and read them again from a new process. Each trial
issued 1,024 timed PUTs. Median rates and percentiles describe the six
runs of each build separately.

### Checking changed references

`journalreuse` checked every extent in the proposed namespace on every
publication. `journaldelta` checks references on all changed inodes
and skips shared subtrees. A successful open still validates the whole
namespace and all block ranges. During publication the journal holds
the metadata lock, checks the expected revision and lease, validates
the namespace and checks the pack. A page scan independently requires
all the durable references in the live set. The test changed references
on either side of node map boundaries in a 130-inode namespace. A
retired ID, an extent outside its block and a missing pack each stopped
publication without advancing the revision.

The `journaldelta` CLI had SHA-256
`cc87158ac3935b741541c12d77f23977b3d9e2dfb934b32a8fe118623f491ac6`.
The [256 KiB reuse trials](journal-changes-delta.csv) used the first
build [above](#comparing-the-original-defaults-wal-and-reusable-journals)
as the reference. At 32 writers on independent files, the change
in throughput was small. PUTs/s with 16 KiB chunks increased from
2,041 to 2,069. With 64 KiB chunks the change was 2,222 to 2,233.
For four additional readers on independent files, GET p99 was
13.54 and 13.88 ms. Both builds passed all shared-file checks.

In the [append-only comparison](journal-changes-deltaappend.csv),
32 writers on independent files saw 2,115 → 2,128 PUTs/s at
16 KiB and 2,312 → 2,331 PUTs/s at 64 KiB. The extra independent
readers here saw 1.80 → 1.79 ms p99.

For [a larger namespace with page reuse](journal-changes-deltabusy.csv),
each trial also created 256 untouched 128 KiB files and checked
them again on cold open. These additional requests stayed outside
timing. At 32 writers and 16 KiB chunks, the median increased from
1,811 to 1,868 PUTs/s and p99 fell from 31.27 to 30.11 ms. With
64 KiB chunks the rates were 2,116 and 2,137/s and p99 fell from
25.54 to 24.90 ms. The two series improved throughput in eleven of
twelve pairs. Two [additional mixed runs](journal-delta-checks.csv)
with 32 extra writers verified all 1,032 reopens. These checks had
no paired original, so neither counts towards the performance goal.

### Letting reads proceed while writers finish

A [scan interval sweep](journal-writer-thresholds.csv) used
`journaldelta`. Six orders rotated the six settings with identical
data per round. All 147,456 PUTs and 234,690 timed GETs passed.
After restart, all 4,608 files matched. In the following rows 32
writers used 16 KiB chunks and the four readers used independent
64 KiB files. Pack sizes are maxima. Longer intervals took more
space but reduced waits for the entire drive to go idle.

| Reuse interval | PUT/s | PUT p99 (ms) | GET/s | GET p99 (ms) | Peak final pack (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 256 KiB | 1,971 | 24.29 | 4,037 | 12.50 | 8.39 |
| 1 MiB | 1,993 | 23.88 | 5,382 | 10.01 | 9.14 |
| 4 MiB | 1,997 | 24.74 | 5,931 | 9.19 | 11.75 |
| 8 MiB | 2,039 | 24.28 | 6,597 | 7.21 | 15.89 |
| 16 MiB | 2,034 | 22.61 | 7,197 | 2.31 | 24.00 |
| Append only | 1,930 | 18.86 | 7,959 | 1.83 | 128.38 |

The [next 96 trials](journal-changes-drain.csv) kept the 256 KiB
interval. `journaldrain` first waits for writers and lets readers
continue using the last published version. It then drains the
remaining operations before checking the roots and lease. It also
combines a second request that arrived during the wait. A test
held a writer inside block I/O, queued two scan requests and
verified that a read could still start. The scan waited until the
old read had finished and kept the new file's blocks.

| With 32 writers | Earlier PUT/s | New PUT/s | Earlier GET/s | New GET/s | Earlier GET p99 (ms) | New GET p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Independent files, 16 KiB chunks | 2,060 | 2,071 | — | — | — | — |
| Independent files, 64 KiB chunks | 2,223 | 2,234 | — | — | — | — |
| Four readers on independent files | 1,949 | 1,884 | 4,592 | 8,027 | 11.27 | 1.92 |
| Four readers on the one file all writers replace | 1,262 | 1,154 | 4,384 | 4,529 | 1.28 | 1.17 |

Both reader tests used 16 KiB chunks. On one shared file the change
cost 8.5% of the write rate, with PUT p99 rising from 27.25 to 30.45 ms.
The [separate-drive checks](journal-drain-checks.csv) verified
1,410,912 mixed replies with 3,032 reopens and 23,952 denials.

### Computing block checksums

A single worker orders a drive's writes to the block file. This
worker also computed a SHA-256 digest for each new block.
`journalhash` computes the digest on the calling tasks for blocks up
to 64 KiB. It still waits for the same writes and fsync before
returning the ID. The [96 alternating trials](journal-changes-hash.csv)
used `journaldrain` as the baseline. All 48 pairs had higher write
throughput with early hashing. When the 32 writers used independent
files, throughput rose from 2,071 to 5,337/s with 16 KiB chunks and
from 2,227 to 7,598/s with 64 KiB chunks. PUT p99 fell from 24.37
to 10.16 ms and from 22.64 to 7.96 ms respectively.

With four readers on independent files, PUTs increased from 1,869 to
4,487/s but GETs fell from 7,956 to 4,318/s. GET p99 rose from
1.85 to 3.33 ms. All readers sharing one file with all the writers
verified every received body. With this contention PUTs increased
from 1,158 to 1,231/s and GETs fell from 4,549 to 4,226/s.
Across [1,000 independent drives](journal-hash-checks.csv) with
32 extra writers, `journalhash` served 35,629 mixed responses/s.

### Using SHA-256 instructions on Apple Silicon

The locked `sha2` 0.10.9 dependency used its software SHA-256
implementation on this arm64 build. Its arm64 implementation needed
an extra feature. The 0.11.0 dependency already in the same lockfile
checks for arm64 SHA-256 support at runtime. The journal builds
below still use SHA-256 for block IDs, headers and complete frames.

* `journaldrain` and `journalhash` use 0.10.9, as described above.
* `journalcpu` uses 0.11.0 with a fixed 64-byte hexadecimal suffix
  buffer. Its block writer still computes the checksums. The
  `cpu` pairs compare it with `journaldrain`.
* `journalboth` uses the same dependency and suffix encoding as
  `journalcpu`. It moves hashing through 64 KiB onto the caller.
  The `both` pairs compare it with `journalcpu`.

| macOS build | CLI SHA-256 |
| --- | --- |
| `journaldrain` | `e14d88bfdce55c297395167e767018dbaa7264fffd70f320ae3d90b9fc597a30` |
| `journalhash` | `4f7d62d18dda0211a23aa130460b63a3fef66032b64267aadaa055d41e249eb9` |
| `journalcpu` | `edc2a7d6a059fc3006a664651d5e5d2c32925d1662d1f95852d73c730d7702c1` |
| `journalboth` | `95b7fa94d7e5a211bf3234cc21e50227386f5c469e3a550a039f7c396f9f81e9` |

Each pair uses six trials with 1,024 PUTs and a 256 KiB reuse
threshold. Reader rows use 16 KiB chunks. All writers use distinct
files except on the shared-file rows. The tests also checked the
known SHA-256 values of an empty input, `abc` and one million
`a` bytes in the actual on-disk block reference format.

| Comparison | Workload | PUT/s before → after | PUT p99 (ms) | GET/s | GET p99 (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| [cpu](journal-changes-cpu.csv) | 1 writer, 16 KiB | 1,304 → 2,367 | 0.90 → 0.53 | — | — |
| [cpu](journal-changes-cpu.csv) | 8 writers, 16 KiB | 2,035 → 5,238 | 6.38 → 2.64 | — | — |
| [cpu](journal-changes-cpu.csv) | 32 writers, 16 KiB | 2,052 → 6,090 | 24.86 → 8.17 | — | — |
| [cpu](journal-changes-cpu.csv) | 1 writer, 64 KiB | 1,382 → 2,619 | 0.86 → 0.48 | — | — |
| [cpu](journal-changes-cpu.csv) | 8 writers, 64 KiB | 2,211 → 6,311 | 5.67 → 2.17 | — | — |
| [cpu](journal-changes-cpu.csv) | 32 writers, 64 KiB | 2,219 → 7,453 | 23.12 → 6.44 | — | — |
| [cpu](journal-changes-cpu.csv) | 32 writers and four readers | 1,877 → 5,168 | 25.94 → 9.73 | 7,997 → 6,138 | 1.91 → 2.29 |
| [cpu](journal-changes-cpu.csv) | Same, one shared file | 1,101 → 2,236 | 31.49 → 15.51 | 4,324 → 4,776 | 1.23 → 1.46 |
| [both](journal-changes-both.csv) | 1 writer, 16 KiB | 2,316 → 2,437 | 0.58 → 0.53 | — | — |
| [both](journal-changes-both.csv) | 8 writers, 16 KiB | 5,189 → 5,713 | 2.67 → 2.44 | — | — |
| [both](journal-changes-both.csv) | 32 writers, 16 KiB | 5,942 → 6,077 | 8.38 → 9.12 | — | — |
| [both](journal-changes-both.csv) | 1 writer, 64 KiB | 2,612 → 2,659 | 0.48 → 0.47 | — | — |
| [both](journal-changes-both.csv) | 8 writers, 64 KiB | 6,422 → 7,272 | 2.10 → 1.92 | — | — |
| [both](journal-changes-both.csv) | 32 writers, 64 KiB | 7,275 → 9,079 | 6.61 → 6.00 | — | — |
| [both](journal-changes-both.csv) | 32 writers and four readers | 5,201 → 5,184 | 9.23 → 10.43 | 5,685 → 5,176 | 2.31 → 2.84 |
| [both](journal-changes-both.csv) | Same, one shared file | 2,319 → 2,388 | 15.11 → 14.59 | 4,858 → 4,666 | 1.45 → 1.54 |

The [eight 1,000-drive runs](journal-checksums.csv) used 216 cycles
and 1,000 independent clients with the same 64 KiB chunks, 256 KiB
reuse threshold and 2 MiB per-drive ceiling. The order was
`journaldrain`, `journalcpu`, `journalboth`, `journalhash`, then
the reverse. Each active interval here was ten seconds. The first
client finished after 15.91 seconds at the earliest. No trial
compared with the original server in this experiment.

| Build | First run (ops/s) | Second run (ops/s) | Mean rate in first ten seconds | First p99 (ms) | Second p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `journaldrain` | 30,540 | 30,698 | 36,847 | 136.49 | 151.26 |
| `journalcpu` | 34,297 | 35,837 | 38,157 | 143.00 | 112.01 |
| `journalboth` | 39,870 | 33,921 | 38,801 | 68.54 | 143.72 |
| `journalhash` | 28,167 | 31,019 | 34,324 | 189.95 | 129.83 |

The accelerated implementations outperformed both software builds
on the full mixed workload in both rounds. The write-heavy results
were sensitive to chunk size. Early hashing helped at 64 KiB per
chunk but took time away from independent reads with 16 KiB chunks.
All 5,184,000 mixed operations, 8,000 reopens and 48,000 denial
checks passed.

### Where early checksums help

The [240 size trials](journal-checksum-sizes.csv) compared
`journalcpu` and `journalboth`. A single drive served 32 writers.
They used 1,024 PUTs per trial through 128 KiB and 512 PUTs per
trial at 512 KiB. The table shows the half with four additional
readers on independent paths, reading the smaller of 64 KiB or the
PUT size. The CSV also covers the control with no readers. The
runner verified all 233,472 PUTs, 113,336 timed GETs and 7,680
files after restart.

| PUT size (KiB) | Chunk (KiB) | Readers | PUTs/s | PUT p99 (ms) | GETs/s | GET p99 (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 64 | 4 | 8,806 → 8,470 | 7.98 → 8.03 | 2,119 → 2,056 | 5.75 → 6.09 |
| 16 | 64 | 4 | 8,731 → 8,831 | 7.87 → 8.06 | 2,162 → 2,058 | 5.48 → 6.11 |
| 32 | 64 | 4 | 8,056 → 8,262 | 8.43 → 8.11 | 2,053 → 2,079 | 6.16 → 5.46 |
| 64 | 64 | 4 | 7,948 → 8,075 | 8.26 → 8.28 | 2,232 → 2,009 | 5.21 → 5.63 |
| 128 | 64 | 4 | 6,221 → 7,100 | 8.46 → 8.73 | 4,609 → 2,413 | 2.79 → 4.96 |
| 512 | 64 | 4 | 1,789 → 3,101 | 24.66 → 19.29 | 10,672 → 6,693 | 1.25 → 1.79 |
| 128 | 4 | 4 | 2,477 → 2,368 | 22.16 → 23.39 | 5,210 → 5,060 | 2.77 → 2.91 |
| 128 | 8 | 4 | 3,624 → 3,499 | 13.64 → 15.22 | 6,583 → 6,318 | 2.29 → 2.81 |
| 128 | 16 | 4 | 4,989 → 5,215 | 9.84 → 10.61 | 6,199 → 5,134 | 2.25 → 2.88 |
| 128 | 32 | 4 | 5,897 → 6,780 | 8.38 → 8.12 | 4,990 → 3,236 | 2.63 → 3.67 |

With 128 KiB PUTs and 64 KiB chunks, early hashing improved the
write-only rate from 7,041 to 8,961/s. With readers it raised PUT
throughput by 14% but cost 48% of the GET rate. At 512 KiB
per PUT it raised the rate by 73% with or without readers.
At a single 4 KiB or 16 KiB block per request the write-only
difference was less than 1%.

### Validating content changes on a larger drive

The [content validation trials](journal-changes-metaval.csv)
compared `journalboth` with `journalmeta` (CLI SHA-256
`79dc079a56d44febae38ecb10ce321a738f35d438934de15b970a1d71aa46c7a`).
For the locked revision, the latter checks the volume header and
uses the filesystem's existing inode publication validator on
every change. Only an update confined to existing regular files
with unchanged structural attributes can avoid rechecking every
directory and link. A structural change, new file or missing base
requires the full namespace checks. Both paths still check block
references. The tests rejected ten invalid proposals at the same
revision and accepted a subsequent content and permission change.

With 32 writers on different files the 16 KiB chunk rate changed
from 6,247 to 6,238/s and the 64 KiB rate from 9,116 to 9,235/s.
On one shared path and four readers, PUTs fell from 2,405 to
2,371/s. [Adding 256 untouched 128 KiB files](journal-changes-metabusy.csv)
increased the cost of checking the full namespace. On that drive
the new validator improved write throughput in ten of twelve pairs.

| Chunk | Earlier PUT/s | New PUT/s | Earlier p99 (ms) | New p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| 16 KiB | 5,219 | 5,436 | 10.95 | 10.50 |
| 64 KiB | 8,457 | 8,846 | 6.82 | 6.33 |

### Scan intervals with faster hashing

The [repeat on `journalboth`](journal-fast-thresholds.csv) used the
same six orders as the [first interval sweep](#letting-reads-proceed-while-writers-finish).
It verified 147,456 PUTs, 29,074 timed GETs and 4,608 files
after restart. With 16 KiB chunks and 32 writers, changing the
interval from 256 KiB to 4 MiB increased the write-only rate
from 6,319 to 8,972/s. The largest final pack increased from
8.04 to 10.88 MiB. With four additional readers, the longer
interval raised writes from 5,471 to 7,442/s but lowered GETs
from 4,944 to 2,476/s. With 64 KiB chunks the corresponding
write-only rates were 9,284 and 9,435/s. The 4 MiB interval
would exceed the file budget of the independent-drive experiment.

### Checksum scheduling with 32 writers

Two more comparisons used 96 trials each with 1,024 PUTs per
trial and the same six orders as the writer tests above.
In the [first](journal-changes-leangate.csv), `journallean` used
accelerated hashing before the queue for blocks through 64 KiB.
`journalboth` also let readers proceed until in-flight writers drained
before reclaiming pages and skipped redundant scans.
In the [second](journal-changes-bounded.csv), `journalclip` kept that scheduling and limited early
checksums to blocks of 32–64 KiB inclusive. It left smaller and
larger blocks on the existing block writer.

The separate `journalqueue` experiment used the same small-block path
as `journalclip` but sent blocks of 32 KiB or larger through three
additional hashing threads. The block and volume permits covered
both the hash queue and the existing write queue.

| macOS build | CLI SHA-256 |
| --- | --- |
| `journallean` | `902ed77b29b58688cdbe564b7e3306ba57147226f8dffa50dbdafa1578b0fe39` |
| `journalclip` | `a0d780abcd9d1ef4d1ad33aa7a907c5bbecd1b6dc59d9d09576177b74c1bfc90` |
| `journalqueue` | `e34410295fac1e9b378cd9508dc861c824c85ddfbcd4c37d0e11121c952b524c` |

| Comparison | Workload | PUT/s before → after | PUT p99 (ms) | GET/s | GET p99 (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| [leangate](journal-changes-leangate.csv) | 1 writer, 16 KiB | 2,498 → 2,497 | 0.52 → 0.52 | — | — |
| [leangate](journal-changes-leangate.csv) | 8 writers, 16 KiB | 5,607 → 5,732 | 2.59 → 2.38 | — | — |
| [leangate](journal-changes-leangate.csv) | 32 writers, 16 KiB | 6,037 → 6,242 | 8.88 → 8.74 | — | — |
| [leangate](journal-changes-leangate.csv) | 1 writer, 64 KiB | 2,709 → 2,681 | 0.46 → 0.48 | — | — |
| [leangate](journal-changes-leangate.csv) | 8 writers, 64 KiB | 7,331 → 7,439 | 1.91 → 1.90 | — | — |
| [leangate](journal-changes-leangate.csv) | 32 writers, 64 KiB | 9,099 → 9,073 | 6.08 → 6.07 | — | — |
| [leangate](journal-changes-leangate.csv) | 32 writers and four readers | 5,610 → 5,257 | 9.36 → 10.00 | 2,364 → 5,300 | 5.30 → 2.74 |
| [leangate](journal-changes-leangate.csv) | Same, one shared file | 2,677 → 2,386 | 13.16 → 14.41 | 4,535 → 4,767 | 1.54 → 1.50 |
| [bounded](journal-changes-bounded.csv) | 1 writer, 16 KiB | 2,514 → 2,359 | 0.52 → 0.55 | — | — |
| [bounded](journal-changes-bounded.csv) | 8 writers, 16 KiB | 5,783 → 5,241 | 2.47 → 2.67 | — | — |
| [bounded](journal-changes-bounded.csv) | 32 writers, 16 KiB | 6,280 → 5,813 | 8.53 → 8.31 | — | — |
| [bounded](journal-changes-bounded.csv) | 1 writer, 64 KiB | 2,696 → 2,684 | 0.46 → 0.48 | — | — |
| [bounded](journal-changes-bounded.csv) | 8 writers, 64 KiB | 7,480 → 7,261 | 1.90 → 1.99 | — | — |
| [bounded](journal-changes-bounded.csv) | 32 writers, 64 KiB | 9,104 → 9,222 | 6.01 → 5.91 | — | — |
| [bounded](journal-changes-bounded.csv) | 32 writers and four readers | 5,279 → 5,073 | 10.19 → 9.96 | 5,191 → 5,914 | 2.82 → 2.27 |
| [bounded](journal-changes-bounded.csv) | Same, one shared file | 2,362 → 2,299 | 15.29 → 15.04 | 4,725 → 4,876 | 1.50 → 1.44 |

Waiting for the writers before pausing the readers helped GETs on
independent files. Limiting early checksums to 32–64 KiB raised
throughput for these GETs by another 14% and reduced their p99
from 2.82 to 2.27 ms. Write-only throughput with 16 KiB chunks
fell by 7.4% at 32 writers.

A [second size sweep](journal-queue-sizes.csv) compared
`journalclip` with `journalqueue`. It verified 233,472 PUTs, 99,122
concurrent GETs and 7,680 files after restart. For 128 KiB PUTs
split at 32 KiB, the extra workers raised write-only throughput
from 7,716 to 8,231/s. Their advantage shrank to 3.8% with four
readers while GET throughput fell by 8.4%. With 64 KiB chunks
all write-only medians changed by less than 2%.

| PUT size (KiB) | Chunk (KiB) | Readers | PUTs/s | PUT p99 (ms) | GETs/s | GET p99 (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 64 | 4 | 9,043 → 8,921 | 7.67 → 7.75 | 2,248 → 2,246 | 5.85 → 5.24 |
| 16 | 64 | 4 | 8,694 → 8,732 | 8.02 → 7.91 | 2,131 → 2,211 | 5.31 → 5.12 |
| 32 | 64 | 4 | 8,530 → 8,446 | 7.81 → 7.91 | 2,162 → 2,169 | 4.99 → 5.19 |
| 64 | 64 | 4 | 8,304 → 8,281 | 8.03 → 7.91 | 2,124 → 2,157 | 5.20 → 5.32 |
| 128 | 64 | 4 | 7,678 → 7,711 | 7.98 → 7.89 | 2,411 → 2,253 | 4.83 → 4.83 |
| 512 | 64 | 4 | 3,086 → 3,172 | 17.29 → 17.31 | 6,978 → 7,013 | 1.69 → 1.64 |
| 128 | 4 | 4 | 2,406 → 2,328 | 23.07 → 24.59 | 5,264 → 5,274 | 2.69 → 2.71 |
| 128 | 8 | 4 | 3,663 → 3,622 | 14.05 → 14.66 | 6,534 → 6,599 | 2.38 → 2.38 |
| 128 | 16 | 4 | 5,134 → 5,060 | 9.54 → 9.81 | 5,996 → 6,114 | 2.24 → 2.30 |
| 128 | 32 | 4 | 6,860 → 7,119 | 7.91 → 7.58 | 3,280 → 3,006 | 3.60 → 3.78 |

The [mixed-load comparison](journal-checksum-mix.csv) rotated
four builds three times on 1,000 private drives. Each served
216 cycles per drive. The rates in order include the last reply.
The other columns are medians, with a separate rate for the first
twelve seconds when all clients were active. All 7,776,000
timed operations, 12,000 reopens and 72,000 denials passed.

| Build | Mixed rates in order (ops/s) | Median ops/s | First 12 s | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) | Overall p99 (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `journalclip` | 35,655, 29,557, 33,608 | 33,608 | 35,638 | 258.39 | 9.88 | 217.01 | 192.68 |
| `journalqueue` | 34,991, 35,739, 38,322 | 35,739 | 36,495 | 158.99 | 8.38 | 138.77 | 128.97 |
| `journalboth` | 33,541, 35,940, 33,162 | 33,541 | 35,851 | 175.12 | 8.41 | 171.32 | 149.62 |
| `journalcpu` | 40,147, 34,068, 36,588 | 36,588 | 37,546 | 119.61 | 8.15 | 107.39 | 91.15 |

The simple accelerated writer (`journalcpu`) recorded the fastest
median and the lowest median p99. The three additional threads did
not beat it here. With three runs per build the range within a
single build was often larger than the difference between medians.
For a busy shared volume the [earlier tests](#using-sha-256-instructions-on-apple-silicon)
showed the value of spreading the hash work across threads.

### Moving checksums only when a drive is busy

The [next trial](journal-changes-adaptive.csv) compared the
`journalcpu` writer with `journaladaptive`. The latter looks at the
number of 4 KiB pages already admitted for other writes on the
**same drive**. If more than 64 KiB is in flight, the caller hashes
its block before queueing, up to 64 KiB. The hint changes who
computes the checksum. The writer still controls offsets, checks
the file, syncs each batch and releases completed requests.
A unit test paused that writer and cancelled one of 32 mixed-size
PUTs. It checked the early digests, remaining replies, bytes,
permits and number of syncs.

| macOS build | CLI SHA-256 |
| --- | --- |
| `journaladaptive` | `bb420283df5da96c855e00b1ef993a5f9580fa2ae1d5e2c3139c39e5612a1141` |

| Comparison | Workload | PUT/s before → after | PUT p99 (ms) | GET/s | GET p99 (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| [adaptive](journal-changes-adaptive.csv) | 1 writer, 16 KiB | 2,348 → 2,492 | 0.55 → 0.52 | — | — |
| [adaptive](journal-changes-adaptive.csv) | 8 writers, 16 KiB | 5,241 → 5,859 | 2.60 → 2.29 | — | — |
| [adaptive](journal-changes-adaptive.csv) | 32 writers, 16 KiB | 5,713 → 6,426 | 8.93 → 8.18 | — | — |
| [adaptive](journal-changes-adaptive.csv) | 1 writer, 64 KiB | 2,604 → 2,649 | 0.51 → 0.48 | — | — |
| [adaptive](journal-changes-adaptive.csv) | 8 writers, 64 KiB | 6,391 → 7,172 | 2.17 → 1.99 | — | — |
| [adaptive](journal-changes-adaptive.csv) | 32 writers, 64 KiB | 7,275 → 9,260 | 6.72 → 6.01 | — | — |
| [adaptive](journal-changes-adaptive.csv) | 32 writers and four readers | 4,940 → 5,545 | 10.70 → 9.87 | 6,331 → 4,930 | 2.29 → 2.94 |
| [adaptive](journal-changes-adaptive.csv) | Same, one shared file | 2,312 → 2,307 | 15.07 → 15.61 | 4,940 → 4,858 | 1.45 → 1.44 |

With 32 writers and 64 KiB chunks the busy-drive change raised
the median write rate by 27% and reduced PUT p99 from 6.72 to
6.01 ms. With 16 KiB chunks it gained 12%. At that chunk size,
when four clients read other files, PUT throughput gained 12%
but the GET rate fell 22%. Each row uses six runs per build.

The [nine runs with 1,000 clients](journal-adaptive.csv) rotated
the order of three builds. The `journalclip` build based its choice
solely on block size. These runs checked 5,832,000 timed replies,
9,000 reopens and 54,000 denials. Each used the same 216 cycles and
twelve-second active interval as the preceding comparison.

| Build | Mixed rates in order (ops/s) | Median ops/s | First 12 s | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) | Overall p99 (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `journalcpu` | 37,011, 37,075, 35,545 | 37,011 | 34,927 | 163.26 | 8.13 | 162.22 | 142.04 |
| `journaladaptive` | 39,200, 40,958, 39,673 | 39,673 | 38,592 | 79.14 | 8.14 | 76.70 | 74.11 |
| `journalclip` | 39,431, 34,770, 37,611 | 37,611 | 35,929 | 135.73 | 8.26 | 126.83 | 112.24 |

The 1,000-drive client keeps only one request outstanding per
drive. A normal 128 KiB PUT split into two 64 KiB chunks cannot
by itself trigger the early hash above. The single-client results
therefore help check for regressions under that load. The measured
difference between builds cannot be attributed to parallel hashing
on idle drives. The 32-writer results support keeping the busy-drive
policy without a new thread pool.

### When all storage workers wait for sync

The next build (`journalfast`) combines the changed-reference
checks, read scheduling during page reuse, accelerated SHA-256,
busy-drive checksum policy and content-only validation above.
The [five instrumented trials](journal-io.csv) used this version
with timings around local storage calls. The build (`journalioprobe`)
recorded calls lasting at least one millisecond. Each retained
the normal sync policy. The runs checked 4,536,000 timed operations,
5,000 reopens and 30,000 expected cross-drive denials.

The [timings](journal-calls.csv) cover approximately 50 ms intervals
between server counter samples, after setup and before the first
client finished. We ranked complete intervals by successful responses
per second in each run and took the lowest tenth rounded down.
Each percentage pair compares **the slowest tenth / remaining intervals**.
It gives the fraction of elapsed time when every worker in the named
pool was inside an observed fsync. The pools have five metadata
and four block writers. A separate pool handles reads.

| Cycles | Ops/s | Overall p99 (ms) | All metadata workers | All block workers | All nine workers | Slow intervals with a sampled checkpoint |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 216 | 36,212 | 95.82 | 54.1% / 2.5% | 47.3% / 6.1% | 38.6% / 1.8% | 2 of 31 |
| 216 | 31,126 | 227.29 | 69.6% / 10.8% | 59.2% / 12.4% | 53.9% / 7.6% | 0 of 36 |
| 216 | 37,234 | 124.76 | 53.6% / 1.5% | 52.4% / 4.5% | 41.9% / 1.1% | 2 of 31 |
| 432 | 32,194 | 188.41 | 76.1% / 7.4% | 70.7% / 13.2% | 65.1% / 6.0% | 10 of 71 |
| 432 | 32,555 | 170.24 | 84.9% / 6.5% | 81.2% / 11.2% | 76.6% / 4.8% | 4 of 71 |

Across the five runs, all nine workers were simultaneously inside
slow fsync calls for **60.7%** of the slowest intervals by time and
4.7% of the rest. Sampled replacements appeared in 18 of
240 slow intervals. The longest observed fsync took 768.0 ms.
These observations include time when a worker may have been descheduled.

The [checkpoint observations](journal-io-checkpoints.csv) use
the same 100-drive sample as the [earlier run](#when-the-journal-slowed-down).
That file counts the bottom tenth through the tenth percentile,
including ties. The table here uses complete intervals and the fixed
count above. Several of the worst intervals had no new replies
at all. Checkpoints coincided with slower periods, but other long
waits affected both pools without a sampled log replacement.
Timing a call cannot distinguish filesystem stalls, device delays
and scheduling on this host.

### Storage worker counts under load

In [fourteen runs](journal-workers.csv), each of 1,000 drives
served 216 cycles. Each client used its own connection, 64 KiB
chunks and the usual mix of 4, 16 and 128 KiB files. The server
kept four read workers, ten runtime workers, the per-drive
cache and the 1 MiB checkpoint threshold. Only the numbers of
workers writing blocks and metadata changed. The second round
reversed the first. Rates are individual observations. Latencies
are medians of the two per-run percentiles. Thread counts
include the other server threads.

| Block workers | Metadata workers | Ops/s in order | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) | Overall p99 (ms) | Threads |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 3 | 4 | 33,793, 37,800 | 201.24 | 3.89 | 167.86 | 126.95 | 34 |
| 4 | 4 | 39,527, 32,006 | 180.21 | 5.12 | 182.64 | 145.50 | 35 |
| 4 | 5 | 37,584, 36,157 | 110.17 | 8.01 | 100.37 | 90.18 | 36 |
| 4 | 8 | 38,991, 34,297 | 155.06 | 26.03 | 99.87 | 105.74 | 39 |
| 6 | 6 | 34,957, 35,141 | 168.54 | 12.28 | 157.46 | 133.45 | 39 |
| 8 | 8 | 38,140, 37,465 | 107.21 | 29.50 | 99.54 | 96.83 | 43 |
| 8 | 12 | 36,395, 31,329 | 157.88 | 31.82 | 144.89 | 129.02 | 47 |


With eight workers in each write pool the median rate rose
from 36,870 to 37,802/s compared with four block writers and
five metadata workers. GET p99 rose from 8.01 to 29.50 ms.
Three block writers and four metadata workers achieved a
3.89 ms GET p99, but PUT p99 went from 110 to 201 ms.
The ranges overlap. Two rounds alone cannot establish a
throughput advantage for the larger pools.

### Spreading checkpoint writes

These runs pair `journalfast` with `journalspread` on fresh drives.
Each pair starts in the opposite order from the previous pair.
The first build starts a small-drive checkpoint at a 1 MiB log.
The second uses the first two bytes of each random volume ID to
choose a threshold between 768 and 1,280 KiB in 4 KiB steps.
The average threshold is about the same. Both can wait longer
for a large namespace. The hard limit remains 128 MiB and both
sync the replacement file and its directory. The active intervals
at 216, 432 and 864 cycles were 12, 24 and 50 seconds.

With the [100-drive observer](journal-staggered-observed-checkpoints.csv),
peak replacements in a single interval fell from 14–18 to 3–5.
The fixed threshold caused 100 sampled replacements in 12–19
intervals per run. The distributed thresholds caused 121–132
in 70–80 intervals. Some volumes now checkpointed twice. The
totals count sampled volumes only. The remaining series used the
ordinary client without this observer. The 864-cycle runs
also sampled process resources. Values show the medians for
the fixed threshold followed by the medians with a spread.

| Series | Pairs | Ops/s | Active interval (ops/s) | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) | Overall p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| [216 cycles with observer](journal-staggered-observed.csv) | 4 | 35,788 → 38,822 | 36,046 → 39,010 | 178.59 → 55.16 | 8.12 → 8.43 | 139.59 → 51.55 | 120.05 → 51.02 |
| [216 cycles](journal-staggered.csv) | 6 | 37,760 → 38,629 | 36,060 → 38,704 | 153.09 → 56.63 | 8.33 → 7.59 | 147.19 → 52.60 | 115.03 → 52.32 |
| [432 cycles](journal-staggered-long.csv) | 4 | 36,451 → 33,545 | 36,106 → 37,053 | 117.22 → 121.53 | 7.17 → 6.69 | 111.36 → 118.01 | 94.19 → 107.62 |
| [864 cycles](journal-staggered-extended.csv) | 2 | 33,519 → 30,574 | 33,104 → 31,723 | 177.96 → 126.13 | 6.82 → 5.65 | 167.13 → 119.14 | 147.46 → 110.30 |

Each cell below gives the number of pairs favouring the spread
threshold and the median change within pairs. For storage, the size
is the total length of all metadata logs before shutdown.

| Series | Ops/s | Active rate | Overall p99 | Longest request | Metadata log size |
| --- | ---: | ---: | ---: | ---: | ---: |
| 216 cycles with observer | 3/4 (+8.5%) | 4/4 (+8.2%) | 3/4 (-57.5%) | 4/4 (-82.3%) | 4/4 (-27.0%) |
| 216 cycles | 4/6 (+2.6%) | 5/6 (+4.8%) | 6/6 (-27.8%) | 4/6 (-15.1%) | 6/6 (-27.6%) |
| 432 cycles | 0/4 (-6.8%) | 4/4 (+1.8%) | 2/4 (+7.8%) | 4/4 (-48.3%) | 0/4 (+14.9%) |
| 864 cycles | 0/2 (-8.8%) | 0/2 (-4.2%) | 2/2 (-25.2%) | 1/2 (+3.6%) | 2/2 (-35.6%) |

Across all four series, 33,696,000 operations, 32,000 reopens
and 192,000 expected denials passed. Checkpoint periods in the
observed runs improved from a median 22,432 to 35,112 replies/s.
The unobserved 216-cycle runs all had better overall p99 with the
spread, but **all six longer pairs lost throughput**. At 432
cycles the first 24 seconds favoured the spread in all four pairs.
Extending the comparison through the last reply reversed each of
those wins. At 864 cycles the spread improved overall p99 in both
pairs, but one request still took 966 ms.

### Live allocations and resident memory

The [earlier long run](#long-runs-isolation-and-recovery-with-page-reuse)
showed substantial growth in server RSS. An instrumented macOS
build (`journalheap`) sampled the number of live allocations,
bytes in use and total space reported by the system allocator
once per second. The observer adds one thread. The external
[process samples](journal-heap-samples.csv) include resident
memory, open descriptors and threads. Each row pairs a process
sample with the nearest allocator reading. Time starts at server
startup. The early rows use medians within 2.5 seconds of the
specified time. Peaks are independent sample maxima.

These [runs](journal-heap.csv) include a 32-drive check, then
1,080 cycles on each of 1,000 drives with and without the block
cache. They used page reuse after 256 KiB and a 2 MiB block limit
per drive. The two large tests each checked 3,240,000 operations,
1,000 reopens and 6,000 cross-drive denials. Both ended with
439.50 MB of block data on disk across the 1,000 drives.

| RAM cache | Sample | Observed allocation count | Live (MiB) | Allocator total (MiB) | RSS (MiB) | Descriptors | Threads |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| On | At 10 s | 357,304 | 572 | 656 | 644 | 4,010 | 37 |
| On | At 30 s | 364,746 | 571 | 668 | 657 | 4,010 | 37 |
| On | At 60 s | 361,329 | 569 | 684 | 673 | 4,010 | 37 |
| On | Last ten samples | 368,399 | 572 | 684 | 674 | 4,010 | 37 |
| On | Peak | 392,561 | 595 | 692 | 680 | 4,012 | 37 |
| Off | At 10 s | 252,636 | 239 | 312 | 303 | 4,010 | 37 |
| Off | At 30 s | 257,759 | 241 | 440 | 427 | 4,010 | 37 |
| Off | At 60 s | 263,684 | 242 | 612 | 606 | 4,010 | 37 |
| Off | Last ten samples | 272,590 | 241 | 806 | 803 | 4,010 | 37 |
| Off | Peak | 290,259 | 268 | 836 | 835 | 4,012 | 37 |

Disabling the cache reduced live allocations by about 330 MiB,
but the process used more resident memory toward the end of
the test. Live bytes at ten seconds and over the last ten samples
were close in both configurations. The allocator's total grew
by 494 MiB without the cache, compared with 28 MiB with it.
The samples do not establish how long that space would be retained
or rule out a leak in a different workload.

With the same cache [over 2,160 cycles](journal-heap-long.csv)
the server completed 6,480,000 verified replies in 197.79 s.
The first client finished after 196.41 s. The [189 paired
samples](journal-heap-long-samples.csv) show why a short
test can miss the memory cost. Each allocation counter reading
was within 502 ms of its process sample.

| RAM cache | Sample | Observed allocation count | Live (MiB) | Allocator total (MiB) | RSS (MiB) | Descriptors | Threads |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| On | At 10 s | 352,615 | 571 | 672 | 658 | 4,010 | 37 |
| On | At 30 s | 362,553 | 572 | 692 | 687 | 4,010 | 37 |
| On | At 60 s | 360,009 | 573 | 692 | 689 | 4,010 | 37 |
| On | At 90 s | 371,163 | 571 | 776 | 769 | 4,010 | 37 |
| On | At 120 s | 360,497 | 573 | 936 | 928 | 4,010 | 37 |
| On | At 150 s | 382,231 | 575 | 1,114 | 1,106 | 4,010 | 37 |
| On | At 180 s | 362,281 | 573 | 1,284 | 1,282 | 4,010 | 37 |
| On | Last ten samples | 365,088 | 572 | 1,344 | 1,344 | 4,010 | 37 |
| On | Peak | 392,209 | 607 | 1,376 | 1,375 | 4,013 | 37 |

Live bytes stayed near 572 MiB even after the rise in allocator
space and RSS began. The macOS high-water field returned zero.
For this reason the tables use sample maxima. No recorded maximum
bounds the space needed between samples or under another load.

### Measuring GET latency at both ends

The [client runs](journal-read.csv) and [server histograms](journal-read-server.csv)
cover the same 2,592,000 timed GETs in 7,776,000 requests. The
temporary `journalread` build recorded successful requests from
the start of HTTP dispatch through returning the headers and
through consumption of the response body by the HTTP transport.
It counted each drive's first nine successful file GETs and
the seven after the load separately from the 216 timed GETs.
This excludes errors, denied requests and the restarted server.
We verified the per-drive counts and that the three sizes sum
to each aggregate histogram. The two rounds reversed the order.
These diagnostic runs enabled metrics.

The table gives medians across two runs. Server durations use
integer microseconds through 1,023 and the upper end of each
64 µs bucket above that. No observation reached the last bucket.
The size column lists 4 / 16 / 128 KiB. The slow count sums the
two runs, out of 432,000 timed GETs. The one-frame column counts
successful file snapshots on the first server, including setup
and final checks, out of 464,000 successful file GETs.

| Storage | Runtime workers | Ops/s | Client GET p99 (ms) | Headers p99 (ms) | Body p99 (ms) | Body p99 by size (ms) | Body over 5.119 ms | One frame |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Journal | 10 | 34,508 | 6.893 | 0.589 | 0.596 | 0.190 / 0.219 / 1.855 | 62 | 99.976% |
| SQLite WAL | 10 | 19,847 | 0.648 | 0.325 | 0.326 | 0.061 / 0.064 / 0.516 | 0 | 100.000% |
| Journal | 20 | 37,549 | 5.378 | 0.497 | 0.502 | 0.149 / 0.156 / 1.439 | 58 | 99.975% |
| Journal, no cache | 10 | 38,425 | 11.703 | 3.423 | 3.423 | 3.103 / 3.135 / 5.119 | 1,502 | 99.976% |
| Journal | 14 | 36,077 | 5.758 | 0.529 | 0.535 | 0.174 / 0.183 / 1.471 | 43 | 99.976% |
| Journal | 6 | 36,048 | 15.906 | 8.351 | 8.351 | 0.194 / 0.204 / 17.471 | 6,252 | 99.992% |

With the cache on and ten runtime workers, only 62 timed
journal GETs took at least 5.12 ms inside the handler, but
client p99 exceeded 6 ms in both runs. The difference includes
dispatch delays before the first measurement, delivery over
loopback, client scheduling and verification. The percentiles
come from separate distributions, so subtracting them does
not give a percentile of network latency.

Six runtime workers particularly hurt the largest files.
Without the cache the increase was visible for all sizes.
Fourteen and twenty workers reduced client GET p99 in these
two rounds. WAL had lower read latency while serving fewer
mixed operations per second. The tests kept 1,000 outstanding
clients and let the rate vary with the backend.

### Fewer workers and read latency

A [second worker sweep](journal-narrow.csv) used the spread from
768 to 1,280 KiB and kept the four read workers and ten runtime
workers. Each order ran once forward and once in reverse.
The 16 runs covered 10,368,000 requests over 216 cycles per client,
16,000 reopens and 96,000 expected denials.

| Block workers | Metadata workers | Ops/s in order | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) | Overall p99 (ms) | Threads |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 2 | 3 | 34,539, 32,792 | 86.52 | 0.75 | 84.56 | 79.79 | 32 |
| 2 | 4 | 37,907, 36,709 | 86.69 | 3.57 | 66.25 | 76.66 | 33 |
| 2 | 5 | 37,558, 31,363 | 230.37 | 3.71 | 28.85 | 169.09 | 34 |
| 3 | 3 | 34,803, 31,658 | 78.16 | 0.77 | 78.10 | 72.69 | 33 |
| 3 | 4 | 38,187, 37,056 | 92.49 | 3.58 | 64.65 | 69.18 | 34 |
| 3 | 5 | 39,163, 39,096 | 77.98 | 6.58 | 47.78 | 59.43 | 35 |
| 4 | 4 | 38,146, 38,009 | 54.13 | 3.60 | 51.29 | 50.44 | 35 |
| 4 | 5 | 39,119, 39,089 | 52.21 | 6.81 | 48.04 | 48.24 | 36 |


Keeping four block workers and reducing metadata workers from
five to four brought GET p99 from 6.81 to 3.60 ms. Median
throughput fell 2.6% and overall p99 rose from 48 to 50 ms.
Three metadata workers brought GET p99 below 1 ms at a larger
cost to throughput. Limiting block writers to two while leaving
five metadata workers gave the highest PUT p99. The two pools
serve different parts of a write.

### Narrower and later checkpoints

The [next series](journal-phase.csv) kept the same four block
and five metadata writers across four builds. The regular
threshold for small drives was fixed at 1 MiB (`journalfast`),
spread over 768–1,280 KiB (`journalspread`), narrowed to
896–1,152 KiB (`journalphase`) or delayed to 1,024–1,536 KiB
(`journaldelay`). All intervals use the drive's own volume ID
and leave the format unchanged. No run delayed sync until
checkpoint time. The four orders put each build in each position
once at each length. Each cell gives a median across four runs.
The active interval covered 12 seconds at 216 cycles and 24
at 432. Log size is the sum of metadata file lengths before
shutdown. Restart follows a clean shutdown.

| Cycles | Build | Mixed ops/s | Active ops/s | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) | Overall p99 (ms) | Max (ms) | Log (MB) | Restart (s) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 216 | `journalfast` | 36,724 | 37,015 | 150.72 | 8.29 | 111.77 | 102.35 | 537.8 | 782 | 0.267 |
| 216 | `journalspread` | 39,054 | 39,319 | 54.01 | 7.58 | 50.73 | 49.94 | 93.0 | 569 | 0.268 |
| 216 | `journalphase` | 39,609 | 39,586 | 55.46 | 7.27 | 52.23 | 52.36 | 88.8 | 782 | 0.273 |
| 216 | `journaldelay` | 39,693 | 40,505 | 51.31 | 6.88 | 49.17 | 48.56 | 92.5 | 520 | 0.270 |
| 432 | `journalfast` | 36,146 | 36,917 | 131.39 | 6.88 | 112.27 | 94.30 | 437.2 | 467 | 0.263 |
| 432 | `journalspread` | 34,751 | 36,531 | 85.44 | 6.11 | 83.06 | 77.96 | 232.0 | 537 | 0.273 |
| 432 | `journalphase` | 35,138 | 36,932 | 98.26 | 6.75 | 97.55 | 90.02 | 315.4 | 467 | 0.277 |
| 432 | `journaldelay` | 32,602 | 35,904 | 135.42 | 6.27 | 130.31 | 114.97 | 333.2 | 656 | 0.277 |

The 32 runs verified 31,104,000 timed replies, 32,000 reopens
and 192,000 expected denials. At 216 cycles, all three spreads
improved median throughput and overall p99. At 432 cycles all
three lost throughput. The delayed threshold lost 9.8% comparing
medians, and two of its runs were 17–21% slower than their
fixed-threshold counterparts. The earlier, wider spread did better
here than in the [longer tests above](#spreading-checkpoint-writes).

The narrower range kept the same approximate log sizes and
reduced the longest request in each of its eight pairs. At 216
cycles overall p99 fell in all four pairs. At 432 cycles that
held for only two of four. Its median throughput was 7.9% above
the fixed threshold over 216 cycles and 2.8% below over 432.
We carried this candidate forward to 864 cycles.

### How often the runtime polls for I/O

One possible source of the [GET latency outside dispatch](#measuring-get-latency-at-both-ends)
was the frequency of event checks. A temporary build
(`journalpoll`) varied Tokio's `event_interval` with ten
runtime workers, the per-drive RAM cache, a fixed 1 MiB
checkpoint threshold and four block and five metadata writers.
It left the client untouched. The [12 runs](journal-poll.csv)
used 216 cycles in each round and reversed the order in the
second round. The table shows individual rates and GET p99,
with medians for the other columns.

| Task polls between I/O checks | Ops/s in order | Active ops/s | PUT p99 (ms) | GET p99 in order (ms) | DELETE p99 (ms) | All p99 (ms) |
| ---: | --- | ---: | ---: | --- | ---: | ---: |
| 1 | 37,825, 32,482 | 35,911 | 119.71 | 8.23, 8.95 | 119.14 | 110.36 |
| 7 | 39,208, 36,868 | 36,145 | 141.54 | 9.40, 10.60 | 137.34 | 112.54 |
| 15 | 36,794, 41,042 | 38,443 | 91.18 | 8.95, 9.15 | 88.80 | 81.63 |
| 31 | 34,950, 40,571 | 38,164 | 147.14 | 10.43, 9.53 | 127.52 | 111.49 |
| 61 | 36,486, 41,155 | 38,402 | 117.07 | 7.34, 8.21 | 94.39 | 90.17 |
| 127 | 39,305, 41,184 | 40,815 | 74.25 | 10.33, 6.99 | 71.60 | 68.53 |

Checking events more often failed to reduce client GET p99
in either round compared with the default of 61 task polls.
An interval of 127 raised throughput with mixed results for GETs.
GET p99 rose from 7.34 to 10.33 ms in the first round and fell
from 8.21 to 6.99 ms in the second. These results did not justify
changing scheduling for other workloads. All 7,776,000 timed
requests, 12,000 reopens and 72,000 expected denials passed.

### Reusing block buffers

The journal moves buffers between request threads and storage
workers. To test whether those transfers account for the increase
in RSS, temporary builds kept up to 16 idle allocations per
power-of-two size from 4 to 128 KiB. The pool cleared the contents
before reuse and skipped busy bins. It could retain at most
4,032 KiB of idle payload across all drives. We tested the
read path (`journalheapread`), the block writer (`journalheapput`),
both (`journalheapio`) and the same sampler alone (`journalheap`).
Each change kept checksum, sync and cold verification enabled.

The [first 16 runs](journal-buffers.csv) rotated the four
builds through each position once at 432 cycles per drive without
the block cache. For [each run](journal-buffers-growth.csv), the
early reading is the median over seconds 3–8 after server start
and the late reading covers five seconds ending one second before
the first client finished. The [observations](journal-buffers-samples.csv)
cover the server process. The tables report the median across runs
except for the highest sampled RSS. The increase is the median of
within-run differences. All memory columns are in MiB.

| Build | Runs | Ops/s | GET p99 (ms) | All p99 (ms) | Early live (MiB) | Late live | Early RSS | Late RSS | Median increase | Highest RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `journalheap` | 4 | 35,213 | 8.97 | 96.86 | 237.9 | 238.2 | 294.9 | 314.8 | 21.0 | 327.2 |
| `journalheapread` | 4 | 34,708 | 9.66 | 123.15 | 237.4 | 238.3 | 294.3 | 318.6 | 24.5 | 324.6 |
| `journalheapput` | 4 | 34,722 | 9.44 | 101.56 | 239.2 | 239.1 | 298.5 | 320.7 | 22.2 | 402.0 |
| `journalheapio` | 4 | 34,771 | 9.15 | 102.33 | 239.5 | 239.4 | 294.6 | 317.0 | 20.6 | 321.6 |

At 432 cycles none improved median throughput. The small change
in RSS growth for the combined pool warranted a longer check.
[Four cached trials](journal-buffers-long.csv) ran for 2,160 cycles
per drive, first with the sampler alone, then twice
with both pools and finally with the sampler alone. Each verified 6,480,000
timed operations. The [761 observations](journal-buffers-long-samples.csv)
use the same sampling rule as above. The [per-run medians](journal-buffers-long-growth.csv)
show that one unpooled run actually used less
resident memory at the end than either pooled run. The other
unpooled run used more.

| Build | Runs | Ops/s | GET p99 (ms) | All p99 (ms) | Early live (MiB) | Late live | Early RSS | Late RSS | Median increase | Highest RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `journalheap` | 2 | 32,489 | 7.57 | 145.97 | 572.5 | 572.1 | 642.5 | 1,677.4 | 1,035.0 | 2139.1 |
| `journalheapio` | 2 | 32,745 | 6.87 | 133.79 | 571.0 | 572.4 | 640.1 | 1,472.7 | 832.6 | 1557.2 |

The allocator reported 1,664 and 2,832 MiB reserved toward
the end of the two unpooled runs despite similar live bytes.
The two pooled runs reached 1,508 and 1,584 MiB reserved.
The 0.8% difference in median throughput was smaller than
the variation between runs of either build.

[Four more trials](journal-buffers-uncached.csv) used the same
order with the cache off for 1,080 cycles per drive. These
[368 samples](journal-buffers-uncached-samples.csv) show a smaller
median rise with both pools, but the [individual rises](journal-buffers-uncached-growth.csv)
varied from 12 to 136 MiB with pooling, versus 74 to 229 MiB
without. The two series differ in both length and cache use,
so the comparison between them cannot isolate the cost of
enabling the cache.

| Build | Runs | Ops/s | GET p99 (ms) | All p99 (ms) | Early live (MiB) | Late live | Early RSS | Late RSS | Median increase | Highest RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `journalheap` | 2 | 33,519 | 8.59 | 128.95 | 236.8 | 239.2 | 298.8 | 450.3 | 151.6 | 543.1 |
| `journalheapio` | 2 | 34,130 | 9.27 | 111.09 | 238.2 | 240.4 | 293.9 | 367.9 | 74.1 | 452.8 |

These 24 runs verified 59,616,000 timed operations, 24,000
drive reopens and 144,000 expected cross-drive denials. Pooling
did not reliably prevent the growth in RSS or improve throughput.
The release keeps the simpler block allocation path.

### Metadata workers at three run lengths

The [worker comparison](journal-fine.csv) varied the number
of metadata workers from three to five, with four block writers.
`journalfine` uses the 896–1,152 KiB range from the previous
checkpoint experiment. Drive identity determines the threshold
for successive regular checkpoints. All tests kept the same
1,000 connected clients and 256 KiB page reuse setting. Each
worker count occupied each position once at each length. The
first 12, 24 and 48 seconds, respectively, form the active
windows. Each row gives the median across three runs and the
throughput range.

| Cycles | Block / metadata workers | Ops/s | Range | Active ops/s | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) | All p99 (ms) | Max (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 216 | 4 / 3 | 35,565 | 35,300–36,058 | 35,334 | 60.23 | 1.21 | 59.24 | 58.45 | 86.1 |
| 216 | 4 / 4 | 39,157 | 38,986–39,413 | 39,166 | 54.68 | 4.85 | 53.42 | 53.01 | 92.9 |
| 216 | 4 / 5 | 39,927 | 39,764–40,047 | 39,891 | 55.06 | 7.92 | 51.51 | 51.40 | 96.7 |
| 432 | 4 / 3 | 33,787 | 33,457–34,040 | 34,471 | 58.73 | 0.77 | 58.13 | 56.62 | 99.7 |
| 432 | 4 / 4 | 36,613 | 36,310–36,809 | 37,814 | 55.96 | 3.55 | 54.90 | 54.28 | 96.4 |
| 432 | 4 / 5 | 36,386 | 34,673–37,445 | 37,428 | 78.95 | 6.73 | 76.21 | 72.90 | 136.0 |
| 864 | 4 / 3 | 31,946 | 31,451–32,120 | 32,940 | 91.39 | 0.76 | 88.79 | 79.78 | 528.0 |
| 864 | 4 / 4 | 31,807 | 31,655–33,557 | 33,632 | 138.69 | 2.75 | 121.00 | 110.47 | 420.8 |
| 864 | 4 / 5 | 32,335 | 30,453–32,479 | 33,274 | 151.00 | 5.57 | 124.58 | 116.80 | 353.5 |

Moving from five metadata workers to four reduced GET p99 in
all nine pairs by 34–59%. At each length the median mixed
throughput with four workers was within 2% of the rate with
five. With three workers GETs were faster again, but median
throughput at 216 cycles fell by 11% relative to five. The
next checkpoint comparison uses four.

Each five-worker trial at 864 cycles was also paired with a
[fixed 1 MiB control](journal-fine-control.csv), alternating
which ran first. Across those three pairs, median throughput
fell from 35,628 to 32,335 operations/s and overall p99
increased from 101.38 to 116.80 ms when spreading every
checkpoint. The median maximum latency fell from 844 to 353 ms.
All three effects held in each pair. The 30 trials verified
48,600,000 timed operations, 30,000 drive reopens and 180,000
expected cross-drive denials.

### Asking the allocator to return unused space

A separate [macOS diagnostic](journal-relief.csv) requested
`malloc_zone_pressure_relief(NULL, 0)` from inside its own
server process every 60 seconds. It used the same allocator
and [memory sampling](journal-relief-samples.csv) as the unpooled
build. The cached test ran for 2,160 cycles per client and the
uncached one ran for 1,080. The [event table](journal-relief-events.csv)
gives medians over five seconds before and after each call, with
a one-second gap on either side. Durations below a microsecond
appear as zero.

| Block cache | At (s) | Duration (ms) | Reported release (MiB) | Allocator before (MiB) | After | RSS before (MiB) | After |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| On | 60.4 | 0.000 | 0.00 | 1036.0 | 1064.0 | 1028.81 | 1063.62 |
| On | 120.7 | 0.000 | 0.00 | 1404.0 | 1428.0 | 1164.04 | 1158.27 |
| On | 180.2 | 0.000 | 0.00 | 1780.0 | 1820.0 | 1308.98 | 1328.81 |
| Off | 60.3 | 0.000 | 0.00 | 316.0 | 316.0 | 305.89 | 305.89 |

All four calls reported zero bytes released. After about
200 seconds with caching enabled, live allocations were still
around 573 MiB but the server held 1,355 MiB resident. The
uncached run was shorter. At 93 seconds it held 322 MiB
resident. These two trials verified 9,720,000 timed operations
and 2,000 cold reopens. The release does not include the
allocator calls.

### Client disconnects during publication

The previous HTTP server could lose the drive's reply when
a client closed its connection during publication. A split
store cannot tell whether that revision was committed and
must then reject further work until recovery. A successful
reopen can mask the earlier interruption. To check availability,
each trial inspected readiness and every affected drive
**before** stopping the owner as well as after a cold restart.

Clients first stored known data under separate credentials.
They then sent a complete buffered PUT, a file DELETE or a
streamed PUT on separate connections and closed without reading
a response. The connection may vanish before the server sees
the request. Either complete version is legal. An error while
reading a drive, a partial value, a change to the untouched
control drive or a change between the live and cold reads of
a healthy drive is a failure. A final write on every affected
drive checked that it could still publish after recovery.

The [48 loopback trials](journal-disconnect.csv) used 32 client
connections plus one additional drive for the control. Each PUT
sent all but its last byte. Each DELETE stopped just short of
the last header newline. Once all 32 were ready, the test sent
the remaining bytes and closed the sockets after a nominal
0, 150, 400 or 1,000 µs delay. The CSV includes actual times
for submitting the last bytes and closing the sockets. Buffered
files held 4 KiB and streamed files held 128 KiB, with a 16 KiB
buffer limit. A 404 after DELETE counts as changed.

| Storage | Build | Clients | Trials | Client closes | Readiness 503 | Failed drive reads | Live old / changed | After reopen old / changed | Shutdown errors |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| journal | `journalfast` | 32 | 12 | 384 | 10 | 123 | 183 / 78 | 183 / 201 | 0 |
| journal | `journalsettle` | 32 | 12 | 384 | 0 | 0 | 97 / 287 | 97 / 287 | 0 |
| WAL | `journalsettle` | 32 | 12 | 384 | 0 | 0 | 128 / 256 | 128 / 256 | 0 |
| WAL | `journalfast` | 32 | 12 | 384 | 8 | 106 | 240 / 38 | 240 / 144 | 0 |

Before the fix, 25 journal reads failed following a buffered
PUT, 78 after DELETE and 20 after a streamed PUT. The WAL
counts were 14, 90 and 2. Every failed drive reopened with
the mutation present. The control drive stayed readable and
writable in all 48 trials. Every drive accepted a fresh PUT
after restart.

`journalsettle` keeps polling a submitted call after a
disconnect, with its existing deadline, path guard and upload
reservation. It does not resubmit it. The server counts the
call while draining and limits outstanding publications to
the connection budget. It also counts HTTP/2 streams that
can outlive their socket. A disconnect before submission
cancels the request. A real timeout during publication can
still leave the result unknown and the drive unavailable.

A separate [test suite](../../../transports/mount-rs-http/tests/http_integration.rs)
pauses the reply after the metadata store accepts a new
revision. Eleven of the first thirteen checks failed before
the change. All thirteen passed afterward, including HTTP/1,
HTTP/2, a subsequent conditional write, cancellation while
receiving the body, directory operations, rename, truncate,
and timeouts both with and without a connected peer.

The [four pairs with connected clients](journal-disconnect-rates.csv)
alternated which CLI ran first. These still used five metadata
workers and a fixed 1 MiB checkpoint. At 216 cycles the active
window was twelve seconds. All 5,184,000 timed operations and
8,000 drive reopens passed.

| CLI | Mixed ops/s | Range | Active ops/s | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) | All p99 (ms) | RSS (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `journalfast` | 38,248 | 34,919–38,974 | 36,498 | 117.78 | 7.15 | 108.59 | 88.74 | 722.4 |
| `journalsettle` | 34,731 | 31,456–38,610 | 35,855 | 207.42 | 8.39 | 156.67 | 135.76 | 737.2 |

Median throughput fell 9.2% in this series. Three of the four
pairs slowed down, with a median within-pair loss of 5.8%.
The ratio of active throughput medians fell 1.8%. These trials
did not separate the cost of per-request allocation from the
stalls around checkpoint time.

### Staggering only the first checkpoint

The [next comparison](journal-offset.csv) held the pool sizes
fixed at four block and four metadata writers. The first policy
(`journalworker`) uses a fixed 1 MiB threshold for small drives.
The second (`journalfine`) uses each drive's own 896–1,152 KiB
threshold on every regular checkpoint. The third (`journaloffset`)
uses that same spread on the first checkpoint, then returns to
1 MiB. Each policy still syncs every change. Larger checkpoints,
the hard metadata size limit and clean shutdown follow the same
rules in all three.

Each policy occupied each position once in three rounds at each
length. Active windows lasted 24 and 48 seconds. Log size is the
sum of metadata file lengths before clean shutdown. Medians cover
three fresh fleets per row.

| Cycles | Build | Ops/s | Range | Active ops/s | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) | All p99 (ms) | Max (ms) | Log (MB) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 432 | `journalworker` | 38,954 | 38,830–39,068 | 39,568 | 80.77 | 4.34 | 80.77 | 75.62 | 341.8 | 467 |
| 432 | `journalfine` | 36,036 | 34,953–36,753 | 37,833 | 77.95 | 3.45 | 76.71 | 72.18 | 149.8 | 464 |
| 432 | `journaloffset` | 36,950 | 36,656–37,856 | 37,997 | 67.42 | 3.40 | 66.08 | 62.48 | 160.5 | 471 |
| 864 | `journalworker` | 36,480 | 34,692–36,798 | 36,520 | 112.45 | 4.02 | 109.22 | 93.44 | 784.1 | 877 |
| 864 | `journalfine` | 32,122 | 31,881–33,869 | 33,144 | 120.67 | 2.66 | 121.27 | 101.29 | 430.9 | 487 |
| 864 | `journaloffset` | 32,891 | 31,914–33,317 | 33,855 | 140.70 | 3.10 | 126.44 | 119.70 | 451.2 | 876 |

Staggering the first checkpoint reduced the maximum request
time in all six pairs with the fixed threshold. At 432 cycles
it also reduced p99 every time. At 864 cycles it increased p99
in all three runs while reducing throughput by 5.2–12.5%.
This happened even though the two policies left similar amounts
of metadata to replay. These trials do not support carrying a
separate initial threshold for the life of each open volume.
All 18 trials passed, covering 34,992,000 mixed operations and
18,000 reopens.

### Reusing the allocation of an evicted cache entry

Low-level block pools could not reliably control the server's
resident memory. The [next test](journal-allocation.csv)
examined the lifetime of the cache's own copies. When a drive
keeps 16 blocks, it can free a payload on a different runtime
worker from the one that allocated it several requests earlier.
The test compared the earlier `journalheap` sampler with
`journalheapcache`, which copies an incoming block into the
buffer of an entry it just evicted from that drive.

The test build only reuses an allocation if it is the same
length, no reader holds the previous bytes and the writer
acquired the cache index without waiting. Copies above 64 KiB
stay outside the index. There is no spare pool. The block
provider still receives the whole write before cache insertion.

Each test used 1,000 private drives with a 1 MiB, 16-entry
cache per drive. The first and fourth trials used standard
allocation. The middle two enabled reuse. All trials ran 1,080
cycles per drive with the same 1 MiB metadata threshold, four
block writers and five metadata workers. The [samples](journal-allocation-samples.csv)
and [growth per trial](journal-allocation-growth.csv) follow the
[earlier comparison](#reusing-block-buffers).

| Build | Runs | Ops/s | GET p99 (ms) | All p99 (ms) | Early live (MiB) | Late live | Early RSS | Late RSS | Median increase | Highest RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `journalheap` | 2 | 34,374 | 7.20 | 124.38 | 571.9 | 572.4 | 641.0 | 987.1 | 346.1 | 1148.5 |
| `journalheapcache` | 2 | 34,838 | 7.29 | 120.44 | 570.3 | 573.1 | 652.4 | 1,111.2 | 458.9 | 1164.2 |

This series covered 360 samples, 12,960,000 timed operations
and 4,000 drive reopens. RSS growth in the two controls ranged
from 214 to 478 MiB. With buffer reuse it ranged from 431 to
487 MiB. One pair improved in both throughput and RSS growth
and one worsened in both. That does not justify moving more
copying into the cache index. The change was left out.

### Cost of keeping a commit alive after a disconnect

We compared the earlier HTTP path (`journalfast`) and first
disconnect fix (`journalsettle`) with two variants. Both
variants retain a separate admission slot until each call
finishes or times out. `journalgeneric` keeps the concrete Rust
type of the request future in the guard. `journalpool` reuses a
completed request's allocation on the same HTTP/1 connection.
It still creates a fresh publication state and timeout for every
request. Neither reuses a pending call.

In the [four rounds](journal-disconnect-allocations.csv)
each executable occupied each position once. Each trial
had 1,000 separate clients, 216 cycles per client, four block
and five metadata workers, the fixed 1 MiB checkpoint and
a twelve-second active window. Latencies are medians across
per-trial 99th percentiles.

| CLI | Mixed ops/s | Range | Active ops/s | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) | All p99 (ms) | RSS (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `journalfast` | 40,054 | 35,118–40,997 | 39,278 | 112.94 | 8.29 | 108.15 | 96.30 | 663.4 |
| `journalgeneric` | 38,267 | 36,167–40,457 | 37,495 | 100.00 | 8.50 | 95.88 | 90.46 | 693.8 |
| `journalpool` | 38,848 | 35,594–41,042 | 38,155 | 110.12 | 9.86 | 87.97 | 82.91 | 727.7 |
| `journalsettle` | 36,045 | 30,145–40,508 | 36,670 | 160.34 | 9.44 | 142.34 | 125.16 | 755.7 |

All 10,368,000 timed operations passed, as did 16,000
drive reopens and 96,000 expected denials. Both additional
versions passed all 14 focused regression tests. One test
blocked the only publication slot for three seconds. The next
streamed upload still timed out four seconds after starting
its commit, with one publish and a failed health check for
the uncertain result.

The pool was 1.5% faster than the generic version by median
rate and had lower combined p99. It used an extra 34 MiB
at the median and had higher GET and PUT p99. The ranges
overlap. We used the generic guard for the checkpoint
experiments. It needs no per-connection mutex and releases
the allocation at completion. Compared with the earlier
unprotected path its median rate fell 4.5% and combined
p99 fell 6%.

### Choosing the checkpoint interval with disconnect handling enabled

The [four policies](journal-cohorts.csv) ran in one
executable (`journalcohort`) with four block writers and four
metadata workers. The only variable inside a given run length
was the checkpoint policy. Each volume chose its regular
threshold from its random identity, without another source of
randomness on writes. The policies all have a mean near 1 MiB.

| Name | Small-volume threshold |
| --- | --- |
| `fixed` | 1,024 KiB on every drive |
| `phase` | 65 steps from 896 to 1,152 KiB |
| `pair` | 1,008 or 1,040 KiB |
| `steps` | Nine steps from 1,008 to 1,040 KiB |

The drive can still checkpoint earlier at the hard limit or
on clean release, and later for a large snapshot. File and
directory syncs did not change. Each policy occupied each
position in the run order once at each length. The 216-cycle
trials use a twelve-second active window. At 864 cycles the
window covers 48 seconds. Log sizes are in decimal MB across
all 1,000 drives.

| Cycles | Threshold | Ops/s | Range | Active ops/s | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) | All p99 (ms) | Max (ms) | Log (MB) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 216 | `fixed` | 36,260 | 34,633–39,771 | 36,770 | 122.13 | 5.54 | 119.41 | 106.97 | 605.7 | 782 |
| 216 | `phase` | 38,671 | 37,231–39,078 | 38,722 | 55.64 | 5.29 | 54.85 | 53.73 | 88.5 | 782 |
| 216 | `pair` | 39,342 | 36,516–40,056 | 39,327 | 72.37 | 6.59 | 71.06 | 69.32 | 98.0 | 782 |
| 216 | `steps` | 39,614 | 35,166–39,721 | 39,716 | 73.43 | 5.21 | 72.94 | 71.47 | 101.9 | 782 |
| 864 | `fixed` | 35,425 | 34,344–35,680 | 35,451 | 145.36 | 5.28 | 137.29 | 109.85 | 659.3 | 877 |
| 864 | `phase` | 32,978 | 31,042–33,382 | 33,726 | 141.85 | 3.66 | 138.48 | 120.65 | 454.9 | 490 |
| 864 | `pair` | 33,975 | 32,179–34,618 | 33,857 | 144.69 | 4.38 | 129.06 | 117.44 | 644.5 | 878 |
| 864 | `steps` | 33,635 | 33,363–34,005 | 34,041 | 153.77 | 4.56 | 144.24 | 119.05 | 483.3 | 877 |

All 32 trials passed, covering 51,840,000 timed operations,
32,000 reopens and 192,000 denials. At 216 cycles the nine
steps gave the highest median throughput. The widest spread
halved overall p99. On the 864-cycle workload all 12 paired
comparisons favoured the fixed threshold for throughput.
The individual medians for p99 also favoured the fixed threshold
at this length. The nine steps reduced the maximum request
duration in all eight pairs across both lengths. They cost
5.1% throughput and increased p99 by 8.4% at 864 cycles
comparing medians. These results support keeping the fixed
threshold as a control when testing sustained workloads.

### Uploads through file handles

We injected the same disconnect during a different upload path.
A driver without an atomic or staged write uses a temporary
sibling and renames it when the upload finishes. A symbolic
link can require an in-place write. Even opening the file can
publish a revision.

The first guard passed 14 tests but failed all five additional
cases. Dropping the client during temporary file creation, a
write to that file, the final rename, truncation through a link
or a write through a link left the drive unavailable. Waiting
on every handle write fixed all five but failed an existing
test. A blocked staging write held its handle instead of
closing promptly.

The revised guard asks the handle whether the write needs to
finish. Split stores and persisted snapshots opt in. On a
disconnect the server finishes only that call within the
existing deadline and stops consuming upload data. The
temporary path disappears. A link can still point to a
truncated file or a prefix. The tests check the exact bytes
and link, shutdown, cleanup and a subsequent write.

Both revised builds passed all 19 disconnect tests, 49 HTTP
library tests and 59 HTTP integration tests, including prompt
close of a blocked staging handle. The 19 are a subset of
the 59. In the [release measurements](journal-handles.csv)
each build occupied each position once. The 1,000 drives used
216 cycles, four block writers, four metadata workers, the
fixed 1 MiB checkpoint and a twelve-second active interval.
The earlier `journalcohort` guarded whole-file and streamed
commits. `journalhandles` also guards the handle path.
`journalboxed` reserves space for staged upload state only
when the request needs that path.

| CLI | Mixed ops/s | Range | Active ops/s | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) | All p99 (ms) | RSS (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `journalboxed` | 40,267 | 37,468–40,267 | 40,282 | 78.17 | 5.07 | 70.91 | 69.83 | 702.1 |
| `journalcohort` | 38,061 | 33,150–40,141 | 37,276 | 93.04 | 5.79 | 91.00 | 85.87 | 752.1 |
| `journalhandles` | 39,670 | 37,472–40,520 | 39,772 | 71.51 | 5.96 | 70.08 | 68.94 | 659.1 |

These nine trials checked 5,832,000 timed replies, 9,000 drive
reopens and 54,000 expected denials. The staged allocation
won two of three rate comparisons against the direct version.
Its overall p99 was 0.89 ms higher, and it used 43 MiB more
RSS at the median. We kept the staged allocation to reduce the
size of the request future on the common path. These short
measurements do not show a reliable RSS saving.

### Checkpoint size and recovery time

The 1 MiB fixed threshold led all twelve long comparisons
against different spreads near 1 MiB. We next tested whether
less frequent checkpoints would help at the cost of a longer
log to replay on recovery. One build (`journalscale`) used
either the fixed 1,024 KiB interval, a fixed 1,536 KiB interval
(`tall`) or nine intervals from 1,520 to 1,552 KiB (`nine`).
For a small namespace the next update takes a checkpoint
after the log reaches 256, 384 or 380–388 pages respectively.
All three policies retain the separate thresholds for larger
snapshots and for clean shutdown.
Every change still goes through the normal fsync barriers.

Each of the [18 runs](journal-intervals.csv) used 1,000 drives,
page reuse after 256 KiB and a 2 MiB limit on each block file.
Each threshold occupied each position once at each length.
Each drive went through at least one regular checkpoint in the
shorter runs and several in the longer runs. The table gives
medians except for the ranges. The active intervals lasted 12
and 48 seconds. Log size in MB is the total across all drives
at the end of the run, before shutdown.

| Cycles | Threshold | Ops/s | Range | Active ops/s | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) | All p99 (ms) | Max (ms) | Log (MB) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 216 | `fixed` | 40,650 | 40,622–40,668 | 40,846 | 70.71 | 5.13 | 69.94 | 68.33 | 95.5 | 782 |
| 216 | `tall` | 37,680 | 37,462–41,519 | 41,737 | 109.12 | 5.72 | 80.64 | 80.44 | 371.8 | 258 |
| 216 | `nine` | 34,572 | 34,301–38,806 | 41,861 | 209.94 | 6.12 | 138.51 | 141.82 | 553.8 | 258 |
| 864 | `fixed` | 35,297 | 32,667–35,514 | 35,275 | 159.51 | 5.12 | 152.00 | 132.47 | 584.9 | 877 |
| 864 | `tall` | 34,977 | 33,754–35,105 | 36,417 | 185.28 | 4.87 | 159.11 | 135.84 | 692.6 | 868 |
| 864 | `nine` | 34,232 | 34,205–34,381 | 35,636 | 159.43 | 4.82 | 154.69 | 134.93 | 476.3 | 870 |

These runs checked 29,160,000 timed replies, 18,000 drive reopens
and 108,000 expected denials. Both larger settings increased the
median rate during the common interval at both lengths. Through
the last reply, the 1 MiB threshold led in five of six comparisons
at 216 cycles and four of six at 864 cycles. The ranges overlap
on the longer test. Spreading the larger checkpoints reduced the
longest request in all three long runs but more than doubled
median p99 on the shorter workload. We kept the fixed 1 MiB
threshold. Log sizes at the end depend on the time since the
last checkpoint.

For the [recovery runs](journal-intervals-restart.csv) we
stopped after 178 cycles, near the longer checkpoint threshold.
We interrupted the test server during another streamed PUT,
waited for its test lease to expire, then started a fresh
process and checked the files. Each cell shows both runs in
time order. The second round reversed the order of policies.
Cold restart measures the new server process through readiness.
It excludes the 31-second wait for the old 30-second lease.
The metadata log sizes are those sampled before the interruption.

| Threshold | Combined logs (MB) | Cold restart (s) | After restart (MiB RSS) |
| --- | ---: | ---: | ---: |
| `fixed` | 487 / 487 | 0.96 / 0.92 | 489.0 / 488.9 |
| `tall` | 1,532 / 1,534 | 2.31 / 2.32 | 489.1 / 489.1 |
| `nine` | 1,532 / 1,535 | 2.30 / 2.31 | 489.2 / 489.3 |

The six tests verified 3,204,000 timed operations before
interruption, 6,000 reopens and 36,000 denials in total.
All drives recovered at revision 367. The 1 MiB setting
had already taken a checkpoint at this point in the workload.
It required less than half the restart time of either larger
setting. This is a measurement at one point in the checkpoint
cycle. At a different interruption point the order could change.

### Executables for the storage experiments

The controls from [storage sync timing](#when-all-storage-workers-wait-for-sync)
onwards used the following macOS executables. The instrumented
builds record timings or allocation counts, change worker settings
or test changes independently of the release comparison. They use
the same load generator as the [page reuse series](#comparing-the-original-defaults-wal-and-reusable-journals).

| macOS build | CLI SHA-256 |
| --- | --- |
| `journalfast` | `1d0cd369209ac57a8d0b7bb998adddfde84a21d72a67be074233d0bc4814ffba` |
| `journalioprobe` | `806e1b72b006718173871ba0ebe6cc90abb0d96feb9bbd90443a054bd00d90cf` |
| `journalheap` | `6172a54adc44b3118d982333f140aa4c7dd1fd6ec0aa3cec3152f0b07857ba6e` |
| `journalheapio` | `890ba223c5c125185b56f7e59eec3a6ec8d5473129fd6a8b287e080a1c496f5c` |
| `journalheapput` | `5cbb83c5dbddbdd1d496f4f5eff3aab83277a7e0c3ac727611ef10157f109e4a` |
| `journalheapread` | `f7f690746471c079f5a21b25d6b4d051b7b4e95e13baad778ecd017d527bfbb5` |
| `journalread` | `ec1b8bb804e2caf914d8c9c51d38eeb8fa2c6734bfccb7e26d5a73a0a505ae7e` |
| `journalworker` | `539e46df912b86661b2e2601f0129bee5ea36d96390e18b4b3e6410944be79c4` |
| `journalspread` | `d593b1d09d3ab1f84fd428d5f8055065ecd28abcb7c6e225caaf16caf866f333` |
| `journalnarrow` | `a94bab6ccad3a53e9081ba71e2a25cc44036ab1a9f5864a3a172a8b75110a186` |
| `journalphase` | `e38660ec5a8a11cc521fad91cebc494a220ad50d9b9b46283d82a60bbeb94e36` |
| `journaldelay` | `19117e91d3f7fa2b6eb2f131a781f7dbcc41b8ecba89060f8e1d65df8ff8b5c3` |
| `journalpoll` | `10a8d20bbb50e37af2d0e6a104c0062ae86635e0f6d6b3ab004213413d6cd488` |
| `journalfine` | `ac5ac486608511ac8a389d41872821a8cb593b6419d4a9866b094fd1900e7ce0` |
| `journalrelief` | `74975f3e44c7df048e87a188f571307007ef19a7bc6150db0713ad8a72ecf428` |
| `journalsettle` | `d201fe2416ff0cdc421de307835af20b705405edb8bffeb28ccc1009ede1d371` |
| `journaloffset` | `ad7fd8af5fd8c175de8fa0b950a2a8c717802f3a2e74934c6d8753ff62d77ee9` |
| `journalheapcache` | `1332df767f37a7ff824c5636c53349d46fb77a03c36230450ead6569c72004b8` |
| `journalgeneric` | `cf6575d6baa939b287cd9882f0e3ccc5f7a47d5dc25aa8732f66f5384ca1f1c2` |
| `journalpool` | `011d7f6bc30354c6737f130aea6029d7be5fa293fc995020714cea2d0ea66a8f` |
| `journalcohort` | `dbc31a02999e90b4708a0ca8f031b046a99a035f4d55821c1fb8f58aaf56f3bd` |
| `journalhandles` | `45f2139e0c85c3df63ce7f254da074a49bb1e5517db25457809dc745f1cda276` |
| `journalboxed` | `0690b5852c6a4db010538d4c46a5f4f6c845559bd9e42aae111a441dc1149490` |
| `journalscale` | `4e6e6f95b777e27acf9092368ddbec5af58eef9830faacae379ac422738e00c7` |

## Original defaults versus local journals

The [append-only comparison](journal-target.csv) uses a ten-core
macOS host. The [reproduction commands](../../request-performance.md#reproduce-the-journal-comparison)
use the same HTTP runner, client, payloads and reply checks for all
three profiles. For this series omit any page reuse and pack limit
arguments. Each trial starts all three servers in turn, each
with fresh data. Pair rows by suite and trial. `sequence` preserves
execution order. Separate client setup, post-run checks and server
restarts fall outside the timed window. A run ends at the last
verified response, including slower clients.

| macOS build or script | SHA-256 |
| --- | --- |
| Original CLI (`d472ed84`) | `340a5745b34d53da6520d0523a2bbc0a94c66c2d83a799e4dca4214320081c48` |
| Updated CLI (`journalguard`) | `0a684dc4b67f9285ffd7f94fb4549503c6efd74d5aa0a3268c49bee0af314266` |
| Load generator (`drive_load`) | `53ed99a202d0823ed2357410f844336ad6d1450a74aaf25ba30ad2e6fe9cb8c6` |
| HTTP runner (`bench-http-drives.py`) | `c599559f6486ddb21e629fdc486e2dc2a7c50492f1bcf7631b944ea5de45cc08` |
| Writer runner (`serve-http-e2e.py`) | `20707e658c9d831e65325d32afe336e7fdec2338ba4b4dce0b3e07b0005fe4ad` |
| Offline utility (`sqlite_compact_copy`) | `2f4c4a54bc590d8c8bdc295fc5f7b3a830f089f1073592393931adf6d6fced6d` |

`before` uses the original SQLite defaults. `wal` and `journal`
use the same updated executable, ten runtime workers, a 1 MiB
cache with 16 entries per drive and 128 KiB HTTP reads. Both
updated profiles require distinct tokens and enable the SQLite
file check for SQLite drives. Each client has a separate drive,
a token file and a single timed connection. All profiles use
64 KiB storage chunks, eight rotating paths per client, 1,024
connection slots and 30-second HTTP timeouts. The first runs
create new volumes without IDs in the config. Separate [startup
checks](#keeping-the-right-volume-attached) exercise fixed IDs.

The rate columns count all verified HTTP operations. `paired_ratio`
divides each rate by that trial's original rate. `active_ratio`
uses the same two runs' first two or twelve seconds. All clients
must still be working at the end of that interval. The runner
returns a failure if any journal ratio falls below 25. It keeps
the JSON results even in that case. The [client results](journal-fairness.csv)
split each interval by file size. Per-client completion times
use the same common start as the throughput measurement.

These two series verified **7,776,000 timed responses**. All 27,000
drives reopened. The clients checked 162,000 expected cross-drive
denials. The short series covers all six orders. The long series
rotates which profile goes first. The table reports medians across
runs and ratios of median rates. Each latency column summarizes the
individual runs' percentiles. The minimum and pass count use each
trial's own original measurement.

| Measurement | 36 cycles, original | 36 cycles, WAL | 36 cycles, journal | 216 cycles, original | 216 cycles, WAL | 216 cycles, journal |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Mixed operations/s | 1,140 | 19,946 | 36,948 | 1,127 | 18,388 | 32,734 |
| Gain over original defaults | 1.00× | 17.50× | 32.41× | 1.00× | 16.32× | 29.05× |
| Lowest paired gain | – | 14.56× | 30.59× | – | 15.80× | 24.28× |
| Pairs reaching 25× | – | 0/6 | 6/6 | – | 0/3 | 2/3 |
| Operations/s in active interval | 1,120 | 19,684 | 36,500 | 1,098 | 20,845 | 31,462 |
| Gain in that interval | 1.00× | 17.58× | 32.59× | 1.00× | 18.99× | 28.66× |
| Lowest paired gain in interval | – | 10.95× | 25.31× | – | 18.82× | 26.33× |
| Pairs reaching 25× in interval | – | 0/6 | 6/6 | – | 0/3 | 3/3 |
| Clients without a reply in interval | 20–74 | 0 | 0 | 0 | 0 | 0 |
| Time through last response (s) | 94.74 | 5.41 | 2.92 | 575.15 | 35.24 | 19.80 |
| All requests p50 (ms) | 590.97 | 48.13 | 33.59 | 605.10 | 48.14 | 37.86 |
| All requests p95 (ms) | 2,563.34 | 112.61 | 66.22 | 2,556.88 | 118.03 | 68.57 |
| All requests p99 (ms) | 3,813.56 | 132.99 | 82.96 | 3,785.28 | 289.89 | 104.29 |
| PUT p99 (ms) | 4,361.91 | 140.20 | 93.02 | 4,318.49 | 403.93 | 132.19 |
| GET p99 (ms) | 527.96 | 1.03 | 6.53 | 514.75 | 0.62 | 5.26 |
| DELETE p99 (ms) | 3,774.04 | 72.16 | 54.29 | 3,745.68 | 215.63 | 99.38 |
| Startup (s) | 4.15 | 2.75 | 0.56 | 4.26 | 2.80 | 0.58 |
| Client setup (s) | 4.51 | 1.01 | 0.80 | 4.46 | 1.00 | 0.90 |
| Shutdown (s) | 1.26 | 1.73 | 0.91 | 1.38 | 2.64 | 1.48 |
| Restart (s) | 1.12 | 1.33 | 0.28 | 1.46 | 1.67 | 0.42 |
| Server RSS after verification (MiB) | 1,288 | 1,380 | 644 | 2,676 | 1,339 | 675 |
| Server threads | 2,011 | 31 | 36 | 2,011 | 31 | 36 |

**One long pair missed the target.** The journal produced 27,355
operations/s against 1,127 on the original, a **24.28×** gain.
It served 28,701 operations/s in the first 12 seconds and 25,974
over the rest of that run. PUT p99 was 249.8 ms and restart took
2.95 seconds, up from 120.3 ms and 0.42 seconds on the preceding
journal run. These observations do not identify a specific cause.
The benchmark reported the miss and exited with status 1. All
request, token and recovery checks passed.

During the short active interval the journal clients completed
64 to 78 requests each. The long interval covered 333 to 427
per client. Even the earliest journal completion was after
2.75 seconds for 36 cycles and 18.68 seconds for 216 cycles.
The two windows avoid using a partial population in either
comparison. The older three and twenty second windows would
include clients who had already finished.

At 216 cycles the block files totalled 4,335,616,000 bytes across
the fleet for 154,009,600 bytes of live payload. The median
metadata log total went from 782,336,000 bytes while open to
24,576,000 bytes after the second shutdown. Checkpointing metadata
alone leaves the block files unchanged.

## Original defaults versus WAL

The [target comparison](fleet-mix.csv) covers all six orders of
three profiles at 1,000 private drives on macOS. The
[report and command](../../request-performance.md#original-defaults-versus-wal)
give the exact workload. Use the original CLI in the table below
for `before` and the `routes` CLI and `drive_load` in
[WAL diagnostics](#wal-diagnostics) for this comparison. All three
profiles used the same load generator. The original and updated
defaults (`after`) started with fresh rollback databases. Only
`wal` enabled WAL. Neither updated profile used a block cache,
a custom worker count or a different HTTP read size. Both
required distinct active credentials.

Pair by `suite` and `trial`. The denominator for both ratios is
`before` in that trial. Each row includes 36 cycles per client,
one PUT, one GET and one DELETE per cycle. The rate counts
completed operations through the last reply. The active window
covers the first three seconds, with all 1,000 clients still
working at its end. All six WAL pairs exceeded 15× on both
measures. The 18 trials verified 1,944,000 replies, 18,000 drive
reopens and 108,000 expected denials. The summary compares
median rates across runs. Percentiles are computed within each
run before taking the median.

The [longer comparison](fleet-long.csv) keeps both builds and all
storage, HTTP, file size and credential settings. Each of three
rotations used 216 cycles per client and a 20-second active window.
The nine trials verified 5,832,000 replies, 9,000 drive reopens
and 54,000 expected denials. Each WAL pair again passed 15× on
both measures. Columns `db_bytes` and `wal_bytes` give logical file
lengths immediately after readback with the first server still
running. The [long-run table](../../request-performance.md#longer-comparison-with-the-same-mix)
includes latency, memory use and shutdown time.

### Repeat with private database checks

The [release repeat](fleet-verified.csv) uses the same six orders,
workload and original executable as the first comparison above.
This release also checks that the configured SQLite paths are
distinct. It includes the startup, directory listing, capacity
and credential reload changes. The client was rebuilt against
the updated workspace. Both sides use the same client in each
comparison. See the [measurements](../../request-performance.md#repeating-the-comparison-with-storage-checks)
for the runs that missed the target.

| macOS release | SHA-256 |
| --- | --- |
| Original (`d472ed84`) | `340a5745b34d53da6520d0523a2bbc0a94c66c2d83a799e4dca4214320081c48` |
| Updated (`fleet`) | `ef61cd7fa3120fd0ca1f39ff11952a6c2cc6ff48f46ece16b30d4dc66ef49e2f` |
| Workload client (`drive_load`) | `53ed99a202d0823ed2357410f844336ad6d1450a74aaf25ba30ad2e6fe9cb8c6` |
| Workload runner (`bench-http-drives.py`) | `ad3709cb87d944e24e90aecaef8752d092344f7e39e58520905963aab78a7ba8` |

Reproduce with the [target command](../../request-performance.md#original-defaults-versus-wal)
and add `--require-distinct-sqlite-files`. Set a new log name.
The runner exits unsuccessfully if any WAL pair falls below 15×
in either window. The 18 runs checked 1,944,000 timed requests,
18,000 reopens and 108,000 expected denials. Only one pair
exceeded 15× through the last reply. Three exceeded 15× while
all clients were active. The performance check failed.

The [216-cycle repeat](fleet-endure.csv) uses the same release
identities and both checks above. Each profile ran three times with
the same settings as the earlier long comparison. All 5,832,000
timed replies, 9,000 reopens and 54,000 expected denials passed.
One of three WAL pairs exceeded 15× through the final response
and two exceeded 15× over the first 20 seconds. None reached 25×.

[Interleaving the releases](wal-history.csv) held WAL, token files
and the load generator fixed across six orderings. Each run had
1,000 clients and 36 cycles per client. `old` used `routes`,
`current` used `fleet` and `checked` used `fleet` with
`require_distinct_sqlite_files`. The three releases all required
distinct tokens. The 18 trials verified another 1,944,000 requests,
18,000 reopens and 108,000 expected denials. CPU estimates use
the [sampling method below](#wal-diagnostics).

[Worker and page-size repeats](wal-recheck.csv) used the same
`fleet` binary and 36 cycles per drive. Both series reversed
the order for the second half. There were 8 and 6 controls
respectively and two runs per alternative. Each row specifies
the HTTP read size, block cache, worker overrides and block page
size in KiB on the 4, 16 and 128 KiB drives. All profiles retained
the normal 4 KiB metadata pages and full synchronous commits. There
were 7,128,000 successful timed operations, 66,000 reopens and
396,000 expected denials. The ninth `wal15activepages` run lacked
process CPU samples. Its CPU columns are empty and its request
measurements remain in the comparison.

[Checking the cold files](drive-pages.csv) repeated three of those
page layouts in all six orders. The 18 runs used 8 SQLite workers,
64 KiB read chunks, no block cache, the same `fleet` release and
1,000 drives each. The runner read the headers of all 2,000 databases after
restart and shutdown, checked the page sizes and WAL flags,
required empty or absent WAL files and summed the lengths
of the main block files by client size. `default` means 4 KiB
throughout. `large` uses 16 KiB on the 100 largest drives and
`medlarge` uses 16 KiB on all 300 medium and large drives. Each
comparison divides by the default result within its group of
three. The trials verified 1,944,000 timed requests, 18,000 reopens
and 108,000 expected denials.

## Checking compatibility across restarts

[Upgrade checks](upgrade.csv) used 32 and then 1,000 private SQLite
drives on macOS. Six server launches at each size used the same
database pairs and token values. Each writing phase used the eight
paths and mixed sizes with a different rotation of the client sizes.
The checking phase used the other release to verify all expected
contents and deletions. Each launch checked a read, write and delete
against a neighbour's drive with the wrong credentials.

The original wrote eight cycles on new rollback databases. The
`fleet` release enabled WAL and verified them, then wrote another
14 cycles. The original verified those changes and wrote six more
cycles, with `fleet` verifying the result. Neither build requested
WAL in the final pair and all files remained in WAL mode. The
`fleet` launches used both distinctness guards and four concurrent
opens. The load generator limited setup to 32 clients at a time.

After every shutdown the runner checked each SQLite file with
`PRAGMA quick_check`, checked journal modes and block totals, and
required distinct, stable volume IDs, an advancing fence, a released
owner and no revision regression. Across both sizes it verified
86,688 mixed requests, 18,576 cross-drive denials, 3,096 reopened
drives on the checking launches and 12,384 database checks. The
`changes` column counts outstanding namespace change records.
Only these tested SQLite schemas and modes were exercised.

## Choosing journal settings

The [four initial checks](journal-preview.csv) and [30 tuning runs](journal-settings.csv)
used the first integrated macOS release. Its executable had SHA-256
`7b2e287c9239ead0aefb45dee8a65dbdbb829c2374a36bea917ca5c1caead3da`.
It used the `fleet` client and the new benchmark runner at
`1c43eae7d30581207fb6039e17d3371059aceccf7b0f44c11d0de406daeece46`.
This build preceded the offline copy utility and the check for a
renamed component of an open volume.

The first check used 32 clients, 12 cycles each and 32 additional
writers on drive zero. The server denied all 5,952 ordered requests
to another client's drive before and after restart combined. The
other three checks used 1,000 drives at default settings, with cache
and 128 KiB HTTP reads, then with those options and four runtime
threads. Each 1,000-drive run here used the target mixed sizes,
eight paths, 36 cycles, 64 KiB file chunks and a one-second
active window. The four initial checks completed 325,152 timed
mixed operations plus 384 additional PUTs. There were 3,032
verified drive reopens and 23,952 expected denials.

The settings series reversed the first 15 runs for its second half.
`plain` used the provider defaults. `reads` used 128 KiB HTTP reads.
`cache` used 1 MiB and 16 entries per drive. `full` enabled both.
`low` and `mid` reduced the cache to 128 KiB and 8 entries or
512 KiB and 16 entries. Spelled-out numbers varied the runtime worker
count with both options enabled. The `r` prefix used only the larger
HTTP reads with the indicated worker count. Blank worker counts mean
the Tokio default. The 30 runs verified 3,240,000 timed requests,
30,000 drive reopens and 180,000 expected denials. Each run also
checked volume IDs, log checksums, revisions and released writer
fences after the second shutdown.

### Before checking the whole volume on renewal

The [first full comparison](journal-initial.csv) used the macOS
`journalcopy` CLI with SHA-256
`3c8035615083981acb6f0c860e711c1c0498fe386c17631dbb32c1c00d1b34ac`.
This version included checks for replacement of open files during
publication and the offline copy utility. It preceded the check for
a missing pack on idle drives and the check for a moved volume
directory. The updated server ran the SQLite WAL and journal profiles
with identical cache, HTTP read and runtime settings. The original
used its default storage settings. Each run of all three profiles
used the same release load generator and fresh drive directories.

The six orders of 36 cycles and three rotations of 216 cycles
verified 7,776,000 timed operations, 27,000 drive reopens and
162,000 expected cross-drive denials. The active measurements cover
two and twelve seconds respectively. The comparison includes all
runs. No client finished its assigned cycles during an active
measurement. All nine journal pairs passed the 25× requirement
in both windows. Ratios below divide the two median rates. The
minimum is from individual pairs in the same order rotation.

| Cycles per drive | Original ops/s | WAL ops/s | Journal ops/s | Journal gain | Minimum gain | Minimum active gain |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 36 | 1,141 | 19,931 | 38,279 | 33.54× | 32.86× | 30.79× |
| 216 | 1,116 | 17,829 | 35,219 | 31.56× | 31.26× | 30.63× |

Across the short runs, 33 to 61 original clients saw no reply in
the first two seconds. Every journal client completed 69 to 81
requests in that interval. Median GET p99 was 7.51 ms compared
with 1.07 ms on WAL and 529.77 ms on the original. At 216 cycles
the three corresponding values were 7.20, 0.62 and 514.12 ms.
The runner had SHA-256
`372bcac4563efb936a622b7afb10bb1fdc2f85a430b365493625ce1fa4958afd`.
The offline utility had SHA-256
`ee0ba667b6967e6096d3c3aabb86a5d86893c83eed95e2181fa93dc164b5c240`.

### Keeping the right volume attached

[Idle storage checks](journal-health.csv) compare the `journalcopy`
and `journalguard` macOS releases. Each used 32 and 1,000 private
drives with caching off and on. During each run the test displaced
six drives' storage in different ways. It moved a pack, replaced one
with an identical file and added a second hard link to another. It
also moved a directory, replaced one with an empty directory and
left a symlink to the original at a third location. Each row gives
one drive's GET outcome. Readiness, detection time, neighbour and
restart counts apply to the six drives together.

For these six drives the test used a four-second lease and 400 ms
window. The default HTTP renewal interval is 30 seconds. Here it was
200 ms. The test polled readiness every 25 ms for 1.1 seconds without
issuing file operations. The earlier server stayed ready and returned
200 for all six GETs using its open descriptors or cache. The updated
one returned 503 on the readiness probe after 169–175 ms. The affected
GETs returned 500. A wrong token still got 401. Unaffected drives
kept accepting writes and reads. The updated server reported failed
storage on shutdown with exit code 1. After restoring the names,
waiting for lease expiry and restarting, every file passed readback.
All eight runs combined checked 4,080 unaffected neighbours and
4,128 drive reopens.

[Volume identity checks](journal-pins.csv) used 32 and 1,000 drives
with `journalguard`. Both ran the [documented enrolment procedure](../../local-journal.md#check-drive-identities-at-startup)
on stopped volumes and compared its results with a separate reader.
Duplicate IDs and a swap of the first and last directories both failed
without changing the drives. A missing directory and an unexpected ID
on the last drive stopped startup before the server was reachable.
In both cases all previously opened drives released their leases.
With the correct IDs back in place the server verified all 1,032
drives. Across the two tests there were 37,152 mixed requests and
6,192 expected cross-drive denials.

### Import and compaction across 1,000 drives

In the [copy checks](journal-copy.csv), each source ran a full
mixed workload, stopped, reopened for HTTP verification and stopped
again. Four workers ran the [offline utility](../../local-journal.md#import-a-stopped-sqlite-drive)
on the private drives. Each copy received a new volume ID. A third
server checked every live file and missing path using the same
client credentials. The runner checked the original files' SHA-256
digests before and after the copy and the new owner fence on release.
The times cover the copy workers and their checks. They exclude
hashing the sources and the third HTTP service.

| Source | Cycles per client | Copy time (s) | Output packs (MB) | Output logs (MB) |
| --- | ---: | ---: | ---: | ---: |
| SQLite WAL | 12 | 16.21 | 158.11 | 8.19 |
| SQLite WAL | 216 | 18.41 | 158.11 | 8.19 |
| Journal | 36 | 12.13 | 158.11 | 8.19 |
| Journal | 216 | 12.18 | 158.11 | 8.19 |

Each 1,000-drive copy preserved 8,800 blocks and 154,009,600 bytes
of live payload. At 216 cycles compaction cut the total logical
block file length by 96.35%, from 4,335,616,000 to 158,105,600
bytes. The output includes one 4 KiB header per drive. These
numbers measure file lengths. A filesystem may allocate more
or fewer bytes. The original directories remained on disk.

Including four preliminary runs with 32 drives, this series checked
1,444,608 timed requests, 4,128 cold source reopens, 4,128 copied
drives and 37,152 expected denials across all three processes. The
first two preliminary runs used `journalcopy`. All remaining runs
used `journalguard` and supplied the recorded volume IDs to the
third server. See [verification and cutover](../../local-journal.md#verification-and-cutover)
for the manual steps on a stopped service.

### Interruption, isolation and resource use

The [restart runs](journal-recovery.csv) verified 2,724,000 mixed
replies and reopened 8,000 drives. The two short checks `jci` and
`jciguard` added 32 writers to drive zero for 128 extra PUTs
each. The `jall` run tried each of 1,000 credentials against
each of the other 999 drives. All 5,994,000 requests across
three methods and two server lifetimes were denied. The other
seven runs checked 42,000 further denials.

For `jpartialpaced`, send just the first 64 KiB of an announced
128 KiB PUT. Wait for an on-disk block, then kill the server. The
previously acknowledged marker survived. In two other tests, kill
the server during 1,000 simultaneous PUTs, then reopen after lease
expiry. These tests used a 30-second lease and forced streaming
for bodies above 16 KiB. Kill after 250 replies. Continue reading
complete replies already in transit. An acknowledged write requires
a success status and the correct byte count.

| Prior cycles | Acknowledged and verified | Unconfirmed, full data | Unconfirmed, absent | Partial or corrupt |
| ---: | ---: | ---: | ---: | ---: |
| 12 | 410 | 4 | 586 | 0 |
| 216 | 432 | 6 | 562 | 0 |

In the longer burst test all 1,000 leases had already renewed.
Separately, a 432-cycle run (`jrenew`) continued through a normal
heartbeat on every drive. It completed 1,296,000 requests in 41.43 s
at 31,279/s. Peak samples showed 4,012 open file descriptors and
649 MiB of resident memory. Across the fleet the block files
occupied 8,493,875,200 bytes. None of these runs has a paired
original measurement.

### Writers sharing a local journal

The [writer trials](journal-writers.csv) compare the original
defaults with the updated journal, without a RAM cache or page
reuse. Each of six pairs used 1,024 random 128 KiB PUTs from
1, 8 or 32 persistent connections to one drive. Alternate which
server starts first. Rotate the writer counts between trials.
Verify each file and reopen it from a new process. The table
shows medians on macOS. For these measurements each writer
overwrites a separate path.

| Chunk | Writers | Original PUT/s | Journal PUT/s | Original p99 (ms) | Journal p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 16 KiB | 1 | 272 | 1,201 | 4.91 | 1.06 |
| 16 KiB | 8 | 831 | 2,104 | 15.22 | 4.28 |
| 16 KiB | 32 | 1,211 | 2,149 | 45.54 | 17.63 |
| 64 KiB | 1 | 691 | 1,348 | 1.89 | 0.86 |
| 64 KiB | 8 | 1,674 | 2,254 | 6.49 | 4.86 |
| 64 KiB | 32 | 2,454 | 2,330 | 22.34 | 16.45 |
| 16 KiB | 32 + 4 readers | 1,013 | 1,942 | 53.46 | 19.25 |

At 32 writers and 64 KiB chunks the original had higher throughput
in **all six pairs**, by 5.3% at the median. Journal PUT p99 was
lower in five. With 16 KiB chunks the journal improved both metrics
in all six. The four additional readers checked separate 64 KiB
files. Median GET rate rose from 2,553 to 7,952/s. Their GET p99
fell from 5.37 to 1.78 ms.

The last test used one path for all 32 writers and four readers.
On the original server each reader stopped on an HTTP 200 carrying
128 KiB that did not equal **any** complete version (24 failures in
six trials). This made the command exit with status 1. Those rows
omit latency and throughput, including the PUT metrics. The updated
server passed all six trials and verified 23,577 timed GETs. Its
median rates were 1,204 PUTs/s and 4,619 GETs/s. The p99 values
were 30.56 and 1.15 ms respectively. All 96 trial processes
published the expected final files, including the single last
complete version on the shared path. The restart processes verified
1,380 files.

### Capacity and interrupted writes on local journals

The [capacity checks](journal-limits.csv) limit drive zero without
filling the host disk. Start with a header and 32 small, live blocks.
Set `block_max_bytes` to 139,263 bytes, one byte short of another
page. Replace 32 different files simultaneously with 128 KiB bodies.
Test 16, 64 and 128 KiB storage chunks, then repeat in reverse order
with a RAM cache. On each pass the runner verifies the old data before
and after restart, removes the cap, writes the new data and checks it
after another restart. It verifies the identity and released writer
fence of every drive after each of four shutdowns.

In all 18 completed cases, all 576 rejected writes returned
HTTP 507. All 6,366 writes to other drives succeeded. The runner
checked 25,536 released volumes and 54 denials with a different
drive's token. Twelve cases used 32 volumes and six used 1,000.

The first attempt completed the three uncached cases at 1,000
drives. During the fourth case a local client could not open another
connection (macOS error 49). Two immediately following interruption
tests also failed to establish connections. Neither produced a timed
result. The rerun used fresh stores and left at least 26 seconds
between starts of capacity cases. The delay is outside request
timing. No OS socket settings changed.

The [short writes](journal-faults.csv) use a separate file-size
limit on a temporary child process, independent of `block_max_bytes`.
The OS interrupted five pack writes and five log writes at a 64 KiB
boundary plus 1, 39, 40, 97 or 4,095 bytes. Two additional cases
interrupted metadata publication after 12 successful PUTs, with a
97-byte or 4,095-byte final fragment. In each case readiness became
503, a neighbouring volume kept serving, and restarting after lease
expiry recovered the acknowledged contents. A new write survived
a second restart. These tests cover short writes and process restart.
They do not simulate loss of volatile disk caches.

The `journalguard` release returned 413 for all twelve failed
PUTs. In the two interrupted publication cases a subsequent GET also
returned 413. This was a host storage limit. A smaller request could
hit the same failure. The updated provider maps a host
file-size limit to HTTP 507. The [four repeat cases](journal-storage-status.csv)
returned 507 on all affected PUTs and on both GETs after interrupted
publication. A heartbeat made readiness fail and healthy volumes
kept serving. Sixteen drive reopens checked recovery and subsequent
writes. These four cases used append-only blocks to isolate the
change in status.

### Choosing the page reuse interval

[These 12 runs](journal-reuse-settings.csv) used the macOS
`journalreuse` release, 1,000 drives, 72 equal-mix cycles per client
and a three-second active window. Each of the four cases ran three
times, changing the order between rounds. All 2,592,000 responses,
12,000 drive reopens and 72,000 expected denials passed. The rows
show medians, except for the slowest run and largest block file.

| Scan after | Mixed ops/s | Slowest run | Active ops/s | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) | Total packs (MB) | Largest pack (KiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Append only | 36,419 | 34,305 | 37,596 | 98.19 | 6.81 | 55.05 | 1,563.44 | 10,372 |
| 64 KiB | 38,892 | 35,592 | 38,228 | 83.47 | 7.97 | 45.07 | 249.45 | 1,284 |
| 256 KiB | 38,458 | 38,046 | 38,419 | 84.20 | 7.68 | 47.88 | 413.70 | 1,412 |
| 1 MiB | 38,304 | 36,960 | 38,317 | 81.69 | 8.26 | 49.69 | 668.88 | 2,180 |

The 64 KiB interval used the least space. It also had the highest
median throughput and the largest spread among the reuse cases.
The 256 KiB interval had the best minimum rate, the lowest GET p99
among reuse cases and kept all volumes below 2 MiB. This was the
choice for the paired comparison. The 1 MiB interval used a 4 MiB
limit, the others used 2 MiB and the append-only case had no cap.
All caps left headroom. A setting chosen for eight paths per client
may be too small for volumes with many live files.

### Switching between journal versions

The [compatibility checks](journal-reuse-compatibility.csv) alternated
the `journalguard` and `journalreuse` servers on 32 and 1,000 drives.
They ran twice, with and without a RAM cache. Give every volume a
36 KiB limit, one header and eight 4 KiB pages. Fill the volume on
the earlier server, keep one file and delete the other. Record the
volume IDs. A new PUT fails with 507 because this version can only
append.

The updated server reopens the same volume with a 4 KiB scan
interval. It uses the free pages for 24 PUT, GET and DELETE cycles
and leaves a new file. Start the earlier server again. It reads the
new file and rejects another write at capacity. The updated server
replaces the file. A final start of the earlier server verifies it.
At every stage check another drive's token, the retained file,
volume IDs, block file hashes, writer fences and lease release.

Across 8,256 drive reopens the block files never grew. All 53,664
writes with reuse succeeded. The earlier server returned the
expected 4,128 capacity errors across the two full-volume checks.
All 10,320 negative credential checks passed. The original SQLite
server does not understand either journal. This test uses two
versions of the journal provider, with separate configurations.

### Interrupted writes to reused pages

In the [reuse tests](journal-reuse-faults.csv), write two distinct
128 KiB versions and retain the second. Stop, then reopen with an
OS file-size limit on the child process below the end of the file.
Attempt to overwrite the retired version. The host can interrupt this
write even though the file need not grow. Compare the changed bytes
with the exact prefix of the new data. The 4 KiB header and the
second, live version must be untouched. Check readiness after a
heartbeat and read the original live file again after restart.

Use a second series to interrupt the metadata log while repeatedly
overwriting a 200-byte file. The initial test ceiling of 64 KiB
plus 97 bytes stopped the log after only two acknowledged writes.
This failed the probe's minimum of seven before its restart checks.
The complete series uses a separate 256 KiB log ceiling so the block
file must reuse pages repeatedly before the OS interrupts publication.
The pack cases keep the 64 KiB ceiling. Both series add the same
1, 39, 40, 97 and 4,095 byte offsets as the earlier short writes.

All five interrupted pack writes changed a prefix of the retired
block, from 61,441 to 65,535 bytes. All five interrupted metadata
writes followed 12 acknowledged marker versions. Each case returned
507 on the failed PUT and 503 at readiness. The neighbour stayed
usable. The last acknowledged version and the subsequent replacement
both survived restart. There were 60 verified drive reopens.

## Local storage experiments

The [first prototype](storage-pilot.csv) used the same `drive_load`
as the release repeat, 36 cycles, the mixed sizes and eight paths
per drive, full GETs, no block cache and a two-second active window.
The three initial runs are separate from the 40-run comparison that
followed them. In each trial the server reopened all 1,000 drives
and the client checked contents and access again. All 4,644,000
timed requests, 43,000 reopens and 258,000 expected denials passed.
The diagnostic macOS executable had SHA-256
`d529c47139d3defc5127bf8ca766f6d873761009c550118fd571424cc5b1cad4`.

* `sql` used the two SQLite databases with WAL and full synchronous
  commits. `DATA=1` substituted a private immutable block file with a
  SHA-256 digest in every block reference and a POSIX fsync per put.
  `FRAMES=1` also moved metadata to a separate checksummed journal
  with a full namespace and a POSIX fsync on each change. The
  prototype used temporary file extensions to select stores.
* `METAS`, `WRITES` and `READS` limited simultaneous blocking tasks
  for metadata, block writes and block reads. The starting limits
  were 5, 4 and 4. A larger limit could also mean many more open
  threads. The `journal12` trials used 128 threads at the median.
* `META_PAGE` is the SQLite metadata page size in KiB. `PACK` encoded
  attributes (1) or attributes and extents (2) as JSON sequences.
  `DEAD` is the cleanup threshold in rows. `DENOM` sets the maximum
  update size as a fraction of the starting document, 1 for up to
  the full size. `SLIM` removed revision from the authority index.
  These were isolated metadata experiments.
* Byte columns are logical lengths after client verification, before
  the first shutdown. Page sizes apply only to SQLite files.
  The rows labelled `local` used no SQLite files. The storage guard
  column only indicates the SQLite option in the configuration.
  File counts and lengths were checked separately for both prototypes.

The first and second halves of the 40-run sequence mirrored each
other. Host throughput varied even at fixed settings. Use the
[release comparisons](../../request-performance.md) for speedups
against the original server.

## Storage worker experiments

The [second prototype](storage-workers.csv) kept the same workload
and fsync points. It used a one-second active window because some
clients could finish in under three seconds. There were three smoke
runs, then 23 runs in each direction. The checks covered 5,292,000
timed requests, 49,000 drive reopens and 294,000 expected denials.
The diagnostic macOS executable had SHA-256
`93cf41131367305b09902f6c59d4a275c4a068a572cbe6043b2b5fe958a1f6ab`.

* All trials used private journals and block files. `DELTA=1` logged
  changed inodes. `PAD=1` rounded the log records to 4 KiB.
* Without `POOL` a semaphore limited blocking tasks on the Tokio
  runtime. `POOL=1` kept separate workers for metadata, block writes
  and reads (5, 4 and 4 unless overridden). `POOL=2` put metadata
  and block writes on the same workers. `POOL=3` put reads there too.
  `WRITES` sized the shared pool in the last two cases. `Q` was the
  queue capacity, normally 1,024.
* The cache cases allowed 1 MiB and 16 entries per drive and used
  128 KiB HTTP reads. The remaining cases used 64 KiB reads with
  no optional block cache. All these trials used 64 KiB file chunks.
  CPU columns show processor seconds per second over the sampled
  interval. They include kernel time, which is also shown separately.
* `journal` was the repeated full-snapshot control. The two
  `incrementalpool` runs reached only 13,589 and 12,217 operations/s,
  with PUT p99 over 790 ms. Even a fixed choice of workers and
  record format produced different results in the two directions.
  The production provider has its own file format and recovery
  checks. Use its paired runs to assess the throughput target.

## Earlier HTTP comparisons

For the main HTTP comparisons in [http-runs.csv](http-runs.csv), filter
`suite` to names beginning with `guard ` and to `initial 20 seconds`.
These are 71 original and 149 updated trials. They verified 16,426,656
timed operations and 142,960 drive reopens. Each client also attempted
three operations on its neighbour's drive before timing and again after
restart, for 857,760 expected denials. Each trial completed the data
checks. The 32-drive mixed-size comparison missed the 5× throughput
threshold. [http-summary.csv](http-summary.csv) retains the individual
pair pass counts alongside the medians.

The original build used `d472ed845cce85aa1d4822f14adbad86b5656f67`.
These SHA-256 digests identify the local release executables used for
those comparisons. Rebuilding on another host can change them.

| Binary | SHA-256 |
| --- | --- |
| Original CLI (`head`) | `340a5745b34d53da6520d0523a2bbc0a94c66c2d83a799e4dca4214320081c48` |
| Updated CLI (`guarded1`) | `66ae99bba02e1ab366064e3e53dc407ffe4257a7f99c19b45b56db060da2d12a` |
| Workload client (`drive_load`) | `562f2d5019c9843d0b2202d7c8e3a11b4edb6e02803074804cbaae1284d585d8` |

## Request mix

[Request mix trials](request-mix.csv) cover 80 additional runs, 9,295,296
timed operations, 49,184 drive reopens and 295,104 expected cross-drive
denials. Each client used its own token file and drive. Repeating groups
of ten clients had seven 4 KiB, two 16 KiB and one 128 KiB payload sizes.
The chunk size was 64 KiB throughout.

- `cycle32`, `cycle256` and `cycle1000` did six GETs on distinct files
  per PUT and DELETE, on eight paths per drive. Each suite ran the
  three profiles in all six orders. `before` uses the original CLI
  with its defaults, `after` the updated CLI with its defaults, and
  `wal` the updated CLI with WAL explicitly enabled.
- `cycle1000wal` ran the same 75% read workload in four alternating
  pairs on drives already using WAL for both builds.
- `even1000` repeated the 1,000-drive test with one GET per PUT and
  DELETE, using all six orders. `active_min` and `active_max` give the
  smallest and largest number of verified responses per client during
  the first three seconds. Window fields are blank for shorter tests.

These trials used the original CLI above, an updated build with the
root-rename guard (`recheck`) and a client with configurable reads per
cycle. The following SHA-256 digests distinguish the new binaries.

| Binary | SHA-256 |
| --- | --- |
| Updated CLI (`recheck`) | `9e75198ffa592ddc1419cc0e52b2113a2481bd61a925038ac719cc9c6d98c1da` |
| Workload client (`drive_load`) | `8b8b6fb0f5bdb8ad26b6725fb990261c9d6ffab440d1efdfbb3a32d256a120b4` |

### Release comparison with the updated listener

The [52 macOS trials](final-mix.csv) used the `accept` release
described below. All 7,800,000 requests, 52,000 reopens and 312,000
expected denials passed. Each per-trial log record matched the
corresponding entry in the final benchmark report. The
[release comparison](../../request-performance.md#release-comparison-with-1000-private-drives)
reports rates, latency and client progress.

- `atomiceven` and `atomicreads` compared original defaults, updated
  defaults and updated WAL in all six orders. Use 36 cycles with one
  read or 24 cycles with six reads respectively. Each cycle also has
  one PUT and one DELETE.
- `atomicsame` and `atomicreadsame` used four alternating pairs with
  `--existing-wal` in place of `--wal`. Both profiles started with WAL.
- All used `--clients 1000 --files 8 --token-files --fresh-checks
  --setup 32 --client-times --active-seconds 3`, mixed sizes and
  64 KiB chunks. The harness spaced whole trial starts by at least
  21 seconds. No pauses were added to individual requests. Ratios
  within each row are against the original in the same numbered trial.
  A client's finish time is measured from the common start.

## WAL diagnostics

The [cost breakdown](wal-costs.csv) and [one-frame read trials](wal-reads.csv)
use the mixed file sizes, 64 KiB storage chunks, 1,000 private drives,
32 simultaneous starts and eight rotating paths. The equal mix ran
54 cycles per drive. The 75% read load ran 36. All servers enforced
distinct active tokens. Each trial checked its neighbour's credentials
and all returned data. Both SQLite providers used full synchronous
commits and WAL. Trials with two SQLite providers restarted the server
and repeated the checks.

- `mem` uses the memory filesystem. `splitmem` uses a split store with
  both providers in memory. `meta` and `blocks` put the named provider on
  SQLite and keep the other in memory. These controls have no restart.
  `wal` puts both on SQLite. `cache` adds a per-drive RAM cache limited
  to 16 blocks and 1 MiB to that configuration.
- The server and load generator ran on the same macOS host. Each CPU
  sample used `ps` on just those two processes about every 250 ms.
  The columns ending in `_cores` divide the change in CPU seconds by
  elapsed time between the first and last samples in the timed interval,
  excluding a 300 ms margin at either end. `sample_s` records that span.
  `peak_kib` is the largest RSS seen within the sample. `rss_kib` is
  the server's RSS after the load generator exited.
- Each consecutive pair in `wal-reads.csv` uses the same settings.
  `strict` includes the active token check. `oneshot` adds one-frame
  reads. The read size column is the HTTP limit. It does not change
  the on-disk layout. Each row represents a fresh server and client.
- The [SQLite worker trials](wal-workers.csv) used `strict` with
  36 cycles per drive on the equal mix and 24 with 75% reads.
  All 28 runs completed restart verification. Each combination of
  worker count, cache and request mix ran once.
- The [Tokio worker trials](wal-runtime.csv) varied
  `TOKIO_WORKER_THREADS` on the server alone. The client used the
  default runtime throughout. Each server had eight SQLite workers,
  the block cache and a 128 KiB HTTP read limit. Each mix used the
  same cycle count as the SQLite worker trials. The first and last
  runs of each mix used ten runtime workers as a check on variation.
- The [SQLite layout and checkpoint trials](wal-layout.csv) used
  the same settings with the normal Tokio runtime and a diagnostic
  build of the updated server. In `overrides`, `META` and `BLOCKS`
  name the databases. `PAGE` sets the page size in KiB on a new
  file before enabling WAL. `MEAN` sets the centre of the automatic
  checkpoint range in pages. Each database used its path hash to
  select a value from 75% through just under 125% of that centre.
  The build verified the requested page sizes, WAL and
  `synchronous=FULL` on both opens. Each non-default combination
  ran once per mix. The 62 runs completed 9.3 million timed requests
  and verified all 62,000 drive reopens.
- The [in-memory split-store trials](wal-memory.csv) compared the
  previous block allocation (`oneshot`) with allocating only the pages
  in use (`sparse`). Each consecutive pair holds the workload constant,
  alternating order across pairs. No drive was reopened in this test.
- The [HTTP routing trials](wal-routing.csv) compare `oneshot` with
  `routes` using 64 KiB HTTP reads. The latter borrows unescaped URI
  segments and the drive and server configurations, and cancels a
  blocked one-frame read on shutdown. There were two pairs per mix
  and cache setting, reversing the order for each second pair.
  All 16 trials used persistent drives and verified data after restart.

| Binary | SHA-256 |
| --- | --- |
| `strict` | `ed43f021c3cd7a415aa60b8e82f3f240e9c166cb1c762f5886c1833bd998812d` |
| `oneshot` | `5d0fa2b3a589aa7333ecb38ff3b8c26e8bee1959a7685294cf45d27775782b3a` |
| `sparse` | `5a3bef2d4e913885e0970bdbc5824d77ab5607ae40de22686b146fa4df7ac572` |
| `routes` | `194079f1ad34ca52bcbe0948fe51c369ba095a89ce9606a5d83452f562577414` |
| `tuner` | `2b6c1f13bf231a5eb52a077e083eb66ef00dd84b1889adb5d65d675ea5395233` |
| `tuner2` | `f71fcc06b7c87754ef9390bb6c80a8798596d68d851ab0e8f47293cc5e6dade5` |
| `hotmap` | `ae8cd250d9d866dc67b8e125cdd55f4a04816b2eb592ef73b4fdbf514f564502` |
| `drive_load` | `8636a90d995f1d28c9e9585c3f18763d108e4e3ebe8a4b5d753a7cc70fe9b1c6` |

### Timing SQLite file operations

Join [the 24 timed runs](wal-timing.csv) to their [SQLite file calls](wal-file-calls.csv)
by `suite` and `seq`. These used a separate macOS diagnostic binary
(`tuner2`) with the same mixed sizes and two SQLite files per drive.
Each run checked the journal mode and full synchronous commits on all
opens. Rollback here uses the updated server and TRUNCATE journals.
`wal15timing` checks the counters on both mixes. `wal15elapsed` varies
duration and journal mode. `wal15timepairs` repeats six configurations in
reverse order. All 6,420,000 operations, 24,000 reopens and 144,000
credential denials passed.

The diagnostic build timed the SQLite VFS methods on each thread. It
grouped calls by the 100 ms wall-clock interval in which they ended.
The estimate of the timed interval used the client's launch time,
reported setup and warmup duration, then elapsed time through its last
reply. Totals include only whole windows at least 100 ms from either
edge. `*_worker_s` sums call durations and `busy_workers` divides this
sum by the window span in seconds. The first and last rates cover up to
five seconds each. Read and write sizes count bytes requested at that
interface, which can differ from the physical I/O. These are instrumented
runs and are separate from the release comparison.

The diagnostic also recorded individual calls lasting at least 10 ms.
`slow_*` and `max_*_us` for these calls include only intervals fully
inside the estimated timed phase. A zero maximum means no qualifying
call. `stalled_workers_us` measures wall time during which **all seven**
workers that issued syncs were simultaneously in these slow sync calls.
The eighth worker is reserved for reads. Each thread's intervals were
checked for overlap before counting concurrency. The [report](../../request-performance.md#where-the-long-write-stalls-occurred)
compares the short and long runs.

The [separate tuning runs](wal-knobs.csv) used `tuner` with 128 KiB HTTP
reads. Six reads per cycle used the 1 MiB cache. One read per cycle
used no block cache. Each mix had a control at each end. Order of the
12 other settings reversed between mixes. `DENOM` is the denominator of
the fraction of the base namespace size that can be logged as changes
(normally four). `CACHE` values are in KiB. `HTTP_BUFFER` is the HTTP/1
maximum buffer size in bytes. `WRITEV` disables or forces vectored
writes. `NO_POOLED_WAIT` skips the short wait for grouped reads.
All 4,200,000 operations, 28,000 reopens and 168,000 denials passed.

### WAL on one busy drive

The [first trials](wal-writers.csv), [page sizes and checkpoints](wal-writer-pages.csv)
and [repeat with four payload and chunk combinations](wal-writer-sizes.csv)
use the 32-writer workload in `scripts/serve-http-e2e.py`. One macOS
server with two SQLite databases ran at a time. The diagnostic build
enabled WAL with full synchronous commits. Trials within a suite and
pair used identical random payloads in a fresh store each time.
Order reversed between successive rounds. The four background readers,
when enabled, fetched the smaller of 64 KiB and the PUT size. The
354 runs verified 393,216 PUTs, 162,143 timed GETs and the last bytes
of all 11,328 files after restart.

- `BLOCKS_PAGE` and `BLOCKS_CACHE` are in KiB. `BLOCKS_MEAN` is the
  exact automatic checkpoint threshold in pages for this single drive.
  `WRITER_KB` caps grouped block writes and `MIXED_KB` changes that cap
  under reader contention, both in KiB. `NO_POOLED_WAIT` skips the
  short wait to group reads. These were diagnostic settings only.
- `blocks_db`, `meta_db` and the WAL sizes were sampled just before
  shutdown. `*_closed` sizes are after clean shutdown. Sizes are in
  bytes, latencies in ms and rates in operations per second. Each ratio
  divides the observed value by the same pair's `default` control.
  See [the comparison and reproduction commands](../../request-performance.md#sqlite-block-pages-with-32-writers).

## Capacity failures

The [SQLite capacity trials](sqlite-capacity.csv) use the regular
release for setup, recovery and readback. Only the failure phase
uses a diagnostic build. It sets `PRAGMA max_page_count=1` on the
existing connection to `blocks-0.db` just after selecting its
journal mode and before opening the schema. SQLite returned the
existing page count of four as the effective ceiling. Each PUT
attempted to replace a small file with one 128 KiB block.

`quota0` and `quota1` compare the original and revised error
mapping on the pooled server. Each ran rollback, WAL, WAL and
rollback in order, with eight workers. In the first eight trials
the 32 writers on drive zero started with independent writers
on the other 31 drives. The four `quotatestlarge` trials repeated
the revised mapping with 999 other drives. The uncapped server
was `routes` in the first eight trials and `fleet` in the last four.
In each trial the client checked the failing HTTP codes and
the absence of a retry delay header. It also checked one denied
PUT from another drive. All three checks of the stopped block
database per trial passed `quick_check`.
See the [failure results](../../request-performance.md#running-out-of-space-on-one-drive).

| Diagnostic CLI | SHA-256 |
| --- | --- |
| `quota0` | `f9cd197d554adbb384bbbd5deacb282f328f813a4c687bbc9434833f60174980` |
| `quota1` | `e60cd392a63ae135163202a63e4fbb988eccbb89be58488cd39101e82539b50d` |

The [six release trials](fleet-capacity.csv) used `fleet` for every
phase. Each used 1,000 drives with both isolation checks, eight
SQLite workers and four concurrent opens. The journal and block
page settings were rollback with 4 KiB, WAL with 4 KiB and WAL
with 16 KiB, then the reverse. The test started with four pages
on drive zero. For the failure phase it set `sqlite_block_max_bytes`
on that drive to one byte below five pages. The database stayed
at four pages. On reopening without the setting, all 32 original
files were present and all 32 replacement PUTs succeeded. Another
restart verified the replacements. The 5,994 independent PUTs
all succeeded and `quick_check` passed on 12,000 databases.

## Startup and setup

The macOS builds that group schema changes and open fresh sockets after
seeding have these SHA-256 digests.

| Binary | SHA-256 |
| --- | --- |
| Updated CLI (`atomic`) | `0934d8600c4550095254d24a1add3e9e0c399066b4802832df71646f8bf88dfb` |
| Workload client (`drive_load`) | `eec75ddf15251b7441b17e676b3989a538293700a87da2a2cd5dfa0cf1321e9f` |

For the follow-up runs, `accept` uses the [updated listener](#repeat-connections).
Its release CLI has the same SHA-256 as `pool`. The new client
(`8636a90d995f1d28c9e9585c3f18763d108e4e3ebe8a4b5d753a7cc70fe9b1c6`)
counts verified denials and reports time to the measurement barrier.
The macOS workspace run passed 2,284 tests with 205 ignored. Formatting,
Clippy with warnings denied, the SQLite matrix, 14 Python tests and 50
HTTP end-to-end checks passed. Sixteen repetitions of 13 listener tests
and the CLI rejection-counter test passed. With observability enabled,
23 SDK tests passed with two ignored. All 36 HTTP integration tests
with OTLP enabled passed.

The [macOS opening trials](opening.csv) used the newer client, eight
SQLite workers, 1,000 drives, eight paths, separate token files,
64 KiB chunks, mixed file sizes and four cycles. Each pair alternated
`recheck` and `accept`. These builds differ in schema initialization
and the listener. The earlier build already used the worker pool.
The 16 runs verified 192,000 operations, 16,000 drive reopens and
96,000 expected denials. `startup_s` runs through readiness on new
files, `restart_s` through readiness with the existing files.
`pre_measurement_s` is separate and includes `setup_s`, fresh
connections and access checks before the timed load.

The [startup concurrency experiment](opening-width.csv) used the same
file sizes, client binary and worker count with both private-drive checks
enabled. A diagnostic build (`startup1`, SHA-256
`9c1222f3f32b707f5b86a948f94d7430e8301af4712cd56dae7b51c43c034c48`)
opened groups of 1, 2, 4, 8 and 16 drives, first in that order, then in
reverse. The group size could exceed the number of SQLite workers in
this experiment. It affected startup only. The test verified 240,000
timed requests, 20,000 drive reopens and 120,000 expected denials.
`initial_gain` and `reopen_gain` compare time to readiness with one open
at a time in that trial and journal mode. `reclose_s` times shutdown
after restart. Larger groups could take longer to shut down. For WAL,
median time to create the drives fell from 2.77 s to 2.13 s at two
and 2.10 s at four. At 16 it climbed to 2.48 s and the first shutdown
took 2.45 s, up from 1.71 s at one.

The [release check](opening-release.csv) used the same settings with
the `fleet` release and `http.sqlite_open_parallelism` at 1, 2 and 4.
It ran all six orders of these values for each SQLite journal mode.
Each run used 1,000 drives, eight SQLite workers, four cycles per drive
and both private-drive checks. All 432,000 timed operations, 36,000
reopens and 216,000 expected denials passed. The smallest paired
speedup from 1 to 4 was 1.26× on new databases and 1.33× on reopen.

Two checks reproduced failures outside the timed interval.

- With a malformed block authority or version table and each journal
  mode, both servers rejected the database. In all four cases `recheck`
  left additional schema objects in the incompatible file. The updated
  build left the original list of objects unchanged. Every file passed
  `PRAGMA quick_check`. This checks schema changes within a single
  database. Selecting WAL still changes the file's journal mode and
  other databases can open successfully before one fails.
- To reproduce an idle close, use 256 drives, a setup limit of one,
  4 KiB payloads, eight paths, 64 KiB chunks, WAL and a 500 ms HTTP
  timeout. Both clients used `--fresh-checks` against the same updated
  server in two alternating pairs. Both old clients lost the socket
  before the first cross-drive check. The new clients spent 1.22 and
  1.30 seconds seeding the drives. Both verified 3,072 operations over
  four cycles, then all 256 drives after restart. Neither timed run
  reconnected or retried a request.

## Repeat connections

[Listener trials](listener-bursts.csv) record all 228 runs in 22
macOS suites. The 169 complete trials verified 1,182,000 timed operations,
9,600 extra PUTs and 75,000 drive reopens. All 59 incomplete runs reported
connection resets. Their operation and reopen counts are zero because the
client could not confirm the entire run. `setup_failures` is the number
of clients reporting an initial setup failure when the client collected
them all. Later GET checks fail on the first error. The accept and
rejection columns count reported events. Some early builds could miss
an event between the last poll and shutdown.

- `hot` used 1,000 private SQLite drives with WAL, mixed sizes, eight
  paths, separate token files and `--fresh-checks --cycles 4 --hot-writers 32`.
  The earlier client opened one persistent connection per mixed client
  for the negative checks and timed operations, plus fresh connections
  for setup and readback. Restart used two more groups. Set `--setup`
  to the width in the row. `warm` used the same drive IDs and credentials
  with memory storage, one cycle, three paths and one connection per
  client, without restart or extra writers.
- `atomic` already used eight accept tasks on the Tokio runtime. `pool`
  gave four of the loops dedicated threads. Its CLI digest was
  `698529e94e7518b1eef88d1105c2aa159334bd18f68c9bce1b3588fca0404b50`.
  Both used the client listed under [startup and setup](#startup-and-setup).
  The [paired comparisons](../../request-performance.md#reconnecting-1000-http-clients)
  are `startsrun`, `startsrun2`, `startssteady` and `startsrun1`.
  `TOKIO_WORKER_THREADS` was set only on the temporary server when the
  thread count was specified. The load generator kept the default.
- Other builds were experiments. `deferred` moved socket setup to the
  connection task, `raw` also deferred registering each socket with
  the runtime and `batch` let accept tasks drain larger bursts. `thread`
  gave one accept loop a dedicated thread. `duo` and `queue` combined
  four dedicated threads with deferred setup and deferred registration
  respectively. The latter had 173 clients fail setup in one run.
  The server reported six accept errors and no connection-limit events.

Before these suites, two simultaneous starts during a build lost 63
and 99 clients on the first PUT. In a separate unpaced memory test,
five trials passed before the client ran out of local socket addresses.
Three more trials reported OS error 49 and the next readiness probe
failed with the same error. These diagnostics are outside the CSV.
Subsequent tests spaced the starts of separate trials by at least four
seconds for memory or 21 seconds for SQLite within each suite. No
individual request was retried.

After this series, the same `pool` server and the newer `drive_load`
failed one more macOS trial with `--setup 1000 --hot-writers 32`.
94 of 1,000 clients failed setup. The first reported failure was a
connection reset on the first marker PUT. No timed workload ran and
this additional failure is outside the 228-row CSV. The [same
eight-path test with 32 simultaneous starts](restart.csv) completed
12,000 mixed requests and 128 additional PUTs. The server reopened
all drives and the client verified all 32 writers' files.

#### More simultaneous starts with WAL

The [next 81 trials](listener-repeat.csv) used the newer client,
separate token files and the same three profiles in each suite.
The 1,000-at-once tests used all six orders, twice for memory.
The 32-at-once control used one rotation through three orders.
Each memory success verified 3,000 timed requests. SQLite successes
each verified 12,000 requests, 128 additional PUTs, 1,000 client
reopens and all 32 extra writers' files after restart. All storage
tests here used full synchronous commits with WAL.

| Diagnostic build | Difference | CLI SHA-256 |
| --- | --- | --- |
| `waves` | Four dedicated accept loops and four on the runtime | `20c5193153fa5bd1af925bd7490c790ca84d6dce5be6ebb2b0d25584fdb5b4f1` |
| `surge` | Also pause a first request for 2 ms if the connection count grows by at least eight during a yield | `696d0f3aab845f26087cedbb4ea3705d6527723e5d3224a2cd9121134598d578` |
| `scoop` | Also drain up to 32 available sockets and register the streams on the request workers | `cd6369a6fb30cc69f1c8ef9448cc3cb648245bef0558a67916315643bdacb31b` |

| Setup | Runtime workers | `waves` | `surge` | `scoop` |
| --- | --- | ---: | ---: | ---: |
| 1,000, memory | 1 | 12/12 | 10/12 | 12/12 |
| 1,000, SQLite | 2 | 4/6 | 5/6 | 6/6 |
| 1,000, SQLite | default | 4/6 | 4/6 | 4/6 |
| 32, SQLite | default | 3/3 | 3/3 | 3/3 |

The 70 complete trials verified 534,000 timed replies, 4,608 extra
PUTs and 36,000 drive reopens. The 11 failures reported connection
resets. Ten of them identified a total of 1,656 clients whose
setup failed. Neither introducing a delay nor batching accepts
eliminated the resets.

#### Draining a queue of new connections

The [112 macOS trials](listener-queue.csv) used four balanced orderings.
Each build followed each of the others once in four rounds. These runs
used both private-drive checks, the same client as the preceding table
and no intentional delay after accept. Each SQLite trial used 1,000
clients plus 32 extra writers with full synchronous commits and WAL.
The memory trials used one cycle per client on one server runtime
worker and kept the initial sockets open.

| Build | Listener | CLI SHA-256 |
| --- | --- | --- |
| `widebase` | Same listener as `waves` with updated storage checks | `2ada12082f599f8219887dfbe3cac9aa69ac6af05164b01cd2529d4cb9352e9d` |
| `gather` | After a Tokio accept, take up to 31 more sockets from a nonblocking descriptor and register them in the connection tasks | `093d4ab86b2ed6b8c9e43e5ac333bac3dd0ccc6d2049c47cfbc6e1daf2946ab3` |
| `ahead` | Also try a native accept before waiting for Tokio | `10d7480b3091de55c52f58475a897bedc70632b30e0ae4c2fd412aa0bb66429b` |
| `localio` | Use an independent I/O reactor and take up to 32 sockets per batch | `5f6d3ec207cd8996d586329623187140cfaab6537977c197c27a365e68261d67` |

| Setup | Runtime workers | `widebase` | `gather` | `ahead` | `localio` |
| --- | --- | ---: | ---: | ---: | ---: |
| 1,000, SQLite | 2 | 8/8 | 8/8 | 7/8 | 8/8 |
| 1,000, SQLite | default | 8/8 | 8/8 | 6/8 | 8/8 |
| 1,000, memory | 1 | 8/8 | 8/8 | 8/8 | 8/8 |
| 32, SQLite | default | 4/4 | 4/4 | 4/4 | 4/4 |

The 109 successful runs verified 1,020,000 mixed replies and 9,856
extra PUTs. The SQLite checks reopened 77,000 drives and verified
2,464 extra writers' files. In the three failed runs 771 clients
failed during setup. The first error in each was a connection reset.
One failed run also logged 119 `http_accept_failed` events. The
prototype used that event for stream registration and socket option
failures as well as accept errors. No server reported a rejection at
the connection limit. The control passed all 28 tests, so these
trials gave no reason to change the current listener.

## Directory pages

[Directory walks](directory-pages.csv) compare `widebase` from
[the listener tests](#draining-a-queue-of-new-connections) with
`fleet`. Four pairs per driver alternated build order. Each server
started with an empty drive and a directory limit of 4,096. Sixteen
persistent connections shared the work of writing 4,096 one-byte files named
`entry-NNNNNNNN-list-request`, with the numbers 0 to 4,095 padded
with zeroes and shuffled with Python's random seed 20261215.
The split stores used the same type of storage for both metadata
and blocks. The SQLite stores used WAL and full synchronous commits.

After one warm-up GET of `/v1/drives/pages/entries` on a new socket,
the client walked the directory in pages of 10, 100 and 1,000,
then in a single response. It repeated these four walks in reverse
order on the same socket. A zero `limit` in the CSV denotes an
omitted query parameter. Each paginated walk passed `next_cursor`
back as `cursor` until the server stopped returning it. Times
include decoding JSON, verifying names, parent paths and file types
and checking the order of paginated responses. Across 24 server
starts the 192 timed walks verified 786,432 entries and 21,936
responses. Each walk counted each file once. Setup, tests of
continuation after a deletion, overflow checks and SQLite
`quick_check` after shutdown ran outside timing.

## Block cache

[Per-drive cache trials](drive-cache.csv) include 108 additional process
runs, 8,644,032 timed operations, 46,368 reopens and 278,208 expected
cross-drive denials. Within each suite `before` uses the original build,
`wal` the updated build with WAL, and `cache` the same updated build
with WAL and a per-drive cache of at most 1 MiB and 16 blocks. The
builds and workload sizes match [request mix](#request-mix).

- `cache32`, `cache256` and `cache1000wal` used 75% reads. Only
  `cache1000wal` prepared WAL databases for the original build.
- `cacheeq32`, `cacheeq256` and `cacheeq1000` did equal numbers of
  reads, writes and deletes. The first attempt at `cacheeq1000`
  exhausted a 180 CPU-second process limit during the first original
  trial. That server received SIGXCPU and a client lost its reply.
  No rates from the interrupted attempt are included. The full suite
  reran with a 1,500 CPU-second limit and a 240-second client timeout.

The two paired ratios use the original and updated uncached WAL server
respectively as denominators within each trial. RSS is sampled at the
end of the workload. The [cache comparison](../../request-performance.md#per-drive-block-cache)
reports median rates, latency and memory.

## Endurance

[The 960-cycle run](endurance.csv) used the updated release, separate
credentials, 4 KiB files, eight paths and WAL on 1,000 drives. It
checked 2,880,000 timed operations, 1,000 lease renewals and reopens
and 6,000 expected cross-drive denials. The first-minute window counts
only verified responses. `spread_us` measures the difference between
the earliest and latest client completion times.

In the [resource samples](endurance-resources.csv), `elapsed_s` is
relative to the start of the workload process, including setup and
verification. `rss_kib` is the server's resident memory in KiB. Samples
can miss short peaks. See [memory and shutdown](../../request-performance.md#memory-and-shutdown)
for the reproduction command and [storage after deletes](../../request-performance.md#separate-metadata-and-block-databases)
for the retained block counts.

## Linux

The Linux tests used the same source revisions in an unprivileged arm64
container with loopback only. The local image was `rust:1.95.0-trixie`
(`sha256:ee849643af18f2e4bd646f974802eb0e66ae6071363d2bfbe8c33d7d7dfcb1a1`).
The guest used Python 3.13.5. The container shared a quota of three CPUs,
3 GiB of RAM, no swap, and 4,096 tasks. Each process had a limit of
16,384 open files. Both builds used the locked dependencies offline,
with separate Cargo build directories. The benchmark databases used
the container's writable overlay in the Docker VM.

**Filesystem qualification.** The multi-process SQLite authority tests
reject overlay as an unqualified filesystem. Of 42 initial library test
failures, 40 reported this directly and two saw a different error than
the expected busy result. Running all six library suites again with
`TMPDIR` on the guest's local tmpfs resolved all 42. The same release
passed 364 library tests, four compact-copy tests, 34 HTTP integration
tests, ten Python runner tests and 50 HTTP end-to-end checks. Thirteen
Rust tests were ignored. Only the library rerun used tmpfs. The HTTP
workloads use one service with a single writer lease for each drive.

On the rebuild, 172 of the 174 CLI tests passed on the overlay. The two
tests that enrol concurrent SQLite volumes rejected the filesystem as
expected. All 174 passed when rerun in the same container with
`TMPDIR` on tmpfs. The six library suites used tmpfs from the start.
In total the rebuild passed 578 Rust tests with 13 ignored, 12 Python
runner tests and 50 HTTP end-to-end checks. Tests used tmpfs only for
the CLI rerun and those library suites.

The build with dedicated accept loops also tested the CLI subprocesses.
It passed 626 Rust tests with 20 ignored, 14 Python runner tests and
50 HTTP end-to-end checks. The CLI, subprocess and library tests used
tmpfs. The performance runs used disk-backed files.

[Initial trials](linux.csv) include 27 full runs with 1,318,368 timed
operations, 128 additional PUTs, 9,576 reopens and 57,456 expected
cross-drive denials. This build used an eight-worker pool. Both CLIs
used the same client. The following digests identify the Linux binaries.

| Binary | SHA-256 |
| --- | --- |
| Original CLI | `d76e51413ba72eda7c72b2fc8a12f15eba36fdbe89a0f732c7fdbf2f543f37d5` |
| Updated CLI before grouping schema changes | `6277216dd4131774b6d6b526ae2f9aad7962e4f389b4adb84a19990c58d920c1` |
| Client with fresh final checks only | `69ff4dc708eed66672ff47d0b2df3d9b2912d5f940d7a5fc89d1e08ab6061c73` |
| Grouped schema changes and 64 HTTP workers on Linux | `2e41c2fc5a99121262f31adb256ac46010727a6f18e7f91979c8631915af6ec7` |
| Client with fresh setup and final checks | `d7781e08c5010ee050b0fb2d055c7f1540d5241870dd89fd443788a150579787` |
| CLI with dedicated accept loops (`accept`) | `605e5e3a08d0a7993c2cd27217263f0604d76e2c83edc376f8a75758aa17f6ff` |
| Client counting cross-drive denials | `cf7b0952651b8cddc20a57c073865f9c66b5afd62f8ce6c08d0844046e6bf59d` |

- `smoke` used 1,000 drives and 32 additional writers sharing drive
  zero for four cycles. `equal32` compared the original and updated
  defaults with the updated WAL profile on 32 drives in all six
  orders. `existing1000` prepared WAL for both builds and used four
  alternating pairs of 1,000 drives. All three suites used eight paths
  per drive and the [mixed payload sizes](#request-mix).
- [Two incomplete comparisons](linux-incomplete.csv) used the same
  credentials, payloads and profiles as `equal32`, with 1,000 drives.
  The balanced run did 36 cycles and the 75% read run did 24. Each
  stopped at a pre-timing GET of a neighbouring drive's marker in a
  rollback trial. The first connections had waited for the last
  drives to finish seeding. The server closed idle sockets after 30 s.
  Both failures are labelled `setup_socket_closed` with blank rates.
  The 15 complete runs in these suites verified 1,704,000 operations
  and 15,000 reopens. Only the rounded rates and p99 printed after
  verification were available. The old runner wrote full JSON only
  when all the trials succeeded.
- The current `--fresh-checks` starts fresh connections after setup as
  well as before final readback. It also uses fresh sockets for the
  authorization checks after restart. `--run-log FILE` retains each
  complete record independently. See the [runner options](../../request-performance.md#reproduction).

[Worker counts](linux-workers.csv) cover 28 single trials on the same
Linux binaries. They verified 676,608 operations, 12,816 reopens and
76,896 cross-drive denials. Profile `b1000w64`, for example, used
1,000 drives with WAL and 64 workers. The `r` prefix denotes rollback.
Start from the mixed-size command, omit `--baseline`, `--trials`,
`--active-seconds` and `--require-speedup`, then specify
`--workers`, `--clients` and `--cycles` from the row. Use `--wal`
only for profiles starting with `b`. See the
[Linux results](../../request-performance.md#linux-container).

[Writers on one drive](linux-writers.csv) used the same binaries in
68 runs. They completed 55,296 PUTs, verified 7,404 concurrent GETs
and checked 1,992 files after restart. Use the
[single-drive command](../../request-performance.md#other-checks-and-reproduction)
with the writer count, PUT count and number of pairs in the
[Linux table](../../request-performance.md#linux-container). For
`w32read` use `--writers 32 --writes 512 --trials 4 --readers 4 --read-bytes 65536`.
For `w32samewal` and `w32wal` use `--writers 32 --writes 1024 --trials 6`
with `--existing-wal` and `--wal`, respectively.

[Linux CPU and I/O samples](linux-usage.csv) cover five independent
runs of `accept`, 555,456 timed requests, 3,288 drive reopens and
19,728 cross-drive denials. Use the mixed-size workload and per-row
client, cycle, read and journal settings. The runner sampled the
container's `cpu.stat` and the server's `/proc/PID/stat` and
`/proc/PID/io` every 200 ms. Rates span the first to last sample
between `pre_measurement_s + 2` and `pre_measurement_s + seconds - 2`
relative to client launch. The small process launch delay is included
in that approximation. `peak_mib` is peak server RSS in those samples.
`written_mib_s` uses `wchar`, while the storage columns use
`write_bytes` and `read_bytes`. Server CPU and kernel CPU overlap.
Throttled time is the cgroup's reported duration per elapsed second.

### Choosing journal workers on Linux

The [worker comparison](linux-journal-pool.csv) held the
runtime at three workers. The client and server shared three
virtual CPUs, a 3 GiB memory limit and a writable overlay.
This diagnostic server changed only the journal thread
counts at startup. Each row lists the numbers of readers,
block writers and metadata workers. These are totals across
drives, separate from the runtime. All variants used the
same memory limits for queued block data.

Each trial ran for 36 cycles per drive with the usual
4, 16 and 128 KiB file mix, a 128 KiB HTTP read limit, 64 KiB
chunks, the 1 MiB cache and 256 KiB reuse interval. The second
round reversed the order of the first. Each trial verified
the workload and then reopened all drives in a fresh process.
The table uses medians.

| Drives | Readers | Pack writers | Metadata writers | Runs | Ops/s | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) | All p99 (ms) | Process threads |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1000 | 2 | 8 | 8 | 2 | 3,922 | 1059.89 | 2.35 | 766.06 | 869.06 | 34 |
| 1000 | 4 | 4 | 5 | 2 | 3,300 | 987.47 | 1.95 | 988.07 | 788.27 | 29 |
| 1000 | 4 | 4 | 8 | 2 | 3,897 | 765.32 | 3.40 | 542.24 | 713.61 | 32 |
| 1000 | 4 | 8 | 8 | 2 | 4,286 | 604.35 | 2.75 | 584.14 | 558.38 | 36 |
| 1000 | 4 | 8 | 16 | 2 | 6,711 | 485.86 | 4.96 | 199.48 | 394.43 | 44 |
| 1000 | 4 | 16 | 8 | 2 | 4,370 | 563.41 | 3.27 | 568.53 | 542.66 | 44 |
| 1000 | 4 | 16 | 16 | 2 | 6,333 | 903.56 | 4.25 | 837.01 | 422.11 | 52 |
| 1000 | 4 | 16 | 32 | 2 | 8,536 | 386.15 | 24.52 | 200.30 | 288.51 | 68 |
| 1000 | 4 | 24 | 24 | 2 | 7,206 | 444.02 | 14.36 | 358.30 | 376.15 | 68 |
| 1000 | 4 | 32 | 32 | 2 | 8,026 | 362.76 | 47.09 | 272.48 | 293.38 | 84 |
| 1000 | 4 | 48 | 48 | 2 | 7,074 | 435.09 | 86.56 | 397.99 | 395.55 | 116 |
| 1000 | 8 | 16 | 16 | 2 | 6,516 | 446.13 | 5.53 | 388.10 | 392.28 | 56 |

The mix needs at least two durable metadata changes per
cycle, one for the PUT and another for the DELETE. Under
the same 24-worker budget for writes, eight block writers
and sixteen metadata workers handled **6,711/s**. Reversing
the split gave 4,370/s. With sixteen block writers, raising
the metadata count to 32 gave the highest rate, 8,536/s, and
the lowest overall p99. Its GET p99 reached 24.52 ms, up
from 1.95 ms with the initial four and five workers.

These two rounds verified 2,592,000 replies, 24,000 drive
reopens and 144,000 expected cross-drive denials. Every client
received at least six replies in the first two seconds.
Variation between rounds was large. For instance, startup
for two readers and eight of each type of writer took 4.16
and 7.44 seconds. Both runs contribute to the table.

A preliminary Linux SDK test of concurrent SQLite ownership
correctly refused OverlayFS. We reran its unit-test suite with
a supported local temporary directory. The journal, driver and
SDK suites passed all 56 Rust tests, and the benchmark suite
passed 29 Python tests. The resulting CLI and client matched
the first build byte for byte. Both the benchmark workload
and its restart checks still used the writable disk layer.

The only diagnostic source change was to choose among the
worker counts in this table at process start. The test CLI
had SHA-256 `52662bd5d706935c7c8d61a6cf8bbe14ec13583ee0d614c6206aada221dd2734`
and the load client
`cf7b0952651b8cddc20a57c073865f9c66b5afd62f8ce6c08d0844046e6bf59d`.
The release has no environment switch for this test.

#### Checking the worker counts on a smaller fleet and another filesystem

The [second test](linux-journal-pool-confirm.csv) varied the
two write pools again with four readers. We ran four rounds
with 32 drives and 1,000 drives. Each round included the
original four block writers and five metadata workers.
Successive rounds reversed the order, then changed which
setting went first and reversed the new order. With 1,000
drives, we also measured the first two seconds for each run,
while all clients were still active.

| Drives | Readers | Pack writers | Metadata writers | Runs | Ops/s | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) | All p99 (ms) | Process threads |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | 4 | 4 | 5 | 4 | 3,887 | 20.87 | 1.00 | 16.49 | 17.96 | 29 |
| 32 | 4 | 8 | 16 | 4 | 7,061 | 12.49 | 1.67 | 7.06 | 11.51 | 44 |
| 32 | 4 | 16 | 16 | 4 | 7,519 | 10.71 | 1.80 | 6.80 | 9.93 | 52 |
| 32 | 4 | 16 | 32 | 4 | 7,844 | 11.04 | 2.18 | 7.38 | 10.10 | 68 |
| 32 | 4 | 24 | 24 | 4 | 7,852 | 10.52 | 2.04 | 6.26 | 9.79 | 68 |
| 1000 | 4 | 4 | 5 | 4 | 3,178 | 1128.91 | 1.94 | 1064.80 | 1051.71 | 29 |
| 1000 | 4 | 8 | 16 | 4 | 6,817 | 473.77 | 3.90 | 240.50 | 439.42 | 44 |
| 1000 | 4 | 16 | 16 | 4 | 6,703 | 395.92 | 3.85 | 330.07 | 331.41 | 52 |
| 1000 | 4 | 16 | 32 | 4 | 8,560 | 358.87 | 19.51 | 185.69 | 316.90 | 68 |
| 1000 | 4 | 24 | 24 | 4 | 7,457 | 547.46 | 10.29 | 512.42 | 517.94 | 68 |

Every wider pool improved throughput and reduced overall
p99 against the previous four block and five metadata workers
in all four matched rounds at both fleet sizes on the overlay.
On 1,000 drives the configuration with sixteen block writers
and 32 metadata workers had the best median throughput and
overall p99. In individual rounds its throughput increase
ranged from 2.59× to 2.81× over the previous Linux journal
configuration. Keeping both writer counts at sixteen had
similar median overall p99 and took GET p99 down from 19.51
to 3.85 ms, but also lowered throughput from 8,560 to 6,703/s.

We [repeated four settings](linux-journal-pool-volume.csv)
on a disposable Docker volume with 1,000 drives. This used
the same VM and CPU limit. It changed the path to disk by
avoiding the container's overlay.

| Drives | Readers | Pack writers | Metadata writers | Runs | Ops/s | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) | All p99 (ms) | Process threads |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1000 | 4 | 4 | 5 | 4 | 3,033 | 930.98 | 3.15 | 935.39 | 680.82 | 29 |
| 1000 | 4 | 16 | 16 | 4 | 6,360 | 511.42 | 6.36 | 478.63 | 468.67 | 52 |
| 1000 | 4 | 16 | 32 | 4 | 7,524 | 489.04 | 44.75 | 263.00 | 457.81 | 68 |
| 1000 | 4 | 24 | 24 | 4 | 7,298 | 399.70 | 18.19 | 293.88 | 286.95 | 68 |

On the volume, sixteen block writers and 32 metadata workers
still had the highest median rate, but one round had worse
overall p99 than the previous configuration. With the same
total worker count, 24 of each type traded 3% of the rate for
a 59% reduction in GET p99 and a 37% reduction in overall p99.
The two measurements shared a host. In the last round the
startup time with sixteen of each writer rose to 5.40 s and
throughput fell to 3,508/s. We kept that result. All three
larger configurations still beat the previous configuration
at 1,000 drives in all four rounds on both filesystems, both
for the complete run and for the first two seconds.

The 56 runs on the overlay and the volume verified 3,957,120
operations, 36,640 drive reopens and 219,840 expected denials.
Every client received at least three replies in the two-second
intervals. These comparisons isolate worker counts within the
journal backend. They use a different reference from the
25× check against the original server defaults.

#### Balancing GET latency and throughput

We [checked intermediate pool sizes](linux-journal-pool-fit.csv)
with 1,000 drives on the writable overlay. The first sweep
had found better total throughput with sixteen block writers
and 32 metadata workers. The extra concurrency also delayed
reads. These four rounds kept the same number of CPU cores,
clients and requests and varied the balance between block and
metadata syncs. The two pairs of rounds ran in opposite orders.
This test used a separate diagnostic binary to make the extra
settings available.

| Drives | Readers | Pack writers | Metadata writers | Runs | Ops/s | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) | All p99 (ms) | Process threads |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1000 | 4 | 8 | 16 | 4 | 6,700 | 422.05 | 4.29 | 166.70 | 383.27 | 44 |
| 1000 | 4 | 8 | 20 | 4 | 6,774 | 568.36 | 7.10 | 104.68 | 522.49 | 48 |
| 1000 | 4 | 8 | 24 | 4 | 5,767 | 908.52 | 8.33 | 158.82 | 661.32 | 52 |
| 1000 | 4 | 8 | 32 | 4 | 6,014 | 780.23 | 9.01 | 114.87 | 703.16 | 60 |
| 1000 | 4 | 12 | 20 | 4 | 6,512 | 389.13 | 9.55 | 337.14 | 348.57 | 52 |
| 1000 | 4 | 12 | 24 | 4 | 7,259 | 422.46 | 10.74 | 195.50 | 367.67 | 56 |
| 1000 | 4 | 12 | 28 | 4 | 6,556 | 739.98 | 17.05 | 171.26 | 675.94 | 60 |
| 1000 | 4 | 12 | 32 | 4 | 7,719 | 485.95 | 15.84 | 122.46 | 446.51 | 64 |
| 1000 | 4 | 16 | 16 | 4 | 6,076 | 388.52 | 6.02 | 328.04 | 334.30 | 52 |
| 1000 | 4 | 16 | 24 | 4 | 6,911 | 406.93 | 15.35 | 288.43 | 320.03 | 60 |
| 1000 | 4 | 16 | 28 | 4 | 7,545 | 434.62 | 19.38 | 246.23 | 307.10 | 64 |
| 1000 | 4 | 16 | 32 | 4 | 7,715 | 546.38 | 35.14 | 313.30 | 445.18 | 68 |

We [repeated six settings on a data volume](linux-journal-pool-fit-volume.csv).
The volume is on the same Linux VM. Each pair of rounds
again ran in opposite orders. All timings include every client
through its last verified reply.

| Drives | Readers | Pack writers | Metadata writers | Runs | Ops/s | PUT p99 (ms) | GET p99 (ms) | DELETE p99 (ms) | All p99 (ms) | Process threads |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1000 | 4 | 8 | 16 | 4 | 7,586 | 351.81 | 3.91 | 163.62 | 337.38 | 44 |
| 1000 | 4 | 12 | 24 | 4 | 8,651 | 398.70 | 9.52 | 192.90 | 344.29 | 56 |
| 1000 | 4 | 12 | 32 | 4 | 8,422 | 441.47 | 13.04 | 112.45 | 396.44 | 64 |
| 1000 | 4 | 16 | 16 | 4 | 7,072 | 375.67 | 3.99 | 270.66 | 277.79 | 52 |
| 1000 | 4 | 16 | 28 | 4 | 8,873 | 410.08 | 16.88 | 202.32 | 265.15 | 64 |
| 1000 | 4 | 16 | 32 | 4 | 9,111 | 399.32 | 27.72 | 164.59 | 289.85 | 68 |

We chose to test limits of **16 block writers and 28 metadata
workers** on Linux. The median rate stayed within 3% of the
highest median on each filesystem. Relative to 16 and 32,
GET p99 improved in eight of eight rounds and overall p99 in
six of eight. On the volume, DELETE p99 rose in all four
rounds. The lower GET latencies with fewer writers are worth
considering for read-heavy installations. The selected counts
did not win on throughput. They were faster than 16 and 32
in just one of eight rounds. Their slowest overlay run gave
4,498/s against 7,505/s in the same round.

These 72 runs verified **7,776,000 timed operations**, 72,000
reopened drives and 432,000 denials of other drives' credentials.
Every client completed at least six requests during the first
two seconds and all were still active at the end of that interval.
The intermediate sizes used a test executable with SHA-256
`94c9490da86f18378ea31e311f83a0233d2f2e31e076c9d45810d014722e398e`
and the same client. This build also passed the 56 Rust and
29 Python tests. Its counts are fixed at process start. The
release test below allows the ordinary write pools to grow
when work queues up.

### TiDB connections with one volume key per drive

We also tried keeping **both metadata and blocks in TiDB**. This
comparison runs PD, TiKV and TiDB v8.5.7, one replica, in the
same three-CPU, 3 GiB guest as mount-rs and the HTTP clients.
All communication used local sockets in that guest. The services
started from empty data directories. TiKV needed a process limit
of 131,072 file descriptors. The HTTP server and its client kept
the limit of 16,384. Each drive used its own volume key, token
file and owner. Six cycles per drive used the same size mix,
paths and verbs as the primary comparison, with 32 concurrent
client setups. These short runs assess feasibility and connection
pressure. They do not measure failover or a distributed installation.

The [initial 256-drive test](linux-tidb-setup-baseline.csv) with
24 shared metadata connections completed 4,608 timed requests at
2,036/s with p99 of 247.44 ms. A new server verified all 256
drives. The [1,000-drive test](linux-tidb-setup-failure.csv)
with a 32-connection metadata pool reached readiness in 26.56 s,
then 742 clients failed during setup. The first failure reported
was a 504 on a marker PUT. The HTTP process exited unsuccessfully
on shutdown. There is no throughput estimate for this run.

That build used a separate block pool per drive. The guest reached
its memory ceiling including file caches. The services reported slow
timestamp requests and an automatic statistics update ran for over a
minute. The first diagnostic counted only established TCP connections
to port 4000. Its peak of 47 omits Unix sockets. These observations
alone do not identify the cause of the timeouts. The diagnostic used
the first Linux worker test executable with its switch unset.

To separate the two costs, a test build let us repeat the
idempotent table and index statements on each open or remember
successful setup for the lifetime of a shared pool. In both cases
each metadata open still initialized the row for the drive and
both stores acquired a connection. A new HTTP process repeated
the schema checks. `http.tidb_block_pool_limit` supplied a
separate shared pool for block traffic, with its own limit even
when both stores used the same connection environment variable.
We kept the volume keys, file checks, timeouts and SQL transaction
settings the same.

With 16 shared block connections the
[first 256 drives](linux-tidb-block-trial.csv) completed
4,608 operations at 1,710/s. The server reported 40 SQL
sessions after the client checks, both before and after
reopening. The [next two 1,000-drive attempts](linux-tidb-pressure.csv)
got through setup. One timed out on a GET, the other on a PUT.
The latter started on an empty installation without a preceding
256-drive run. In that process sample TiKV reached 2,141 MiB of
anonymous memory, TiDB 482 MiB and mount-rs 265 MiB. These
maxima need not coincide. The guest reached 3,013 MiB of anonymous
memory alone. All three timeouts are failures. We report no rates
for them and did not retry individual operations.

For the [first complete run](linux-tidb-memory.csv) we kept
the same 3 GiB limit and applied Go memory targets of 512 MiB
to TiDB and 224 MiB to PD, with `GOGC=50` in those two processes.
These are tuning targets. They neither reserve memory nor limit
the size of TiKV. We used the repository's test configuration
for TiKV. Limits on writes, syncs, SQL operations and HTTP
deadlines did not change.

| Series | Drives | Metadata pool | Block pool | Schema setup | Trials | Ops/s | p99 (ms) | Ready (s) | Setup (s) | Reopen (s) | SQL sessions after verification |
| --- | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| sequential | 256 | 24 | 16 | per pool | 1 | 1,611 | 371.84 | 6.99 | 3.74 | 2.10 | 40 |
| sequential | 1000 | 32 | 16 | per pool | 1 | 813 | 3819.72 | 16.91 | 15.68 | 6.83 | 48 |

This covered 22,608 timed requests, 1,256 verified reopens and
7,536 expected denials across the two sizes. Seven additional
tests used the running services to check the shared pool, SQL
statement limits and store contracts. All seven passed. The
1,000-drive run still came within 75 MiB of the ceiling on
anonymous memory. These results do not qualify this small guest
for production.

The session columns come from the `tidb_server_connections`
gauge after HTTP validation, outside timing. TCP counters omit
Unix sockets. File descriptor counts also include open files,
pipes and other connections. The guest memory and descriptor
columns are maxima from samples about 500 ms apart. Individual
process values, where recorded, sample `RssAnon` every five
seconds and more frequently near the guest limit. A blank field
means we collected no measurement.

For [three more trials](linux-tidb-tuning.csv) we kept the Go
settings and lowered the shared pool caps to 12 metadata and
eight block connections. Each run began with an empty cluster.
All 3,000 drives passed the restart check and the 18,000
cross-drive probes were refused. Each of the three runs
reported 20 SQL sessions after verification.

| TiKV settings | Ops/s | p99 (ms) | Reopen (s) | Peak sampled TiKV anonymous memory (MiB) |
| --- | ---: | ---: | ---: | ---: |
| Repository fixture | 1,218 | 2,157 | 6.36 | 2,146 |
| Import memory ratio 0.03 | 1,113 | 2,298 | 6.06 | 2,151 |
| Heap profiling and thread-exclusive arenas disabled | 271 | 19,046 | 9.64 | 2,136 |

All three reached about 1,870 MiB of anonymous TiKV memory
during startup. The last run coincided with high host load.
One run per setting cannot establish a throughput ranking.
We retained the repository fixture. The seven live SQL tests
also passed after the first of these trials.

The [pool controls](linux-tidb-pools.csv) include separate
1,000-drive runs on empty clusters and a 256-drive series on
one cluster. For that series we alternated private and shared
block pools and changed how often the server issues the table
and index statements. We report medians within each group of
completed runs. A per-pool check on private blocks still runs
once **per drive** for that store.

| Series | Drives | Metadata pool | Block pool | Schema setup | Trials | Ops/s | p99 (ms) | Ready (s) | Setup (s) | Reopen (s) | SQL sessions after verification |
| --- | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| fresh | 1000 | 12 | 8 | per pool | 1 | 1,058 | 2418.79 | 17.33 | 17.51 | 5.96 | 20 |
| fresh | 1000 | 12 | 8 | per open | 1 | 1,127 | 1938.55 | 26.14 | 22.67 | 23.59 | 20 |
| interleaved | 256 | 24 | private | per pool | 1 | 1,400 | 353.99 | 7.87 | 4.47 | 4.65 | 561 |
| interleaved | 256 | 24 | private | per open | 1 | 1,811 | 290.36 | 9.92 | 3.61 | 6.26 | 560 |
| interleaved | 256 | 24 | 16 | per pool | 1 | 1,656 | 349.38 | 4.47 | 3.84 | 1.87 | 40 |
| interleaved | 256 | 24 | 16 | per open | 2 | 1,957 | 285.92 | 5.13 | 2.97 | 3.52 | 40 |

The seven completions covered 59,040 timed operations,
3,280 reopens and 19,680 refused cross-drive requests. The
sixth 256-drive run, using a private block pool per drive,
[failed on DELETE](linux-tidb-pressure.csv) with HTTP 504.
TiDB had up to 590 open descriptors and the guest reached
3,017 MiB of anonymous memory. This stopped the series.
Two planned runs never started.

The evidence supports bounding SQL sessions and avoiding
repeated schema setup. In these runs the shared block pool
brought 560–561 sessions down to 40 at 256 drives. Checking
schema once per pool cut the observed restart of 1,000 drives
from 23.59 s to 5.96 s. We saw no consistent increase in
timed throughput from those two changes. The desktop journal
comparison uses a different host environment, storage contract
and baseline.

The initial test server SHA-256 starts with `52662bd5d706`.
The subsequent diagnostic server was
`4e35565fcd21b0a6ff87907da76b4420278d4d2c6105110a133bbf2e8545804f`.
All used client
`cf7b0952651b8cddc20a57c073865f9c66b5afd62f8ce6c08d0844046e6bf59d`.
The per-open switch was available only in this diagnostic build.

## Offline copies

[Compact copies](compact-copy.csv) were made from stopped split stores
using the [Rust example](../../../examples/sqlite_compact_copy.rs). The
four HTTP runs include 1,044 copied drives, 8,356 surviving files and
3,132 cross-drive denials on the copies. They share the request mix
settings above. The two-drive test used an additional 1 MiB cache per
drive with at most 16 entries. The 32-drive test also issued four
128 KiB PUTs to distinct files on drive zero per cycle. The operations
column includes those extra PUTs. The 1,000-drive HTTP run used WAL.

After a clean shutdown, restart, readback and second shutdown, the
benchmark ran up to four copy processes at a time. The elapsed time
includes checking the metadata and reading the copied blocks back
against the originals. File sizes are logical lengths at this point.
The service then started a third time with the same credentials and
the copied databases. Every original database and journal had the
same SHA-256 digest before copying and after verification.

The independent rollback check uses the filesystem driver directly.
It opens one drive at a time, overwrites a 4 KiB marker's previous
contents and deletes a separate file. For every drive after the first,
the test also tries to copy it with the previous drive's block database.
All 1,000 copies reopened and every wrong pairing failed. Reproduce with

```sh
./scripts/cargo-shared test --release --locked -p mount-rs-core \
  --example sqlite_compact_copy -- --ignored --exact unix::tests::rollback_copies_at_scale
```

The layout regression test first reproduced a 16 KiB WAL block file
becoming a 4 KiB file after copying. The copy now rebuilds the empty
staging database with the source page size when needed, before
enabling WAL and inserting live data. The test covers 512-byte and
8 KiB pages with rollback, and 16 KiB and 64 KiB pages with WAL.
It checks the original bytes, the new file's page size and journal
mode, an open with the requested WAL layout, and the file contents
after a second open.

```sh
./scripts/cargo-shared test --locked -p mount-rs-core --example sqlite_compact_copy \
  compact_copy_preserves_block_page_size_and_journal_mode
```

A separate `fleet` release check exercised the layout through HTTP.
It used four WAL drives with 4, 4, 16 and 128 KiB files and 64 KiB
chunks. Drive zero had 16 KiB block pages and two extra writers.
After 48 mixed calls and eight extra PUTs, the service reopened all
drives, stopped for copying, and reopened the copies with the same
settings. The four pairs of databases shrank from 3,563,520 to
1,929,216 bytes. The copy retained 44 of 81 blocks, accounting for
all 1,507,328 live file bytes. Each original-server pass also denied
36 requests using a different drive's credentials.

## Reloading credentials with the storage check enabled

The [rotation checks](fleet-rotation.csv) used the
[1,000-drive configuration](../../serve-http-runbook.md#generate-a-1000-drive-http-configuration)
with temporary paths, loopback port zero and timer polling disabled.
Both builds used eight readers, both private-drive checks at startup
and the distinct-token check on reload. `fleet` also checked the
replacement path on reload. The two builds alternated order over
four pairs, with eight valid changes per drive per run. Each scan
measured the time from SIGHUP until all 1,000 reload events arrived.

All 8,000 attempts to append a neighbour's accepted token failed.
Exactly one of 1,000 drives could acquire a fresh token requested
simultaneously and a repeat scan left the same owner. With one
blocked pipe all 999 other drives rotated in every trial. All drives
accepted their replacements once the last read completed.

Only `fleet` ran the path-conflict test. Each trial substituted 990
symlinks and ten hard links to another drive's database, WAL or
shared memory file. It took 54.26–57.62 ms to refuse the entire
batch and the old credentials remained usable. Across both builds
the test checked 124,000 HTTP status codes and 16,000 database files.

## Recovery and request compatibility

[Restart results](restart.csv) include eight completed WAL tests with
1,000 drives and separate token files. Each ran four cycles per drive,
with mixed file sizes and 64 KiB chunks. `ci` and `stagger` add 32 writers
on drive zero. `reset` uses six GETs per cycle and interrupts a separate
burst of 1,000 PUTs with `--crash-burst`. The last three columns cover
that burst alone. Each row includes 3,000 cross-drive denials before
timing and 3,000 more after reopening the drives. The
[listener tests](#repeat-connections) also cover failed starts.

The [isolation check](isolation.csv) covered every ordered pair of drives
before measurement and after restart. The `pair` rows used Linux and the
`mac` rows used macOS. Both used separate token files, WAL, eight paths
per drive, 64 KiB chunks and four cycles. The 1,000-drive trials used
mixed file sizes and added 32 writers. The four-drive trials used the
first four sizes (all 4 KiB) and added two writers. Run with
`--fresh-checks --all-pairs --client-times`, set `--setup` to 32 or
four respectively and set `--hot-writers` accordingly. Each phase
required one 401 for every
attempted GET, PUT and DELETE across drive boundaries. In all four
runs combined, 11,988,144 requests were denied as expected. These
counts do not contribute to `operations` or `iops`.

Three local [forwarding tests](../../../scripts/serve-http-cluster-e2e.py)
ran with a disposable Redis registry. In each case the active owner
was killed while clients wrote through the ingress. The replacement took
over under a higher fence after 21.1 s with a 20 s lease. Clean handover
took 1.0 s in each run. All acknowledged writes survived the owner change.

| Nodes running the original CLI | Nodes running the updated CLI | Acknowledged writes verified |
| --- | --- | ---: |
| None | A, B, C | 70 |
| A | B, C | 69 |
| B | A, C | 64 |

Repeating all three with the updated listener verified 68, 70 and
72 acknowledged writes respectively. The three crash takeovers took
21.1, 21.1 and 21.2 seconds. Clean handovers took 1.1, 1.0 and
1.0 seconds. Each test used a fresh registry on loopback and restarted
the failed owner. This exercises one shared drive behind an ingress.
The 1,000-drive measurements use a single server.

The [trace comparison](../../../scripts/check-trace-parity.mjs) against
the pinned mountx revision `85361a8212ff9bff8e69f62fa8993ef2c2ec51e8`
found a pre-existing difference in root renames on all three chunked
backends. The corrected version resolves the destination before rejecting
a move of the root. A rename to itself succeeds. A missing parent
returns `ENOENT`, and a file used as a parent returns `ENOTDIR`.
All six local backends matched on 100 seeds of 621 operations each.
The [HTTP comparison](../../../scripts/check-http-parity.mjs) passed
40 paired S3 and WebDAV cases.

## Writers sharing a drive

[Writer repeat](writer-repeat.csv) covers 68 release trials on each
of macOS and Linux after the schema and listener changes. The
[comparison](../../request-performance.md#repeating-the-writer-test-on-both-systems)
uses the same profiles as [the earlier Linux tests](linux-writers.csv).
Within each suite the original and updated builds switched order
every pair. Every trial verified the final file of each writer before
shutdown and after reopening. Across both systems, 110,592 PUTs,
18,278 timed GETs and 3,984 reopened files passed. The rates and
percentiles are read from the command's rounded per-trial output.
The `w32samewal` rows start both builds in WAL mode. In `w32wal` only
the updated build uses WAL.

[Version checks](writer-versions.csv) include the original reproduction
(`filewriters`), the repeat with the download fix (`pinfile`) and the
final comparison (`guardfile`). Each
trial uses one file except `eachstream`, where each writer has its own.
The buffer threshold selects the buffered or streamed PUT path. A failed
trial includes the count of GETs that passed before the readers stopped.
Throughput and latency are omitted for the entire failed trial.
The first reproduction did not count individual rejected GETs. The
repeat counts the first invalid GET per reader. The reopened file count
confirms the winning payload survived restart independently of GET
verification during the writes.

[HEAD checks](head-versions.csv) record how often the content length
and entity tag came from different versions of the same file. Both
builds already had the GET fix. `guarded1` reads both fields together.
The elapsed time in seconds spans the PUTs on the common path.

The [writer journal comparisons](writer-journals.csv) also check every
writer's final bytes after restarting the server. Match by label and
trial. Each row includes PUT and, where applicable, GET results for
one server. `plain` uses rollback journals, `wal` enables WAL and a
worker pool on the updated server only, and `walboth` starts both
servers with WAL already enabled. `reads` adds four readers of separate
64 KiB files. `small` uses 4 KiB PUTs and GETs with 64 KiB chunks.
`finalwriters` compares the clean build with `ranges1` and
`repeatwriters` compares it with `blob2`. The repeats include 1, 8,
32 and 64 writers to measure the change in throughput as the queue grows.
`endwriters` uses `integrated1` and `stablewriters` uses `pinned1`,
with the versioned read fix. `guardwriters` uses `guarded1` and
includes the HEAD fix. All three use the same 50 pairs. `default4k`
uses 32 writers without readers. `default4kreads` uses four readers
and files already in WAL mode for both servers.

The [integrated writer trials](single-drive-final.csv) compare the clean
revision and the shared-drive batching changes. One row covers a single
verb. Match the workload, counts and trial number for a pair. Each
writer uses a different file and validates its final contents. Some
trials run four readers throughout the PUTs. They can complete different
numbers of GETs because the duration depends on the last writer.

The [earlier single-drive trials](single-drive.csv) use 128 KiB PUTs and, in
mixed runs, separate clients reading 16 KiB files. PUT and GET appear
in separate rows for a trial. A file per writer is checked after the
last write. Earlier comparisons and their repeat start with the
fixed-size layout improvements already in place. The **clean revision
vs delivered** trials predate the last scheduling changes. The **incremental regression**
trials start after the original single-drive fixes, so they test the
effect of subsequent work on a small deployment.

The [cache range tests](cache-ranges.csv) measure nanoseconds per
verified memory read. A partial read copies the last 64 bytes. The
backing block size, number of readers, whole-block reads and cache
configuration vary independently of the HTTP trials.

The [object-store tests](object-reads.csv) count provider GETs and
nanoseconds to finish all ranges in a trial. `obj1` includes the upload
completion fix, with serial range reads and independent downloads.
`obj2` adds bounded parallel requests, shared downloads and invalidation
on delete. Both use the same in-memory store with a 4 ms delay per GET.
`cold` uses distinct blocks, `same` reads one shared block and `cached`
checks the cost with all data already in memory.

The [SQLite range trials](sqlite-ranges.csv) alternate whole-block
retrieval plus copying (`direct=False`) with the single-slice lookup
(`direct=True`). The three position columns are median latencies in
nanoseconds. `pager_misses` counts misses on a separate set of 48 probes.
SQLite can also read overflow pages directly. Zero page-cache misses
do not imply zero file reads.

## HTTP

[Token-file rotations](token-files.csv) compare sequential reads on
`pinned1` with up to eight concurrent reads on `guarded1`. The eight
scan columns time successful changes to 1,000 files, in microseconds
from SIGHUP. The separate blocked-file test measures when all 999
other drives changed credentials. The first drive was released after
a two-second hold and a round of HTTP verification. Every trial
checked the accepted and rejected tokens before, during and after
the hold.

[Private credentials](private-credentials.csv) used the runbook's
1,000-drive example on macOS with temporary SQLite and token files,
an ephemeral loopback port and SIGHUP reloads. All three trials used
`http.require_distinct_tokens`. The CLI SHA-256 was
`ed43f021c3cd7a415aa60b8e82f3f240e9c166cb1c762f5886c1833bd998812d`.
`duplicate_refusals` counts refusals to add a neighbour's token.
`simultaneous_accepted` and `simultaneous_refusals` cover one reload
where every drive asked for the same previously unused second token.
`repeat_refusals` covers a second scan with the same files. The eight
timed successful scans and the separate blocked-file check followed
these probes. All 2,000 SQLite files per trial reopened after shutdown.

The [locked drive tests](locked-drives.csv) hold eight SQLite locks
for three seconds. The independent GET and PUT use two other drives.
The blocked durations in seconds cover only time spent in those
operations. For the lease tests the locks precede the renewal deadline.
Every independent call completed before unlocking.

- `page and journal controls pjrn` checks the effect of using the
  PERSIST rollback journal in an experimental build (`fileprobe`).
  Its `before` setting uses TRUNCATE. Both settings use the same eight
  workers, 4 KiB files, eight rotating paths and full synchronous
  commits. The server did not adopt the slower setting.
- `directories and workers wider` uses `integrated1` and eight workers
  for `before` and `dirs`. The latter moves each drive's pair of files
  into a subdirectory. `w4`, `w16`, `w32` and `w64` specify the
  worker limit on the ordinary flat layout.

- The `SQLite` and `longer SQLite` HTTP suites compare `ranges1` with
  `blob2`. The `SQLite whole grouped reads` (eight cycles) and
  `SQLite short grouped reads` (four cycles) suites use all six orders
  of `ranges1` (`before`), `blob2` (`all`) and `blob3` (`after`).
  The second version applies the incremental BLOB lookup to individual
  and grouped ranges. The third uses it only for individual ranges.
  `range_bytes` specifies the size requested by each timed GET. A blank
  cell indicates a full GET. All variants verify full files on restart.
- The `checkpoint sweep` suites use one experimental build (`waltrial`)
  based on `blob3`. The control uses SQLite's 1,000-page threshold.
  `p800`, `p640` and `p400` set a path-dependent threshold within 25%
  of the specified mean. `wprefix` and `wfull` use 1 MiB blocks.
  `wcontrolbig` uses 128 KiB files. The other controls use 4 KiB files.
- [Individual trials](http-runs.csv) include the three latency distributions
  by verb, the elapsed interval and completed operation count. Per-verb
  columns report the 99th percentile. Each row represents a fresh server,
  client and database set followed by a separate reopen and readback.
- [Grouped statistics](http-summary.csv) use the median within a workload,
  client count and profile. Each percentile is computed per trial first.
  The ratio divides median IOPS by the corresponding `before` median.
  The paired count compares trials with the same number. The maximum is
  the slowest response across the whole group.
- **Guard mixed** uses the release with download reclamation, HEAD
  consistency and independent token file checks (`guarded1`). The
  matching **guard** series cover the larger files, extra writers,
  same-WAL controls, storage audit, reconnects, crash recovery and
  different file sizes. **Guard CLI chunk size** uses 4 KiB files,
  64 KiB chunks, 36 cycles per client and a three-second active window.
  **Versioned downloads** and the other **versioned** series use
  `pinned1`, which introduced a stable view across GET frames.
- **Integrated server** is an earlier 4 KiB comparison. The
  `head` binary comes from revision `d472ed845cce85aa1d4822f14adbad86b5656f67`
  with no changes. The integrated binary (`integrated1`) includes the
  shared workers, single-slice lookup and staggered checkpoints.
  **Clean revision vs final** uses the same baseline and the build
  immediately before grouping multi-block reads (`settled`).
  New pooled databases use TRUNCATE rollback journals. The `wal` profile
  enables WAL explicitly. Existing-WAL controls initialize the databases
  in WAL mode before starting either server. Every profile uses full
  synchronous commits. **Clean revision vs delivered** compares an earlier
  shared build (`scale`) before the last scheduling and download changes.
  **Final same WAL** uses `--existing-wal` with both `head` and `settled`.
- **Guard file credentials** uses a private file per drive with 64 KiB
  chunks and three payload sizes. `token_files` distinguishes these
  runs from environment-based authentication. The 1,000-drive runs
  include a three-second window. **Guard credentials same WAL** repeats
  that workload with WAL on both builds. **Guard credential capacity**
  uses simultaneous setup, a 20-second window, resource sampling and a
  storage audit with 1,000 drives and 216 cycles per client.
- [Worker and chunk size tests](filewidth.csv) use 32 drives with the
  same private files and size mix. Each trial covers 24,576 operations
  per configuration. Pair on trial and chunk size. The baseline has
  no worker limit and uses the original database defaults. The five
  updated configurations use WAL. Each sequence is repeated in reverse
  order and the starting point rotates for the next pair of sequences.
- **Initial 20 seconds** runs 216 cycles per client. The `window_`
  columns in the individual trials count replies received through the
  same deadline for every client. Each client must still have work at
  that instant. The minimum, median and maximum are counts of completed
  operations per client. Full-run latency and throughput include the
  remaining work. The summary reports only those full-run statistics.
- **Integrated 128 KiB**, **integrated mixed and additional writers**,
  **integrated same WAL** and **different sizes after range work** use
  the same two builds as **integrated server**. In the same-WAL series,
  both builds open existing WAL databases with no journal override.
- **Clean vs integrated 128 KiB** runs three rotations on three paths
  per client. **Sustained final** runs 72 cycles on eight paths and
  uses fresh connections for verification only. **WAL worker count**
  and **rollback worker count** compare the same executable at different
  worker counts, with eight workers as the reference.
- **Clean revision vs combined** is an earlier comparison with the same
  starting revision. Its `verified` build still used DELETE rollback
  journals. **TRUNCATE comparison** compares that build with the first
  TRUNCATE prototype, before the journal-mode check was wrapped in a
  read transaction. **Rollback workers** varies the limit on the updated
  pool (`guard`), before listener changes. Each client has one outstanding
  request at a time.
- The earlier **final eight files** and **final existing WAL** comparisons
  isolate the multi-drive changes. Their starting version (`before`)
  already includes the single-drive improvements. Their updated build
  (`final`) uses DELETE for rollback journals.
- [Incomplete long trials](http-incomplete.csv) show why the **sustained
  delivered** suite has no baseline rate. All three baseline processes
  lost the same connection. Only the last two trials recorded the phase
  and idle time. **Sustained fresh checks** uses new connections for every
  client's final verification on all builds. No timed request reconnects.
- [Client completion times](client-fairness.csv) identify drives by zero-based
  index. For every work path, count the work paths on other drives sharing
  its old lock and sum the eight counts per drive. The old lock is
  `DefaultHasher::new()` hashing the tuple `("d{index}", "/work-{slot}")`
  modulo 1,024 in the same compiler build. `rho` is the Spearman correlation
  across 1,000 drives with elapsed time from the common start, using average
  ranks for ties. The completion spread subtracts the minimum from the
  maximum. Use `--client-times --fresh-checks` to collect times in drive
  index order. The `active20` rows use 216 cycles and the `guard64k`
  rows use 36 cycles with 64 KiB chunks. All completion times cover the
  full workload.
- **Publication lock control** repeats the client timing test with WAL,
  36 cycles and a single diagnostic build. After looking up the path,
  `before` locks the old hash bucket for publication and `after` uses
  the path's own lock. The four pairs alternate order.
- **Different sizes by drive** and **sustained mixed sizes** assign
  sizes cyclically by drive index. The list in `payload_bytes` repeats
  every ten drives. They use the CLI default 64 KiB chunks. Blank
  `chunk_bytes` fields on earlier split-store runs mean 16 KiB. Snapshot
  drives do not use a chunk size.
  [Completion times by size](mixed-sizes.csv) group the individual
  clients' times from the same start to their respective last replies.
  These are elapsed times for an entire client workload in microseconds.
- **Grouped block reads** compares `settled` and `ranges1`. **Skipping
  empty jobs** compares `ranges1` and a discarded prototype (`drain1`).
  **Large file scheduling** includes all three, with WAL throughout.
- **Mixed and additional writers** starts 32 extra clients on drive zero
  at the same barrier. Each overwrites its own 128 KiB file once per
  cycle. `iops` and the three latency distributions still count just
  the original clients. `hot_rate` counts the extra PUTs per second
  from the barrier to their last reply. `hot_client_us` measures the
  completion time of drive zero's original client. `hot_reopened`
  counts how many writers' final files passed readback after restart.
- [Stored payloads](retention.csv) are counted in the disposable SQLite
  databases after two clean shutdowns with `--storage-audit`. Database
  sizes are logical file lengths. The written bytes include warm-up.
  The `variedlong` rows use the same cyclic size assignment as the
  different-size comparison. Each 128 KiB file uses two 64 KiB blocks.
- [Snapshot trials](snapshots.csv) use `--snapshot --storage-audit` with
  1,000 SQLite databases. The `balanced` build retains deleted inodes,
  `lifetime` reclaims them after the final link and open handle disappear,
  and `encoded` also formats byte arrays in groups. Each row is a fresh
  trial. `rss_kib` is sampled on the first server before shutdown.
- [Snapshot writers](snapshot-writers.csv) compare one confirmed save
  per mutation and shared confirmed saves. The later trials also wait
  for a successful handle close before finishing a download. Failed
  rows retain the number of acknowledged PUTs and omit rates. The
  verified file counts distinguish live checks from reopen checks.
- Rows for crash recovery, snapshot stores and resource sampling are
  separate from the repeated performance comparisons. The crash runs
  stop the server after the timed work during either an incomplete
  overwrite or concurrent PUTs. In the latter case the last three
  recovery counters distinguish complete acknowledgements from files
  found or missing after a lost reply. Blank cells indicate a metric
  that was not sampled or does not apply.

### SQLite diagnostics

The [Unix file timings](sqlite-vfs.csv) use a separate build that records
SQLite file operations lasting at least 1 ms. Calls count if they begin
while the first client process is running, including setup and validation.
Throughput and HTTP latency use the usual timed interval. The longest
call determines the operation, store and file columns. Overlapping calls
include that call and all other recorded calls still running at its
midpoint. The shortest overlap column gives the duration of the shortest
such call. `all_seven_in_sync_us` counts wall time covered by at least
seven recorded sync calls at once. `observed_us` covers the client
process, including setup and final verification. These wall times include
scheduling delays. Instrumentation adds overhead, so these trials stay
separate from the rate comparisons.

### Simultaneous connection tests

[Burst results](http-bursts.csv) include failed starts. All clients try
to connect and write their marker at once. A completed run must finish
both the mixed load and a second simultaneous connection test with
readback after restart. Blank failed-client counts indicate the earlier
load generator stopped on the first error. Later tests finish every
setup attempt and count the clients that encountered an error.

| Series | Listener experiment |
| --- | --- |
| `bursta` | Single accept task (`guard`) versus asking for a larger TCP backlog (`listen`). |
| `burstb` | Let one task accept a larger burst before yielding. |
| `burstc`, `burstd` | Four or eight tasks accept connections on the same listener. |
| `burste` | Move socket configuration to the connection handler. |
| `burstf` | Have each new connection yield once before processing HTTP, with eight accept tasks. |
| `burstg` | Six alternating pairs of `guard` and the yielding prototype (`accede`). |
| `bursth` | Repeat the single yield (`serve`). |
| `bursti`, `burstj` | Yield again only while the connection count grows, at most eight times. First trial series (`adaptive`) and integrated build (`scale`). |
| `burstend` | Repeat on `integrated1`. The trial column gives execution order. The matching HTTP series uses pairs, alternating which journal mode goes first. |
| `pinburst`, `guardburst` | Repeat with versioned reads, then with the combined metadata and tag lookup. Each build uses four pairs. |

## Coordinating S3 publication

The [gateway experiment](s3-publication.csv) checks the cost
of additional write coordination separately from the HTTP drive
benchmark. It uses an in-process S3 session on the Mac with eight
runtime workers. Each task has one memory filesystem in a separate
bucket. A task puts a 4 KiB object, checks the complete buffered
GET and deletes it. It rotates through eight paths and yields
between cycles. The PUT modes use a buffered body, a single
streamed frame or a streamed frame with `If-None-Match: *`.
These are protocol operations without network, credential checks
or disk syncs. Their rates do not count toward the 25× target.

The earlier build used the gateway source from the first private
journal comparison. Ordinary writes could bypass the conditional
PUT guard. Both new builds coordinate writes, recheck conditions
at publication, reserve staging space and retain a shared input
budget for control operations. Both used 64 maps. The snapshot
version copied a map to add or remove an entry. The short-lock
version updates one in place, releasing the map before waiting
on the key. Unrelated keys can use the driver concurrently.

We used 4,096 cycles on one bucket, 512 per bucket on 32 and
16 per bucket on 1,000. The [driver](mixed_buckets.rs.txt) checks
each status and payload and, after timing, the absence of every
deleted key. Each executable ran six times across all six
orders. The table gives medians of per-run rates and p99
cycle times. A cycle includes all three operations.

| Buckets | PUT | Earlier ops/s | Snapshot map ops/s | Short lock ops/s | Earlier cycle p99 (µs) | Snapshot map p99 (µs) | Short lock p99 (µs) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | buffered | 263,489 | 232,771 | 256,547 | 11.4 | 12.9 | 11.9 |
| 1 | streamed | 201,824 | 179,802 | 195,851 | 15.0 | 16.8 | 15.4 |
| 1 | conditional | 182,176 | 155,557 | 175,310 | 16.6 | 19.7 | 17.2 |
| 32 | buffered | 667,904 | 517,502 | 651,656 | 44.0 | 57.7 | 47.6 |
| 32 | streamed | 560,371 | 445,880 | 564,477 | 52.1 | 65.7 | 57.4 |
| 32 | conditional | 467,522 | 366,220 | 536,995 | 62.1 | 79.0 | 54.2 |
| 1000 | buffered | 777,636 | 575,848 | 825,378 | 40.2 | 51.9 | 35.6 |
| 1000 | streamed | 647,517 | 486,526 | 638,456 | 48.8 | 69.0 | 82.6 |
| 1000 | conditional | 512,946 | 403,261 | 602,170 | 62.6 | 73.5 | 68.1 |

With the shorter critical section the gateway completed
more operations than the snapshot version in all 54 matched
tests. Compared with the earlier gateway, conditional
throughput rose 14.9% at 32 buckets and 17.4% at 1,000.
A single bucket lost 2.6–3.8%. The p99 for a cycle with
a streamed PUT at 1,000 buckets rose from 48.8 to 82.6 µs.
These brief runs covered 5,909,760 requests and 446,256
post-run checks.

We extended each case to four times the cycles by changing
the normal workload in `main` to `cycles * 4`. These
[longer trials](s3-keys.csv) keep the short map lock for
publication. They vary the lookup of the space reservation
for a driver. One table serves every bucket in the first
build. The second distributes that table over 64 independent
locks. The third also uses the driver address and path as
a tuple for publication, avoiding a string formatting step.

At 1,000 buckets, streaming p99 fell from 67.8 to 49.1 µs
with the split and to 47.0 µs with both changes. The latter
had the lowest median p99 on all three 32- and 1,000-bucket
cases. Its 1,000-bucket conditional throughput was 3.6%
below the single table. All three versions retain separate
accounting for unrelated drivers and share the reservation
for aliases of the same driver.

| Buckets | PUT | One table ops/s | Sharded ops/s | Sharded with tuple ops/s | One table p99 (µs) | Sharded p99 (µs) | Sharded with tuple p99 (µs) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | buffered | 259,667 | 254,498 | 257,344 | 11.4 | 11.8 | 11.5 |
| 1 | streamed | 197,307 | 195,449 | 198,166 | 15.4 | 15.5 | 15.5 |
| 1 | conditional | 178,200 | 175,737 | 178,859 | 17.2 | 17.3 | 17.1 |
| 32 | buffered | 689,614 | 662,640 | 737,780 | 41.9 | 43.7 | 38.6 |
| 32 | streamed | 545,631 | 517,248 | 580,699 | 53.1 | 56.0 | 49.1 |
| 32 | conditional | 489,200 | 476,158 | 537,291 | 59.3 | 60.7 | 52.4 |
| 1000 | buffered | 802,942 | 763,120 | 809,631 | 37.6 | 40.5 | 36.5 |
| 1000 | streamed | 615,726 | 645,647 | 650,745 | 67.8 | 49.1 | 47.0 |
| 1000 | conditional | 599,895 | 556,710 | 578,166 | 55.6 | 55.6 | 51.9 |

We then [compared the earlier gateway directly](s3-check.csv)
with the one-table and tuple variants at the longer duration.

| Buckets | PUT | Earlier ops/s | One table ops/s | Sharded with tuple ops/s | Earlier cycle p99 (µs) | One table p99 (µs) | Sharded with tuple p99 (µs) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | buffered | 259,694 | 251,774 | 259,890 | 11.4 | 11.6 | 11.4 |
| 1 | streamed | 200,357 | 194,557 | 197,393 | 15.1 | 15.4 | 15.3 |
| 1 | conditional | 181,562 | 175,431 | 178,322 | 16.7 | 17.2 | 16.9 |
| 32 | buffered | 708,570 | 699,553 | 696,943 | 42.3 | 41.4 | 40.9 |
| 32 | streamed | 562,228 | 557,349 | 565,191 | 50.9 | 50.8 | 49.8 |
| 32 | conditional | 457,017 | 509,436 | 508,419 | 65.2 | 55.7 | 55.9 |
| 1000 | buffered | 794,191 | 806,753 | 827,915 | 36.1 | 37.3 | 35.5 |
| 1000 | streamed | 686,727 | 638,627 | 688,037 | 44.8 | 64.0 | 42.5 |
| 1000 | conditional | 515,832 | 596,560 | 606,171 | 61.2 | 55.1 | 48.9 |

We kept the split tables and tuple keys. At 1,000 buckets
conditional throughput rose 17.5% relative to the earlier
gateway and the median p99 fell from 61.2 to 48.9 µs.
For streamed PUT the throughput difference was only 0.2%,
and the median p99 for the cycle was 42.5 µs against
44.8 µs earlier and 64.0 µs with a shared table. On a
single bucket the coordinated streamed and conditional cases
still cost 1.5% and 1.8% in throughput. Differences of this
size should be checked again on the deployment hardware.

Both longer sets completed 23,639,040 requests each. Across
the three experiments the driver checked 53,187,840 responses
in the timed sections and 1,338,768 additional GETs after
deletion. This tests the session on separate buckets. It
does not exercise multiple processes or external writers.

The [load generator](mixed_buckets.rs.txt) builds as a Cargo example
in a private copy of the workspace. Place it at
`transports/mount-rs-s3/examples/mixed_buckets.rs` and run
`./scripts/cargo-shared run --release --locked --offline -p mount-rs-s3 --example mixed_buckets`.
Each output line gives bucket count, cycles, the two flags for
streaming and conditional PUT, the number of completed requests,
total nanoseconds and p99 cycle nanoseconds. The CSV includes
binary and source hashes.

## QUIC

The [CLI startup trials](quic-startup.csv) count threads and descriptors
before any clients connect. The two rows for each server configuration
share the same files. The integrity check ran once, after the second
shutdown. The 1,000-partition variants reuse the drive name `home`.

The [file client runs](remote-clients.csv) exercise the public file
API. `inline_file_io` indicates whether the client used three or eight
requests to write, read and delete each 4 KiB file. Both paths count
three file operations. The [incomplete trials](remote-incomplete.csv)
list failures of the original client and service without assigning
throughput to unfinished work.

- `sdkpaired` and `sdkinline` limit setup to two clients at a time.
  The timed phases run all 16, 32 or 64 clients at once. Each set
  covers all six orderings of the clean revision (`head`), pooled
  storage and pooled storage with WAL. Only the latter set includes
  the small-file protocol changes.
- `sdkabold` and `sdkabnew` compare eight and three RPCs per cycle
  on the updated service builds, pairing trials within a journal
  mode. All 32 or 1,000 clients begin setup together. `qfiles`
  checks the new client with the same simultaneous setup.
- `sdkramp`, `sdkretry` and `sdksurge` include checks of the original
  client with limited and simultaneous starts. The retry series
  records the response to a failed cross-drive check in more detail.
  It does not retry requests.
- `sdkfast` repeats the file-client test on the final release with
  1,000 clients in one partition and one distinct drive per identity.
  `sdkhome` gives every client a separate partition with a drive called
  `home`. The same file names and drive ID must resolve independently.
  `denied_logins` counts rejected attempts to sign in to the next
  partition, in addition to two denied operations per client after
  setup. `sdkhome-smoke` is a four-client check.

The [QUIC trials](quic-runs.csv) use the separate wire workload documented
in [QUIC clients with separate drives](../../request-performance.md#quic-clients-with-separate-drives).
The `active` column limits concurrent cycles for the paced comparison.
The `client_endpoints` column counts distinct client UDP sockets.
`qfast` repeats the signed 1,000-client wire test on the final release.
All clients are connected. With `signed` enabled each client verifies
its own files after renewing a signed token. The audit counts and SHA-256
digest cover the complete stderr log, including untimed marker operations
and cross-drive denials. No credentials, keys or file contents are included.

Trial labels distinguish the controlled comparisons from engineering
experiments. The `mode` column gives the drive storage configuration.
`dedicated` and `pooled` both use rollback journals. `wal` combines
shared workers and WAL. The control parameter `setup_width` caps how many
clients can connect and write markers at once. This happens before timing.
The authorization catalog has its own SQLite database in every mode.

- `qfast` and `sdkfast` use the signed wire client and file client
  respectively, with all 1,000 drives in a common partition and all
  clients starting together. `sdkhome` gives each client a distinct
  partition with a drive called `home`. It also checks that a signed
  login for another partition fails before setup begins.
- `qpace` compares the earlier service with the combined build under the
  same client-side concurrency limit. It uses synthetic token verification.
- `qburst` and `q32` use signed identities with compact catalog entries.
  `full_definitions` indicates that the test also loaded both complete
  SQLite paths, checked each registered definition during dispatch and
  timed completion for each client.
- `qfull` uses 1,000 clients with complete definitions and signed
  credentials, including a simultaneous connection burst.
  `qfullprofile` enables diagnostic counters and `qsmall` covers fewer
  clients.
- `qsocket` varies client socket count in the same executable. Each
  client has an independent endpoint except in the `shared` runs.
  `qsprof` enables counters with independent endpoints and `qep` checks
  the fixture at 32 and 1,000 clients.
- [Incomplete QUIC trials](quic-incomplete.csv) record the first
  observed failure stage for the clean service. `qstock` and `qrealpace`
  pace initial sign-in and subsequent calls. `qpacecheck` reduces
  concurrency to find a working control. `qiso`, `qsign8` and `qsign32`
  set `isolation_width` separately for the neighbour checks and renewal.
  The two signed comparisons hold 1,000 independent sessions open.
  The suffix `oldiso` identifies the unmodified service with the test
  fixture added and `newiso` the updated service. Both use full definitions.
- `qbarrier` and `qbuffer` measure changes made after introducing bounded
  admission (`bounded`), skipping the redundant block flush (`barrier`) and
  requesting a larger UDP receive buffer (`socket`).
- `qgroup` adds grouping of already waiting reads on eight connections to
  `socket`. In `qcg`, `cg2` and `cg1` use the same grouping on two
  connections and one connection respectively.
- `qprobe` checks the variable-size test. The `qchunks` series alternates
  the original framing (`before`) with an experiment sending the response
  header and payload separately (`after`). The 64 runs verify 799,488
  timed operations. The experiment was dropped. The `payload_bytes`
  column is blank on earlier tests, which all used 4 KiB.
- Labels beginning with `q-` are earlier diagnostic runs. The table
  includes completed runs only. The report covers admission failures on
  earlier builds. Blank counters indicate unavailable measurements.

Catalog bytes count complete documents read by SQL. They include page
cache hits. Packet counters cover the client side and process CPU time
includes the client and server. Diagnostic counters apply to the timed
interval. Audit counts cover setup and isolation checks too.
