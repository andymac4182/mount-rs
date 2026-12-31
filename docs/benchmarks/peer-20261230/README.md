# HTTP/3 peer costs on 30 December 2026 UTC

[Native 9P run 52725569173](https://github.com/andymac4182/mount-rs/actions/runs/52725569173/job/163193676553)
ran both endpoints on one Linux host. The downloaded connection-cost
archive matched GitHub's SHA-256
`b587307a539282ed2aed50f04b09b86e85bc2cd20d831431c878c0aad4e4d0d3`.
[The two initial checks](capacity.jsonl) include the per-second counts
and timings from the job log. Executable paths are reduced to basenames.
Each check kept 20,000 connections open for its own 60-second window.

| Operation at `a1bab161` | Verified | Minimum/s | p50 / p99 ms | Idle / active KiB per pair | CPU µs per reply |
| --- | ---: | ---: | ---: | ---: | ---: |
| 9P root GETATTR | 767,982 | 12,782 | 1.120 / 2.083 | 9.868 / 10.021 | 30.80 |
| HTTP/3 1 KiB echo | 719,987 | 11,988 | 0.987 / 3.441 | 97.304 / 109.355 | 72.73 |

The 9P rate includes only decoded replies. At 12,000 scheduled echoes/s,
13 HTTP/3 offers went unsent at cutoff and every issued request completed
in the window. No request failed. Both idle CPU samples were below the
Linux counter resolution. RSS includes both endpoints and the harness.
Kernel socket memory is outside the process sample.

## Separate certificate and shared crate changes

The [fixed-rate](cost-revisions.jsonl) and [uncapped](cost-saturation.jsonl)
comparisons used the same three release executables in all six orders.
Each pair of measurements has matching build identities. The controls
are `0d1d91ca` before shortening the certificate chain and `cc13cf98`
after. The candidate `a1bab161` includes the shared Agent Uplink update
at `adc644b67`. See the [workload and reproduction commands](../../connection-cost.md#compare-peer-certificates-and-shared-crates).

| Median of six runs | Before | Short chain | With shared update |
| --- | ---: | ---: | ---: |
| Setup for 20,000 links, s | 11.199 | 11.171 | 11.154 |
| Idle RSS, KiB/pair | 98.495 | 97.291 | 97.293 |
| Active RSS, KiB/pair | 110.726 | 109.332 | 109.357 |
| CPU µs/echo at 12,000/s | 73.49 | 73.74 | 73.39 |
| p50, ms | 0.999 | 0.998 | 1.001 |
| p99, ms | 2.847 | 3.132 | 4.708 |
| Uncapped echoes/s, two CPUs | 64,728 | 64,471 | 64,800 |
| Uncapped CPU µs/echo | 30.89 | 31.02 | 30.84 |

All 1,080 seconds exceeded 10,000 verified replies. The slowest second
per build was 11,907, 11,567 and 11,980 respectively. The candidate
finished 4,319,917 echoes on time with zero errors. The harness excluded
52 unsent and 31 late from the rate. Using the median of changes within
each order, the candidate saved 1.23% idle and 1.25% active RSS relative
to the first control, nearly all from the shorter chain. Uncapped
throughput moved +0.22%. The candidate's p99 was higher in five of six
orders (+66.75% paired median versus the first control) and ranged from
2.816 to 5.823 ms. This run establishes the capacity floor and a memory
saving. It leaves a tail latency question open.

## Compact QUIC events under load

[The Linux repeat at `046a0927`](https://github.com/andymac4182/mount-rs/actions/runs/52742035559/job/163240911160)
used the existing shared dependency pin `adc644b67`. The archive matched
GitHub's SHA-256
`836e71310528ec3f3218220252b3eebe62273d0defb71afe0c4fbffe11125b96`.
The [initial checks](capacity-events.jsonl) combine the artifact with
the corresponding seconds and latencies from the log. With 20,000 live
connections each, GETATTR verified 767,987 replies in 60 seconds, at least
12,787/s, with p99 of 2.099 ms. The separate default HTTP/3 test
verified 719,988 echoes in 60 seconds, at least 11,982/s, with p99 of
2.124 ms.

The [eight windows](cost-events.jsonl) alternate which release build
runs first in each pair. Both endpoints share one process. The driver
offered 12,000 1 KiB echoes per second over 20,000 links with four
workers. Each layout completed four 60-second windows. Median RSS
includes the whole process divided by the number of links. Idle CPU
was below the sampler's resolution for both layouts.

| Median | Default | Compact | Median paired change |
| --- | ---: | ---: | ---: |
| Idle RSS, KiB/pair | 97.28 | 91.37 | −6.07% |
| Active RSS, KiB/pair | 109.30 | 98.83 | −9.60% |
| Active CPU, µs/pair/s | 42.99 | 42.69 | −0.62% |
| CPU µs/echo at 12,000/s | 71.64 | 71.15 | −0.62% |
| p50, ms | 0.991 | 0.985 | −0.61% |
| p99, ms | 4.583 | 2.232 | −49.36% |
| Uncapped echoes/s | 64,890 | 65,291 | +0.63% |
| Uncapped CPU µs/echo | 30.77 | 30.59 | −0.60% |

All 480 seconds cleared the floor, with minima of 11,743/s and 11,679/s
respectively. The default completed 2,879,943 on time, excluding 27
unsent and 30 late. Compact completed 2,879,963 on time, excluding
37 unsent. Neither reported errors. The [uncapped runs](cost-uncapped.jsonl)
use two pinned CPUs and the same binaries. The small throughput gain
here differs from the local timings below and from the [Agent Uplink
adapter](https://github.com/andymac4182/agentuplink/blob/2a625c4ff/docs/benchmarks/peer-events-20261230/README.md).
Keep the feature opt-in. Use the [layout comparison commands](../../connection-cost.md#compare-the-two-quinn-event-layouts)
in this directory to recompute the table.

## Repeat with the shared pool and decoder

[Run 52746800217](https://github.com/andymac4182/mount-rs/actions/runs/52746800217/job/163257924037)
tested `17471374` with the Agent Uplink dependencies at `0de31ff1d`.
The connection-cost archive matched GitHub's SHA-256
`bd4f8f2a672fd7c28717be160217d08638f7fc94ed762f280800152484735318`.
The [initial checks](capacity-events-updated.jsonl) each used 20,000
live links for 60 seconds. For HTTP/3 the driver excluded four unsent
requests and 19 replies that arrived after the window. All 20,000 links
answered and the driver reported no errors.

| Workload | Verified | Minimum/s | p50 / p99 ms | Idle / active KiB per pair | CPU µs per reply |
| --- | ---: | ---: | ---: | ---: | ---: |
| 9P root GETATTR | 767,991 | 12,775 | 1.150 / 2.131 | 9.871 / 10.025 | 38.91 |
| HTTP/3 1 KiB echo | 719,977 | 11,839 | 1.210 / 7.462 | 97.280 / 109.319 | 106.35 |

The [eight fixed-rate windows](cost-events-updated.jsonl) and the
[uncapped controls](cost-uncapped-updated.jsonl) repeat the layout
comparison above. For each metric the last column takes the median
of four within-pair changes. Each job received its own hosted runner.
Comparing absolute rates across jobs cannot isolate the effect of
the dependency update.

| Median | Default | Compact | Median paired change |
| --- | ---: | ---: | ---: |
| Idle RSS, KiB/pair | 97.28 | 91.39 | −6.06% |
| Active RSS, KiB/pair | 109.33 | 98.80 | −9.62% |
| Active CPU, µs/pair/s | 63.35 | 63.66 | +1.46% |
| CPU µs/echo at 12,000/s | 105.58 | 106.10 | +1.46% |
| p50, ms | 1.226 | 1.213 | −0.07% |
| p99, ms | 6.394 | 3.051 | −54.99% |
| Uncapped echoes/s | 31,840 | 32,428 | +1.71% |
| Uncapped CPU µs/echo | 62.69 | 61.54 | −1.71% |

Idle CPU was below the sampler's resolution for both layouts. The
default verified 2,879,961 on time, with a minimum of 11,764/s, 35
unsent and four late. Compact verified 2,879,954 on time, with a minimum
of 11,961/s, 28 unsent and 18 late. Both cleared the floor in every
second with zero errors. Compact reduced memory in every pair. It
increased CPU per echo in three fixed-rate pairs and reduced it in
three uncapped pairs. Recompute both summaries using Agent Uplink
at `cbe03c42e` from this directory.

```sh
python3 -IB "$AGENTUPLINK/scripts/peer_cost_summary.py" --events cost-uncapped-updated.jsonl < cost-events-updated.jsonl
```

## Repeat with ordinary request vector growth

[The Linux run at `7c10c95d`](https://github.com/andymac4182/mount-rs/actions/runs/52772811451/job/163348765876)
used Agent Uplink `6e9e2f6dc`. This revision restores ordinary request
vector growth in QPACK. It keeps the smaller regular header map and a
single slot for a one-field section. The connection-cost archive matched
GitHub's SHA-256
`b2cf91965f520903ad8ef38dbd7c37ae868c6a44ef17e3dc6464cb2908169378`.

The [two default checks](capacity-events-kept.jsonl) held 20,000 connections
each for 60 measured seconds, with 12,800 GETATTR offers/s or 12,000
echo offers/s. Each check ran separately on the same host. All 20,000
HTTP/3 links answered, with 14 unsent requests at cutoff, no late
responses and no errors. Only replies verified in the window count.

| Workload | Verified | Minimum/s | p50 / p99 ms | Idle / active KiB per pair | CPU µs per reply |
| --- | ---: | ---: | ---: | ---: | ---: |
| 9P root GETATTR | 767,986 | 12,786 | 1.106 / 2.059 | 9.875 / 10.028 | 29.29 |
| HTTP/3 1 KiB echo | 719,986 | 11,982 | 1.087 / 2.218 | 97.259 / 109.240 | 86.36 |

Both endpoints share a process. The active CPU cost per pair per second
was 18.74 µs for 9P and 51.81 µs for HTTP/3. In both checks, idle CPU
was below the sampler's resolution. The memory column divides the entire
process RSS by 20,000 and excludes kernel socket memory.

The [eight additional windows](cost-events-kept.jsonl) alternated the
layout that ran first in each pair. [Uncapped controls](cost-uncapped-kept.jsonl)
used the same executables, pinned to two CPUs. The last column takes
the median of the four within-pair changes. Only compare the two layouts
on this runner. Other runs use different hosts.

| Median | Default | Compact | Median paired change |
| --- | ---: | ---: | ---: |
| Idle RSS, KiB/pair | 97.32 | 91.40 | −6.08% |
| Active RSS, KiB/pair | 109.37 | 98.80 | −9.62% |
| Active CPU, µs/pair/s | 51.29 | 51.39 | +0.20% |
| CPU µs/echo at 12,000/s | 85.48 | 85.65 | +0.20% |
| p50, ms | 1.096 | 1.080 | −1.32% |
| p99, ms | 2.209 | 2.173 | −1.63% |
| Uncapped echoes/s | 65,683 | 66,083 | +0.17% |
| Uncapped CPU µs/echo | 30.29 | 30.10 | −0.38% |

Every measured second cleared 10,000 verified echoes with no errors.
Default verified 2,879,940 on time, with a minimum of 11,966/s, 30
unsent and 30 late. Compact verified 2,879,934 on time, with a minimum
of 11,976/s, 47 unsent and 19 late. Compact reduced idle and active
RSS in all four pairs. Throughput at saturation and CPU per echo at
the fixed rate each moved in both directions. Keep compact events
optional. Recompute the summaries from this directory with Agent
Uplink at `6e9e2f6dc`.

```sh
python3 -IB "$AGENTUPLINK/scripts/peer_cost_summary.py" --events cost-uncapped-kept.jsonl < cost-events-kept.jsonl
```

## Local checks

[Unpinned Apple silicon samples](mac-revisions.jsonl) repeat the
two-worker, 256-link, 500-echo workload in six orders, with the repin
itself at `de9e92c3` as the third build. Throughput moved +3.06% versus
the first control and −5.79% versus the second. Other host work varied.
These samples use physical footprint, so keep them separate from Linux RSS.

[Four alternating pairs](mac-uncapped.jsonl) at `f5c1321f` isolate
`compact-quic-events` with the same unpinned workers. Each executable
ran one link for 50,000 echoes, then 256 links for 500 echoes each.
Subtract the one-link footprint and divide by 255. All four pairs used
less idle (−5.97%) and active (−9.69%) memory. Paired changes in CPU per
echo (+0.26%) and throughput (−0.48%) went in both directions. Recompute
these deltas with Agent Uplink at `e670c7561`.

```sh
python3 -IB "$AGENTUPLINK/scripts/peer_cost_summary.py" < mac-uncapped.jsonl
```

## Capacity after the collections update

[Native 9P run 52892632988](https://github.com/andymac4182/mount-rs/actions/runs/52892632988/job/163763297842)
tested `da274511` on a four-vCPU AMD EPYC 7763 runner. The connection-cost
archive matched SHA-256
`8c78b3d712d0b7920f4c00ad694edac75c5d91c0edb87bdc8cec3df581fcdd3c`.
The [verified results](capacity-events-collections.jsonl) include both
endpoints on loopback. Each operation held 20,000 connections for its own
60-second window.

| Operation | Verified | Minimum/s | p50 / p99 ms | Idle / active KiB per pair | CPU µs per reply |
| --- | ---: | ---: | ---: | ---: | ---: |
| 9P root GETATTR | 767,990 | 12,777 | 1.186 / 2.212 | 9.706 / 9.866 | 52.13 |
| HTTP/3 1 KiB echo | 719,988 | 11,781 | 1.575 / 15.694 | 96.910 / 108.961 | 139.39 |

All 20,000 HTTP/3 links replied, with zero errors, two offers unsent and
ten replies outside the window. Both idle CPU measurements were below
the sampler's resolution. The higher HTTP/3 p99 and CPU costs compared
with the previous run are measurements across runners. Isolating the
collections change requires testing both revisions on the same runner.

In the [four paired fixed-rate windows per layout](cost-events-collections.jsonl),
compact events reduced idle RSS by 6.14% and active RSS by 9.70% at the
median paired change. CPU per echo increased by 1.73% and p99 fell by
41.59%. The [uncapped comparison](cost-uncapped-collections.jsonl) measured
a median paired throughput change of −0.14%. Compact events remain opt-in.

## Capacity with the provisioned-view lock change

[Native 9P run 52972994504](https://github.com/andymac4182/mount-rs/actions/runs/52972994504/job/164013281721)
verified `c7ca74e8` on a four-vCPU AMD EPYC 7763 runner. The archived
measurements matched SHA-256
`f6858d2176498b537fcfa5858f9c41f16e373a1796dd61d9a4b366409a5f5a5d`.
The [per-second records](capacity-events-session-lock.jsonl) cover
separate 60-second loopback windows, each with 20,000 live connections.

| Workload | Verified | Minimum/s | p50 / p99 ms | Idle / active KiB per pair | CPU µs per reply |
| --- | ---: | ---: | ---: | ---: | ---: |
| 9P root GETATTR | 767,995 | 12,782 | 1.196 / 2.222 | 9.712 / 9.866 | 50.22 |
| HTTP/3 1 KiB echo | 719,974 | 11,566 | 1.610 / 14.659 | 96.944 / 108.915 | 139.85 |

All 20,000 HTTP/3 pairs replied. No request failed, two offers went
unsent, and 24 replies arrived after the window. Idle CPU for both
workloads was below the sampler's resolution. The [layout pairs](cost-events-session-lock.jsonl)
and [uncapped trials](cost-uncapped-session-lock.jsonl) used the same
binaries. At fixed rate, compact events reduced idle RSS by 6.12% and
active RSS by 9.67% at the median paired change. Uncapped throughput
changed by +1.41%. Compact events remain opt-in.

## Capacity with guarded timestamp updates

[Native 9P run 52980140391](https://github.com/andymac4182/mount-rs/actions/runs/52980140391/job/164037027640)
verified `d9c6fb55` on a four-vCPU AMD EPYC 9V74 runner.
The archived measurements have SHA-256
`5c0aaee161db538cf8989be96c4f02107c2de2d775e122d7c05e7bafaff812f6`.
The [per-second records](capacity-guarded-times.jsonl) cover two
60-second loopback windows with 20,000 simultaneous connections each.

| Workload | Verified | Minimum/s | p50 / p99 ms | Idle / active KiB per pair | CPU µs per reply |
| --- | ---: | ---: | ---: | ---: | ---: |
| 9P root GETATTR | 767,986 | 12,786 | 1.142 / 2.123 | 9.712 / 9.859 | 38.41 |
| HTTP/3 1 KiB echo | 719,992 | 11,876 | 1.195 / 2.966 | 96.994 / 109.016 | 101.80 |

All 20,000 HTTP/3 links replied. Eight offers went unsent, with zero errors
and zero replies after the window. The idle CPU readings for both workloads
were below the sampler's resolution. Active process CPU per pair per second
was 24.58 µs for 9P and 61.08 µs for HTTP/3. The earlier capacity run used a
different runner, so this repeat verifies the thresholds for this revision.

On macOS arm64, the locked workspace all-targets suite passed 3,518 tests
with 236 ignored across 269 suites. Both guarded timestamp regressions
passed. The separate workspace doctest run passed two tests across 45 suites.
The locked workspace build also completed successfully.

The earlier [mixed-release Linux run at `f8fbb3b2`](https://github.com/andymac4182/mount-rs/actions/runs/52978246814/job/164030943063)
passed with the peer port reservation fix. Its Redis-backed failover checks
verified crash takeover, clean handover, and all 76 writes acknowledged
across the outage. The [mixed-release run for `d9c6fb55`](https://github.com/andymac4182/mount-rs/actions/runs/52979746539/job/164035730673)
is tracked separately.

The workspace repeat at `be98397b` passed on macOS arm64, with a locked
workspace build, 3,518 all-target tests across 269 suites, 236 ignored and
zero failures. Two doctests passed across 45 suites. The 379 lockfile
records reachable from the 9P and HTTP/3 capacity fixtures match
`d9c6fb55`. The newer revision adds Linux block-workspace code, so its
[Linux qualification](https://github.com/andymac4182/mount-rs/actions/runs/52991138984)
is tracked separately.

The [Linux mixed-release job at `be98397b`](https://github.com/andymac4182/mount-rs/actions/runs/52991138984/job/164073748339)
passed with the candidate as node A and with the candidate as nodes B and C.
Each placement preserved all 76 writes acknowledged across failover and
verified one writer acquisition per takeover with increasing fencing tokens.

The [Linux workspace job at `be98397b`](https://github.com/andymac4182/mount-rs/actions/runs/52991138984/job/164073748396)
passed formatting, the independent lockfile and lock inventory checks, strict
workspace Clippy, and the locked all-target suite with 3,566 passed, 243 ignored,
and zero failures in 269 suites. The block-volume replay regression passed.
The [native Linux NFS probe at `3a8a4dcd`](https://github.com/andymac4182/mount-rs/actions/runs/52989846152/job/164069392497)
is separate from the opt-in NBD mount fixture.

The macOS arm64 observability qualification command set passed locally at
`bd7530ea` and in the [hosted observability job at `be98397b`](https://github.com/andymac4182/mount-rs/actions/runs/52991138984/job/164073748438).
Formatting, the locked workspace check, the observability-enabled N-API
check and strict observability Clippy passed. The hosted observability,
SDK, OTLP HTTP and CLI suites passed 423 tests with 54 ignored and zero
failures across 29 test harnesses.

The [hosted macOS workspace job at `be98397b`](https://github.com/andymac4182/mount-rs/actions/runs/52991138984/job/164073749251)
passed formatting, strict all-targets Clippy and the locked workspace
suite with 3,518 tests passed, 236 ignored and zero failures across 269
suites. The hosted Linux and Windows Rust jobs passed on the same revision.

At `9a739a81`, macOS arm64 also passed the local native checks using
disposable loopback mounts. The runs passed
one native WebDAV test, three native NFS tests, four concurrent SQLite
tests, six CLI NFS lifecycle tests and the core SQLite-over-NFS test.
The FoundationDB-enabled CLI NFS compile check passed. The fixtures
left no mounts behind. At `be98397b`, hosted macOS passed one native
[WebDAV test](https://github.com/andymac4182/mount-rs/actions/runs/52991138984/job/164073748691)
and all four
[concurrent SQLite tests](https://github.com/andymac4182/mount-rs/actions/runs/52991138984/job/164073748896).
The [hosted native NFS job](https://github.com/andymac4182/mount-rs/actions/runs/52991138984/job/164073748886)
is tracked separately.

The [hosted Linux capacity run at `a3d8a4bd`](https://github.com/andymac4182/mount-rs/actions/runs/53010618701/job/164139251474)
passed both 60-second workloads at 20,000 live connections each. The
[verified samples](capacity-verified-main.jsonl) preserve the 60 one-second
receipt counts, latency, and idle and active process costs.

| Workload | Verified replies | Lowest one-second count | p99 latency | Idle RSS per pair | Active RSS per pair | CPU per reply |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Native 9P | 767,989 | 12,787 | 2.224 ms | 9.71 KiB | 9.86 KiB | 52.26 µs |
| Authenticated HTTP/3 | 719,990 | 11,802 | 12.454 ms | 96.93 KiB | 108.85 KiB | 140.76 µs |

HTTP/3 verified 20,000 distinct links, with no errors or late replies and
10 unsent operations. Idle CPU was below the sampler's resolution in both
workloads. Active process CPU per pair per second was 33.45 µs for 9P and
84.46 µs for HTTP/3. HTTP/3 p99 was 2.966 ms on the earlier runner. The
repeat confirms the throughput floor and captures the spread in observed
latency between the two hosted runs.

The [repeat at `b773992d`](https://github.com/andymac4182/mount-rs/actions/runs/53011679083/job/164142936872)
used identical workload code and the same Ubuntu runner image version on
another runner. All 60 seconds passed for each workload at 20,000 live
connections. The [repeat samples](capacity-verified-repeat.jsonl) include
the verified counts and resource measurements.

| Workload | Verified replies | Lowest one-second count | p99 latency | Idle RSS per pair | Active RSS per pair | CPU per reply |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 9P over TCP | 767,984 | 12,784 | 2.136 ms | 9.71 KiB | 9.86 KiB | 38.84 µs |
| Authenticated HTTP/3 | 719,992 | 11,984 | 2.925 ms | 96.97 KiB | 109.00 KiB | 105.18 µs |

HTTP/3 verified 20,000 distinct links with no errors or late replies and
eight unsent operations. The 12.454 ms p99 from the previous run did not
recur. The reason for the difference between runs is undetermined.

The [capacity job at `903bc3c0`](https://github.com/andymac4182/mount-rs/actions/runs/53019310386/job/164171215167)
exercised Agent Uplink `2f4ff5f50` after the Meshmallow package migration.
The [verified samples](capacity-verified-meshmallow.jsonl) preserved a full
60-second receipt window with 20,000 live connections for each workload.

| Workload | Verified replies | Lowest one-second count | p99 latency | Idle RSS per pair | Active RSS per pair | CPU per reply |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 9P over TCP | 767,987 | 12,787 | 2.191 ms | 9.71 KiB | 9.86 KiB | 50.34 µs |
| Authenticated HTTP/3 | 719,974 | 11,981 | 11.440 ms | 96.90 KiB | 108.86 KiB | 133.49 µs |

HTTP/3 verified all 20,000 distinct links with zero errors. Four offers
were unsent and 22 verified replies arrived after the measured window.
Late replies were excluded from the throughput counts. Idle CPU was below
the sampler's resolution for both workloads. Active CPU per pair per
second was 32.22 µs for 9P and 80.09 µs for HTTP/3.

Local macOS arm64 verification of `903bc3c0` passed formatting, the
lockfile and lock inventory checks, the locked all-target workspace
check, and the locked workspace build. The all-target test run passed
3,514 top-level tests with 236 ignored and zero failures. Both workspace
doctests passed.

The [optional Ozone/FoundationDB job at `903bc3c0`](https://github.com/andymac4182/mount-rs/actions/runs/53019286607/job/164168209061)
failed at build time because the root lockfile paired Bindgen's Syn 2
parser with a Prettyplease formatter using Syn 3. Revision `59f585a7`
resolves Prettyplease to the Syn 2 release. The locked FoundationDB
feature check passed locally for the SDK, CLI and N-API. The locked
dependency trees for the 9P and HTTP/3 fixtures contain neither Bindgen
nor Prettyplease. The [hosted Ozone/FoundationDB rerun at `59f585a7`](https://github.com/andymac4182/mount-rs/actions/runs/53022146116/job/164178021940)
passed durable metadata, Ozone restart and reopen, and concurrent N-API
visibility. Its [storage artifact](https://github.com/andymac4182/mount-rs/actions/runs/53022146116/artifacts/18354303185)
records 3,306 write, read, and delete operations per second at 64 concurrent
callers. All 400 4 KiB lifecycles completed and all reads verified their
payloads.

At `59f585a7`, the locked all-target workspace suites and strict Clippy
passed on [Linux](https://github.com/andymac4182/mount-rs/actions/runs/53022146116/job/164178022316)
and [Windows](https://github.com/andymac4182/mount-rs/actions/runs/53022146116/job/164178022596).
Linux also passed the independent lockfile and lock inventory checks.

The hosted macOS run passed three privileged native NFS tests, six CLI
lifecycle tests, and the SQLite-over-NFS test. The FoundationDB-enabled
CLI NFS build also passed. [Native NFS job](https://github.com/andymac4182/mount-rs/actions/runs/53022146116/job/164178022401)
All four concurrent SQLite tests passed. [Concurrent SQLite job](https://github.com/andymac4182/mount-rs/actions/runs/53022146116/job/164178022357)

The mixed-release Redis failover checks passed with the candidate as
node A and with the candidate as nodes B and C. Those placements
preserved all 76 and 72 writes acknowledged across failover, respectively.
Each takeover acquired the drive once with the next fencing token.
[Mixed-release job](https://github.com/andymac4182/mount-rs/actions/runs/53022146116/job/164178022382)

The [W08 release build at `59f585a7`](https://github.com/andymac4182/mount-rs/actions/runs/53022146081)
passed the CLI tests and release builds for both macOS arm64 and Linux
x86_64 after the macOS runner retry. Both downloaded tarballs passed a
local check of their executable layout, published checksums, release
manifest, and 453-component SBOM.
[macOS artifact](https://github.com/andymac4182/mount-rs/actions/runs/53022146081/artifacts/18357375686)
· [Linux artifact](https://github.com/andymac4182/mount-rs/actions/runs/53022146081/artifacts/18354128921)

The [W08 run at `a71bb646`](https://github.com/andymac4182/mount-rs/actions/runs/53029501695)
also passed the CLI tests, release builds, and hosted download
verification for both targets.
[macOS artifact](https://github.com/andymac4182/mount-rs/actions/runs/53029501695/artifacts/18358276326)
· [Linux artifact](https://github.com/andymac4182/mount-rs/actions/runs/53029501695/artifacts/18356728902)

The [FoundationDB–RustFS rerun at `a71bb646`](https://github.com/andymac4182/mount-rs/actions/runs/53029501698/job/164202365239)
completed the composition and reopen tests, native CLI mount and reopen,
Node N-API checks, and a durable service restart. A separate client
committed a transaction through the original cluster descriptor after
restart. The complete composition took 10 minutes 26 seconds on this
runner. The 25-minute CI allowance covers cold builds. The previous
15-minute run had reached the passing native CLI test before it timed
out, while the Node and restart checks were still pending.

## Final hosted workspace qualification

All 40 jobs passed in the [mount-rs CI run at `a71bb646`](https://github.com/andymac4182/mount-rs/actions/runs/53029501698).
They include the locked all-target workspace suites on Linux, macOS,
and Windows, the native macOS NFS and observability checks, native
artifact aggregation, and the FoundationDB–RustFS restart check.
The other workflows triggered by the same revision also passed, including
the [CLI release build and download checks](https://github.com/andymac4182/mount-rs/actions/runs/53029501695).

All 24 jobs passed in the [Agent Uplink CI run at `8a1a69bea`](https://github.com/andymac4182/agentuplink/actions/runs/53014487947).
The [Agent Uplink capacity run at `e7bd03447`](https://github.com/andymac4182/agentuplink/actions/runs/52992585128)
used the same production transport code. The mount-rs capacity run at
`903bc3c0` used the same workload code and selected dependencies as
`a71bb646`. The later lockfile change pins a build dependency used by the
optional FoundationDB backend, outside the capacity fixtures' graphs.

The live [AWS S3](https://github.com/andymac4182/mount-rs/actions/runs/53022146110)
and [Cloudflare R2](https://github.com/andymac4182/mount-rs/actions/runs/53022146077)
workflows remain separate provider qualifications. The S3 run stopped
because the protected test bucket configuration was missing. The R2
run stopped at its December budget guard.
