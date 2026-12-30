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
