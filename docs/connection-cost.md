# Connection cost on macOS

These measurements include both ends of each connection in a single
process. The HTTP/3 workload uses one UDP endpoint per side. The 9P
workload uses TCP and an in-memory filesystem. Both use two Tokio workers
and one outstanding operation per link. They exercise separate transports.
Do not add their costs together.

## Method

Use the same ignored `connection_cost` test on both revisions and run each
binary in a fresh process. Build from the repository root with an isolated
target. Cargo prints the executable path with `test --no-run`.

```sh
./scripts/cargo-shared test --release --locked --no-run -p tunnel-transport --test peer_stalls
./scripts/cargo-shared test --release --locked --no-run -p mount-rs-9p --test protocol_integration
```

Use [Agent Uplink's sampler](https://github.com/andymac4182/agentuplink/blob/a2f68f414b491e7919e6006403da67189987691a/scripts/peer-connection-cost.py)
on macOS. For HTTP/3 pass `--rounds 200 --idle 12`, for 9P pass
`--rounds 500 --idle 3`, then the two executable paths. The sampler runs
one and 128 links in each of three repetitions, reversing the binary order
each time. Each one-link control runs 10,000 operations. A 128-link run
completes 25,600 byte-checked 1 KiB echoes or 64,000 decoded root GETATTR
responses. Negotiation and a warmup on every connection precede idle.

For each phase, subtract the one-link median physical footprint from the
128-link median and divide by 127. The table reports the median of these
three differences. CPU per operation and operations per second come from
the 128-link processes. Physical footprint includes allocator retention
and active workload buffers. It excludes kernel socket buffers. The host
was shared with other builds, so elapsed rates are sensitive to scheduling.

## 9P TCP

Compared the 9P sources at `b74ff395` with the read buffer and framing
changes using the same locked dependencies and Rust 1.95.0 on Apple
Silicon. The initial read allocation falls from 64 to 4 KiB. It grows
after a full read. The server keeps the same queue limits and stops
retaining a large drained staging allocation. The physical saving differs
from the requested allocation because untouched pages need not be resident.

| 128 concurrent sessions | Before | After |
| --- | ---: | ---: |
| Idle KiB per pair | 38.05 | 25.32 |
| Active KiB per pair | 41.45 | 28.35 |
| CPU µs per GETATTR | 40.05 | 34.97 |
| GETATTR per second | 5,519 | 6,595 |

Idle CPU was below 1.2 µs per second per pair across these short samples.
The runs do not measure a kernel mount, external storage, bulk transfer
throughput or sustained idle timer costs.

[9P samples in execution order](p9-connection-cost.csv)

## HTTP/3 peers

Compared `b74ff395` with the local Quinn changes and the synchronized
`a2f68f41` Agent Uplink dependencies. Both builds used Rust 1.95.0.
This is a combined comparison, so the difference cannot be attributed
to any one crate. [HTTP/3 samples in execution order](mount-connection-cost.csv)

| 128 concurrent links | Before | After |
| --- | ---: | ---: |
| Idle KiB per pair | 126.87 | 101.17 |
| Active KiB per pair | 189.17 | 124.22 |
| Idle CPU µs per second per pair | 0.46 | 0.41 |
| CPU µs per echo | 122.45 | 131.82 |
| Echoes per second | 3,079 | 2,609 |

Idle CPU includes the entire process divided by the number of links.
The idle interval is shorter than mount's connection timeout. Agent
Uplink has different keepalive behavior, certificates and client lifecycle,
so compare each implementation with its own baseline. Memory fell in all
three comparisons. Throughput ranged from 1,819 to 8,413 echoes per second
before and 1,593 to 3,092 after. The median CPU and throughput results
warrant a follow-up under controlled load.

A [second series](mount-active.csv) alternated six pairs of processes
at 128 links with 250 echoes per link and a one-second idle interval.
Each version won three throughput comparisons. The median paired change
was −5.8% in throughput and +3.6% in CPU per echo. These are memory
savings with an unresolved speed tradeoff.
