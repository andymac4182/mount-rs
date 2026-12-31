# Connection cost and sustained capacity

On one Linux host at [`7c10c95d`](benchmarks/peer-20261230/README.md#repeat-with-ordinary-request-vector-growth),
20,000 TCP connections delivered at least **12,786 verified 9P GETATTR
replies/s**. A separate 20,000-link HTTP/3 test delivered at least
**11,982 verified 1 KiB echoes/s**. Each minimum covers all 60 measured
seconds. At p99 the times were 2.059 ms and 2.218 ms respectively.
Both endpoints ran on loopback. Idle to active RSS per pair rose from
9.875 to 10.028 KiB for 9P and from 97.259 to 109.240 KiB for HTTP/3.

The initial macOS measurements include both ends of each connection in a single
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

## Throughput follow-up on 29 December 2026

The [six rounds](mount-throughput.csv) cover all orders of three release
builds. Each process idled for one second after warmup and completed
32,000 byte-checked 1 KiB echoes over 128 connections. Use Agent Uplink's
sampler with `--three-way --links 128 --rounds 250 --idle 1` followed by
the three binaries below. Use a fresh target for the older checkout and
copy the same test fixture into it before building. The two newer builds
used the same checkout in sequence, with a rebuild of Quinn for the last.

| Variant | Revision | Median echoes/s | Median CPU µs/echo |
| --- | --- | ---: | ---: |
| pre | `b74ff395` with the fixture from `d00e83c8` | 15,147 | 99.29 |
| old | `d00e83c8` with on-demand stream slots | 6,894 | 109.32 |
| new | `c5d08bad` with Agent Uplink `e03a7b3d` | 15,053 | 72.24 |

The new build batches stream credit announcements when spare IDs are
plentiful, shares immutable TLS identity metadata and uses the shared H3
buffer and header changes. It won five of six throughput comparisons
against each control and used less CPU in all twelve. Against `old`,
the median of the six within-round changes was +37.0% throughput and
−28.4% CPU per echo. Median paired process footprint stayed within
0.2% of `old` in each phase and fell 18.0% idle and 33.4% active against
`pre`. The CSV shows whole-process KiB, without a one-link subtraction.

The shared Mac ran other workloads. The original control ranged from
1,699 to 17,663 echoes/s. Its median rate and the new median were within
1%, despite the paired wins. A ratio of medians differs from the median
of ratios. Treat the CPU result as the stronger signal and repeat on a
dedicated host before forecasting capacity.

The locked HTTP/3 transport, 9P, blob cache, cluster, remote and service
checks at `c5d08bad` passed 613 tests with 49 ignored. Strict Clippy passed
for those targets with `mount-rs-cluster/http3`. The standalone Quinn
suite passed 331 tests including doctests, with one ignored. Formatting
and `sh scripts/check-lockfiles.sh` passed.

## Static HTTP 200 response on 30 December 2026

[Four alternating pairs](mount-static-response.csv) compare `39419043`
and `7ff27992` with the same echo fixture, Rust 1.95.0 and the Agent
Uplink sampler at `--repeats 4 --idle 3 --links 128 --rounds 250`. The
shared dependencies advanced from `3b5ce422` to `7812c36e`, which reuses
a static QPACK block on bare 200 responses. This is a combined comparison.
Each row uses medians. Memory subtracts the corresponding one-link
control and divides by 127. The short idle sample excludes long timer cycles.

| Median | Before | After |
| --- | ---: | ---: |
| Idle KiB per pair | 102.99 | 103.75 |
| Active KiB per pair | 126.24 | 126.87 |
| CPU µs per echo at 128 links | 67.33 | 63.50 |
| Echoes/s at 128 links | 18,101 | 23,619 |

Median within-pair changes were +4.9% throughput and −6.2% CPU per echo.
Each version won two throughput pairs. The shared Mac and small sample
make the rate difference inconclusive. Memory moved less than 1%.

These measurements predate the AWS-LC provider change. After integrating
that change, the locked workspace run at `60f78cb8` passed 3,149 tests
across all targets, with 229 ignored. The doctest run also succeeded.

## AWS-LC and the static response in isolation

[Six alternating pairs](aws-paired.jsonl) used mount-rs `28e7e7ee`, Rust
1.95.0 and the same AWS-LC provider on a shared Apple Silicon Mac. For the
control, replace the Agent Uplink revision `7812c36e` in the root lockfile
with its parent `c5eb7539`. Those revisions differ only in the H3 static
response change. Restore the published lockfile for the second build.
Use the release test above and the [Agent Uplink sampler](https://github.com/andymac4182/agentuplink/blob/1d5b701f/scripts/peer-connection-cost.py)
with `--repeats 6 --idle 12 --links 128 --rounds 500`. Each pair includes
one-link controls with 10,000 echoes and 128-link processes with 64,000.
Feed the JSON lines to the [paired summary](https://github.com/andymac4182/agentuplink/blob/1d5b701f/scripts/peer_cost_summary.py)
on standard input. It calculates percentage differences within each pair
before taking their median.

| Metric | Control median | Static median | Median paired change |
| --- | ---: | ---: | ---: |
| Idle KiB/link | 104.57 | 103.56 | −1.20% |
| Active KiB/link | 127.94 | 127.24 | −0.39% |
| CPU µs/echo | 51.59 | 49.54 | −5.15% |
| Echoes/s | 38,355 | 39,839 | +4.94% |

Four pairs favored static responses on throughput and four on CPU.
These are local results. The twelve-second idle phase yielded incremental
CPU estimates close to zero, sometimes negative after control subtraction.
This transport leaves Quinn keepalives disabled. Agent Uplink configures
a five-second peer keepalive, so its idle workload differs.

## Smaller read buffers for 9P metadata sessions

The server now starts with a 1 KiB read buffer. A full read grows it to
4 KiB. A second full read at that size grows it to the existing 64 KiB
maximum. Queue limits, message limits and flow control are unchanged.
A first large write may take one extra read. Once the buffer reaches
64 KiB it stays at that size until disconnect.

[Six alternating pairs](p9-paired.jsonl) compared the 4 KiB initial buffer
at `28e7e7ee` with staged growth. Use the 9P release test and the same
sampler as above with `--repeats 6 --idle 3 --links 128 --rounds 200`.
One-link processes each performed 10,000 GETATTR operations. Processes
with 128 links each completed 25,600.

| Metric | Control median | Staged median | Median paired change |
| --- | ---: | ---: | ---: |
| Idle KiB/link | 25.07 | 22.30 | −11.06% |
| Active KiB/link | 28.16 | 25.13 | −10.44% |
| CPU µs/GETATTR | 23.04 | 25.24 | +8.85% |
| GETATTR/s | 84,364 | 77,127 | −8.31% |

Memory fell in all six pairs for both phases. Four short trials had lower
throughput. To check that result, [eight more alternating pairs](p9-sustained.jsonl)
used the same two executables and the sampler's `measure(binary, 128, 2000, 1)`
for 256,000 operations per process. Each build won four throughput pairs.
Median paired throughput changed by −1.41% and CPU per operation by −0.23%.
Throughput changes ranged from −57% to +70% on the shared Mac. These trials
support a memory saving. They cannot establish throughput parity or a
speedup. They do not measure sustained bulk writes.

## Sustained 9P TCP capacity

The manual capacity test holds 20,000 independent TCP sessions on one
listener. It requires at least 10,000 verified root GETATTR replies in
**each of 60 consecutive one-second windows**. The client and the server
share one process, one Tokio runtime and a loopback interface. Set
`TOKIO_WORKER_THREADS` to control the runtime size. The setup line records
the number of workers.
The server uses the regular 9P2000.L protocol path and an empty MemoryFs.
This measures metadata traffic. Results for a kernel mount, a remote
backend or real network links will depend on those systems.

Run on an otherwise quiet host. The test needs two sockets per session
plus the listener and runtime descriptors. Check that both the process
and the host have room for more than 40,000 open files. The load generator
binds available IPv4 loopback source ports starting at 16,384, skipping
ports already in use. This lets it exceed macOS's default automatic port
range without changing system settings.

```sh
ulimit -n
TOKIO_WORKER_THREADS=2 ./scripts/cargo-shared test --release --locked -p mount-rs-9p \
  --test protocol_integration -- --ignored --exact capacity::tcp_capacity --nocapture
```

For a smaller rehearsal set `P9_CAPACITY_LINKS=512 P9_CAPACITY_SECONDS=5`.

For Linux, run **Native 9P** with the `capacity` input selected. The
Ubuntu job runs the 9P workload followed by the HTTP/3 peer test on the
same host. They run separately, each with four Tokio workers, 20,000
connections, 12 seconds idle and 60 measured seconds. Only the job's
descriptor limit changes. The log includes every one-second count.
Both cost reports use the same pinned Agent Uplink sampler and include
the client and the server. The HTTP/3 trial sends a 1 KiB echo on each
request at 12,000 offers/s. For that trial the server checks both the
open population and the cumulative number of accepted handshakes.

The test accepts 64 to 20,000 clients, 2 to 300 measured seconds and
`P9_CAPACITY_IDLE_SECONDS` from 1 to 300. The throughput threshold stays
the same. Only the default scale and duration qualify for the full gate.

1. Each client negotiates the protocol, attaches its own root fid and
   completes a GETATTR. The test reports setup time, settles for 500 ms
   and prints `cost idle`. The default idle period is five seconds.
2. At `cost warmup`, 64 groups begin rotating through their clients at
   200 requests per second each. The first two seconds are excluded.
   The offered rate is 12,800 requests per second, with at most one
   outstanding request per group.
3. At `cost active`, the test counts replies by completion time. It
   checks the response type, request tag, basic attribute mask, root
   identity and directory bit. Every client must complete a measured
   request. No client reconnects. The server's live count is checked
   every second. Latency includes delay from the scheduled send time.
4. At `cost done`, all sockets are still open. The server closes and
   drains them, then the test reports p50 and p99 latency, per-second
   counts, mean and minimum rates, and drain time. Replies outside the
   measurement window receive no credit.

For cost measurements, sample the release test executable directly.
Use `cost idle` to `cost warmup` for idle samples and `cost active` to
`cost done` for active samples. The physical footprint includes both
ends of each link and the load generator's timing samples. Kernel
socket buffers are outside the process.

### What changed for large client counts

The live registry uses a persistent map. A connection or disconnect
copies the affected path and shares other client records. Closing still
takes the entire registry in one atomic operation. The connection loop
counts running requests and unsent replies together against the
in-flight limit. It keeps the write offset across partial writes, so
a slow reader can still send a version reset or close. The connection
needs no second writer task, reply channel or per-reply acknowledgement
channel. A version reset can run while one partial response finishes.
Only a flush that overlaps its target needs a completion signal to keep
the two replies in order.

The server allocates groups of tag slots and message counters on first
use. With 64-bit pointers and 16-byte `OnceLock<Box<_>>` entries, the tag
table for `NOTAG` and tags 0 through 63 takes 2,560 bytes including its
allocated groups and pages. The previous layout used 8,192 bytes. The
message counter table for VERSION, ATTACH and GETATTR takes 512 bytes
instead of 2,048. These are data structure sizes before allocator
overhead. Sessions using additional tag ranges or message types allocate
more pages, which stay live until teardown.

### Linux 9P result, 29 December 2026 UTC

At `793c56c0`, the [Ubuntu release run](https://github.com/andymac4182/mount-rs/actions/runs/52631664865/job/162879736419)
negotiated, attached and warmed 20,000 TCP clients in 2.57 seconds.
It kept them through five idle seconds, two warmup seconds and the
60-second measurement. Four Tokio workers served both sides.
All clients returned verified root attributes in that interval and
the server drained to zero connections in 0.65 seconds.

The test verified 767,979 GETATTR replies, averaging 12,799.65/s.
The slowest second delivered 12,779. Latency from the scheduled send
time was 1.16 ms at p50 and 2.14 ms at p99. See the
[60 per-second counts](benchmarks/p9-tcp-20261229.json).
The server used an in-memory filesystem. Disk I/O and remote provider
latency require separate measurements.

### Both transports on one Linux runner, 30 December 2026 UTC

The [four-vCPU run at 65887acf](https://github.com/andymac4182/mount-rs/actions/runs/52646812787/job/162922288275)
ran the tests in sequence. Each held 20,000 connections and reached
every client during its own 60-second measurement. Each of the 120
one-second counts exceeded 10,000 completions.

| Workload | Verified | Mean/s | Minimum/s | p50 | p99 | Idle KiB/pair | Active KiB/pair | CPU µs/reply |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 9P root GETATTR | 767,979 | 12,799.65 | 12,779 | 1.14 ms | 2.12 ms | 9.87 | 10.03 | 33.09 |
| HTTP/3 1 KiB echo | 719,982 | 11,999.70 | 11,984 | 1.04 ms | 3.02 ms | 98.44 | 110.58 | 78.90 |

These are gross process costs for both ends on loopback. Divide the
median process RSS by 20,000 for KiB per pair. The idle CPU counters
did not advance at the Linux clock resolution during the 12-second
sample. Active CPU averaged 0.42 and 0.95 cores respectively. RSS
excludes kernel socket memory. The two protocols do different work.

Of 720,000 scheduled peer offers, three went unsent at cutoff and 15
answers arrived in drain. There were no peer request errors and no
extra handshakes. The [counts and cost samples](benchmarks/host-capacity-20261230.json)
exclude drain from both rates. The peer test measures authenticated
transport. HTTP authorization and relay routing require their own run.

### Incremental 9P costs on Apple silicon, 30 December 2026 UTC

On an M1 Pro, the same two-worker TCP test compared `3be227f4` with
`194fe9c5` in eight alternating pairs. Each revision ran first in four
pairs. Each fresh process warmed its connections, idled for three
seconds, then verified 10,000 GETATTR replies on one connection or
500 on each of 128. For each pair, subtract the one-connection physical
footprint from the 128-connection footprint and divide by 127.

| Median | Before | After | Median paired change |
| --- | ---: | ---: | ---: |
| Idle footprint per additional pair | 22.17 KiB | 12.47 KiB | −44.3% |
| Active footprint per additional pair | 25.58 KiB | 12.16 KiB | −52.7% |
| CPU per GETATTR at 128 connections | 33.51 µs | 30.18 µs | −9.7% |

All three costs fell in all eight pairs. The idle CPU difference was
too small to resolve. The shared host was compiling other work, and
the candidate was faster in five pairs and slower in three. Use the
fixed-rate Linux test for sustained capacity.

The [first four pairs](benchmarks/p9-macos-20261230-a.jsonl) and
[second four pairs](benchmarks/p9-macos-20261230-b.jsonl) preserve
the raw samples and executable hashes. Run the Agent Uplink
`scripts/peer_cost_summary.py` reporter on each file separately.
The second file includes the sampler's explicit metric and worker
settings. Percentages summarize the individual before/after pairs.

### Paired Linux connection costs, 30 December 2026 UTC

The same checkout built release test binaries at `3be227f4` and
`65887acf` with Rust 1.95.0 and each revision's locked dependencies.
The host was a dedicated c8g.16xlarge running Ubuntu 24.04 arm64.
The sampler and its child ran on CPUs 1 and 2 with
`TOKIO_WORKER_THREADS=2`, one process at a time. No other load test or
compilation ran during the pairs. The order alternated between revisions.

Each revision used fresh one-link and 128-link processes, each with three
idle seconds after warmup. The one-link control ran 50,000 operations.
The original 10,000-operation control sometimes finished before the
sampler had three readings. Both revisions used the longer control for
all reported pairs. The 128-link processes ran 2,500 GETATTRs per link
or 500 HTTP/3 echoes per link. The RSS delta subtracts the matched
control and divides by 127. CPU per operation and throughput come from
the 128-link process, which contains both endpoints. Idle CPU was below
the resolution of the process counters.

| Metric | Before, median | After, median | Median of paired changes |
| --- | ---: | ---: | ---: |
| 9P idle RSS per additional link | 18.14 KiB | 8.06 KiB | −55.1% |
| 9P active RSS per additional link | 24.19 KiB | 8.06 KiB | −67.5% |
| CPU per GETATTR | 14.76 µs | 11.83 µs | −19.9% |
| GETATTR/s | 135,349 | 167,420 | +24.0% |
| HTTP/3 idle RSS per additional link | 100.72 KiB | 100.79 KiB | −0.03% |
| HTTP/3 active RSS per additional link | 128.94 KiB | 127.01 KiB | −1.6% |
| CPU per 1 KiB echo | 34.39 µs | 33.96 µs | −0.5% |
| Echoes/s | 58,040 | 58,703 | +0.3% |

All [six 9P pairs](benchmarks/p9-linux-20261230.jsonl) improved on
all four metrics. The [four HTTP/3 pairs](benchmarks/peer-linux-20261230.jsonl)
split evenly on throughput and CPU. The results provide no clear evidence
of a change to per-echo performance. Relative changes use each matched
pair, so they can differ from a ratio of the displayed medians. This
comparison covers both the source and dependency changes between the
revisions. It measures costs at 128 links, separate from the 20,000-client
sustained trials above.

Use `./scripts/cargo-shared test --release --locked --no-run` with
`-p mount-rs-9p --test protocol_integration` and
`-p tunnel-transport --test peer_stalls` at each revision. Keep both
executables for each protocol. The files include their SHA-256 digests.
The original Linux runs called the Agent Uplink sampler's `measure`
function with the counts above. Its paired command now accepts the
same operation floor. Run from an Agent Uplink checkout with the
executable paths set in the environment.

```sh
export TOKIO_WORKER_THREADS=2
taskset -c 1,2 python3 -IB scripts/peer-connection-cost.py \
  --repeats 6 --idle 3 --links 128 --rounds 2500 --minimum-operations 50000 \
  "$P9_BEFORE" "$P9_AFTER" > p9.jsonl
taskset -c 1,2 python3 -IB scripts/peer-connection-cost.py \
  --repeats 4 --idle 3 --links 128 --rounds 500 --minimum-operations 50000 \
  "$PEER_BEFORE" "$PEER_AFTER" > peer.jsonl
for rows in p9.jsonl peer.jsonl; do
  python3 -IB scripts/peer_cost_summary.py < "$rows"
done
```

### Recovery after a refused QUIC connection

A client handshake can span several Initial datagrams. In the two-slot
test a late fragment of an already refused attempt claimed the slot that
another client had just released. The original client had stopped trying,
so the new connection waited for a handshake that could never finish.
The instrumented test failed 9 times in 100 runs. After the fix it passed
100 consecutive runs with the same ten-second recovery deadline. The
two-slot and 128-slot tests then passed together three times.

The vendored Quinn endpoint remembers at most 64 explicit refusals for
three seconds from receipt. It checks both connection IDs, the version
and addresses. A fresh attempt with a new ID can use the released slot
immediately. Late fragments neither extend the timeout nor allocate
connection state. See the [Quinn patch notes](../vendor/quinn-proto/UPSTREAM_PATCH.md).

At `0f20b5c5`, a [fresh four-vCPU Ubuntu run](https://github.com/andymac4182/mount-rs/actions/runs/52666724440/job/162987986341)
again held 20,000 clients per transport, in separate 60-second windows.
The [per-second counts and process costs](benchmarks/host-capacity-20261230-admission.json)
exclude the 25 HTTP/3 responses that arrived during drain. Six offers
went unsent. All 20,000 peer links responded and there were zero errors.

| Workload | Verified | Minimum/s | p99 | Idle KiB/pair | Active KiB/pair |
| --- | ---: | ---: | ---: | ---: | ---: |
| 9P root GETATTR | 767,979 | 12,779 | 2.22 ms | 9.88 | 10.02 |
| HTTP/3 1 KiB echo | 719,969 | 11,524 | 10.54 ms | 98.40 | 110.54 |

The runner reported an AMD EPYC 7763. The earlier runner reported an
EPYC 9V45. Both cleared the rate floor. The different CPUs and the
absence of refusals during these windows prevent attributing latency
or CPU differences to the admission fix.

### Measuring shared stream permits, 30 December 2026 UTC

In the HTTP/3 transport, the request and response now share one permit
through Agent Uplink's `StreamLease::pair`. Either half can finish first.
Retaining a chunk retains its byte charge without holding the stream slot
open. The [split and drop test](../vendor/tunnel-transport/tests/peer_stalls.rs)
checks both release orders and the unsplit case.

The [Native 9P run](https://github.com/andymac4182/mount-rs/actions/runs/52688687332/job/163063484847)
at `d445f66c` used one four-vCPU Linux runner (Intel Xeon Platinum 8370C).
The [measurements](benchmarks/host-capacity-20261230-streams.json)
include both endpoints on loopback. Each transport held 20,000 connections
through a 12-second idle sample, warmup and its own 60-second measurement.

| Workload | Verified | Slowest second | p50 | p99 | Idle KiB/pair | Active KiB/pair | CPU µs/reply |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 9P GETATTR | 767,990 | 12,787 | 1.171 ms | 2.168 ms | 9.87 | 10.03 | 39.30 |
| HTTP/3 1 KiB echo | 719,995 | 11,976 | 1.249 ms | 2.744 ms | 98.51 | 110.69 | 115.95 |

All 20,000 HTTP/3 links replied. Five scheduled offers went unsent.
There were zero errors and zero replies during drain. The 9P test
scheduled 12,800/s and counted only verified in-window replies.
RSS here is the whole process divided by 20,000. Active CPU was
25.15 µs/s per 9P pair and 69.57 µs/s per HTTP/3 pair. Both idle
CPU readings were below the resolution of the sampler.

#### Comparing permit ownership on the same runner

The remaining processes ran serially with two Tokio workers pinned
to CPUs 0 and 1. Each used 128 connections, five idle seconds and 750
echoes per connection. The first comparison cycled through all six
orders of three binaries. Values are medians. Each change is the median
of six ratios to the baseline in the same group.

| Revision | Permit ownership | Echoes/s | Change | CPU µs/echo | Change |
| --- | --- | ---: | ---: | ---: | ---: |
| `583d7cd4` | Separate permit allocation | 32,713 | — | 60.91 | — |
| `c88682b6` | Share on split | 33,159 | +1.84% | 60.15 | −1.84% |
| `d445f66c` | Paired leases | 33,342 | +2.30% | 59.84 | −2.33% |

Paired leases took less CPU and finished faster in all six groups.
A second comparison alternated the baseline and paired leases in
six pairs, adding a fresh one-link control with 50,000 echoes per
revision. Throughput improved in four pairs, with a median change
of +0.63% and CPU per echo down 0.59%. Subtracting the control RSS
and dividing by 127 gave small increases of 0.27% idle and 0.32%
active. This run supports a modest CPU improvement. It gives no
evidence of lower resident memory.

An earlier [macOS sample](benchmarks/stream-permits-macos-20261230.jsonl)
used two unpinned workers, three idle seconds and 500 echoes per
link. Throughput changes for paired leases ranged from −34% to +75%
with a median of −6.77%. These runs shared a busy host. Keep them
separate from the pinned Linux measurements.

To reproduce the Linux workload, run
[`native-9p.yml`](../.github/workflows/native-9p.yml) with both
`capacity` and `peer_cost` enabled. To check the paired summary, use
`scripts/peer_cost_summary.py` from Agent Uplink at `d7296f30b`.

```sh
jq -c '.paired[]' docs/benchmarks/host-capacity-20261230-streams.json \
  | python3 -IB "$AGENTUPLINK/scripts/peer_cost_summary.py"
```

### Compare peer certificates and shared crates

The [six-order Linux comparison](benchmarks/peer-20261230/README.md)
kept 20,000 HTTP/3 links open at 12,000 scheduled echoes/s. Even the
slowest second of the updated build completed 11,980. The shorter chain
accounted for almost all of the 1.23% idle and 1.25% active RSS saving.
Uncapped throughput held steady, though p99 rose in five of six orders.

Dispatch [Native 9P](../.github/workflows/native-9p.yml) with
`peer_cost=true` and `peer_baseline=certificates` to compare
`0d1d91ca` (original peer chain), `cc13cf98` (omit self-signed issuers)
and the selected revision (including the shared crate update).
The default comparison still measures stream permits. Enable `capacity`
to run the separate 9P and HTTP/3 capacity checks as well.

The workflow builds three release binaries with isolated targets. It
checks that the peer workload and the shared capacity scheduler are
byte-identical and that all three Git revisions and binary digests differ.
Each binary runs in all six orderings. Each 60-second HTTP/3 window uses
20,000 live links, 256 slots, four Tokio workers and an offered
12,000 1 KiB echoes/s. Every second must have at least 10,000 verified
replies. Uncapped throughput uses those same binaries, two pinned CPUs
and 500 echoes on each of 256 links. Both endpoints share the process.

The connection-cost artifact includes the per-second counts, resource
samples and build identities. Recompute the two summaries with Agent
Uplink at `cbe03c42e` from the extracted artifact directory. The report
matches revisions, executable names, digests and positions across both
files before displaying any results.

```sh
python3 -IB "$AGENTUPLINK/scripts/peer_cost_summary.py" --revisions cost-saturation.jsonl < cost-revisions.jsonl
```

### Compare the two Quinn event layouts

In the [20,000-link Linux comparison](benchmarks/peer-20261230/README.md#compact-quic-events-under-load),
the compact layout used 6.07% less idle RSS and 9.60% less active RSS.
Both layouts sustained the required rate for all four minutes each.
The two-CPU uncapped test measured a 0.63% gain on that runner.

The [repeat at `17471374`](benchmarks/peer-20261230/README.md#repeat-with-the-shared-pool-and-decoder)
used Agent Uplink at `0de31ff1d`. At 20,000 connections, the slowest
seconds of the separate 9P and HTTP/3 checks delivered 12,775 verified
GETATTR replies and 11,839 verified echoes. In the paired HTTP/3 runs
the compact layout saved 6.06% idle and 9.62% active memory. CPU per
echo increased 1.46% at the fixed rate and fell 1.71% when uncapped.

With [Agent Uplink at `6e9e2f6dc`](benchmarks/peer-20261230/README.md#repeat-with-ordinary-request-vector-growth),
the compact layout saved 6.08% idle and 9.62% active RSS. The direction
of the throughput change split evenly across the four uncapped pairs.
The default layout delivered at least 11,966 echoes/s in all 240 seconds
of its four windows.

The `compact-quic-events` feature on `mount-rs-cluster` turns on HTTP/3
and the [optional Quinn queue layout](../vendor/quinn-proto/UPSTREAM_PATCH.md#compact-connection-events).
The default stays unchanged. Cargo unifies the feature for all users of
the same Quinn package in a build. The remote peer can use either layout.

On 64-bit macOS the layout tests measure 208 bytes per event with the
default and 112 with the feature. Common short headers stay inline. Long
headers and coalesced packets need one extra allocation when queued.
The event size alone does not predict resident memory or request cost.

Run the tests for both layouts, then check cluster integration.

```sh
./scripts/cargo-shared test --locked --manifest-path vendor/quinn-proto/Cargo.toml
./scripts/cargo-shared test --locked --manifest-path vendor/quinn-proto/Cargo.toml \
  --features compact-quic-events
./scripts/cargo-shared test --locked -p tunnel-transport --features compact-quic-events --lib --tests
./scripts/cargo-shared test --locked -p mount-rs-cluster --features compact-quic-events --lib --tests
```

Dispatch [Native 9P](../.github/workflows/native-9p.yml) with
`peer_cost=true` and `peer_baseline=events`. Both builds come from the
selected commit. The comparison checks the actual Cargo feature graphs,
test and scheduler input, and executable digests. It alternates the first
layout for four pairs of 60-second windows under the same 20,000-link
requirements as the certificate comparison.

It then pins two workers to two CPUs for four uncapped pairs with one
connection (50,000 echoes) and 256 connections (500 echoes each).
Both tests use the same release executables. With Agent Uplink at
`cbe03c42e`, run this command in the extracted connection-cost artifact.
It checks the recorded CPU pair, workload and rates, and binds both
controls to the matching executable in each 20,000-link window.

```sh
python3 -IB "$AGENTUPLINK/scripts/peer_cost_summary.py" --events cost-uncapped.jsonl < cost-events.jsonl
```

### Capacity after the dependency changes

The [Linux repeat](benchmarks/peer-20261230/README.md#capacity-after-the-collections-update)
verified the 20,000-connection floor again for 9P and HTTP/3. The
[dependency audit](benchmarks/collections-20261230/README.md) records the
PEM and persistent collections changes across all twelve Cargo lockfiles.
