# Host disk cache performance

See the [RAM policy and capacity results](benchmarks/cache-layout/ram.md),
[macOS and Linux measurements](benchmarks/cache-layout/results.md) and
[comparison of grouped and individual writes](benchmarks/cache-layout/write-batching.md).

New disk caches default to hybrid. The SQLite worker serves inline payloads
through 16 KiB. Segment and per-key file reads use portable I/O by default.
They use a vectored read into the header
and final payload, then verify both hashes. The optional Linux path sends an
opened file to one Tokio Uring runtime per shared budget for payloads above
64 KiB. Smaller reads stay on the admitted worker. The ring uses READV with
owned buffers. A blocking worker retains the permit and invalidation guard,
waits for completion and verifies the result. The extra handoff is expensive
for small hits. The individual file layout still uses a temporary file
and atomic rename for each fill.

[Michael LaPlante's example](https://michaellaplante.com/blog/2026-06-09-unlocking-peak-performance-with-rust-and-io-uring/)
illustrates one read followed by a wait for completion using the
[low-level Rust interface](https://github.com/tokio-rs/io-uring).
The cache uses [Tokio Uring](https://github.com/tokio-rs/tokio-uring),
which uses that interface internally. Its driver can run multiple requests
on one ring. The measurements here include our channel round trip,
worker admission and verification. Other ways of submitting and
completing Linux I/O can have different costs.

## Small reads on the Linux backend

The original ring measurements below predate the small-read bypass. A follow-up
on the same VM isolated warm 4 KiB hits with 25 clients and four permits.
Each pass ran 10,000 reads in ring, portable, portable, ring order. Temporary
timestamps around the channel send, ring task start, READV future and reply
showed the following mean times in the two instrumented ring passes.

| Stage | First pass (µs) | Last pass (µs) |
|---|---:|---:|
| Dispatch to ring task | 51.8 | 35.3 |
| READV future including scheduling and allocation | 121.9 | 92.5 |
| Reply to resumed worker | 54.9 | 41.7 |

The two portable passes spent 12.7 and 15.1 µs on the whole file stage.
A worker holds its permit while waiting for the ring, so the delay also
increases queueing for other readers. The READV interval includes runtime
scheduling and cannot be attributed entirely to the device.

The first bypass used the portable read on the current worker for payloads
up to 4 KiB. In a second pass sequence without instrumentation, file time fell
to 10.2 and 11.3 µs with the ring configured, versus 11.2 µs in both portable
passes. Ring-configured throughput was 35,681 and 29,801 reads/s versus
32,986 and 31,208 portable. No timed read reached backing storage. Host load
varied between sequences, so compare the two paths within each sequence.
The [subsequent Linux comparison](benchmarks/cache-layout/performance.md#linux-ring-comparison)
also found a regression on warm 64 KiB reads and led to the current
64 KiB cutoff.

## Linux component measurements, 2026-12-29

[Individual runs in execution order](benchmarks/disk-cache-20261229/linux.csv).
Values are medians of four runs per configuration. Each cell gives completed
reads/s and read p99 in milliseconds. Throughput includes barrier waits,
byte comparisons and any concurrent writes. Per-read latency ends when the
read returns. The underlying memory fixture yields once per GET.

| Workload | 8a759aae | Portable | Linux ring |
|---|---:|---:|---:|
| Warm 4 KiB | 8,621 / 6.63 | 8,990 / 6.64 | 3,039 / 17.98 |
| Warm 1 MiB | 314 / 151.40 | 442 / 95.71 | 341 / 110.05 |
| Mixed 4 KiB with eviction | 3,309 / 14.74 | 4,572 / 8.53 | 2,745 / 14.39 |
| Same-key 4 KiB misses | 3,103 / 14.82 | 31,155 / 2.58 | 39,702 / 1.94 |
| 1 MiB after page eviction advice | 201 / 160.79 | 274 / 108.69 | 320 / 83.76 |

- Warm 1 MiB and mixed throughput improved in all four portable comparisons.
  Warm 4 KiB results overlapped substantially. For warm 1 MiB, portable
  admission averaged 23.57 ms per request at the median run, dispatch
  0.78 ms, file work 0.77 ms and checksums 6.19 ms. Admission includes
  queueing behind the other readers. More threads cannot remove hashing.
- Each mixed run completed 2,000 hot reads, 400 unique puts and 361 evictions,
  with no timed backing GETs. Warm and page-advised runs also had zero timed
  backing GETs. The older contention example now writes a separate key and
  has room for concurrent reservations. Its 4 KiB mixed sweep completed
  all 24 configurations with zero timed misses.
- Each miss round sent 25 clients to one new key. Portable and ring fetched
  exactly 80 times for 2,000 reads, versus 1,999–2,000 before. This measures
  sharing and fill behaviour. Almost no ring reads occur in this workload.
- With optional background fills, the same misses returned at a median
  166,208 reads/s and p99 0.64 ms. This excludes draining work. Backing GETs
  were 81, 84, 84 and 84. Completed fills were 63, 13, 35 and 59, with
  18, 71, 49 and 25 skipped respectively. Measure subsequent cache hit rates
  before enabling this for expensive backing stores.

## Scope and reproduction

Rust 1.95 release builds, Linux 7.0.14 LinuxKit ARM64 in Docker Desktop on a
busy shared Mac, container-local temporary files, four Tokio runtime threads,
four cache worker permits, four fill slots and 25 clients. The isolated
network-disabled test container allowed ring syscalls. The default container
profile refused ring setup. Use a runner with permission to create a ring.
The Linux build used the core and host sources in a reduced workspace with
the same dependency versions. The baseline ran the same workload driver
against the original host source, omitting unsupported selectors and filling
the four unavailable timing columns with zeros.

For cold advice, 100 separate files were synced and given POSIX_FADV_DONTNEED
before one pass. The kernel can ignore the hint and the host retains its own
cache. The ring led in this sample but trailed in an earlier exploratory run.
Remeasure on the deployment filesystem with a working set larger than RAM
and collect device counters before drawing a physical storage conclusion.
These results exclude networking, kernel mounts and real backing storage.

Run from the repository root on Linux. The first command also works without
the feature on macOS and omits the page-advice case.

```sh
./scripts/cargo-shared run --release --locked -p mount-rs-host --example disk_cache_workloads -- portable
./scripts/cargo-shared run --release --locked -p mount-rs-host --example disk_cache_workloads -- background
./scripts/cargo-shared run --release --locked -p mount-rs-host --features io-uring --example disk_cache_workloads -- ring
./scripts/cargo-shared test --locked -p mount-rs-block-cache --features io-uring --lib ring_verifies -- --ignored
DISK_AUDIT_SIZE=4096 DISK_AUDIT_MIXED=1 ./scripts/cargo-shared run --release --locked -p mount-rs-host --example disk_cache_contention
```

See [server configuration](serve-http-runbook.md#disk-cache-scheduling) for
the opt-in switches and counters.
