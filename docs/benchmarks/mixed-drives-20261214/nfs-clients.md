# NFS connection tracking and memory use

These tests cover the NFS TCP server on the same ten-core macOS
host as the [HTTP drive trials](README.md). They measure a shared
NFS server. The independent-drive IOPS target uses only the HTTP
read, write and delete workloads.

## Keeping the connection count consistent

In the [Windows run](https://github.com/andymac4182/mount-rs/actions/runs/50034467435/job/154240371443)
the test had observed 16 surviving and 16 newly accepted connections.
The count was 31. Each accept inserted the connection into the map
and then incremented a separate counter. Each disconnect decremented
the counter before removing the entry. A reader could see a newer
map and an older count, or the reverse.

The count now comes from the same published map as the client list.
Two calls can still return different observations if a client joins
or leaves between them. A regression test inserts 1,600 records on
eight threads, removes odd IDs and checks the count against the
survivors. The original registry functions left their separate
counter at zero. The new test also verifies that removing another
ID updates the count while a reader holding the prior snapshot
still sees that ID.

## Cost of changing the registry

We exercised the server's registration and removal functions
directly, with connection objects, synthetic loopback addresses
and shared sessions. Each trial added all clients, checked their
IDs and peers in arrival order, timed 16 listings and 100,000
count queries and removed every client. We checked that the list
and count were empty at the end. The eight-thread stress case
splits both operations over eight threads. In production, one
accept loop inserts and many serving tasks can remove.

The table reports medians over six rotations of six builds. Each
build occupied every position once. The [release measurements](nfs-roster-registry-measure.csv)
exclude instrumentation. The separate [allocation trials](nfs-roster-registry-observe.csv)
count requests to the Rust system allocator, including zeroed
allocations and reallocations at the requested new size. Add
and remove costs exclude listing, counting and socket I/O.

| 1,000 clients | Add and remove ms, one thread | Allocation calls | Cumulative MiB | Add and remove ms, eight threads | Cumulative MiB, eight threads | List µs, one thread |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `old`, full map copy with a counter | 312.116 | 1,007,011 | 3,153.64 | 1,319.211 | 4,987.70 | 799.45 |
| `unified`, full map copy using the map length | 391.787 | 1,007,011 | 3,153.64 | 1,316.956 | 5,175.57 | 1,074.86 |
| `arcs`, copy the map but share each connection | 11.705 | 7,011 | 47.96 | 56.297 | 79.14 | 830.21 |
| `ordered`, persistent ordered map with inline records | 60.941 | 131,166 | 281.44 | 187.167 | 572.42 | 256.34 |
| `trie`, persistent hash map with shared records | 4.072 | 9,696 | 4.84 | 10.062 | 8.46 | 1,313.05 |
| `tree`, persistent ordered map with shared records | 2.785 | 8,974 | 7.31 | 9.492 | 12.07 | 288.46 |

The chosen `tree` design copies only the affected branches and
shares the connection records. The numeric IDs also give the
required order directly. The hash trie allocated fewer bytes but
needed a sort for each list. At 32 clients the flat map of shared
records had the fastest update time, 0.176 ms versus 0.299 ms
for the ordered map and 1.044 ms for the original. An isolated
count lookup cost 10.7 ns on the chosen build versus 0.8 ns
for the old counter.

Cumulative allocated bytes include storage that is repeatedly
released. In the one-thread trial, the net bytes still allocated
after registering 1,000 clients were 2,406 KiB before and 1,293
KiB after. The reduction in memory held at once is much smaller
than the reduction in allocation volume.

## Checking all 1,000 connections together

We opened 32 sockets at a time, waiting for each group to appear
on the server before starting another. The last group contained
eight. The test kept all sockets open, checked the 1,000 unique
IDs in order, then ran four rounds of MOUNT v3 NULL calls. Each
round used every connection once in groups of 32. Every third
call used seven-byte RPC fragments. We decoded each reply, checked
its transaction ID and success status and required an empty result.
After closing the sockets we waited for the list and count to
reach zero and checked closure on each saved handle.

First, [six rotations](nfs-paced-connections-measure.csv) compared
the original, the new registry alone and the new registry with
smaller buffers and the `move` decoder discussed below. In the
[allocator runs](nfs-paced-connections-observe.csv) the live
increase after opening fell from 80.04 MiB to 78.83 MiB with the
registry alone and to 18.04 MiB with the buffer changes.

The original connection loop allocated 64 KiB for each read buffer
and immediately reserved room for 16 replies. The new loop starts
with 4 KiB, grows to 64 KiB on a full read and allocates the reply
batch on demand. A heavily used connection can still grow to the
original sizes.

We ran four more pairs on the selected implementation, including
the final decoder. Medians come from [separate timing](nfs-pacedfinal-connections-measure.csv)
and [allocation measurements](nfs-pacedfinal-connections-observe.csv).
All 16 trials verified all 4,000 calls and all 1,000 closes.

| Measure | Before | After |
| --- | ---: | ---: |
| Open and register 1,000 clients | 150.36 ms | 29.28 ms |
| Serve 4,000 verified calls | 59.60 ms | 59.90 ms |
| Drop sockets and remove 1,000 clients | 1,181.22 ms | 12.76 ms |
| Extra live bytes after opening | 80.04 MiB | 18.04 MiB |
| Extra live bytes after the calls | 85.06 MiB | 23.59 MiB |
| Allocations from opening through close | 1,880,707 | 164,798 |
| Cumulative allocation volume | 6,411.92 MiB | 54.51 MiB |

The counts include server and client allocations in a single test
process. Live changes subtract releases from requested bytes since
the start. They exclude kernel socket buffers. We sampled after
50 ms at rest, outside the timed intervals. The socket vector was
reserved before the first sample and dropped before the last one.
Releasing that vector and other earlier allocations can give a
small negative change after close. The main gains were in opening,
closing and memory use. Call service time was nearly unchanged.

### Startup limits observed on this host

* Starting successive groups of 50 without waiting for acceptance
  caused connection resets on both the original and the registry
  build. The host's TCP listen backlog limit was 128. We made no
  kernel changes.
* In the first six-rotation comparison, the client ran out of local
  addresses during setup of the 14th timed trial. After the earlier
  sockets expired, we restarted that entire trial and finished the
  rotation. We separated later groups of trials. There were no
  retries of timed RPCs.
* These checks establish 1,000 simultaneously live loopback sockets
  after paced admission. They do not test 1,000 simultaneous SYNs,
  kernel mounts, private drive isolation or remote NFS throughput.

### Repeating the connection check

On Unix use a shell with room for 2,048 or more free descriptors.
Run from the repository root. The test prints the three elapsed
times in microseconds. It does not enable allocator instrumentation.

```sh
ulimit -Sn 4096
./scripts/cargo-shared test --release --locked -p mount-rs-nfs \
  --test bench_reply_writer -- --ignored --exact bench_live_clients --nocapture
```

## RPC record allocations

A complete, unfragmented call can go straight from a socket read
to the returned record. For a split call the assembler keeps
the incomplete bytes. When a large record ends exactly at a read
boundary, it can hand over that allocation. It keeps at most
64 KiB of spare input buffer after consuming a call with a short
suffix.

There is a tradeoff. Merely dropping the large input buffer saved
idle memory but forced the next call to grow it again. With a
128 KiB payload the final four bytes of the framed message could
double an already large allocation. In the [first four rotations](nfs-assembly-messages-measure.csv)
the `copy` version skipped the intermediate fragment vector,
`direct` added the complete-read shortcut and `move` could also
return a large input buffer. At 64 KiB per read these three
versions [allocated](nfs-assembly-messages-observe.csv) 589,920,
589,920 and 458,848 bytes per 128 KiB record respectively. The
original decoder reused its input buffer but kept its high-water
capacity and allocated 262,352 bytes per record.

The selected version (`reserve`) reserves room for the marker and
payload when growth is necessary and at least half a large payload
by size has arrived. It does not allocate a declared record based
on a length marker alone. We [repeated the timing](nfs-markers-messages-measure.csv)
and [allocation tests](nfs-markers-messages-observe.csv) with six
rotations of the original decoder (`tree`), `move` and `reserve`.
Each case reused one decoder and verified every returned byte.
The figures are medians of per-record costs for `tree` and `reserve`.

| Payload and delivery | Records per trial | Decode ns | Allocation calls | Allocated B |
| --- | ---: | ---: | ---: | ---: |
| 50 B, complete | 80,000 | 96 → 55 | 3 → 2 | 196 → 74 |
| 4 KiB, complete | 20,000 | 391 → 234 | 3 → 2 | 8,288 → 4,120 |
| 128 KiB, 64 KiB reads | 4,096 | 12,329 → 8,918 | 3 → 2 | 262,352 → 131,172 |
| 128 KiB, 4 KiB reads | 4,096 | 12,984 → 11,473 | 3 → 7 | 262,367 → 258,148 |
| 8 KiB, eight fragments in 350 B reads | 10,000 | 1,135 → 1,124 | 10 → 10 | 16,480 → 16,480 |

The 4 KiB delivery test shows the cost of releasing the input
buffer. The server starts each connection with 4 KiB and grows
to 64 KiB after a full read. A sustained stream of short reads can
still need more allocation calls than the old assembler. The
fragmented control showed essentially unchanged allocation costs.
