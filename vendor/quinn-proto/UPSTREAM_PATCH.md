# Vendored `quinn-proto` 0.11.18 patch

This directory is a complete copy of the crates.io `quinn-proto` 0.11.18
package, which `quinn` 0.11.12 requires. The version is unchanged. The
upstream license remains `MIT OR Apache-2.0`.

The first source change is in
`src/connection/streams/state.rs::StreamsState::queue_max_stream_id`: the
announcement threshold changes from `diff > max_concurrent / 8` to `diff > 0`.
It carries forward the patch previously applied to 0.11.17 in the
agentuplink revision `626ba9365b5d3e1faf8265f0b6ff50cc9111b749`; upstream
0.11.18 still has the old threshold.

When a peer has consumed its previously announced stream IDs, a completed
stream can therefore advertise one newly available ID immediately. The old
hysteresis is unsafe for the tunnel's fixed stream ceiling: seven completions
at a configured limit of 128 leave `diff == 7`, below the old threshold of 16,
so the next H3 open can remain blocked indefinitely.

The tradeoff is more frequent `MAX_STREAMS` control frames when streams are
short-lived. The patch does not raise a QUIC or application cap, add a
connection, or change a timeout.

## Second change: no `std::sync::Mutex`

The four mutexes outside test code are replaced by `Turn`, a small
compare-and-swap exclusive cell added in `src/turn.rs`: `TokenMemoryCache`,
`BloomTokenLog`, and the qlog stream handle (`QlogStream`, built in
`config/transport.rs`). Each `.lock().unwrap()` becomes `.lock()`, and one
test reads through `get_mut()` without the `unwrap()`. `Cargo.toml` is
unchanged, so no lockfile moves.

These sections are a few map or filter operations taken once per handshake
(or per qlog event when that feature is on), so a contender spins and then
yields instead of parking. `Turn` has no poisoning: where upstream would
panic on a poisoned mutex, a later caller proceeds.

To carry this forward to a new upstream release, copy `src/turn.rs`, add
`mod turn;` to `src/lib.rs`, and repeat the replacements above. The crate's
own tests pass with `--features qlog,bloom` (303 unit, 3 doc).

## Why `TokenMemoryCache` keeps its cell

`TokenMemoryCache` is called once per client handshake (`take`) and once per
NEW_TOKEN frame (`insert`), and by default holds at most 256 names with two
tokens each. Two versions without the cell were built and measured against it
with `token_memory_cache::tests::token_cache_bench` (release build, Apple M1
Pro, three rounds, per-call time at the median). Both passed the existing
tests and a comparison against the cell version on a full cache; both were
slower, so the cell stays.

Each replaced the single map with a table of buckets, each bucket an immutable
value swapped by compare-and-swap, so a call copied one bucket and not the
whole cache.

| Call, one caller | `Turn` cell | Buckets in `arc-swap` | Buckets under `crossbeam-epoch` |
|---|---|---|---|
| `insert`, name present | 92 to 102 ns | 203 to 285 ns | 117 to 130 ns |
| `insert`, new name, cache full | 166 to 174 ns | 677 to 686 ns | 414 to 434 ns |
| `take`, token present | 54 to 63 ns | 247 to 255 ns | 59 to 61 ns |

With eight callers on one cache the cell version completed 9.5 to 12.2 million
`insert` calls a second against 5.4 to 7.4 million for the epoch version, and
3.2 to 4.1 million evicting inserts against 1.0 to 1.4 million; `take` was
level (5.7 to 9.6 million against 8.7 to 10.0 million).

The cost is structural. The cell version already pays one allocation and one
hash per insert; a copy-on-write bucket adds a pin or a guard, a deferred
free, and the bookkeeping that finds the least recently used name without a
recency list.

## Shared H3 flow control

The opt-in `share_stream_receive_window` extension is local to this
workspace and its sister transport. It assumes a fixed H3 stream count
with only clients initiating bidirectional streams. Set byte windows and
stream counts before connecting. Root Cargo patches must select this
copy of Quinn for both ends to gain the progress guarantee.

Let W be the advertised connection window, S the initial stream window,
N the number of usable request and unidirectional slots, B = floor(S/8)
and U = floor(S/2). On matching peers each stream can advance by B,
which is sufficient to elicit the next MAX_STREAM_DATA. Reserve N times
B, a MAX_DATA increment U, and the outstanding extra stream credit.
Leave S + U outside this reserve for a fresh burst after a prior transfer.
Lend at most 32 MiB in total and always stay within W. An idle connection
allocates no payload buffers for that allowance.

The sender can spend surplus normally. Under pressure the send limit is
the larger of the surplus and this stream's remaining share plus explicit
reader grants, still bounded by real QUIC and local send limits. A locally
paused writer wakes on a sufficient MAX_DATA increase, on new stream
credit, or on cancellation. The receiver grants up to one additional
window after S/32 bytes have been consumed and makes the rest available
after S/2. A borrower that stops reading retains its grant until its
receive half retires. Stopping a read before FIN or reset does not return
the grant early. There is no tenant identity at this layer.

A previous fixed-window Quinn reader can use the sender reserve if its
limits fit, allowing for its larger W/8 credit update. Different aggregate
windows or slot counts retain ordinary QUIC behavior. An old sender can
still stall its traffic direction. Upgrade both endpoints before relying
on progress under full load. Limits on application-owned data are separate.

The first RTT sample enables lending. The target per-stream window is
the connection budget times the minimum observed RTT divided by 160 ms,
clamped between S and W. At the 8 MiB default this keeps the first 258 KiB
on short paths, permits about 512 KiB at 10 ms and makes the full spare
pool available at 80 ms. The 160 ms scale is a policy choice from a
loopback bulk-plus-echo comparison. It is not a rate measurement. A
larger explicit connection budget scales the target. A lower minimum
limits future grants only. Retest concurrent small-request latency and
bulk throughput on the actual inter-host paths before changing it.
