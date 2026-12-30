# Vendored `quinn-proto` 0.11.19 patch

This directory is a complete copy of the crates.io `quinn-proto` 0.11.19
package, compatible with `quinn` 0.11.12. The version is unchanged. The
upstream license remains `MIT OR Apache-2.0`.

## Batch stream ID announcements while the peer has headroom

`StreamsState::queue_max_stream_id` in `src/connection/streams/state.rs`
uses the rule from [Agent Uplink at bae41616](https://github.com/andymac4182/agentuplink/blob/bae41616134883d27f65d36d1927e459fd74876a/vendor/quinn-proto/src/connection/streams/state.rs).
While more than half the configured limit remains available, queue a
`MAX_STREAMS` update after more than one eighth of the limit has been
returned. At or below half, queue every newly available slot. This avoids
sending a control frame per short-lived request on lightly occupied links.

The original 0.11.18 threshold alone could strand a peer that consumed all
128 announced IDs and had only one stream finish. The previous mount patch
queued every completion. The new rule still returns one slot at exhaustion,
and the packet receive path rechecks pending credit as the peer opens more
streams. It changes no stream cap or timeout. Run
`stream_ids_are_announced_when_the_peer_needs_them` and
`exhausted_peer_gets_one_replacement_id_in_either_direction` when updating.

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

The peer adapter opts in only for a configured 256 KiB stream body,
a connection body budget of at least 8 MiB and at most 128 request
streams. Other configurations retain their original initial windows.

Let W be the connection window, N the total number of stream slots and
D the configured stream burst. A sender may predate this patch. Initially
advertise S = min(D, max(1024, floor((W - floor(W/8)) / (N + 1)))) on
all streams. Use the same S in the local receive state. For the default
128 bidirectional and 16 unidirectional streams, W is 8 MiB plus 3 KiB,
D is 258 KiB and S is 50,639 bytes. The first flight accommodates one
ordinary MAX_DATA interval even when other streams stop reading. Tiny
windows can be too small for the floor. Ordinary connections retain their
configured stream limits.

The experimental QUIC transport parameter `0x2a4d455348464c31` carries
version 1 on opted-in links. This is a local convention without an IANA
assignment. Both directions must agree on S, W, version and slot counts.
With compatible fixed-window peers only a conservative sender reserve
is possible. Unknown versions receive no extension. A mismatch in W or
slot counts disables the reserve. Never raise the slot count after setup.

For compatible version 1 peers, reserve B = min(floor(S/3), 16,512)
per bidirectional slot, floor(S/8) per unidirectional slot and floor(S/2)
for MAX_DATA. Let U be W minus this reserve. The fixed additional stream
credit E is U - floor(U/3) - S, capped at 32 MiB. If there is insufficient
space, skip the extension. No new payload queue or timer is needed.

The initiating endpoint sends the response credit with its first write.
For an upload, reading B bytes triggers an extended MAX_STREAM_DATA.
Every extended limit is S + E plus bytes consumed, so an update lost or
coalesced on the wire cannot grant the same bytes twice. The sender
subtracts S + E from that limit, saturating at zero, to estimate bytes
consumed. Only the remaining outstanding bytes count against its local
read-ahead cap. A fully consumed open stream no longer ties up a loan.

On a crowded link where all active first bursts would exceed the send
window, a new writer is limited to 2B until the reader consumes 2B.
The delay target T is the larger of D and W times the minimum RTT
above 3 ms divided by 154 ms, with the RTT contribution capped at W.
A shorter sample can reduce future writes without retracting wire credit.

Let R be the remaining connection credit above the reserve plus this
stream's outstanding bytes. Counting those bytes back into R makes a
stream's allowance independent of how many writes its data is split into.
A stream that has consumed less than D can use spare room above three
quarters of U, or one fifth of R divided among the open send streams,
whichever is larger. Its target is T. After consuming D it may use one
fifth of R and its target is at least U/6. This lets a draining stream
use a short, fast path without front-loading the same credit to every
new reader. Give each allowance a floor of 2B, then take the smallest
of that allowance, the target, S + E and max(2D, bytes consumed).

All these caps are local to the sender. The wire format and absolute
memory limits are unchanged. Already delivered bytes cannot be revoked.
These fractions are workload trade-offs. Test both idle bulk throughput
and latency under pressure on the actual inter-host path.

A write may spend the larger of the remaining connection surplus and
the unused part of this stream's protected share. Ordinary QUIC and
local send limits always apply. MAX_STREAM_DATA, MAX_DATA above the
reserve and cancellation wake blocked writers. The reserve protects
transport progress within a connection. Application-owned buffers and
multiple simultaneous connections need independent budgets.

## STREAM packet assembly and ordered ACKs

Copy a STREAM range directly from the newest segment when possible.
For split frames, walk the send queue once per frame. Ordered ACKs
without gaps advance the front directly. Reordered ACKs still use the
range set. A drained stream can reuse four empty segment descriptors
without retaining any payload. A larger deque shrinks at most once
per ACK. Reset and discard still release the queue.

Re-run `connection::send_buffer::tests` and the peer stall and loss
tests when updating either vendored copy.

Connection credit wakes only the writers that can use it. Each writer
retains its next surplus threshold, with separate waits for reader credit
and a change in the writer count. A credit-only packet can remember one
MAX_STREAM_DATA and MAX_DATA inline. Additional control frames promote
that record to the full retransmission set. Test mixed packets, loss and
stream completion when updating these changes.

## Switching receive modes

In `src/connection/assembler.rs`, ordered compaction starts at the number of
bytes already delivered. Overlapping retransmissions can otherwise bring a
consumed prefix back when an ordered header read is followed by an unordered
body read. Once unordered, the byte count can include data past a gap, so
compaction still starts at zero. See also the
[upstream ordering fix](https://github.com/quinn-rs/quinn/commit/38b9f52fd7b545cc2d3fa81bc2fbaed072fae0f4).

In `src/connection/streams/recv.rs`, validate the requested mode before
removing the receive stream from the map. A rejected attempt to switch back
to ordered reads must leave the stream, its unread bytes and flow credit
available to a subsequent unordered read. The three regression tests cover
overlap, a gap below the count, and retry after an invalid switch.

## Allocate remote stream entries on first use

The advertised stream counts are credit. They no longer prepopulate the
send and receive maps at connection setup or when a stream closes. A
STREAM, RESET_STREAM, MAX_STREAM_DATA or STOP_SENDING that opens a remote
stream prepares its entries and any lower IDs implicitly opened in the
same direction. Validate the limit before filling the gap. Keep the
allocation cursor after a stream closes so delayed frames cannot recreate it.
Explicit access to a permitted ID can prepare slots before the first frame
without reporting a stream opening, including after 0-RTT rejection.

The first use of a high stream ID can still allocate the full negotiated
window. Map capacity and recycled receive state can remain after a burst.
Run the stream tests, idle layout reports and peer stall checks when updating.

## qlog 0.18

The optional qlog integration uses the QUIC event schema and JSON-SEQ
stream header from qlog 0.18. Packet loss events now use
`quic:packet_lost`. Keep the shared stream protected by `Turn` and run
the concurrent trace test with `--features qlog,bloom` on upgrades.

## Rustls handshake packet spaces

Quinn passes the packet number space of each reassembled CRYPTO chunk
through `Session::read_handshake_in_space`. The default implementation
preserves the original callback for other session implementations. The
Rustls adapter uses `read_hs_in_space` to check that a TLS message never
crosses encryption levels. The legacy callback continues in the last
reported space, initially Initial.

## AWS-LC provider

Use AWS-LC for both QUIC packet protection and Rustls. The default and
legacy `rustls` features select `rustls-aws-lc-rs`. Certificate generation
in tests uses the same backend. Keep the single-Initial fixtures limited
to tests that require a small ClientHello.

## Refused Initial datagrams

The default AWS-LC ClientHello can span multiple QUIC Initial datagrams.
After an application refuses a connection, the next datagram of the same
flight could claim a newly released slot and wait for a client that had
already received CONNECTION_REFUSED. Preserve the refusal for up to three
seconds using the local and remote addresses, version and both connection
IDs. Only explicit refusals populate the queue, at most 64 per endpoint.
A repeated datagram reuses the normal refusal response without extending
the deadline. A fresh connection ID is immediately eligible for admission.
Run `refused_initial_cannot_claim_a_released_slot` and the manual refusal
and Retry tests on upgrades.

## Compact connection events

Ported from [Agent Uplink 49cc500d1](https://github.com/andymac4182/agentuplink/commit/49cc500d1bb6588464f0d523044e70cad579a84a).
The `compact-quic-events` feature is off by default. Enable it on
`tunnel-transport` or `mount-rs-cluster` to select the smaller queue
layout. Cargo unifies this feature for every user of this Quinn package
in the same build. The peer can use either layout.

Only datagrams queued for an existing connection use the new layout.
Short headers stay inline. A long header uses one box, shared with the
tail buffer handle when packets are coalesced. Pending admissions pass
their datagrams directly to the same receive logic. Packet bytes, cursor
position, flow control and the wire format are unchanged.

Run `packet::queue_tests` in the standalone vendored library with the
feature both off and on. These tests check layout, byte ownership and
header round trips. The separate allocation meter remains in Agent Uplink.
