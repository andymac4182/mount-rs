The transport was forked from [Agent Uplink at 626ba936](https://github.com/andymac4182/agentuplink/tree/626ba9365b5d3e1faf8265f0b6ff50cc9111b749/crates/tunnel-transport)
under the included MIT license. The HTTP/3 protocol crates now come from the same immutable
Agent Uplink revision as the shared libraries. This brings in the stack-pinned
receive future and buffered frame handling. The root quinn-proto patch
is required for bounded shared receive credit. This fork keeps atomic per-peer connection slots, the
mount-specific pool lifecycle and its cold checkout and close/reopen tests.

The crate now imports shared listener policy, peer pins, initial QUIC
credit and body accounting from `mesh-transport` and `mesh-http`. The
`mesh-test-support` dependency is for tests only. The agent relay identity
and catalog rules are outside the shared crates.

Keep the mesh crates, `h3`, `h3-quinn` and `ninep-wire` on the same full
Agent Uplink Git revision. Advance the pins together, check every lockfile
and run the transport, cluster, remote client, cache and 9P tests. Keep the
fork base above unchanged when only the shared dependencies move.

At `befa5855`, `mesh-test-support` requires `socket2` 0.6.7, which requires
`libc` 0.2.190 or later on Unix. The root lockfile follows Agent Uplink's
locked versions of `socket2` 0.6.7 and `libc` 0.2.191.

At [a2f68f41](https://github.com/andymac4182/agentuplink/commit/a2f68f414b491e7919e6006403da67189987691a)
the shared H3 crates release stream setup storage and open bidirectional
streams without a boxed waiter when credit is available. Both Quinn forks
now allocate remote stream slots on demand. The mount fork keeps 0.11.18
and validates bidirectional MAX_STREAM_DATA before preparing an implicit
opening. Agent Uplink uses 0.11.19. Its client now takes both task handles
together on shutdown, adapting mount's take-once ownership to preserve
cleanup when the first caller is cancelled.

See the [connection cost measurements](../../docs/connection-cost.md).

At [e03a7b3d](https://github.com/andymac4182/agentuplink/commit/e03a7b3d0008bdcdba5e95c4021e83b81850c54e)
H3 keeps the first receive chunk inline and reuses decoded URI parts.
This fork also shares certificate metadata across requests and adopts
Agent Uplink's stream credit batching in the local Quinn 0.11.18 patch.
