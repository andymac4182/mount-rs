The transport was forked from [Agent Uplink at 626ba936](https://github.com/andymac4182/agentuplink/tree/626ba9365b5d3e1faf8265f0b6ff50cc9111b749/crates/tunnel-transport)
under the included MIT license. The HTTP/3 protocol crates now come from the same immutable
Agent Uplink revision as the shared libraries. This brings in the stack-pinned
receive future and buffered frame handling. The root quinn-proto patch
is required for bounded shared receive credit. This fork keeps atomic per-peer connection slots, the
mount-specific pool lifecycle and its cold checkout and close/reopen tests.

The crate now imports shared listener policy, peer pins, initial QUIC
credit and body accounting from `mesh-transport` and `mesh-http`. The
`mesh-test-support` dependency is for tests only. These packages are
pinned independently by full Git revision in the manifests. Advance the
pins together, check the lockfiles and run the transport, cluster and remote
client tests before updating. The agent relay identity and catalog rules
are outside the shared crates.
