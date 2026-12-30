The transport was forked from [Agent Uplink at 626ba936](https://github.com/andymac4182/agentuplink/tree/626ba9365b5d3e1faf8265f0b6ff50cc9111b749/crates/tunnel-transport)
under the included MIT license. The HTTP/3 protocol crates now come from the same Agent Uplink
branch as the shared libraries. This brings in the stack-pinned
receive future and buffered frame handling. The root quinn-proto patch
is required for bounded shared receive credit. This fork keeps atomic per-peer connection slots, the
mount-specific pool lifecycle and its cold checkout and close/reopen tests.

The crate now imports shared listener policy, peer pins, initial QUIC
credit and body accounting from `mesh-transport` and `mesh-http`. The
`mesh-test-support` dependency is for tests only. The agent relay identity
and catalog rules are outside the shared crates.

The mesh crates, `h3`, `h3-quinn` and `ninep-wire` track Agent Uplink's
`main` branch. Cargo locks the resolved commit for reproducible builds.
Run `./scripts/cargo-shared update -p mesh-cache` to refresh the shared
Git source, including in standalone consumers that use it (pass their
`--manifest-path`). Check every lockfile and run the transport, cluster,
remote client, cache and 9P tests. Keep the fork base above unchanged
when only the shared dependencies move.

At [a2f68f41](https://github.com/andymac4182/agentuplink/commit/a2f68f414b491e7919e6006403da67189987691a)
the shared H3 crates release stream setup storage and open bidirectional
streams without a boxed waiter when credit is available. Both Quinn forks
now allocate remote stream slots on demand. The mount fork uses 0.11.19
and validates bidirectional MAX_STREAM_DATA before preparing an implicit
opening. Agent Uplink uses 0.11.19. Its client now takes both task handles
together on shutdown, adapting mount's take-once ownership to preserve
cleanup when the first caller is cancelled.

See the [connection cost measurements](../../docs/connection-cost.md).

At [e03a7b3d](https://github.com/andymac4182/agentuplink/commit/e03a7b3d0008bdcdba5e95c4021e83b81850c54e)
H3 keeps the first receive chunk inline and reuses decoded URI parts.
This fork also shares certificate metadata across requests and adopts
Agent Uplink's stream credit batching in the local Quinn 0.11.19 patch.

The peer TLS configuration follows [Agent Uplink b889d36aa](https://github.com/andymac4182/agentuplink/commit/b889d36aa7b5f279d0d99f6eda174a24b92f5320).
During setup, a peer omits an issuer from its transmitted chain only
when its issuer and subject match and its own key verifies the signature.
Direct and rotating configurations keep the leaf and cross-signed issuers.
Trust anchors remain configured separately.

The transport and CLI use [Agent Uplink's PEM reader](https://github.com/andymac4182/agentuplink/blob/6e9e2f6dc2e8be1d861a784066055afe18264a4b/crates/tunnel-identity/src/pem.rs)
under the same MIT license. Keep the two functions in `src/pem.rs` in sync
when updating the fork. The full `tunnel-identity` crate requires Rust
1.100. The reader uses only `rustls-pki-types` and works with Rust 1.95.
The `tls::tests::pem_loaders` tests exercise the adapter through the
fork's TLS errors and certificate and key selection.
