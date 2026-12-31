# Collections and PEM dependency checks

The [lockfile inventory](dependency-audit.json) contains SHA-256 values
before and after the change, the parents of the affected collections, and
the results of scanning without the repository's exceptions. Both sets of
hashes match committed files. The comparison starts at `2a35a74e`, before
the PEM migration, and ends at `fa22e1a1`. Four of the twelve locks changed.
All four lost `im`, `bitmaps` and `sized-chunks`. Seven workspace crates use
`imbl` directly. The three standalone consumers are `tests/aws`,
`tests/provider_matrix` and `tests/rustfs`.

[The maintained fork recommended by RustSec](https://rustsec.org/advisories/RUSTSEC-2026-0248.html)
provides the same thread-safe structural sharing. Its default shared
pointer uses `Arc`. The blob index keeps its seeded hasher for 32-byte
keys. The KV adapter uses the stored key from an exact lookup and keeps
the exclusive upper bound on descendant ranges.

The CLI and the local tunnel fork now use
[Agent Uplink's PEM reader](https://github.com/andymac4182/agentuplink/blob/6e9e2f6dc2e8be1d861a784066055afe18264a4b/crates/tunnel-identity/src/pem.rs).
This removes the only copy of the [archived wrapper](https://rustsec.org/advisories/RUSTSEC-2025-0134.html).
Before and after the change, the tests verified chain order, selection
of the first PKCS#8, PKCS#1 or SEC1 key, and distinct errors for missing
and malformed input. Detailed parse messages now come from
`rustls-pki-types`.

Each lock passed `cargo-audit` 0.23.0 with `--deny warnings` and the
applicable [repository exceptions](../../../.cargo/audit.toml) against
the same 1,712-entry database. Removing the six resolved notices and
four obsolete exceptions leaves two unmaintained packages. The
[chrono](https://rustsec.org/advisories/RUSTSEC-2026-0543.html) dependency
is shared by the S3 transport, `object_store` and SlateDB.
[unsafe-libyaml](https://rustsec.org/advisories/RUSTSEC-2024-0449.html)
comes through `serde_yaml`, used by SlateDB's Figment configuration
and by tests that read OpenAPI documents. Both remain explicit
exceptions. These results describe the repository dependencies.
They do not establish which revisions are deployed.

To repeat with the current advisory database, run from the checkout
root with `cargo-audit` installed. The first invocation refreshes the
database. The loop uses the same database for each file.

```sh
./scripts/cargo-shared audit --deny warnings
git ls-files '*Cargo.lock' | while IFS= read -r lock; do
  ./scripts/cargo-shared audit --deny warnings --no-fetch --file "$lock" || exit 1
done
```

The [Linux 20,000-connection repeat](../peer-20261230/README.md#capacity-after-the-collections-update) records the transport capacity after this change.
