# Remote Drives

The remote provider mounts server-owned filesystems through the existing Linux and macOS native adapters. One client connection selects one Partition, then mounts one or more explicitly granted Drives from it. The server can host multiple Partitions. Each Drive independently uses the normal CLI storage configuration: memory, host, SQLite, or splitstore with its existing metadata and blob providers.

## Configure and run

For coordinator and gateway roles, branch-specific grants, distributed
cache settings and exclusive database mounts see [branch hosting](branch-hosting.md).

See [example configurations](../apps/mount-rs-cli/examples/remote/). Replace the issuer, audience and exact workload claim conditions with your third-party OIDC policy. Supply a TLS certificate and private key for the service. The client verifies the certificate's server name and trusted roots; custom CA certificates supplement the public roots. `endpoint` is currently a resolved IP address and port.

```sh
mount-rs catalog-apply --config apply.json
mount-rs serve-remote --config server.json
mount-rs validate-config --config client.json
mount-rs mount --config client.json
```

`mount-remote --config client.json` is an equivalent explicit command. Remote mount options live in the config; additional mount CLI overrides are rejected. The bootstrap server config locates a dedicated SQLite service metadata catalog and its TLS listener. Drive definitions, issuer policies and explicit per-Drive grants reside in that catalog. The local `catalog-apply` command validates all backend definitions using the normal CLI parser and atomically updates the catalog only when `expected_revision` matches. It prints the new revision. Backend paths are resolved relative to the catalog document and stored as absolute paths. Storage secrets use the existing environment references or provider credentials chain.

### Serving 1,000 separate Drives

Set `"max_connections": 1024` in the server config for 1,000 clients with
one connection each. The default is 128 and the supported range is 1–16,384.
Leave additional room for reconnects and clients with multiple sessions.
The [transfer limits](remote-quic-optimization.md) still apply, including
32 active or waiting data operations per connection. Each client needs a
distinct workload identity. Give each identity a grant naming only its
Drive and use independent backing locations. Drive IDs by themselves do
not separate the contents of a shared database.

For SQLite, the server sizes a worker pool across all Partitions. Each
snapshot database counts once and a split Drive with SQLite on both sides
counts twice. The catalog has its own [connection and freshness checks](zero-allocation-metadata.md).
These two optional
fields belong at the top level of the server config.

| Field | Default | Effect |
| --- | --- | --- |
| `sqlite_workers` | 8 | Maximum simultaneous SQLite workers for Drive storage. When there are more databases than workers the Drives share the pool. Use a positive integer. |
| `sqlite_wal` | false | When true, require WAL on the Drive databases and use the pool even for a small deployment. When false, preserve WAL and reuse rollback journals on pooled connections. |

Pooled connections use TRUNCATE for SQLite's default rollback journals.
An empty `-journal` file may remain after a clean shutdown.
Both modes keep `synchronous=FULL`. WAL is persistent and needs a suitable
local filesystem. Keep each database with its `-wal` and `-shm` sidecars.
Budget for 2,000 database connections for 1,000 SQLite split Drives, plus
the catalog, logs and network resources. The [SQLite sizing notes](serve-http-runbook.md#one-thousand-clients-with-separate-drives)
explain the cache targets, checkpoints, file limits and backup considerations.
The HTTP connection counts there are specific to TCP.
SQLite block databases can keep the payloads of deleted and overwritten
files. Allow space for cumulative writes and monitor free disk space.

When moving a catalog, check both `storage.metadata.path` and
`storage.blocks.path` against the intended files. Older versions of
`catalog-apply` could leave a nested block path relative to the server
config. New publications resolve both relative to the source document.
Existing catalog rows are unchanged. If those directories differ, publish
explicit absolute paths to the existing data and restart the service.

### Credentials

Token credentials are exactly one of:

```json
{"file":"token.jwt"}
```

```json
{"command":["token-helper","--audience","mount-rs"]}
```

The command runs directly as argv with no shell, a ten-second limit and bounded stdout. Token files are freshly read for renewal; atomically replace the file. The server verifies signatures with configured RS256/ES256 allowlists, exact issuer and audience, standard time claims and exact workload grant conditions. Renewal with a changed workload identity or failure closes the session.

## Catalog updates and handles

Every operation checks current authorization metadata. Revocation takes effect on the next operation; metadata unavailability denies access. A catalog revision change invalidates previously opened remote handles, even when the change affects another Drive; reopen files explicitly. Ordinary credential renewal preserves handles when identity and catalog revision remain stable. Catalog updates must first empty a Partition and remove its grants before deleting it.

Drive backends are opened at service startup. Adding or changing a Drive definition requires a service restart. An active service returns `ESTALE` when a registered definition changes; it never silently switches an existing mount to another backend. Startup opens every Drive before listener readiness and shutdown ends sessions before closing storage resources.

QUIC uses TLS 1.3 and `mount-rs/2` ALPN, currently the only supported version. ALPN negotiation and the hello version check remain for future protocol versions. The application protocol and client transport interface permit a future WebSocket implementation; fallback is not implemented yet. Stream, session, frame, I/O and operation limits are enforced. Unknown mutation outcomes close the connection and are never replayed automatically.

Cancelling an in-flight write, open, close, cursor read or credential renewal
also closes the shared connection. The server may already have applied the
operation. Reconnect, reopen handles and check the stored state before
deciding whether to retry. Cancelling a stateless query or a read at an
explicit offset leaves the connection available, provided no renewal was
interrupted.

An abandoned handle is closed on a per-connection queue. The queue starts
only when a handle is dropped without explicit close, for example during
a cancelled whole-file read. If the queue fills, cannot run or fails to
free a handle, the client closes the session so the server can reclaim
the remaining handles. Explicitly close files to observe errors. On the
server, disconnect resumes interrupted closes and pending catalog
revision cleanup after the stream tasks have stopped. The final sweep
has a 30-second deadline. If a driver still hasn't completed, the server
logs a `remote_close` timeout and releases the connection slot. It
cannot confirm that the remaining handles were flushed.

### Small files over QUIC

The v2 client checks `inline_file_io` in the drive capabilities. Servers
advertise it on drivers with atomic whole-file writes. For these drives
`Loopback::write_file` can replace up to 8 KiB in one authorized `write`.
`Loopback::read_file` uses `open_read` to open a read-only handle and
fetch its first bytes. A complete reply requires EOF and a successful
close. An incomplete reply contains the handle and the prefix already
read. The client resumes at that offset without reopening the path.
For a driver that supports `FileHandle::pin_read_version`, the server
retains the file version from the first read through the continuation.
Subsequent requests still check the session, drive grant and revision.

Older servers omit the flag, so the client retains the handle sequence.
Larger writes and subsequent reads use binary handle I/O. An explicit
open or a native mount that operates on handles keeps its existing
semantics. The [wire details](remote-quic-optimization.md#small-files)
include the new audit operation and limits. Applications with exhaustive
Rust matches on `OperationName` must handle `OpenRead`.

## Verification

The signed OIDC QUIC integration test mounts two logical Drives with independent permissions, rejects another Partition and untrusted TLS, checks revocation and reopens durable SQLite data. The optional native qualification also mounts both Drives through NFS, exercises create/read/write/rename/fsync and verifies read-only enforcement:

```sh
MOUNT_RS_REMOTE_NATIVE_NFS=1 ./scripts/cargo-shared test --locked -p mount-rs-remote-client --test quic_mount -- --nocapture
```

Native mounting requires platform NFS support and normal mount privileges. The Remote Drives CI workflow runs protocol tests on Linux and macOS and native NFS qualification on Linux. External issuer availability, cross-host networking, production storage durability and future WebSocket fallback need separate qualification.

See [Remote verification](remote-verification.md) for load runners, failure tests, and bounded proof coverage.
