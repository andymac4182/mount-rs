# mount-rs-webdav

Portable WebDAV (RFC 4918) request/reply session and HTTP server for an
`Arc<dyn mount_rs_core::FsDriver>`.

The implementation follows the WebDAV source oracle at mountx revision
`85361a8212ff9bff8e69f62fa8993ef2c2ec51e8`. It implements the class-1 resource
methods `OPTIONS`, `GET`, `HEAD`, `PUT`, `MKCOL`, `DELETE`, `COPY`, `MOVE`, and
bounded directory walks with at most 4,096 child resources per visited
directory, with
RFC-style path decoding, bounded XML/request bodies,
ETags, dates, byte ranges, recursive transfer/delete, and errno-to-HTTP mapping.
Class-2 locking and `PROPPATCH` are implemented for the driver properties that
the core contract can represent. `PUT` request bodies are consumed as bounded
transport chunks and written incrementally; XML request bodies are bounded and
buffered for parsing. A `PUT` opens its destination at the first non-empty
body chunk, matching the pinned oracle: a request-body failure may therefore
leave the bytes already written, and this transport does not claim atomic PUT
publication. Regular-file GET responses are streamed with positional reads
and are closed on completion or connection shutdown.
On chunked and memory-backed drives that implement `pin_read_version`,
a GET retains the version used for its headers through the last range
read. That version may already contain a partial WebDAV PUT if a writer
was in progress when the GET started.
When a driver advertises `Capabilities::durable_writes`, every successful
filesystem mutation awaits that driver's `syncfs` barrier before WebDAV
acknowledges it; an unsupported or failed barrier is returned as a request
failure rather than a false durable success. Volatile drivers retain the
successful no-op default. WebDAV locks remain process-local session state and
are not presented as durable locks.

Independent resources may be served concurrently. The transport intentionally
does not invent a global or same-resource ordering guarantee, and its
oracle-compatible in-place `PUT` contract is not atomic publication. Clients
that need shared-resource write coordination must use a WebDAV write lock and
submit its token through `If`; the concurrent lock regression verifies that
unsubmitted writes are rejected together. This is a supported-scope boundary,
not a claim of linearizable ordering or durable locks.

`COPY` and `MOVE` reject an overwrite that would remove the source
or one of its parent collections. Collection checks reject ambiguous
paths through directory links, including some otherwise disjoint paths.
Use direct paths. File-to-file `MOVE` asks the driver to replace the name
in one rename. On drivers with atomic rename, `COPY` over an existing
resource builds an exclusive sibling first. It reads each source file using
the opened handle's length and pins its version where supported. A read,
write or close failure before publication leaves the destination in place.

Replacing a nonempty collection or switching between file and collection
requires two renames on these drivers. The session saves the destination
under a temporary sibling, then publishes the incoming resource. The name
can be absent between those steps. On a live Tokio runtime the transfer
waits for a dispatched rename even if its client disconnects. Cancellation
before publication or a failed publication triggers a restore attempt.
A confirmed publication stands. The transfer finishes cleanup, reconciles
locks and runs the durability barrier before leaving the server drain.

Temporary `.dav-<uuid>` siblings can be visible during transfer. Leave them
alone. Staging requires nonzero inode identities. The session retains names
and identities for the staged and saved entries, with the usual 4,096-entry
listing bound per directory. Guarded drivers check parent and entry identities
in the mutation itself, including destination absence on restore. Other
drivers expose a directory's identity only after `mkdir`, and another writer
can still race a check and the following plain rename or removal. Before
discarding a backup after a plain rename, the session checks the published
identity again. These checks do not lock the entire tree.

A crash, ambiguous provider result or refused restore can leave the previous
resource under a sibling's `old` entry. Inspect it before removing anything.
Persistent cleanup or sync errors can also surface after publication. Check
both names before retrying a MOVE.

Drivers without atomic rename can still lose the destination during
`COPY` or collection replacement. A copy to a new path can leave partial
content on failure. The in-place `PUT` contract above is independent.

The HTTP integration tests bind an ephemeral loopback TCP socket and run as an
ordinary user on both macOS and Linux. They are protocol tests; they do not
claim native mount verification. `tests/native_mount.rs` is the separate,
ignored harness corresponding to the oracle's `test/webdav/mount.test.ts`.
After the basic round trip it also performs eight concurrent native-client
write/read pairs and verifies each exact byte payload through the driver. It
then closes the server while the native mount is still active, unmounts with a
bounded command, relistens, remounts the same driver, and verifies a post-
restart round trip.
Run it only with:
`MOUNT_RS_WEBDAV_NATIVE_TEST=1 cargo test -p mount-rs-webdav --test native_mount -- --ignored --nocapture`.
It hard-fails
missing prerequisites when explicitly selected and is never part of ordinary
or CI test runs. Linux requires `mount.davfs`, FUSE (`/dev/fuse` and the
kernel fuse filesystem), root, and `umount`; macOS requires `/sbin/mount_webdav`
and `umount` plus the host's authorization policy. We do not invoke that
harness here.

The oracle intentionally does not store dead WebDAV properties: named unknown
properties are `404`, and `PROPPATCH` set/remove instructions are `403
cannot-modify-protected-property` (except the writable `getlastmodified`
property when the driver advertises `times`). Non-empty MKCOL bodies are
`415`, because extended MKCOL is not defined. Multi-range `Range` headers are
ignored as unsupported and return the complete representation with `200`, not
an invented multipart format. These behaviors are covered by explicit tests.
Unsupported HTTP methods return `405` with the supported method list.

The runtime dependency set is intentionally transport-only: Hyper/Hyper-Util
and Tokio provide the HTTP/async server, Quick-XML and percent-encoding handle
bounded WebDAV XML and paths, URL/base64/httpdate/sha2/UUID implement the
protocol's URI, authentication, date, entity-tag, and lock-token rules, and
`http-body-util`/`bytes` provide bounded and streamed bodies. `reqwest` is
dev-only with default features disabled and Rustls enabled for rootless HTTP
integration tests. No backend filesystem dependency is pulled into the core
crate; there is no currently removable direct runtime dependency identified.
