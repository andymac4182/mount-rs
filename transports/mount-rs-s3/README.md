# mount-rs S3 gateway

`mount-rs-s3` exposes one or more `mount-rs-core::FsDriver` values through a
path-style S3-compatible HTTP gateway. It is a transport gateway, not a native
filesystem mount: the rootless tests exercise HTTP and S3 semantics only.

The server always binds loopback addresses only. SigV4 credentials authenticate
requests but do not provide TLS or authorize a non-loopback bind; put a
reviewed TLS/mTLS proxy in front of the loopback listener for remote access.
The crate supports the core object operations, ListObjectsV2, ranges and HTTP
conditionals, copy, DeleteObjects, and multipart create/upload/list/complete/
abort using the driver's reserved `.mountx-multipart` staging tree.

A regular object GET with a body evaluates conditions and ranges on
the same open handle that supplies its bytes. The chunked and memory
drivers retain that file version while the response is read. Other
drivers keep their own handle semantics.

A buffered `GET` returns `500 InternalError` if storage ends before the
requested object or byte range is complete. A streaming caller receives
`UnexpectedEof` after the available bytes. The HTTP adapter closes a
truncated response, even if its success headers have already been sent.

For operations that collect a request body before dispatch, the HTTP
gateway limits the sum of buffered input bytes across the session and
its clones to `max_body_bytes` (512 MiB by default). A single request
over the limit gets `EntityTooLarge`. When concurrent requests exhaust
the shared budget a new piece of input can fail with `SlowDown`.
The charge lasts until dispatch completes or the request is dropped.
This measures incoming bytes, excluding allocator slack, decoding,
responses and buffers already supplied to the in-process API.

Streaming PUT, multipart part replacement, and multipart completion publish
through private staging files and an atomic rename, so a failed integrity check,
cancelled request, or part read does not replace an existing object. Drivers
that do not advertise `atomic_rename` receive an explicit `NotImplemented`
response for those operations instead of a weaker direct-write fallback; the
staging buffer is bounded by `read_chunk_bytes`.
CopyObject uses the same bounded, cross-driver staging path and atomic
publication contract, so large copies do not accumulate the source object in
memory and failed copies do not replace an existing destination.
The opened source must match the size and ETag checked before copying.
The gateway also checks the opened parts against the requested ETags
during multipart completion. A mismatch returns `OperationAborted`.
If the driver fails to close a new finalization marker or the caller
cancels that wait, the gateway attempts to remove its marker so that a
later completion or abort can retry. Cancelling multipart creation before
the response also schedules cleanup of the new upload directory.

On a live Tokio runtime, cleanup gives an abandoned staging handle up to
five seconds to finish its original close. The deadline stays fixed if
the caller cancels during cleanup. If close stalls, cleanup drops the
future and handle before attempting removal. A shared timer worker
starts on the first pending cleanup close, so an embedded runtime can
leave its time driver disabled. This grace period also bounds background
close attempts for cancelled reads. Successful uploads still require a
completed provider close before publication. A provider that blocks its
executor or cannot remove the file can still prevent recovery.

Within a session and its clones, writers to the same driver instance and
path take turns publishing the object. A streamed conditional PUT checks
the key before receiving the body and checks it again under that guard
before rename. A slow upload does not reserve the key for its entire
duration. This coordination includes ordinary PUT, delete, copy and
multipart completion. It cannot coordinate separate sessions, separate
driver instances or aliases through different filesystem paths. ETags
derive from device, inode, size and the modification time in milliseconds.
Equal-sized in-place changes within a timestamp tick can share a tag.

ListObjectsV2 uses continuation-aware depth-first traversal with prefix pruning
and retains at most one page plus one look-ahead candidate in memory; empty
directories and `/` delimiter common prefixes retain their S3 response shape.
Multipart and temporary streaming staging are bounded by
`S3SessionOptions::multipart_staging_max_bytes` (8 GiB by default) and reaped
after `multipart_staging_ttl_ms` (24 hours by default) when the driver advertises
timestamp support. Drivers without usable timestamps retain the quota bound and
explicit cleanup contract but are not reaped based on an unavailable mtime.
The limit counts logical bytes. Concurrent uploads using the same driver
instance share a reservation counter, including across bucket aliases of
that instance. Writes reserve space before sending bytes to storage.
Cancellation during setup refunds a reservation before any payload can
be written. Once a staging file can hold data, successful publication to
a public key or confirmed removal releases its reservation. A close
timeout alone does not free quota. Once a part rename starts, a missing
temporary name can mean the bytes now belong to the numbered part. Cleanup
keeps that reservation unless it actually removes the temporary file.
Ambiguous renames, replaced parts, removed manifests and failed cleanup may
count until all overlapping uploads finish and the next upload scans staging
again. Leave room to assemble the new object
alongside its parts. Separate sessions do not share this counter.
Capacity failures return `SlowDown`; `DeleteObjects` removes the corresponding
backing staging tree or returns an error instead of reporting an unperformed
deletion.

When a driver advertises `Capabilities::durable_writes`, every successful S3
mutation awaits that driver's `syncfs` barrier before returning. A durable
driver that cannot complete the barrier returns an error rather than a false
durable success. Volatile drivers retain their existing behavior; this
transport does not claim power-loss durability for a driver that does not
advertise the capability.

`S3Session::stats()` exposes a point-in-time operational snapshot with request
latency totals/maxima, buffered and consumed streaming request/response bytes,
operation counts, and bounded authentication, conditional-conflict,
throttling, client, and server error classes. Streaming byte totals include
only chunks consumed or delivered before an error or client disconnect. It
never uses object keys, request paths, provider messages, or raw error codes as
labels. The snapshot is an instrumentation surface for an application-owned
exporter, not an alerting system or a hosted SLO result; provider retry, cost,
retention, credential-expiry, and durable metric delivery still require
deployment-level controls.

`cargo test -p mount-rs-s3` is rootless and runs on macOS and Linux. It does
not prove FUSE, NFS, macFUSE, or Linux kernel mount behavior. Native mount
verification is platform-specific and must be performed separately: macOS
requires a compatible macFUSE installation and user-approved mount location;
Linux requires the relevant FUSE/NFS support and user permissions (often
`/dev/fuse` and group membership). No native mount prerequisite is required
for this crate's transport tests.

Known parity boundaries are explicit: ListObjects V1, bucket create/delete,
GET/HEAD `partNumber`, and non-`/` list delimiters remain unsupported. The
`STREAMING-AWS4-HMAC-SHA256-PAYLOAD` and trailer-bearing streaming forms are
decoded; signed chunk and trailer chains are verified, while checksum trailer
values are accepted as framing metadata because that is what the oracle does
(it does not independently recompute CRC/SHA checksums). The bundled Axum
boundary buffers each request body up to the configured limit, so it is not yet
the upstream's fully incremental streaming server.
